#!/usr/bin/env python3
"""
Premium Video Bot  (python-telegram-bot >= 22.7, asyncpg / Neon PostgreSQL)

Features
--------
* Referral gate  -> user must complete N referrals once, then LIFETIME free
* Videos saved with sequential IDs (1, 2, 3 ...)  -> admin deletes by ID
* Users NEVER see video IDs / file_ids
* Random "Watch Next" (no repeats until all watched) + "Watch Previous"
* Auto-delete timer (off / 5 / 10 / custom minutes) - restart safe
* protect_content=True  -> no forward / save / screenshot (Android)
* Force Subscribe (channels / groups, managed from admin panel)
* Two admins with identical powers, full inline admin panel (+ Backup / Restore)
* Broadcast any message type (text / photo / video / file ...)
* Maintenance mode, min referral, ban/unban, stats, support link, welcome text
* Telegram coloured buttons (style: primary / success / danger)
"""
import asyncio
import gzip
import html
import io
import json
import logging
import os
import random
import re
import time
from urllib.parse import parse_qsl, quote, urlencode, urlparse, urlunparse

import asyncpg

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass
from telegram import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Update,
)
from telegram.constants import ChatType, ParseMode
from telegram.error import BadRequest, Forbidden, RetryAfter, TelegramError
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CallbackQueryHandler,
    ChatMemberHandler,
    CommandHandler,
    ContextTypes,
    Defaults,
    MessageHandler,
    filters,
)

try:  # copy-to-clipboard button (Bot API 7.11+)
    from telegram import CopyTextButton
except ImportError:  # pragma: no cover
    CopyTextButton = None

# --------------------------------------------------------------------------
# CONFIG
# --------------------------------------------------------------------------
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_IDS = {
    int(x)
    for x in os.getenv("ADMIN_IDS", "5441941546,6857536572").replace(" ", "").split(",")
    if x
}
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
# DB_WARM=1 -> keep Neon awake (no cold start) but uses more free compute hours
DB_WARM = os.getenv("DB_WARM", "0") == "1"

DEFAULT_SETTINGS = {
    "maintenance": "0",
    "min_refer": "3",
    "autodel_min": "10",      # 0 = off
    "protect": "1",           # protect_content on/off
    "mode": "random",         # random | sequential
    "support": "",            # @username or https link
    "welcome": (
        "👋 <b>Hello {name}!</b>\n\n"
        "🎬 Yahan aapko premium videos milenge.\n\n"
        "🔒 Bot use karne ke liye aapko <b>{min} referral</b> complete karne honge.\n"
        "✅ Referral complete hote hi bot <b>LIFETIME FREE</b> ho jayega!"
    ),
    "maint_text": (
        "🛠 <b>Bot Maintenance Mode</b>\n\n"
        "Abhi bot update ho raha hai. Thodi der baad dobara try karein. 🙏"
    ),
    "total_views": "0",
    "fsub": "1",              # force-subscribe master switch
}

GREEN, BLUE, RED = "success", "primary", "danger"

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s", level=logging.INFO
)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("videobot")

# --------------------------------------------------------------------------
# DATABASE  (Neon PostgreSQL via asyncpg)
# --------------------------------------------------------------------------
pool: asyncpg.Pool = None  # type: ignore
SETTINGS: dict = {}
# Earliest pending auto-delete timestamp, kept in RAM so the 10s sweep job
# does NOT touch the DB when nothing is due (lets Neon scale to zero & save
# free compute hours).
NEXT_DELETE = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS users(
    user_id     BIGINT PRIMARY KEY,
    name        TEXT,
    username    TEXT,
    joined_at   BIGINT,
    referred_by BIGINT,
    refs        INTEGER NOT NULL DEFAULT 0,
    unlocked    INTEGER NOT NULL DEFAULT 0,
    banned      INTEGER NOT NULL DEFAULT 0,
    blocked     INTEGER NOT NULL DEFAULT 0,
    cur_hid     BIGINT  NOT NULL DEFAULT 0,
    menu_msg    BIGINT  NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS videos(
    id        BIGSERIAL PRIMARY KEY,
    file_id   TEXT NOT NULL,
    unique_id TEXT UNIQUE,
    kind      TEXT DEFAULT 'video',
    caption   TEXT,
    duration  INTEGER,
    size      BIGINT,
    added_by  BIGINT,
    added_at  BIGINT
);
CREATE TABLE IF NOT EXISTS history(
    hid      BIGSERIAL PRIMARY KEY,
    user_id  BIGINT,
    video_id BIGINT
);
CREATE INDEX IF NOT EXISTS idx_hist_user  ON history(user_id, hid);
CREATE INDEX IF NOT EXISTS idx_hist_video ON history(video_id);
CREATE TABLE IF NOT EXISTS pending_del(
    id         BIGSERIAL PRIMARY KEY,
    chat_id    BIGINT,
    message_id BIGINT,
    delete_at  BIGINT
);
CREATE INDEX IF NOT EXISTS idx_pd_time ON pending_del(delete_at);
CREATE TABLE IF NOT EXISTS fsub_channels(
    id          BIGSERIAL PRIMARY KEY,
    chat_id     BIGINT UNIQUE NOT NULL,
    title       TEXT,
    username    TEXT,
    invite_link TEXT,
    added_at    BIGINT
);
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
"""

RETRY_ERRORS = (
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,
    asyncpg.exceptions.CannotConnectNowError,
    OSError,
    asyncio.TimeoutError,
)


def clean_dsn(url: str) -> str:
    """Neon URLs carry channel_binding=... which asyncpg rejects -> strip it."""
    p = urlparse(url)
    qs = [(k, v) for k, v in parse_qsl(p.query) if k != "channel_binding"]
    local = (p.hostname or "") in ("localhost", "127.0.0.1")
    if not local and not any(k == "sslmode" for k, _ in qs):
        qs.append(("sslmode", "require"))
    return urlunparse(p._replace(query=urlencode(qs)))


def _q(sql: str) -> str:
    """Convert sqlite-style ? placeholders into $1, $2 ..."""
    n = 0

    def rep(_):
        nonlocal n
        n += 1
        return f"${n}"

    return re.sub(r"\?", rep, sql)


async def _call(method, sql, args):
    sql = _q(sql)
    for attempt in range(4):
        try:
            return await getattr(pool, method)(sql, *args)
        except RETRY_ERRORS as e:  # Neon waking up / stale connection
            if attempt == 3:
                raise
            log.warning("DB retry %s (%s)", attempt + 1, e)
            await asyncio.sleep(1 + attempt)


async def dbx(sql, args=()):
    """execute -> returns status string like 'INSERT 0 1'"""
    return await _call("execute", sql, args)


async def one(sql, args=()):
    return await _call("fetchrow", sql, args)


async def many(sql, args=()):
    return await _call("fetch", sql, args)


async def add_pending(chat_id, message_id, delete_at):
    global NEXT_DELETE
    await dbx(
        "INSERT INTO pending_del(chat_id,message_id,delete_at) VALUES(?,?,?)",
        (chat_id, message_id, delete_at),
    )
    if NEXT_DELETE is None or delete_at < NEXT_DELETE:
        NEXT_DELETE = delete_at


FSUB: list = []          # cached force-sub channels (no DB hit per user click)
_JOINED: dict = {}       # user_id -> last time membership was verified
JOIN_CACHE_SECONDS = 300


async def load_fsub():
    global FSUB
    FSUB = [dict(r) for r in await many("SELECT * FROM fsub_channels ORDER BY id")]


async def db_init():
    global pool, NEXT_DELETE
    if not DATABASE_URL:
        raise SystemExit("❌ DATABASE_URL set nahi hai (Neon connection string daalo).")
    pool = await asyncpg.create_pool(
        clean_dsn(DATABASE_URL),
        min_size=1 if DB_WARM else 0,        # 0 -> no idle connections, Neon can sleep
        max_size=10,
        max_inactive_connection_lifetime=300 if DB_WARM else 60,
        statement_cache_size=0,              # works with Neon pooler (pgbouncer)
        command_timeout=60,
        timeout=60,
    )
    await _call("execute", SCHEMA, ())
    for k, v in DEFAULT_SETTINGS.items():
        await dbx(
            "INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT (key) DO NOTHING",
            (k, v),
        )
    for r in await many("SELECT key,value FROM settings"):
        SETTINGS[r["key"]] = r["value"]
    r = await one("SELECT MIN(delete_at) AS m FROM pending_del")
    NEXT_DELETE = r["m"] if r else None
    await load_fsub()


def gs(key):
    return SETTINGS.get(key, DEFAULT_SETTINGS.get(key, ""))


async def ss(key, value):
    SETTINGS[key] = str(value)
    await dbx(
        "INSERT INTO settings(key,value) VALUES(?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value",
        (key, str(value)),
    )


def gi(key):
    try:
        return int(gs(key))
    except ValueError:
        return 0


# --------------------------------------------------------------------------
# HELPERS
# --------------------------------------------------------------------------
def is_admin(uid: int) -> bool:
    return uid in ADMIN_IDS


def esc(s) -> str:
    return html.escape(str(s or ""))


def btn(text, cb=None, url=None, style=None, copy=None):
    """InlineKeyboardButton with colour style (primary/success/danger)."""
    kw = {}
    if cb:
        kw["callback_data"] = cb
    if url:
        kw["url"] = url
    if copy and CopyTextButton:
        kw["copy_text"] = CopyTextButton(copy)
    style = style or BLUE  # every button is coloured
    if style:
        try:
            return InlineKeyboardButton(text, style=style, **kw)
        except TypeError:  # older PTB -> pass raw field to Bot API
            return InlineKeyboardButton(text, api_kwargs={"style": style}, **kw)
    return InlineKeyboardButton(text, **kw)


def kb(*rows):
    return InlineKeyboardMarkup([list(r) for r in rows if r])


def bar(done: int, total: int, width: int = 10) -> str:
    if total <= 0:
        return "▰" * width
    if total <= width:
        filled, size = min(done, total), total
    else:
        size = width
        filled = min(size, int(done / total * size))
    return "▰" * filled + "▱" * (size - filled)


def fmt_size(b):
    b = b or 0
    for u in ("B", "KB", "MB", "GB"):
        if b < 1024:
            return f"{b:.1f}{u}" if u != "B" else f"{b}B"
        b /= 1024
    return f"{b:.1f}TB"


def fmt_dur(s):
    s = s or 0
    return f"{s // 60}:{s % 60:02d}"


def fmt_date(ts):
    return time.strftime("%d %b %y", time.localtime(ts or 0))


async def safe_delete(bot, chat_id, msg_id):
    try:
        await bot.delete_message(chat_id, msg_id)
    except TelegramError:
        pass


async def play(msg, frames, delay=0.4):
    """Tiny edit-based animation."""
    for f in frames:
        await asyncio.sleep(delay)
        try:
            await msg.edit_text(f)
        except BadRequest:
            pass
        except TelegramError:
            return


LOADER = [
    "🎞 <b>Video dhoondh raha hoon</b>\n▰▱▱▱▱",
    "🎞 <b>Video dhoondh raha hoon</b>\n▰▰▰▱▱",
    "🎞 <b>Video dhoondh raha hoon</b>\n▰▰▰▰▰ ✅",
]
WELCOME_ANIM = [
    "✨",
    "✨ <b>Welcome</b>",
    "✨ <b>Welcome</b> 🎬",
]

# per-user locks (stop double-tap spam)
_locks: dict[int, asyncio.Lock] = {}


def user_lock(uid: int) -> asyncio.Lock:
    return _locks.setdefault(uid, asyncio.Lock())


_BG: set = set()


def bg(coro):
    """Fire-and-forget task (kept referenced, errors logged)."""
    t = asyncio.create_task(coro)
    _BG.add(t)

    def _done(task):
        _BG.discard(task)
        if not task.cancelled() and task.exception():
            log.warning("background task failed: %s", task.exception())

    t.add_done_callback(_done)
    return t


# --------------------------------------------------------------------------
# FORCE SUBSCRIBE (user side)
# --------------------------------------------------------------------------
FSUB_TEXT = (
    "🔒 <b>Channel Join Required</b>\n\n"
    "Bot use karne ke liye pehle neeche diye gaye channel/group join karein, "
    "phir <b>✅ I Joined</b> button dabayein."
)


def _is_member(m) -> bool:
    if m.status in ("member", "administrator", "creator"):
        return True
    return m.status == "restricted" and bool(getattr(m, "is_member", False))


async def fsub_missing(ctx, uid: int, fresh: bool = False):
    """Channels the user has NOT joined yet ([] = all good / feature off).
    Result is cached 5 min so button taps stay fast."""
    if gs("fsub") != "1" or not FSUB or is_admin(uid):
        return []
    if not fresh and time.time() - _JOINED.get(uid, 0) < JOIN_CACHE_SECONDS:
        return []

    async def check(ch):
        try:
            m = await ctx.bot.get_chat_member(ch["chat_id"], uid)
            return None if _is_member(m) else ch
        except TelegramError as e:
            # bot removed / not admin -> never lock users out because of admin mistakes
            log.warning("force-sub check failed for %s: %s", ch["chat_id"], e)
            return None

    results = await asyncio.gather(*(check(ch) for ch in FSUB))
    missing = [c for c in results if c]
    if not missing:
        if len(_JOINED) > 100000:
            _JOINED.clear()
        _JOINED[uid] = time.time()
    return missing


def fsub_kb(missing):
    rows = [
        [btn(f"📢 Join {ch['title'] or 'Channel'}"[:60], url=ch["invite_link"], style=GREEN)]
        for ch in missing
        if ch.get("invite_link")
    ]
    rows.append([btn("✅ I Joined", cb="u:fcheck", style=BLUE)])
    return InlineKeyboardMarkup(rows)


# --------------------------------------------------------------------------
# USER MODEL
# --------------------------------------------------------------------------
async def get_user(uid):
    return await one("SELECT * FROM users WHERE user_id=?", (uid,))


async def ensure_user(tg_user):
    row = await get_user(tg_user.id)
    if row is None:
        await dbx(
            "INSERT INTO users(user_id,name,username,joined_at) VALUES(?,?,?,?) "
            "ON CONFLICT (user_id) DO NOTHING",
            (tg_user.id, tg_user.first_name, tg_user.username, int(time.time())),
        )
        row = await get_user(tg_user.id)
    return row


async def check_unlock(row) -> bool:
    """Lifetime unlock once refs >= min_refer (admins always unlocked)."""
    if row["unlocked"] or is_admin(row["user_id"]):
        return True
    if row["refs"] >= gi("min_refer"):
        await dbx("UPDATE users SET unlocked=1 WHERE user_id=?", (row["user_id"],))
        return True
    return False


def ref_link(ctx, uid):
    return f"https://t.me/{ctx.bot.username}?start=ref_{uid}"


# --------------------------------------------------------------------------
# KEYBOARDS / SCREENS (user side)
# --------------------------------------------------------------------------
def home_kb(uid: int):
    support = gs("support").strip()
    if support:
        url = support if support.startswith("http") else f"https://t.me/{support.lstrip('@')}"
        sup_btn = btn("💬 Contact Support", url=url, style=BLUE)
    else:
        sup_btn = btn("💬 Contact Support", cb="u:support", style=BLUE)
    rows = [
        [btn("▶️ Watch Next Video", cb="u:next", style=GREEN)],
        [btn("⏮ Watch Previous Video", cb="u:prev", style=BLUE)],
        [btn("🎬 Total Videos", cb="u:total", style=GREEN), sup_btn],
    ]
    if is_admin(uid):
        rows.append([btn("⚙️ Admin Panel", cb="a:menu", style=RED)])
    return InlineKeyboardMarkup(rows)


def lock_text(row, link):
    need = gi("min_refer")
    welcome = (
        gs("welcome")
        .replace("{name}", esc(row["name"]))
        .replace("{min}", str(need))
    )
    return (
        f"{welcome}\n\n"
        f"📊 <b>Progress:</b> {bar(row['refs'], need)}  <b>{row['refs']}/{need}</b>\n\n"
        f"🔗 <b>Aapka referral link:</b>\n<code>{link}</code>\n\n"
        f"👆 Is link se jo bhi <b>naya user</b> bot start karega = <b>1 referral</b>."
    )


def lock_kb(link):
    share = (
        "https://t.me/share/url?url="
        + quote(link)
        + "&text="
        + quote("🎬 Premium videos bot! Join karo 👇")
    )
    return kb(
        [btn("📤 Share Referral Link", url=share, style=GREEN)],
        [btn("📋 Copy Link", copy=link, style=BLUE)] if CopyTextButton else [],
        [btn("🔄 Check Progress", cb="u:check", style=BLUE)],
    )


async def show_gate_or_home(ctx, chat_id, row, animate=True, anim_msg=None):
    """Lock screen / main menu. The animation message is EDITED into the final
    menu (no delete + resend), and DB work runs while the animation plays."""
    uid = row["user_id"]
    if row["menu_msg"]:
        bg(safe_delete(ctx.bot, chat_id, row["menu_msg"]))
    if animate and anim_msg is None:
        anim_msg = await ctx.bot.send_message(chat_id, WELCOME_ANIM[0])
    unlock_task = asyncio.create_task(check_unlock(row))
    if animate and anim_msg is not None:
        await play(anim_msg, WELCOME_ANIM[1:], 0.3)
    unlocked = await unlock_task

    if unlocked:
        text = (
            "🎬 <b>Main Menu</b>\n\n"
            "✅ Aapka access <b>Lifetime Free</b> hai!\n"
            "Neeche se option choose karein 👇"
        )
        markup = home_kb(uid)
    else:
        link = ref_link(ctx, uid)
        text, markup = lock_text(row, link), lock_kb(link)

    mid = None
    if anim_msg is not None:
        try:
            await anim_msg.edit_text(text, reply_markup=markup)
            mid = anim_msg.message_id
        except TelegramError:
            pass
    if mid is None:
        mid = (await ctx.bot.send_message(chat_id, text, reply_markup=markup)).message_id
    bg(dbx("UPDATE users SET menu_msg=? WHERE user_id=?", (mid, uid)))


def block_reason(row, uid):
    if is_admin(uid):
        return None
    if row["banned"]:
        return "banned"
    if gs("maintenance") == "1":
        return "maint"
    return None


async def gate(update: Update, ctx):
    """Returns the user's row if allowed, else None (user is told why)."""
    u = update.effective_user
    if u is None:
        return None
    row = await ensure_user(u)
    why = block_reason(row, u.id)
    if why is None:
        return row
    q = update.callback_query
    if q:
        await q.answer(
            "🚫 Aap banned hain." if why == "banned" else "🛠 Bot maintenance mein hai.",
            show_alert=True,
        )
    else:
        await update.effective_message.reply_text(
            "🚫 Aap is bot se banned hain." if why == "banned" else gs("maint_text")
        )
    return None


# --------------------------------------------------------------------------
# /start
# --------------------------------------------------------------------------
# One single statement: create-or-update the user, validate the referrer and
# tell us whether the user is new  ((xmax = 0) is true only for fresh inserts).
UPSERT_USER = """
INSERT INTO users(user_id,name,username,joined_at,referred_by)
VALUES($1,$2,$3,$4,
       (SELECT user_id FROM users WHERE user_id=$5::bigint AND banned=0 AND user_id<>$1))
ON CONFLICT (user_id) DO UPDATE
   SET name=EXCLUDED.name, username=EXCLUDED.username, blocked=0
RETURNING *, (xmax = 0) AS inserted
"""


async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != ChatType.PRIVATE:
        return
    t0 = time.perf_counter()
    u = update.effective_user
    chat_id = update.effective_chat.id
    payload = ctx.args[0] if ctx.args else ""
    rid = None
    if payload.startswith("ref_") and payload[4:].isdigit() and len(payload[4:]) <= 15:
        rid = int(payload[4:])

    # first animation frame goes out instantly, DB runs in parallel
    anim_msg, row = await asyncio.gather(
        ctx.bot.send_message(chat_id, WELCOME_ANIM[0]),
        one(UPSERT_USER, (u.id, u.first_name, u.username, int(time.time()), rid)),
    )
    t_db = time.perf_counter() - t0

    if row["inserted"] and row["referred_by"]:
        bg(notify_referrer(ctx, row["referred_by"], u.first_name))

    why = block_reason(row, u.id)
    if why:
        text = "🚫 Aap is bot se banned hain." if why == "banned" else gs("maint_text")
        await anim_msg.edit_text(text)
        return
    ctx.user_data.pop("state", None)
    missing = await fsub_missing(ctx, u.id)
    if missing:
        if row["menu_msg"] and row["menu_msg"] != anim_msg.message_id:
            bg(safe_delete(ctx.bot, chat_id, row["menu_msg"]))
        await anim_msg.edit_text(FSUB_TEXT, reply_markup=fsub_kb(missing))
        bg(dbx("UPDATE users SET menu_msg=? WHERE user_id=?", (anim_msg.message_id, u.id)))
        return
    await show_gate_or_home(ctx, chat_id, row, anim_msg=anim_msg)
    log.info("/start uid=%s total=%.2fs first_db_step=%.2fs", u.id, time.perf_counter() - t0, t_db)


async def notify_referrer(ctx, rid, who):
    try:
        row = await one("UPDATE users SET refs=refs+1 WHERE user_id=? RETURNING *", (rid,))
        if not row:
            return
        need = gi("min_refer")
        was_unlocked = row["unlocked"]
        if await check_unlock(row) and not was_unlocked and not is_admin(rid):
            try:
                await ctx.bot.send_message(
                    rid,
                    "🎉🎉 <b>Congratulations!</b> 🎉🎉\n\n"
                    f"✅ <b>{need}/{need}</b> referral complete ho gaye!\n"
                    "🔓 Ab aap bot <b>lifetime free</b> use kar sakte ho.",
                    message_effect_id="5046509860389126442",  # 🎉 effect
                )
            except (BadRequest, TypeError):
                await ctx.bot.send_message(rid, "🎉 Referral complete! Bot unlocked.")
            row = await get_user(rid)
            await show_gate_or_home(ctx, rid, row, animate=False)
        else:
            await ctx.bot.send_message(
                rid,
                f"🎉 <b>Naya referral!</b> {esc(who)} ne aapke link se join kiya.\n"
                f"📊 {bar(row['refs'], need)}  <b>{row['refs']}/{need}</b>",
            )
    except TelegramError as e:
        log.warning("notify_referrer failed: %s", e)


# --------------------------------------------------------------------------
# VIDEO DELIVERY
# --------------------------------------------------------------------------
async def pick_video(u, direction: str):
    """Returns ('ok', video_row, cursor_task) | ('none_prev',) | ('empty',)
    Typical 'next' = 3 queries; the cursor update runs in parallel with sending."""
    uid, cur = u["user_id"], u["cur_hid"]

    if direction == "prev":
        r = await one(
            "SELECT v.*, h.hid FROM history h JOIN videos v ON v.id=h.video_id "
            "WHERE h.user_id=? AND h.hid<? ORDER BY h.hid DESC LIMIT 1",
            (uid, cur),
        )
        if not r:
            return ("none_prev",)
        t = asyncio.create_task(
            dbx("UPDATE users SET cur_hid=? WHERE user_id=?", (r["hid"], uid))
        )
        return ("ok", r, t)

    # next: first walk forward through history (after going back)
    r = await one(
        "SELECT v.*, h.hid FROM history h JOIN videos v ON v.id=h.video_id "
        "WHERE h.user_id=? AND h.hid>? ORDER BY h.hid LIMIT 1",
        (uid, cur),
    )
    if r:
        t = asyncio.create_task(
            dbx("UPDATE users SET cur_hid=? WHERE user_id=?", (r["hid"], uid))
        )
        return ("ok", r, t)

    order = "RANDOM()" if gs("mode") == "random" else "id"
    v = await one(
        f"SELECT * FROM videos WHERE id NOT IN "
        f"(SELECT video_id FROM history WHERE user_id=?) ORDER BY {order} LIMIT 1",
        (uid,),
    )
    if not v:
        total = (await one("SELECT COUNT(*) c FROM videos"))["c"]
        if total == 0:
            return ("empty",)
        # watched everything -> new cycle (avoid repeating the very last one)
        last = await one(
            "SELECT video_id FROM history WHERE user_id=? ORDER BY hid DESC LIMIT 1", (uid,)
        )
        await dbx("DELETE FROM history WHERE user_id=?", (uid,))
        v = await one(
            f"SELECT * FROM videos WHERE id!=? ORDER BY {order} LIMIT 1",
            (last["video_id"] if last else 0,),
        ) or await one("SELECT * FROM videos ORDER BY RANDOM() LIMIT 1")
    t = asyncio.create_task(
        dbx(
            "WITH h AS (INSERT INTO history(user_id,video_id) VALUES(?,?) RETURNING hid) "
            "UPDATE users SET cur_hid=(SELECT hid FROM h) WHERE user_id=?",
            (uid, v["id"], uid),
        )
    )
    return ("ok", v, t)


async def send_video_msg(ctx, chat_id, v):
    """Send one stored video. file_id / DB id are never exposed to user."""
    minutes = gi("autodel_min")
    protect = gs("protect") == "1"
    cap = ""
    if v["caption"]:
        cap += esc(v["caption"]) + "\n\n"
    if minutes > 0:
        cap += f"⏱ <i>Ye video {minutes} min mein auto-delete ho jayegi.</i>"
    cap = cap.strip() or None
    if v["kind"] == "document":
        m = await ctx.bot.send_document(
            chat_id, v["file_id"], caption=cap, protect_content=protect
        )
    else:
        m = await ctx.bot.send_video(
            chat_id, v["file_id"], caption=cap, protect_content=protect,
            supports_streaming=True,
        )
    if minutes > 0:
        await add_pending(chat_id, m.message_id, int(time.time()) + minutes * 60)
    return m


async def bump_views():
    r = await one(
        "UPDATE settings SET value=(value::bigint+1)::text "
        "WHERE key='total_views' RETURNING value"
    )
    if r:
        SETTINGS["total_views"] = r["value"]


async def cb_watch(update: Update, ctx: ContextTypes.DEFAULT_TYPE, direction: str, row):
    q = update.callback_query
    uid = q.from_user.id
    lock = user_lock(uid)
    if lock.locked():
        await q.answer("⏳ Ruko, video aa rahi hai...")
        return
    async with lock:
        t0 = time.perf_counter()
        if not await check_unlock(row):
            await q.answer("🔒 Pehle referral complete karein.", show_alert=True)
            return
        res = await pick_video(row, direction)
        if res[0] == "none_prev":
            await q.answer("⏮ Koi previous video nahi hai.", show_alert=True)
            return
        if res[0] == "empty":
            await q.answer("📭 Abhi koi video available nahi hai.", show_alert=True)
            return
        await q.answer()
        v, cursor_task = res[1], res[2]
        chat_id = q.message.chat_id

        # loader animation and the video upload run at the same time
        await play(q.message, LOADER[:1], 0)
        send_task = asyncio.create_task(send_video_msg(ctx, chat_id, v))
        await play(q.message, LOADER[1:], 0.3)
        try:
            await send_task
        except TelegramError as e:
            log.error("send video #%s failed: %s", v["id"], e)
            await cursor_task
            await q.message.edit_text(
                "⚠️ Video abhi load nahi ho payi. Dobara try karein.",
                reply_markup=home_kb(uid),
            )
            return
        await cursor_task
        bg(bump_views())
        # old menu out, fresh menu goes BELOW the video (both at once)
        _, m = await asyncio.gather(
            safe_delete(ctx.bot, chat_id, q.message.message_id),
            ctx.bot.send_message(
                chat_id, "🎬 <b>Enjoy!</b>  Agla option choose karein 👇", reply_markup=home_kb(uid)
            ),
        )
        bg(dbx("UPDATE users SET menu_msg=? WHERE user_id=?", (m.message_id, uid)))
        log.info("watch %s uid=%s took %.2fs", direction, uid, time.perf_counter() - t0)


async def cb_user(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    action = q.data.split(":", 1)[1]
    row = await gate(update, ctx)
    if row is None:
        return
    uid = q.from_user.id

    # ---- force subscribe ----
    if action == "fcheck":
        missing = await fsub_missing(ctx, uid, fresh=True)
        if missing:
            await q.answer("❌ Abhi sab join nahi kiya. Pehle join karein!", show_alert=True)
            try:
                await q.message.edit_text(FSUB_TEXT, reply_markup=fsub_kb(missing))
            except BadRequest:
                pass
            return
        await q.answer("✅ Verified! Welcome 🎉")
        await show_gate_or_home(ctx, q.message.chat_id, row, animate=True)
        bg(safe_delete(ctx.bot, q.message.chat_id, q.message.message_id))
        return
    missing = await fsub_missing(ctx, uid)
    if missing:
        await q.answer("📢 Pehle channel/group join karein!", show_alert=True)
        try:
            await q.message.edit_text(FSUB_TEXT, reply_markup=fsub_kb(missing))
        except BadRequest:
            pass
        return

    if action in ("next", "prev"):
        return await cb_watch(update, ctx, action, row)

    if action == "check":
        if await check_unlock(row):
            await q.answer("🎉 Unlocked!")
            row = await get_user(uid)
            await show_gate_or_home(ctx, q.message.chat_id, row, animate=False)
            return
        need = gi("min_refer")
        await q.answer(f"📊 Progress: {row['refs']}/{need} referrals", show_alert=True)
        try:
            await q.message.edit_text(
                lock_text(row, ref_link(ctx, uid)), reply_markup=lock_kb(ref_link(ctx, uid))
            )
        except BadRequest:
            pass
        return

    if not await check_unlock(row):
        await q.answer("🔒 Pehle referral complete karein.", show_alert=True)
        return

    if action == "total":
        n = (await one("SELECT COUNT(*) c FROM videos"))["c"]
        await q.answer(f"🎬 Total Videos: {n}", show_alert=True)
    elif action == "support":
        await q.answer("💬 Support abhi set nahi hai.", show_alert=True)
    else:
        await q.answer()


# --------------------------------------------------------------------------
# ADMIN PANEL
# --------------------------------------------------------------------------
def admin_menu_kb():
    m = gs("maintenance") == "1"
    p = gs("protect") == "1"
    return kb(
        [btn("➕ Add Video", cb="a:add", style=GREEN), btn("🗑 Delete Video", cb="a:del", style=RED)],
        [btn("📚 Videos List", cb="a:list:0", style=BLUE), btn("📊 Stats", cb="a:stats", style=BLUE)],
        [btn("📢 Broadcast", cb="a:bc", style=GREEN), btn("👥 Min Refer", cb="a:min", style=BLUE)],
        [
            btn("⏱ Auto Delete", cb="a:auto", style=BLUE),
            btn(f"🛠 Maintenance: {'ON' if m else 'OFF'}", cb="a:maint", style=RED if m else GREEN),
        ],
        [
            btn(f"🔒 Protect: {'ON' if p else 'OFF'}", cb="a:prot", style=GREEN if p else RED),
            btn(f"🎲 Mode: {gs('mode').title()}", cb="a:mode", style=BLUE),
        ],
        [btn("💬 Support Link", cb="a:sup", style=GREEN), btn("📝 Welcome Text", cb="a:welcome", style=BLUE)],
        [btn("👤 User Manager", cb="a:user", style=BLUE), btn("🛠 Maint. Text", cb="a:mtext", style=BLUE)],
        [btn(f"📢 Force Sub: {'ON' if gs('fsub') == '1' else 'OFF'} ({len(FSUB)})", cb="a:fsub",
             style=GREEN if gs("fsub") == "1" else RED)],
        [btn("💾 Backup", cb="a:backup", style=BLUE), btn("♻️ Restore", cb="a:restore", style=RED)],
        [btn("🏠 User Menu", cb="a:home", style=GREEN), btn("❌ Close", cb="a:close", style=RED)],
    )


def admin_title():
    n_support = gs("support") or "—"
    auto = gi("autodel_min")
    return (
        "⚙️ <b>ADMIN PANEL</b>\n"
        "━━━━━━━━━━━━━━\n"
        f"👥 Min Refer: <b>{gi('min_refer')}</b>\n"
        f"⏱ Auto Delete: <b>{str(auto) + ' min' if auto else 'OFF'}</b>\n"
        f"🛠 Maintenance: <b>{'ON' if gs('maintenance') == '1' else 'OFF'}</b>\n"
        f"🔒 Protect Content: <b>{'ON' if gs('protect') == '1' else 'OFF'}</b>\n"
        f"🎲 Next Mode: <b>{gs('mode')}</b>\n"
        f"📢 Force Sub: <b>{'ON' if gs('fsub') == '1' else 'OFF'}</b> ({len(FSUB)} chats)\n"
        f"💬 Support: <b>{esc(n_support)}</b>"
    )


def back_kb():
    return kb([btn("⬅️ Back to Panel", cb="a:menu", style=BLUE)])


async def cmd_admin(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != ChatType.PRIVATE or not is_admin(update.effective_user.id):
        return
    ctx.user_data.pop("state", None)
    await update.message.reply_text(admin_title(), reply_markup=admin_menu_kb())


async def edit_or_send(q, text, markup):
    try:
        await q.message.edit_text(text, reply_markup=markup)
    except BadRequest:
        await q.message.reply_text(text, reply_markup=markup)


async def cb_admin(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_admin(q.from_user.id):
        await q.answer("⛔ Admin only", show_alert=True)
        return
    parts = q.data.split(":")
    act = parts[1]
    ud = ctx.user_data
    await q.answer()

    if act == "menu":
        ud.pop("state", None)
        await edit_or_send(q, admin_title(), admin_menu_kb())

    elif act == "close":
        ud.pop("state", None)
        await safe_delete(ctx.bot, q.message.chat_id, q.message.message_id)

    elif act == "home":
        row = await get_user(q.from_user.id)
        await safe_delete(ctx.bot, q.message.chat_id, q.message.message_id)
        await show_gate_or_home(ctx, q.message.chat_id, row, animate=False)

    elif act == "add":
        ud["state"] = "add_video"
        ud["added"] = 0
        await edit_or_send(
            q,
            "➕ <b>ADD VIDEO MODE</b>\n\n"
            "Ab jitni marzi videos bhejo (ya forward karo). Har video ko auto "
            "<b>ID 1, 2, 3...</b> milegi.\n"
            "Khatam hone par <b>Done</b> dabao ya /done bhejo.",
            kb([btn("✅ Done", cb="a:menu", style=GREEN)]),
        )

    elif act == "del":
        ud["state"] = "del_video"
        await edit_or_send(
            q,
            "🗑 <b>DELETE VIDEO</b>\n\n"
            "Video ID(s) bhejo:\n"
            "• Single: <code>5</code>\n"
            "• Multiple: <code>1,4,9</code>\n"
            "• Range: <code>10-25</code>\n"
            "• Sab delete: <code>all</code>",
            back_kb(),
        )

    elif act == "delall":
        if parts[2] == "yes":
            n = (await one("SELECT COUNT(*) c FROM videos"))["c"]
            await dbx("DELETE FROM videos")
            await dbx("DELETE FROM history")
            await dbx("UPDATE users SET cur_hid=0")
            await edit_or_send(q, f"🗑 Saare <b>{n}</b> videos delete ho gaye.", back_kb())
        else:
            await edit_or_send(q, "❎ Cancel kiya.", back_kb())

    elif act == "list":
        page = int(parts[2])
        per = 20
        total = (await one("SELECT COUNT(*) c FROM videos"))["c"]
        pages = max(1, (total + per - 1) // per)
        page = max(0, min(page, pages - 1))
        rows = await many(
            "SELECT * FROM videos ORDER BY id LIMIT ? OFFSET ?", (per, page * per)
        )
        lines = [
            f"<b>#{r['id']}</b> • {fmt_dur(r['duration'])} • {fmt_size(r['size'])} • {fmt_date(r['added_at'])}"
            for r in rows
        ] or ["(koi video nahi)"]
        nav = []
        if page > 0:
            nav.append(btn("◀️ Prev", cb=f"a:list:{page - 1}", style=BLUE))
        if page < pages - 1:
            nav.append(btn("Next ▶️", cb=f"a:list:{page + 1}", style=BLUE))
        await edit_or_send(
            q,
            f"📚 <b>VIDEOS</b> — total <b>{total}</b> (page {page + 1}/{pages})\n\n"
            + "\n".join(lines)
            + "\n\n<i>Preview: /get &lt;id&gt;</i>",
            kb(nav, [btn("⬅️ Back to Panel", cb="a:menu", style=BLUE)]) if nav
            else back_kb(),
        )

    elif act == "stats":
        day = int(time.time()) - 86400
        c = lambda sql, a=(): one(sql, a)  # noqa: E731
        users = (await c("SELECT COUNT(*) c FROM users"))["c"]
        unl = (await c("SELECT COUNT(*) c FROM users WHERE unlocked=1"))["c"]
        ban = (await c("SELECT COUNT(*) c FROM users WHERE banned=1"))["c"]
        blk = (await c("SELECT COUNT(*) c FROM users WHERE blocked=1"))["c"]
        today = (await c("SELECT COUNT(*) c FROM users WHERE joined_at>?", (day,)))["c"]
        refs = (await c("SELECT COALESCE(SUM(refs),0)::bigint c FROM users"))["c"]
        vids = (await c("SELECT COUNT(*) c FROM videos"))["c"]
        await edit_or_send(
            q,
            "📊 <b>BOT STATS</b>\n━━━━━━━━━━━━━━\n"
            f"👥 Total Users: <b>{users}</b>\n"
            f"🆕 Last 24h: <b>{today}</b>\n"
            f"🔓 Unlocked: <b>{unl}</b>\n"
            f"🔗 Total Referrals: <b>{refs}</b>\n"
            f"🚫 Banned: <b>{ban}</b>\n"
            f"😶 Blocked Bot: <b>{blk}</b>\n"
            f"🎬 Videos: <b>{vids}</b>\n"
            f"👁 Total Views: <b>{gi('total_views')}</b>",
            back_kb(),
        )

    elif act == "bc":
        ud["state"] = "broadcast"
        await edit_or_send(
            q,
            "📢 <b>BROADCAST</b>\n\n"
            "Jo bhi bhejna hai wo ab bhejo — text, photo, video, file, voice, "
            "formatting/links sab chalega. Preview ke baad confirm karna hoga.",
            back_kb(),
        )

    elif act == "bcgo":
        data = ud.pop("bc_msg", None)
        ud.pop("state", None)
        if not data:
            await edit_or_send(q, "⚠️ Broadcast message nahi mila.", back_kb())
            return
        await edit_or_send(
            q, "📡 Broadcast shuru...", kb([btn("⏹ Stop", cb="a:bcstop", style=RED)])
        )
        ctx.bot_data["bc_stop"] = False
        ctx.application.create_task(
            run_broadcast(ctx, q.message.chat_id, q.message.message_id, *data)
        )

    elif act == "bcstop":
        ctx.bot_data["bc_stop"] = True

    elif act == "bccancel":
        ud.pop("bc_msg", None)
        ud.pop("state", None)
        await edit_or_send(q, "❎ Broadcast cancel.", back_kb())

    elif act == "min":
        ud["state"] = "min"
        await edit_or_send(
            q,
            f"👥 <b>MIN REFER</b>\n\nAbhi: <b>{gi('min_refer')}</b>\n"
            "Naya number bhejo (0 = referral off, sab free).\n"
            "<i>Jo users already unlock ho chuke hain wo lifetime unlocked rahenge.</i>",
            back_kb(),
        )

    elif act == "auto":
        cur = gi("autodel_min")
        await edit_or_send(
            q,
            f"⏱ <b>AUTO DELETE</b>\n\nAbhi: <b>{str(cur) + ' min' if cur else 'OFF'}</b>\n"
            "Video itne time baad user ke chat se delete hogi.",
            kb(
                [
                    btn("5 min", cb="a:autoset:5", style=GREEN),
                    btn("10 min", cb="a:autoset:10", style=GREEN),
                    btn("OFF", cb="a:autoset:0", style=RED),
                ],
                [btn("✍️ Custom Minutes", cb="a:autocustom", style=BLUE)],
                [btn("⬅️ Back to Panel", cb="a:menu", style=BLUE)],
            ),
        )

    elif act == "autoset":
        await ss("autodel_min", int(parts[2]))
        await edit_or_send(q, admin_title(), admin_menu_kb())

    elif act == "autocustom":
        ud["state"] = "auto"
        await edit_or_send(q, "✍️ Minutes bhejo (0 = OFF). Example: <code>15</code>", back_kb())

    elif act == "maint":
        await ss("maintenance", "0" if gs("maintenance") == "1" else "1")
        await edit_or_send(q, admin_title(), admin_menu_kb())

    elif act == "prot":
        await ss("protect", "0" if gs("protect") == "1" else "1")
        await edit_or_send(q, admin_title(), admin_menu_kb())

    elif act == "mode":
        await ss("mode", "sequential" if gs("mode") == "random" else "random")
        await edit_or_send(q, admin_title(), admin_menu_kb())

    elif act == "sup":
        ud["state"] = "support"
        await edit_or_send(
            q,
            "💬 <b>SUPPORT LINK</b>\n\n"
            f"Abhi: <b>{esc(gs('support')) or '—'}</b>\n"
            "Naya <code>@username</code> ya <code>https://t.me/...</code> bhejo.\n"
            "Hatane ke liye <code>-</code> bhejo.",
            back_kb(),
        )

    elif act == "welcome":
        ud["state"] = "welcome"
        await edit_or_send(
            q,
            "📝 <b>WELCOME TEXT</b>\n\nNaya text bhejo (HTML allowed). "
            "<code>{name}</code> = user ka naam, <code>{min}</code> = required referrals.\n"
            "Default par wapas jaane ke liye <code>-</code> bhejo.\n\n<b>Abhi:</b>\n"
            + gs("welcome"),
            back_kb(),
        )

    elif act == "mtext":
        ud["state"] = "mtext"
        await edit_or_send(
            q,
            "🛠 <b>MAINTENANCE TEXT</b>\n\nNaya text bhejo (HTML allowed). "
            "Default ke liye <code>-</code>.\n\n<b>Abhi:</b>\n" + gs("maint_text"),
            back_kb(),
        )

    elif act == "fsub":
        ud.pop("state", None)
        text, markup = fsub_panel()
        await edit_or_send(q, text, markup)

    elif act == "fsubadd":
        ud["state"] = "fsub_add"
        await edit_or_send(
            q,
            "➕ <b>ADD CHANNEL / GROUP</b>\n\n"
            "1️⃣ Pehle bot ko us channel/group mein <b>admin</b> banao.\n"
            "2️⃣ Phir yahan bhejo:\n"
            "• channel ka <code>@username</code> ya link, ya\n"
            "• channel ka koi post <b>forward</b> karo, ya\n"
            "• chat ID jaise <code>-1001234567890</code>\n\n"
            "<i>Private channel ke liye bot ko 'Invite Users' permission chahiye.</i>",
            kb([btn("⬅️ Back", cb="a:fsub", style=BLUE)]),
        )

    elif act == "fsubdel":
        await dbx("DELETE FROM fsub_channels WHERE id=?", (int(parts[2]),))
        await load_fsub()
        _JOINED.clear()
        text, markup = fsub_panel()
        await edit_or_send(q, text, markup)

    elif act == "fsubtog":
        await ss("fsub", "0" if gs("fsub") == "1" else "1")
        _JOINED.clear()
        text, markup = fsub_panel()
        await edit_or_send(q, text, markup)

    elif act == "backup":
        await q.message.reply_text("⏳ Backup ban raha hai...")
        raw, counts = await make_backup()
        name = time.strftime("backup_%Y%m%d_%H%M.json.gz")
        await ctx.bot.send_document(
            q.message.chat_id, io.BytesIO(raw), filename=name,
            caption=(
                f"💾 <b>Backup ready</b>\n👥 Users: {counts[0]}\n🎬 Videos: {counts[1]}\n\n"
                "Is file ko safe jagah rakho. Restore ke liye wahi file wapas bhejna."
            ),
        )

    elif act == "restore":
        ud["state"] = "restore"
        await edit_or_send(
            q,
            "♻️ <b>RESTORE</b>\n\nBackup file (<code>.json.gz</code>) yahan bhejo.\n"
            "⚠️ Ye mojooda data ko update karta hai (users, videos, settings). "
            "Naye/khali database par best kaam karta hai.",
            back_kb(),
        )

    elif act == "user":
        ud["state"] = "user_lookup"
        await edit_or_send(
            q, "👤 <b>USER MANAGER</b>\n\nUser ID ya @username bhejo.", back_kb()
        )

    elif act in ("ban", "unban", "unlock", "ref1", "ref5", "reset"):
        target = int(parts[2])
        if act == "ban":
            await dbx("UPDATE users SET banned=1 WHERE user_id=?", (target,))
        elif act == "unban":
            await dbx("UPDATE users SET banned=0 WHERE user_id=?", (target,))
        elif act == "unlock":
            await dbx("UPDATE users SET unlocked=1 WHERE user_id=?", (target,))
        elif act == "ref1":
            await dbx("UPDATE users SET refs=refs+1 WHERE user_id=?", (target,))
        elif act == "ref5":
            await dbx("UPDATE users SET refs=refs+5 WHERE user_id=?", (target,))
        elif act == "reset":
            await dbx(
                "UPDATE users SET refs=0, unlocked=0, cur_hid=0 WHERE user_id=?", (target,)
            )
            await dbx("DELETE FROM history WHERE user_id=?", (target,))
        await send_user_card(q, target)


async def send_user_card(q_or_msg, uid):
    r = await get_user(uid)
    if not r:
        text, markup = "❌ User nahi mila.", back_kb()
    else:
        text = (
            "👤 <b>USER INFO</b>\n━━━━━━━━━━━━━━\n"
            f"🆔 <code>{r['user_id']}</code>\n"
            f"📛 {esc(r['name'])}  {'@' + esc(r['username']) if r['username'] else ''}\n"
            f"📅 Joined: {fmt_date(r['joined_at'])}\n"
            f"🔗 Referrals: <b>{r['refs']}/{gi('min_refer')}</b>\n"
            f"🔓 Unlocked: <b>{'Yes' if r['unlocked'] else 'No'}</b>\n"
            f"🚫 Banned: <b>{'Yes' if r['banned'] else 'No'}</b>\n"
            f"👥 Referred by: <code>{r['referred_by'] or '—'}</code>"
        )
        markup = kb(
            [
                btn("✅ Unban", cb=f"a:unban:{uid}", style=GREEN)
                if r["banned"]
                else btn("🚫 Ban", cb=f"a:ban:{uid}", style=RED),
                btn("🔓 Unlock", cb=f"a:unlock:{uid}", style=GREEN),
            ],
            [
                btn("➕ +1 Ref", cb=f"a:ref1:{uid}", style=BLUE),
                btn("➕ +5 Ref", cb=f"a:ref5:{uid}", style=BLUE),
                btn("♻️ Reset", cb=f"a:reset:{uid}", style=RED),
            ],
            [btn("⬅️ Back to Panel", cb="a:menu", style=BLUE)],
        )
    if hasattr(q_or_msg, "message") and hasattr(q_or_msg, "data"):
        await edit_or_send(q_or_msg, text, markup)
    else:
        await q_or_msg.reply_text(text, reply_markup=markup)


# ---- admin: force subscribe ------------------------------------------------
def fsub_panel():
    on = gs("fsub") == "1"
    lines = [
        f"{i}. <b>{esc(ch['title'])}</b>\n    <code>{ch['chat_id']}</code>"
        for i, ch in enumerate(FSUB, 1)
    ] or ["(abhi koi channel/group add nahi hai)"]
    text = (
        "📢 <b>FORCE SUBSCRIBE</b>\n━━━━━━━━━━━━━━\n"
        f"Status: <b>{'ON ✅' if on else 'OFF ❌'}</b>\n\n" + "\n".join(lines) +
        "\n\n<i>Bot ko har channel/group mein admin banana zaroori hai.</i>"
    )
    rows = [[btn(f"🗑 {(ch['title'] or 'Chat')[:28]}", cb=f"a:fsubdel:{ch['id']}", style=RED)]
            for ch in FSUB]
    rows.append([btn("➕ Add Channel / Group", cb="a:fsubadd", style=GREEN)])
    rows.append([btn(f"Force Sub: {'ON' if on else 'OFF'} (tap to toggle)", cb="a:fsubtog",
                     style=GREEN if on else RED)])
    rows.append([btn("⬅️ Back to Panel", cb="a:menu", style=BLUE)])
    return text, InlineKeyboardMarkup(rows)


def parse_chat_ref(msg):
    """Forwarded channel post, @username, t.me link or numeric chat id."""
    fo = getattr(msg, "forward_origin", None)
    ch = getattr(fo, "chat", None) if fo else None
    if ch:
        return ch.id
    t = (msg.text or "").strip()
    m = re.search(r"(?:t\.me/|@)([A-Za-z][A-Za-z0-9_]{3,})", t)
    if m:
        return "@" + m.group(1)
    if re.fullmatch(r"-\d{5,}", t):
        return int(t)
    if t.isdigit() and len(t) >= 10:
        return int("-100" + t)
    return None


async def fsub_add(ctx, ref):
    if len(FSUB) >= 10:
        return False, "❌ Maximum 10 channel/group add ho sakte hain."
    try:
        chat = await ctx.bot.get_chat(ref)
        me = await ctx.bot.get_chat_member(chat.id, ctx.bot.id)
    except TelegramError as e:
        return False, (
            "❌ Chat nahi mila ya bot us mein nahi hai.\n"
            "Pehle bot ko channel/group mein <b>admin</b> banao, phir dobara try karo.\n"
            f"<code>{esc(e)}</code>"
        )
    if chat.type not in ("channel", "group", "supergroup"):
        return False, "❌ Sirf channel ya group add ho sakta hai."
    if me.status not in ("administrator", "creator"):
        return False, "❌ Bot us chat mein <b>admin</b> nahi hai. Admin banao phir try karo."
    link = f"https://t.me/{chat.username}" if chat.username else None
    if not link:
        try:
            link = (await ctx.bot.create_chat_invite_link(chat.id, name="ForceSub")).invite_link
        except TelegramError:
            return False, (
                "❌ Ye private chat hai. Bot ko <b>Invite Users</b> permission do "
                "taaki wo join link bana sake."
            )
    title = chat.title or chat.username or str(chat.id)
    await dbx(
        "INSERT INTO fsub_channels(chat_id,title,username,invite_link,added_at) "
        "VALUES(?,?,?,?,?) ON CONFLICT (chat_id) DO UPDATE SET "
        "title=EXCLUDED.title, username=EXCLUDED.username, invite_link=EXCLUDED.invite_link",
        (chat.id, title, chat.username, link, int(time.time())),
    )
    await load_fsub()
    _JOINED.clear()
    return True, f"✅ Added: <b>{esc(title)}</b>"


# ---- admin: video helpers ------------------------------------------------
def parse_ids(text: str):
    ids, bad = set(), []
    for part in re.split(r"[,\s]+", text.strip()):
        if not part:
            continue
        if re.fullmatch(r"\d+-\d+", part):
            a, b = map(int, part.split("-"))
            if a > b:
                a, b = b, a
            if b - a > 100000:
                bad.append(part)
            else:
                ids.update(range(a, b + 1))
        elif part.isdigit():
            ids.add(int(part))
        else:
            bad.append(part)
    return sorted(ids), bad


async def delete_videos(ids):
    if not ids:
        return 0
    async with pool.acquire() as c:
        async with c.transaction():
            st = await c.execute("DELETE FROM videos WHERE id = ANY($1::bigint[])", ids)
            await c.execute("DELETE FROM history WHERE video_id = ANY($1::bigint[])", ids)
    return int(st.split()[-1])


async def save_video(msg, admin_id):
    """Store file_id of a video / video-document. Returns (status, id)."""
    if msg.video:
        f, kind = msg.video, "video"
        dur = msg.video.duration
    elif msg.document and (msg.document.mime_type or "").startswith("video/"):
        f, kind, dur = msg.document, "document", 0
    elif msg.animation:
        f, kind, dur = msg.animation, "video", msg.animation.duration
    else:
        return ("bad", None)
    r = await one(
        "INSERT INTO videos(file_id,unique_id,kind,caption,duration,size,added_by,added_at) "
        "VALUES(?,?,?,?,?,?,?,?) ON CONFLICT (unique_id) DO NOTHING RETURNING id",
        (
            f.file_id, f.file_unique_id, kind,
            (msg.caption or "")[:900] or None, dur, f.file_size, admin_id, int(time.time()),
        ),
    )
    if r:
        return ("ok", r["id"])
    dup = await one("SELECT id FROM videos WHERE unique_id=?", (f.file_unique_id,))
    return ("dup", dup["id"] if dup else None)


# ---- admin: backup / restore ---------------------------------------------
async def make_backup():
    users = [dict(r) for r in await many("SELECT * FROM users")]
    videos = [dict(r) for r in await many("SELECT * FROM videos ORDER BY id")]
    sets = [dict(r) for r in await many("SELECT * FROM settings")]
    fsub = [dict(r) for r in await many("SELECT * FROM fsub_channels")]
    data = {"version": 1, "created": int(time.time()),
            "users": users, "videos": videos, "settings": sets, "fsub": fsub}
    return gzip.compress(json.dumps(data).encode()), (len(users), len(videos))


async def restore_backup(raw: bytes):
    try:
        raw = gzip.decompress(raw)
    except OSError:
        pass  # plain json also accepted
    data = json.loads(raw)
    users, videos, sets = data["users"], data["videos"], data["settings"]
    async with pool.acquire() as c:
        async with c.transaction():
            await c.executemany(
                "INSERT INTO users(user_id,name,username,joined_at,referred_by,refs,"
                "unlocked,banned,blocked,cur_hid,menu_msg) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,0,0) "
                "ON CONFLICT (user_id) DO UPDATE SET name=EXCLUDED.name, "
                "username=EXCLUDED.username, referred_by=EXCLUDED.referred_by, "
                "refs=EXCLUDED.refs, unlocked=EXCLUDED.unlocked, "
                "banned=EXCLUDED.banned, blocked=EXCLUDED.blocked",
                [
                    (u["user_id"], u.get("name"), u.get("username"), u.get("joined_at"),
                     u.get("referred_by"), u.get("refs", 0), u.get("unlocked", 0),
                     u.get("banned", 0), u.get("blocked", 0))
                    for u in users
                ],
            )
            await c.executemany(
                "INSERT INTO videos(id,file_id,unique_id,kind,caption,duration,size,"
                "added_by,added_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING",
                [
                    (v["id"], v["file_id"], v.get("unique_id"), v.get("kind", "video"),
                     v.get("caption"), v.get("duration"), v.get("size"),
                     v.get("added_by"), v.get("added_at"))
                    for v in videos
                ],
            )
            await c.executemany(
                "INSERT INTO settings(key,value) VALUES($1,$2) "
                "ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value",
                [(x["key"], x["value"]) for x in sets],
            )
            await c.executemany(
                "INSERT INTO fsub_channels(chat_id,title,username,invite_link,added_at) "
                "VALUES($1,$2,$3,$4,$5) ON CONFLICT (chat_id) DO NOTHING",
                [
                    (f["chat_id"], f.get("title"), f.get("username"),
                     f.get("invite_link"), f.get("added_at"))
                    for f in data.get("fsub", [])
                ],
            )
            mx = await c.fetchval("SELECT COALESCE(MAX(id),0) FROM videos")
            if mx:
                await c.execute(
                    "SELECT setval('videos_id_seq', GREATEST($1::bigint, "
                    "(SELECT last_value FROM videos_id_seq)))", mx,
                )
    for x in sets:
        SETTINGS[x["key"]] = x["value"]
    await load_fsub()
    return len(users), len(videos)


# ---- admin: broadcast ----------------------------------------------------
async def run_broadcast(ctx, admin_chat, status_msg_id, src_chat, src_msg):
    bot = ctx.bot
    users = await many("SELECT user_id FROM users WHERE banned=0 AND blocked=0")
    total = len(users)
    ok = fail = 0
    protect = gs("protect") == "1"
    t0 = time.time()
    stop_kb = kb([btn("⏹ Stop", cb="a:bcstop", style=RED)])

    async def progress(final=False):
        text = (
            f"📡 <b>Broadcast {'complete ✅' if final else 'chal raha hai...'}</b>\n\n"
            f"{bar(ok + fail, total)}  {ok + fail}/{total}\n"
            f"✅ Sent: <b>{ok}</b>\n❌ Failed: <b>{fail}</b>"
        )
        try:
            await bot.edit_message_text(
                text, admin_chat, status_msg_id, reply_markup=back_kb() if final else stop_kb
            )
        except TelegramError:
            pass

    for i, r in enumerate(users, 1):
        if ctx.bot_data.get("bc_stop"):
            break
        uid = r["user_id"]
        for attempt in range(2):
            try:
                await bot.copy_message(uid, src_chat, src_msg, protect_content=protect)
                ok += 1
                break
            except RetryAfter as e:
                await asyncio.sleep(e.retry_after + 1)
            except Forbidden:
                await dbx("UPDATE users SET blocked=1 WHERE user_id=?", (uid,))
                fail += 1
                break
            except TelegramError as e:
                log.warning("bc to %s failed: %s", uid, e)
                fail += 1
                break
        await asyncio.sleep(0.05)  # ~20 msg/s, under Telegram limits
        if i % 50 == 0:
            await progress()
    await progress(final=True)
    took = int(time.time() - t0)
    stopped = " (stopped)" if ctx.bot_data.get("bc_stop") else ""
    for a in ADMIN_IDS:
        if a != admin_chat:
            try:
                await bot.send_message(
                    a, f"📢 Broadcast khatam{stopped}: ✅ {ok} | ❌ {fail} | ⏱ {took}s"
                )
            except TelegramError:
                pass


# ---- admin: message router (state machine) --------------------------------
async def admin_message(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    ud = ctx.user_data
    state = ud.get("state")
    uid = update.effective_user.id
    text = (msg.text or "").strip()

    if not state:
        if msg.video or msg.document:
            await msg.reply_text(
                "ℹ️ Video add karne ke liye /admin → <b>➕ Add Video</b> dabao.",
            )
        return

    if state == "add_video":
        status, vid = await save_video(msg, uid)
        if status == "ok":
            ud["added"] = ud.get("added", 0) + 1
            await msg.reply_text(f"✅ Saved as <b>ID #{vid}</b>  (is session: {ud['added']})")
        elif status == "dup":
            await msg.reply_text(f"⚠️ Ye video pehle se hai: <b>ID #{vid}</b>")
        else:
            await msg.reply_text("❌ Sirf video bhejo. Khatam karne ke liye /done")
        return

    if state == "fsub_add":
        ref = parse_chat_ref(msg)
        if ref is None:
            await msg.reply_text(
                "❌ Samajh nahi aaya. <code>@username</code>, link, chat ID bhejo "
                "ya channel ka post forward karo. Cancel: /cancel"
            )
            return
        ok, info = await fsub_add(ctx, ref)
        if ok:
            ud.pop("state", None)
        text, markup = fsub_panel()
        await msg.reply_text(info + ("\n\n" + text if ok else ""), reply_markup=markup if ok else None)
        return

    if state == "restore":
        if not msg.document:
            await msg.reply_text("❌ Backup file (.json.gz) bhejo. Cancel: /cancel")
            return
        note = await msg.reply_text("⏳ Restore ho raha hai...")
        try:
            tg_file = await msg.document.get_file()
            raw = bytes(await tg_file.download_as_bytearray())
            nu, nv = await restore_backup(raw)
        except Exception as e:  # noqa: BLE001
            log.exception("restore failed")
            await note.edit_text(f"❌ Restore fail: <code>{esc(e)}</code>")
            return
        ud.pop("state", None)
        await note.edit_text(
            f"✅ Restore complete!\n👥 Users: <b>{nu}</b>\n🎬 Videos: <b>{nv}</b>",
            reply_markup=back_kb(),
        )
        return

    if state == "del_video":
        if text.lower() == "all":
            n = (await one("SELECT COUNT(*) c FROM videos"))["c"]
            await msg.reply_text(
                f"⚠️ Kya aap sach mein <b>saare {n} videos</b> delete karna chahte ho?",
                reply_markup=kb(
                    [
                        btn("✅ Haan, delete all", cb="a:delall:yes", style=RED),
                        btn("❎ Cancel", cb="a:delall:no", style=BLUE),
                    ]
                ),
            )
            ud.pop("state", None)
            return
        ids, bad = parse_ids(text)
        if bad or not ids:
            await msg.reply_text("❌ Format galat. Example: <code>5</code>, <code>1,4,9</code>, <code>10-25</code>")
            return
        n = await delete_videos(ids)
        ud.pop("state", None)
        await msg.reply_text(f"🗑 <b>{n}</b> video(s) delete ho gaye.", reply_markup=back_kb())
        return

    if state == "broadcast":
        ud["bc_msg"] = (msg.chat_id, msg.message_id)
        n = (await one("SELECT COUNT(*) c FROM users WHERE banned=0 AND blocked=0"))["c"]
        await msg.reply_text("👆 <b>Preview.</b> Yehi message sabko jayega.")
        await msg.reply_text(
            f"📢 <b>{n}</b> users ko bhejna hai?",
            reply_markup=kb(
                [
                    btn("🚀 Send Now", cb="a:bcgo", style=GREEN),
                    btn("❎ Cancel", cb="a:bccancel", style=RED),
                ]
            ),
        )
        return

    if state in ("min", "auto"):
        if not text.isdigit():
            await msg.reply_text("❌ Sirf number bhejo.")
            return
        await ss("min_refer" if state == "min" else "autodel_min", int(text))
        ud.pop("state", None)
        await msg.reply_text("✅ Update ho gaya.", reply_markup=admin_menu_kb())
        return

    if state == "support":
        val = "" if text == "-" else text
        await ss("support", val)
        ud.pop("state", None)
        await msg.reply_text("✅ Support link update ho gaya.", reply_markup=admin_menu_kb())
        return

    if state in ("welcome", "mtext"):
        key = "welcome" if state == "welcome" else "maint_text"
        val = DEFAULT_SETTINGS[key] if text == "-" else (msg.text_html or text)
        await ss(key, val)
        ud.pop("state", None)
        await msg.reply_text("✅ Text update ho gaya.", reply_markup=admin_menu_kb())
        return

    if state == "user_lookup":
        target = None
        if text.lstrip("@").isdigit() and not text.startswith("@"):
            target = int(text)
        else:
            r = await one("SELECT user_id FROM users WHERE LOWER(username)=?", (text.lstrip("@").lower(),))
            target = r["user_id"] if r else None
        ud.pop("state", None)
        if target is None:
            await msg.reply_text("❌ User nahi mila.", reply_markup=back_kb())
        else:
            await send_user_card(msg, target)
        return


async def cmd_done(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return
    n = ctx.user_data.pop("added", 0)
    ctx.user_data.pop("state", None)
    total = (await one("SELECT COUNT(*) c FROM videos"))["c"]
    await update.message.reply_text(
        f"✅ Done! Is session mein <b>{n}</b> video add hui. Total: <b>{total}</b>",
        reply_markup=back_kb(),
    )


async def cmd_cancel(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return
    ctx.user_data.pop("state", None)
    await update.message.reply_text("❎ Cancel kar diya.", reply_markup=back_kb())


async def cmd_get(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """/get <id>  -> admin previews a stored video (no auto-delete)."""
    if not is_admin(update.effective_user.id):
        return
    if not ctx.args or not ctx.args[0].isdigit():
        await update.message.reply_text("Use: <code>/get 5</code>")
        return
    v = await one("SELECT * FROM videos WHERE id=?", (int(ctx.args[0]),))
    if not v:
        await update.message.reply_text("❌ Is ID ka video nahi mila.")
        return
    cap = f"🆔 <b>ID #{v['id']}</b>" + (f"\n{esc(v['caption'])}" if v["caption"] else "")
    if v["kind"] == "document":
        await update.message.reply_document(v["file_id"], caption=cap)
    else:
        await update.message.reply_video(v["file_id"], caption=cap)


# --------------------------------------------------------------------------
# BACKGROUND JOBS / MISC
# --------------------------------------------------------------------------
async def sweep_deletes(ctx: ContextTypes.DEFAULT_TYPE):
    global NEXT_DELETE
    if NEXT_DELETE is None or NEXT_DELETE > time.time():
        return  # nothing due -> no DB hit (lets Neon sleep)
    rows = await many(
        "SELECT id,chat_id,message_id FROM pending_del WHERE delete_at<=? LIMIT 300",
        (int(time.time()),),
    )
    for r in rows:
        await safe_delete(ctx.bot, r["chat_id"], r["message_id"])
    if rows:
        await dbx("DELETE FROM pending_del WHERE id = ANY(?::bigint[])", ([r["id"] for r in rows],))
    r = await one("SELECT MIN(delete_at) AS m FROM pending_del")
    NEXT_DELETE = r["m"] if r else None


async def db_ping(ctx: ContextTypes.DEFAULT_TYPE):
    try:
        await one("SELECT 1")
    except Exception as e:  # noqa: BLE001
        log.warning("db ping failed: %s", e)


async def on_block_status(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    cm = update.my_chat_member
    if cm.chat.type != ChatType.PRIVATE:
        return
    blocked = cm.new_chat_member.status in ("kicked", "left")
    await dbx("UPDATE users SET blocked=? WHERE user_id=?", (1 if blocked else 0, cm.chat.id))


async def on_error(update, ctx: ContextTypes.DEFAULT_TYPE):
    log.error("Unhandled error", exc_info=ctx.error)


async def post_init(app: Application):
    await db_init()
    await app.bot.set_my_commands([("start", "Start the bot")])
    log.info("Bot @%s ready | admins=%s", app.bot.username, sorted(ADMIN_IDS))


async def post_shutdown(app: Application):
    if pool:
        await pool.close()


def main():
    if not BOT_TOKEN:
        raise SystemExit("❌ BOT_TOKEN set nahi hai. .env file ya environment variable mein daalo.")
    app = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .defaults(Defaults(parse_mode=ParseMode.HTML))
        .concurrent_updates(True)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    private = filters.ChatType.PRIVATE
    admin_f = filters.User(user_id=list(ADMIN_IDS))

    app.add_handler(CommandHandler("start", cmd_start, filters=private))
    app.add_handler(CommandHandler("admin", cmd_admin, filters=private & admin_f))
    app.add_handler(CommandHandler("done", cmd_done, filters=private & admin_f))
    app.add_handler(CommandHandler("cancel", cmd_cancel, filters=private & admin_f))
    app.add_handler(CommandHandler("get", cmd_get, filters=private & admin_f))
    app.add_handler(CallbackQueryHandler(cb_admin, pattern=r"^a:"))
    app.add_handler(CallbackQueryHandler(cb_user, pattern=r"^u:"))
    app.add_handler(
        MessageHandler(private & admin_f & ~filters.COMMAND, admin_message)
    )
    app.add_handler(ChatMemberHandler(on_block_status, ChatMemberHandler.MY_CHAT_MEMBER))
    app.add_error_handler(on_error)

    app.job_queue.run_repeating(sweep_deletes, interval=10, first=5)
    if DB_WARM:  # Neon sleeps after 5 min idle -> ping every 4 min
        app.job_queue.run_repeating(db_ping, interval=240, first=30)
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True)


if __name__ == "__main__":
    main()
