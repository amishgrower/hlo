"""
PREMIUM GUARD BOT  (v4 — BAN-ONLY EDITION)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
➤ Permanent ban (revoke_messages) on join AND join-request
➤ NO DMs sent to caught users — pure ban
➤ /reban  — admin-only sweep: bans every pending Premium join request
➤ Scalable to 1000+ channels — hot path is in-memory only
➤ Self-healing DB (creates missing tables/columns/indexes on boot)
➤ Admin panel, per-channel toggles
"""
import asyncio
import os
import re
import sqlite3
import time
from contextlib import contextmanager
from functools import wraps
from html import escape as html_escape, unescape as html_unescape

import aiohttp
from dotenv import load_dotenv
from telegram import Update
from telegram.error import TelegramError, Forbidden, BadRequest, RetryAfter
from telegram.ext import (
    Application,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    ChatMemberHandler,
    ChatJoinRequestHandler,
    filters,
    ContextTypes,
)

# ═══════════════════════════════════════════════════════════════════
# CONFIG
# ═══════════════════════════════════════════════════════════════════
load_dotenv()

BOT_TOKEN: str = os.getenv("BOT_TOKEN", "")
ADMIN_ID: int = int(os.getenv("ADMIN_ID", "0"))
DB_PATH: str = os.getenv("DB_PATH", "premium_guard.db")
MAX_RETRIES_DB: int = 3
API_URL: str = f"https://api.telegram.org/bot{BOT_TOKEN}"

BAN_RETRIES: int = 3
BAN_RETRY_DELAY: float = 0.4

# /reban sweep tuning
REBAN_PAGE_SIZE: int = 100
REBAN_MAX_PAGES: int = 20       # up to 2000 pending requests per channel

if not BOT_TOKEN:
    raise ValueError("BOT_TOKEN not set in .env")
if not ADMIN_ID:
    raise ValueError("ADMIN_ID not set in .env")

# ═══════════════════════════════════════════════════════════════════
# PREMIUM EMOJI IDs
# ═══════════════════════════════════════════════════════════════════
EMOJI_OK        = "5260640681906419699"
EMOJI_NO        = "6120660741369369103"
EMOJI_SIREN     = "6266936886405633043"
EMOJI_SKULL     = "6224482822606819520"
EMOJI_TROPHY    = "6165711370596650697"
EMOJI_GEAR      = "5370935802844946281"
EMOJI_ADD       = "5397916757333654639"
EMOJI_REMOVE    = "6120511091823874486"
EMOJI_LIST      = "6168060795016976899"
EMOJI_BACK      = "6264961759795221684"
EMOJI_CANCEL    = "6276025694333966034"
EMOJI_PREMIUM   = "5449486665879928111"
EMOJI_STAR      = "6165853967805845075"
EMOJI_CHART     = "6203743692549788189"
EMOJI_LIGHTNING = "6163348228050784800"
EMOJI_SHIELD    = "5462995330163289902"
EMOJI_BAN       = "5260553279321944543"
EMOJI_INBOX     = "5449468484591330826"

EM_RED      = "6163314886219665690"
EM_TARGET   = "5350460637182993292"
EM_GREEN    = "6163403572999361145"
EM_ANGEL    = "6307569819646430599"
EM_DEVIL    = "6305208154569312254"

CHANNEL_LIST_EMOJIS = [
    "6235394337346165182", "6163177640539721557", "6127656684748806757",
    "6163314886219665690", "6300807977754429181", "6300666218063857694",
    "6163403572999361145", "6276192588173154244", "6100630001743304226",
    "6100589620460786635",
]


def channel_emoji(index: int) -> str:
    return CHANNEL_LIST_EMOJIS[index % len(CHANNEL_LIST_EMOJIS)]


def pe(emoji_id: str, fallback: str = "⭐") -> str:
    return f'<tg-emoji emoji-id="{emoji_id}">{fallback}</tg-emoji>'


def btn(text, style=None, emoji_id=None):
    b = {"text": text}
    if style:
        b["style"] = style
    if emoji_id:
        b["icon_custom_emoji_id"] = emoji_id
    return b


def build_reply_keyboard_raw(buttons_rows, resize_keyboard=True):
    return {"keyboard": [[b if isinstance(b, dict) else {"text": str(b)} for b in row]
                         for row in buttons_rows],
            "resize_keyboard": resize_keyboard}


def ib(text, cb=None, url=None, style=None, emoji=None):
    d = {"text": text}
    if cb:
        d["callback_data"] = cb
    if url:
        d["url"] = url
    if style:
        d["style"] = style
    if emoji:
        d["icon_custom_emoji_id"] = emoji
    return d


def ikb(*rows):
    return {"inline_keyboard": [list(r) for r in rows]}


# ═══════════════════════════════════════════════════════════════════
# DATABASE  (self-healing)
# ═══════════════════════════════════════════════════════════════════
def retry_db(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        for attempt in range(MAX_RETRIES_DB):
            try:
                return func(*args, **kwargs)
            except sqlite3.OperationalError:
                if attempt >= MAX_RETRIES_DB - 1:
                    raise
                time.sleep(0.1 * (attempt + 1))
    return wrapper


@contextmanager
def get_conn():
    conn = None
    try:
        conn = sqlite3.connect(DB_PATH, timeout=15)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        yield conn
        conn.commit()
    except Exception:
        if conn:
            try:
                conn.rollback()
            except Exception:
                pass
        raise
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


# ── Schema spec: (table, {col: ddl_type}) — missing anything is created ──
_SCHEMA = {
    "channels": {
        "channel_id": "INTEGER PRIMARY KEY",
        "title": "TEXT",
        "added_by": "INTEGER",
        "added_at": "TIMESTAMP DEFAULT (DATETIME('now'))",
        "dm_enabled": "INTEGER NOT NULL DEFAULT 1",   # kept for backwards-compat; unused for DMs now
    },
    "admins": {
        "user_id": "INTEGER PRIMARY KEY",
        "added_at": "TIMESTAMP DEFAULT (DATETIME('now'))",
    },
    "state": {
        "user_id": "INTEGER PRIMARY KEY",
        "action": "TEXT NOT NULL",
    },
    "kick_log": {
        "id": "INTEGER PRIMARY KEY AUTOINCREMENT",
        "user_id": "INTEGER",
        "channel_id": "INTEGER",
        "kicked_at": "TIMESTAMP DEFAULT (DATETIME('now'))",
    },
    "bot_users": {
        "user_id": "INTEGER PRIMARY KEY",
        "username": "TEXT",
        "first_name": "TEXT",
        "first_seen": "TIMESTAMP DEFAULT (DATETIME('now'))",
        "last_seen": "TIMESTAMP DEFAULT (DATETIME('now'))",
        "blocked": "INTEGER DEFAULT 0",
        "is_premium": "INTEGER NOT NULL DEFAULT 0",
    },
    "inbox": {
        "id": "INTEGER PRIMARY KEY AUTOINCREMENT",
        "user_id": "INTEGER",
        "text": "TEXT",
        "admin_msg_id": "INTEGER",
        "received_at": "TIMESTAMP DEFAULT (DATETIME('now'))",
    },
    # NOTE: notices / notice_buttons / meta are intentionally dropped —
    # this build sends NO DMs, so the notice system is gone.
}

_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_kick_channel ON kick_log(channel_id)",
    "CREATE INDEX IF NOT EXISTS idx_kick_user    ON kick_log(user_id)",
    "CREATE INDEX IF NOT EXISTS idx_inbox_msg    ON inbox(admin_msg_id)",
    "CREATE INDEX IF NOT EXISTS idx_bu_premium   ON bot_users(is_premium, blocked)",
]


def _ensure_column(c, table: str, col: str, ddl: str):
    cols = [r[1] for r in c.execute(f"PRAGMA table_info({table})")]
    if col not in cols:
        try:
            c.execute(f"ALTER TABLE {table} ADD COLUMN {col} {ddl}")
            print(f"[DB] added {table}.{col}")
        except sqlite3.OperationalError:
            pass


@retry_db
def init_db():
    with get_conn() as c:
        for table, cols in _SCHEMA.items():
            col_sql = ", ".join(f"{name} {ddl}" for name, ddl in cols.items())
            c.execute(f"CREATE TABLE IF NOT EXISTS {table} ({col_sql})")
            for name, ddl in cols.items():
                _ensure_column(c, table, name, ddl)
        for sql in _INDEXES:
            try:
                c.execute(sql)
            except sqlite3.OperationalError:
                pass
        # Legacy migration: old bot only stored caught Premium users.
        c.execute("UPDATE bot_users SET is_premium=1 WHERE is_premium=0 AND user_id IN "
                  "(SELECT user_id FROM kick_log)")


# ── Admins ──
def is_main_admin(uid):
    return uid == ADMIN_ID


@retry_db
def db_is_admin(uid) -> bool:
    if is_main_admin(uid):
        return True
    with get_conn() as c:
        return c.execute("SELECT 1 FROM admins WHERE user_id=?", (uid,)).fetchone() is not None


@retry_db
def db_add_admin(uid) -> bool:
    with get_conn() as c:
        try:
            c.execute("INSERT INTO admins (user_id) VALUES (?)", (uid,))
            added = True
        except sqlite3.IntegrityError:
            added = False
    _admin_cache.add(uid)
    return added


@retry_db
def db_remove_admin(uid) -> bool:
    with get_conn() as c:
        removed = c.execute("DELETE FROM admins WHERE user_id=?", (uid,)).rowcount > 0
    _admin_cache.discard(uid)
    return removed


@retry_db
def db_list_admins():
    with get_conn() as c:
        return [r["user_id"] for r in c.execute("SELECT user_id FROM admins").fetchall()]


# ── In-memory caches (hot path) ──
_monitored_cache: set = set()
_admin_cache: set = set()
_channel_cfg_cache: dict = {}          # channel_id -> {"title": str, "dm_enabled": bool}


def cache_load():
    _monitored_cache.clear()
    _admin_cache.clear()
    _channel_cfg_cache.clear()
    for r in db_list_channels():
        _monitored_cache.add(r["channel_id"])
        _channel_cfg_cache[r["channel_id"]] = {
            "title": r["title"],
            "dm_enabled": bool(r["dm_enabled"]),
        }
    _admin_cache.update(db_list_admins())


def cache_is_monitored(channel_id) -> bool:
    return channel_id in _monitored_cache


def cache_is_admin(uid) -> bool:
    return is_main_admin(uid) or uid in _admin_cache


def cache_channel_cfg(channel_id):
    if channel_id not in _monitored_cache:
        return None
    return _channel_cfg_cache.get(channel_id)


def cache_set_channel_cfg(channel_id, title, dm_enabled):
    _monitored_cache.add(channel_id)
    _channel_cfg_cache[channel_id] = {"title": title, "dm_enabled": bool(dm_enabled)}


def cache_del_channel_cfg(channel_id):
    _monitored_cache.discard(channel_id)
    _channel_cfg_cache.pop(channel_id, None)


# ── Channels ──
@retry_db
def db_add_channel(channel_id, title, added_by) -> bool:
    with get_conn() as c:
        try:
            c.execute("INSERT INTO channels (channel_id, title, added_by) VALUES (?,?,?)",
                      (channel_id, title, added_by))
            added = True
        except sqlite3.IntegrityError:
            c.execute("UPDATE channels SET title=? WHERE channel_id=?", (title, channel_id))
            added = False
        row = c.execute("SELECT dm_enabled FROM channels WHERE channel_id=?", (channel_id,)).fetchone()
    cache_set_channel_cfg(channel_id, title, bool(row["dm_enabled"]) if row else True)
    return added


@retry_db
def db_remove_channel(channel_id) -> bool:
    with get_conn() as c:
        removed = c.execute("DELETE FROM channels WHERE channel_id=?", (channel_id,)).rowcount > 0
    cache_del_channel_cfg(channel_id)
    return removed


@retry_db
def db_list_channels():
    with get_conn() as c:
        return [dict(r) for r in c.execute("SELECT * FROM channels ORDER BY added_at ASC").fetchall()]


@retry_db
def db_channel_cfg(channel_id):
    with get_conn() as c:
        r = c.execute("SELECT channel_id, title, dm_enabled, added_at FROM channels WHERE channel_id=?",
                      (channel_id,)).fetchone()
        return dict(r) if r else None


@retry_db
def db_toggle_channel_dm(channel_id):
    with get_conn() as c:
        c.execute("UPDATE channels SET dm_enabled = 1 - dm_enabled WHERE channel_id=?", (channel_id,))
        r = c.execute("SELECT dm_enabled, title FROM channels WHERE channel_id=?", (channel_id,)).fetchone()
        if r is None:
            return None
        new_val = bool(r["dm_enabled"])
    cache_set_channel_cfg(channel_id, r["title"], new_val)
    return new_val


@retry_db
def db_list_channels_with_counts():
    with get_conn() as c:
        rows = c.execute("""
            SELECT ch.channel_id, ch.title, ch.added_at, ch.dm_enabled,
                   COUNT(k.id) AS kicks
            FROM channels ch
            LEFT JOIN kick_log k ON k.channel_id = ch.channel_id
            GROUP BY ch.channel_id
            ORDER BY ch.added_at ASC
        """).fetchall()
        return [dict(r) for r in rows]


@retry_db
def db_log_kick(user_id, channel_id):
    with get_conn() as c:
        c.execute("INSERT INTO kick_log (user_id, channel_id) VALUES (?,?)", (user_id, channel_id))


@retry_db
def db_kick_count():
    with get_conn() as c:
        return c.execute("SELECT COUNT(*) FROM kick_log").fetchone()[0]


# ── State machine ──
@retry_db
def db_set_state(uid, action):
    with get_conn() as c:
        c.execute("INSERT OR REPLACE INTO state (user_id, action) VALUES (?,?)", (uid, action))


@retry_db
def db_get_state(uid):
    with get_conn() as c:
        row = c.execute("SELECT action FROM state WHERE user_id=?", (uid,)).fetchone()
        return row["action"] if row else None


@retry_db
def db_clear_state(uid):
    with get_conn() as c:
        c.execute("DELETE FROM state WHERE user_id=?", (uid,))


# ── Bot users (tracked only; no broadcast, no DM) ──
@retry_db
def db_upsert_bot_user(user_id, username, first_name, is_premium=False):
    with get_conn() as c:
        c.execute("""
            INSERT INTO bot_users (user_id, username, first_name, last_seen, is_premium)
            VALUES (?, ?, ?, DATETIME('now'), ?)
            ON CONFLICT(user_id) DO UPDATE SET
                username=excluded.username,
                first_name=excluded.first_name,
                last_seen=DATETIME('now'),
                is_premium=excluded.is_premium,
                blocked=0
        """, (user_id, username, first_name, 1 if is_premium else 0))


@retry_db
def db_bot_user_counts():
    with get_conn() as c:
        r = c.execute("SELECT COUNT(*), COALESCE(SUM(is_premium),0) FROM bot_users WHERE blocked=0").fetchone()
        return int(r[0]), int(r[1])


# ── Inbox ──
@retry_db
def db_log_inbox(user_id, text, admin_msg_id):
    with get_conn() as c:
        c.execute("INSERT INTO inbox (user_id, text, admin_msg_id) VALUES (?,?,?)",
                  (user_id, text, admin_msg_id))


@retry_db
def db_user_for_admin_msg(admin_msg_id):
    with get_conn() as c:
        row = c.execute("SELECT user_id FROM inbox WHERE admin_msg_id=? ORDER BY id DESC LIMIT 1",
                        (admin_msg_id,)).fetchone()
        return row["user_id"] if row else None


# ═══════════════════════════════════════════════════════════════════
# HELPERS
# ═══════════════════════════════════════════════════════════════════
async def run(func, *args):
    return await asyncio.get_running_loop().run_in_executor(None, func, *args)


_bg_tasks: set = set()


def spawn(coro):
    t = asyncio.create_task(coro)
    _bg_tasks.add(t)
    t.add_done_callback(_bg_tasks.discard)
    return t


_http_session = None


async def _get_session() -> aiohttp.ClientSession:
    global _http_session
    if _http_session is None or _http_session.closed:
        connector = aiohttp.TCPConnector(limit=50, ttl_dns_cache=300)
        _http_session = aiohttp.ClientSession(connector=connector)
    return _http_session


async def close_http_session():
    if _http_session and not _http_session.closed:
        await _http_session.close()


async def _api(endpoint: str, payload: dict, retries: int = 3) -> dict:
    data = {"ok": False, "description": "unknown"}
    for attempt in range(retries + 1):
        try:
            session = await _get_session()
            async with session.post(f"{API_URL}/{endpoint}", json=payload,
                                    timeout=aiohttp.ClientTimeout(total=30)) as r:
                data = await r.json(content_type=None)
        except Exception as e:
            data = {"ok": False, "description": f"network: {e}"}
            if attempt < retries:
                await asyncio.sleep(0.5 * (attempt + 1))
                continue
            return data
        if data.get("ok"):
            return data
        if data.get("error_code") == 429 and attempt < retries:
            wait = (data.get("parameters") or {}).get("retry_after", 1)
            await asyncio.sleep(wait + 0.5)
            continue
        return data
    return data


def _strip_fancy(markup, drop_icons=True):
    if not isinstance(markup, dict):
        return markup
    bad = ("style", "icon_custom_emoji_id") if drop_icons else ("style",)
    out = dict(markup)
    for key in ("inline_keyboard", "keyboard"):
        if key in out:
            out[key] = [[{k: v for k, v in b.items() if k not in bad}
                         if isinstance(b, dict) else b for b in row] for row in out[key]]
    return out


async def report_error(where: str, detail: str):
    print(f"[ERROR] {where}: {detail}")
    await _api("sendMessage", {"chat_id": ADMIN_ID, "text": f"⚠️ Bot error in {where}:\n{detail}"[:4000]},
               retries=0)


_warned: set = set()


async def _warn_once(kind: str, desc: str):
    key = (kind, desc)
    if key in _warned:
        return
    _warned.add(key)
    what = "button COLOURS" if kind == "colour" else "button premium-emoji ICONS"
    await report_error("buttons", f"Telegram rejected the {what}: {desc}\n"
                                  f"The menu was shown without them. (Shown once.)")


async def _api_ui(endpoint: str, payload: dict) -> dict:
    res = await _api(endpoint, payload, retries=1)
    if res.get("ok"):
        return res
    desc = res.get("description") or ""
    if "not modified" in desc.lower():
        return res
    print(f"[API ERROR] {endpoint}: {desc}")
    if payload.get("reply_markup"):
        original = payload["reply_markup"]
        res = await _api(endpoint, dict(payload, reply_markup=_strip_fancy(original, False)), retries=1)
        if res.get("ok"):
            await _warn_once("colour", desc)
            return res
        payload = dict(payload, reply_markup=_strip_fancy(original, True))
        res = await _api(endpoint, payload, retries=1)
        if res.get("ok"):
            await _warn_once("icon", desc)
            return res
        desc = res.get("description") or desc
    if payload.get("text"):
        plain = html_unescape(re.sub(r"<[^>]+>", "", payload["text"]))
        payload = {k: v for k, v in payload.items() if k != "parse_mode"}
        payload["text"] = plain
        res = await _api(endpoint, payload, retries=1)
        if res.get("ok"):
            return res
        desc = res.get("description") or desc
    await report_error(endpoint, desc)
    return res


async def send_raw_message(bot, chat_id, text, reply_markup_dict=None, parse_mode="HTML"):
    p = {"chat_id": chat_id, "text": text, "parse_mode": parse_mode,
         "link_preview_options": {"is_disabled": True}}
    if reply_markup_dict is not None:
        p["reply_markup"] = reply_markup_dict
    return await _api_ui("sendMessage", p)


async def tg_edit(chat_id, message_id, text, markup=None):
    p = {"chat_id": chat_id, "message_id": message_id, "text": text, "parse_mode": "HTML",
         "link_preview_options": {"is_disabled": True}}
    if markup is not None:
        p["reply_markup"] = markup
    return await _api_ui("editMessageText", p)


def cancel_kb_raw():
    return build_reply_keyboard_raw([[btn("Cancel", style="danger", emoji_id=EMOJI_CANCEL)]])


def panel_kb_raw():
    return build_reply_keyboard_raw([
        [btn("Add Channel", style="success", emoji_id=EMOJI_ADD),
         btn("Remove Channel", style="danger", emoji_id=EMOJI_REMOVE)],
        [btn("List Channels", style="primary", emoji_id=EMOJI_LIST),
         btn("Stats", style="primary", emoji_id=EMOJI_CHART)],
        [btn("Admins", style="primary", emoji_id=EMOJI_TROPHY)],
    ])


async def open_panel(bot, uid, note=""):
    if not cache_is_admin(uid):
        return
    await run(db_clear_state, uid)
    txt = (f'{pe(EMOJI_SHIELD,"🛡")} <b>PREMIUM GUARD — ADMIN PANEL</b>\n'
           f'━━━━━━━━━━━━━━━━━━━━━\nUse the buttons below to manage protected channels.')
    if note:
        txt = f"{note}\n\n{txt}"
    await send_raw_message(bot, uid, txt, panel_kb_raw())


def channel_list_text(rows) -> str:
    lines = [f'{pe(EMOJI_LIST,"📋")} <b>Protected Channels</b> (total {len(rows)})',
             "━━━━━━━━━━━━━━━━━━━━━"]
    for i, r in enumerate(rows, start=1):
        title = html_escape(r["title"] or str(r["channel_id"]))
        lines.append(f'{pe(channel_emoji(i - 1), "💎")} <b>{i}. {title}</b> — '
                     f'{pe(EMOJI_BAN,"⛔")} <code>{r["kicks"]}</code> banned')
    lines.append("\n<i>Tap a channel below to remove it.</i>")
    return "\n".join(lines)


# ═══════════════════════════════════════════════════════════════════
# THE BAN ENGINE  — permanent, retried, fault-tolerant
# ═══════════════════════════════════════════════════════════════════
async def _permanent_ban(bot, chat_id: int, user_id: int) -> bool:
    """Permanently ban + revoke messages. Retried. Returns True on success."""
    for attempt in range(BAN_RETRIES):
        try:
            await bot.ban_chat_member(
                chat_id=chat_id,
                user_id=user_id,
                revoke_messages=True,     # wipe their messages too
            )
            return True
        except RetryAfter as e:
            await asyncio.sleep(float(getattr(e, "retry_after", 1)) + 0.5)
        except (Forbidden, BadRequest) as e:
            print(f"[BAN FAIL] chat={chat_id} user={user_id}: {e}")
            return False
        except TelegramError as e:
            print(f"[BAN RETRY {attempt + 1}] chat={chat_id} user={user_id}: {e}")
            if attempt < BAN_RETRIES - 1:
                await asyncio.sleep(BAN_RETRY_DELAY * (attempt + 1))
    return False


async def _notify_and_kick(bot, chat, user):
    """Ban on plain join. No DM."""
    if cache_is_admin(user.id):
        return
    if cache_channel_cfg(chat.id) is None:
        return
    banned = await _permanent_ban(bot, chat.id, user.id)
    if not banned:
        return
    await asyncio.gather(
        run(db_log_kick, user.id, chat.id),
        run(db_upsert_bot_user, user.id, user.username, user.first_name, True),
        return_exceptions=True,
    )


async def _decline_and_notify(bot, chat_id: int, user):
    """Decline pending request + permanent ban. No DM."""
    if cache_is_admin(user.id):
        return
    if cache_channel_cfg(chat_id) is None:
        return
    try:
        await bot.decline_chat_join_request(chat_id=chat_id, user_id=user.id)
    except TelegramError:
        pass
    banned = await _permanent_ban(bot, chat_id, user.id)
    if not banned:
        return
    await asyncio.gather(
        run(db_log_kick, user.id, chat_id),
        run(db_upsert_bot_user, user.id, user.username, user.first_name, True),
        return_exceptions=True,
    )


def check_and_guard(bot, chat, user):
    if user is None or user.is_bot or is_main_admin(user.id):
        return None
    if chat.id not in _monitored_cache:
        return None
    if not getattr(user, "is_premium", False):
        return None
    return spawn(_notify_and_kick(bot, chat, user))


def check_and_guard_request(bot, chat_id: int, user):
    if user is None or user.is_bot or is_main_admin(user.id):
        return None
    if chat_id not in _monitored_cache:
        return None
    if not getattr(user, "is_premium", False):
        return None
    return spawn(_decline_and_notify(bot, chat_id, user))


async def handle_new_chat_members(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.message.new_chat_members:
        return
    for member in update.message.new_chat_members:
        check_and_guard(context.bot, update.effective_chat, member)


_JOINED_STATUSES = ("member", "administrator", "restricted")
_LEFT_STATUSES = ("left", "kicked")


async def handle_chat_member_update(update: Update, context: ContextTypes.DEFAULT_TYPE):
    cmu = update.chat_member
    if not cmu:
        return
    if (cmu.old_chat_member.status in _LEFT_STATUSES
            and cmu.new_chat_member.status in _JOINED_STATUSES):
        check_and_guard(context.bot, cmu.chat, cmu.new_chat_member.user)


async def handle_join_request(update: Update, context: ContextTypes.DEFAULT_TYPE):
    jr = update.chat_join_request
    if not jr:
        return
    user = jr.from_user
    if (user and not user.is_bot
            and jr.chat.id in _monitored_cache
            and not getattr(user, "is_premium", False)
            and not cache_is_admin(user.id)):
        spawn(run(db_upsert_bot_user, user.id, user.username, user.first_name, False))
    check_and_guard_request(context.bot, jr.chat.id, user)


# ═══════════════════════════════════════════════════════════════════
# /reban  — admin-only sweep of every pending Premium join request
# ═══════════════════════════════════════════════════════════════════
async def _sweep_channel(bot, channel_id: int, title: str, progress_cb=None):
    """Pull every pending join request in this channel and ban any Premium user.
    Returns (scanned, banned, failed)."""
    scanned = banned = failed = 0
    offset = 0
    pages = 0
    while pages < REBAN_MAX_PAGES:
        try:
            reqs = await bot.get_chat_join_requests(
                chat_id=channel_id, limit=REBAN_PAGE_SIZE, offset=offset
            )
        except RetryAfter as e:
            await asyncio.sleep(float(getattr(e, "retry_after", 2)) + 0.5)
            continue
        except (Forbidden, BadRequest) as e:
            print(f"[REBAN] {title} ({channel_id}) cannot read requests: {e}")
            break
        except TelegramError as e:
            print(f"[REBAN] {title} ({channel_id}) error: {e}")
            break
        if not reqs:
            break
        for r in reqs:
            u = r.user
            scanned += 1
            if cache_is_admin(u.id):
                continue
            if not getattr(u, "is_premium", False):
                continue
            try:
                await bot.decline_chat_join_request(chat_id=channel_id, user_id=u.id)
            except TelegramError:
                pass
            ok = await _permanent_ban(bot, channel_id, u.id)
            if ok:
                banned += 1
                await asyncio.gather(
                    run(db_log_kick, u.id, channel_id),
                    run(db_upsert_bot_user, u.id, u.username, u.first_name, True),
                    return_exceptions=True,
                )
            else:
                failed += 1
        offset += len(reqs)
        pages += 1
        if len(reqs) < REBAN_PAGE_SIZE:
            break
        if progress_cb:
            try:
                await progress_cb(scanned, banned, failed)
            except Exception:
                pass
    return scanned, banned, failed


@retry_db
def _channels_for_sweep():
    with get_conn() as c:
        return [dict(r) for r in c.execute(
            "SELECT channel_id, title FROM channels ORDER BY added_at ASC").fetchall()]


async def cmd_reban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user or not cache_is_admin(user.id):
        return
    bot = context.bot
    channels = await run(_channels_for_sweep)
    if not channels:
        await send_raw_message(bot, user.id,
                               f'{pe(EMOJI_STAR,"🌟")} <b>No protected channels to sweep.</b>',
                               panel_kb_raw())
        return

    status = await send_raw_message(
        bot, user.id,
        f'{pe(EMOJI_LIGHTNING,"⚡")} <b>Re-ban sweep started</b>\n'
        f'━━━━━━━━━━━━━━━━━━━━━\n'
        f'Channels to scan: <code>{len(channels)}</code>\n'
        f'<i>Scanning pending join requests for Premium users…</i>',
    )
    status_id = (status.get("result") or {}).get("message_id") if status.get("ok") else None

    total_scan = total_ban = total_fail = 0
    last_edit = time.monotonic()

    async def progress(scan, ban, fail):
        nonlocal last_edit
        if not status_id or time.monotonic() - last_edit < 3:
            return
        last_edit = time.monotonic()
        await tg_edit(
            user.id, status_id,
            f'{pe(EMOJI_LIGHTNING,"⚡")} <b>Re-ban in progress…</b>\n'
            f'━━━━━━━━━━━━━━━━━━━━━\n'
            f'Scanned: <code>{total_scan + scan}</code>\n'
            f'Banned: <code>{total_ban + ban}</code>\n'
            f'Failed: <code>{total_fail + fail}</code>',
        )

    for ch in channels:
        sc, bn, fl = await _sweep_channel(bot, ch["channel_id"], ch["title"] or str(ch["channel_id"]),
                                          progress_cb=progress)
        total_scan += sc
        total_ban += bn
        total_fail += fl

    await open_panel(
        bot, user.id,
        f'{pe(EMOJI_OK,"✅")} <b>Re-ban sweep complete.</b>\n'
        f'{pe(EMOJI_LIST,"📋")} Channels scanned: <code>{len(channels)}</code>\n'
        f'{pe(EMOJI_LIGHTNING,"⚡")} Requests checked: <code>{total_scan}</code>\n'
        f'{pe(EMOJI_BAN,"⛔")} Premium users banned: <code>{total_ban}</code>\n'
        f'{pe(EMOJI_SKULL,"💀")} Failed bans: <code>{total_fail}</code>\n\n'
        f'<i>Every Premium account that had a pending request is now permanently banned.</i>'
    )


# ═══════════════════════════════════════════════════════════════════
# COMMANDS / MESSAGE HANDLERS
# ═══════════════════════════════════════════════════════════════════
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user:
        return
    if not cache_is_admin(user.id):
        spawn(run(db_upsert_bot_user, user.id, user.username, user.first_name,
                  bool(getattr(user, "is_premium", False))))
        return
    await open_panel(context.bot, user.id)


MENU_TEXTS = {"Add Channel", "Remove Channel", "List Channels", "Stats",
              "Admins", "Back to Panel"}


async def cmd_diag(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user or not cache_is_admin(user.id):
        return
    import telegram
    lines = [f"PTB {telegram.__version__} | DB: {os.path.abspath(DB_PATH)}",
             f"Channels in cache: {len(_monitored_cache)}"]
    for name, fn in (("channels", db_list_channels), ("kick_count", db_kick_count),
                     ("admins", db_list_admins), ("bot_user_counts", db_bot_user_counts)):
        try:
            r = await run(fn)
            lines.append(f"OK   {name}: {len(r) if isinstance(r, (list, tuple)) and name != 'bot_user_counts' else r}")
        except Exception as e:
            lines.append(f"FAIL {name}: {type(e).__name__}: {e}")
    await _api("sendMessage", {"chat_id": user.id, "text": "\n".join(lines)}, retries=1)


def _norm_chat_id(raw: str):
    raw = raw.strip()
    n = int(raw)
    if n > 0 and len(raw) >= 10:
        n = int("-100" + raw)
    return n


def reporting(fn):
    @wraps(fn)
    async def wrapper(update, context):
        try:
            return await fn(update, context)
        except Exception as e:
            import traceback
            traceback.print_exc()
            await report_error(fn.__name__, f"{type(e).__name__}: {e}")
    return wrapper


@reporting
async def on_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    user = update.effective_user
    if not msg or not user:
        return
    uid = user.id
    bot = context.bot

    # ── Non-admin: relay into admin's inbox ──
    if not cache_is_admin(uid):
        await run(db_upsert_bot_user, uid, user.username, user.first_name,
                  bool(getattr(user, "is_premium", False)))
        mention = html_escape(user.username and f"@{user.username}" or user.first_name or str(uid))
        header = (f'{pe(EMOJI_INBOX,"📥")} <b>New message from {mention}</b> (<code>{uid}</code>)\n'
                  f'━━━━━━━━━━━━━━━━━━━━━\n'
                  f'<i>Reply to this message here in your DM to reply back to them.</i>\n\n')
        try:
            forwarded = await bot.copy_message(chat_id=ADMIN_ID, from_chat_id=uid, message_id=msg.message_id)
            await bot.send_message(chat_id=ADMIN_ID, text=header, parse_mode="HTML",
                                   reply_to_message_id=forwarded.message_id)
            await run(db_log_inbox, uid, msg.text or msg.caption or "<non-text>", forwarded.message_id)
        except TelegramError:
            pass
        return

    # ── Admin reply to a relayed message ──
    if msg.reply_to_message:
        target_uid = await run(db_user_for_admin_msg, msg.reply_to_message.message_id)
        if target_uid:
            try:
                await bot.copy_message(chat_id=target_uid, from_chat_id=uid, message_id=msg.message_id)
                await msg.reply_text(f'{pe(EMOJI_OK,"✅")} Sent to user.', parse_mode="HTML")
            except TelegramError:
                await msg.reply_text(f'{pe(EMOJI_SKULL,"💀")} Could not deliver — they may have blocked the bot.',
                                     parse_mode="HTML")
            return

    text = (msg.text or "").strip()
    action = await run(db_get_state, uid)

    # Panel button always wins over leftover state.
    if text in MENU_TEXTS and action:
        await run(db_clear_state, uid)
        action = None

    if text == "Cancel":
        await open_panel(bot, uid, f'{pe(EMOJI_BACK,"↩️")} <b>Cancelled.</b>')
        return

    # ── Add Channel ──
    if action == "awaiting_add_channel":
        channel_id = None
        title = None
        forward_chat = None
        origin = getattr(msg, "forward_origin", None)
        if origin is not None and getattr(origin, "chat", None) is not None:
            forward_chat = origin.chat

        if forward_chat is not None:
            channel_id = forward_chat.id
            title = forward_chat.title or str(channel_id)
        else:
            try:
                channel_id = _norm_chat_id(text)
            except ValueError:
                await send_raw_message(bot, uid,
                    f'{pe(EMOJI_SKULL,"💀")} <b>Invalid input.</b> Send the channel\'s numeric ID '
                    f'(e.g. <code>-1001234567890</code>), or forward a message from it.', cancel_kb_raw())
                return
            try:
                chat = await bot.get_chat(channel_id)
                title = chat.title or str(channel_id)
            except TelegramError as e:
                await send_raw_message(bot, uid,
                    f'{pe(EMOJI_SKULL,"💀")} <b>Could not access that chat:</b> <code>{html_escape(str(e))}</code>\n'
                    f'Make sure the bot is an <b>admin</b> there with ban permission.', cancel_kb_raw())
                return

        warn = ""
        try:
            me = await bot.get_me()
            member = await bot.get_chat_member(channel_id, me.id)
            can_ban = getattr(member, "can_restrict_members", False) or member.status == "creator"
            if member.status not in ("administrator", "creator"):
                warn = (f'\n\n{pe(EMOJI_SIREN,"🚨")} <b>I am not an admin there yet.</b> Make me admin with '
                        f'<b>"Ban users"</b> permission in <b>{html_escape(title)}</b>.')
            elif not can_ban:
                warn = (f'\n\n{pe(EMOJI_SIREN,"🚨")} <b>I don\'t have "Ban users" permission in</b> '
                        f'<b>{html_escape(title)}</b>. Please grant it.')
        except TelegramError:
            pass

        added = await run(db_add_channel, channel_id, title, uid)
        note = (
            f'{pe(EMOJI_SHIELD,"🛡")} <b>Channel Successfully Protected</b>\n'
            f'━━━━━━━━━━━━━━━━━━━━━\n'
            f'{pe(EMOJI_OK,"✅")} <b>Channel Name:</b> {html_escape(title)}\n'
            f'{pe(EMOJI_GEAR,"⚙️")} <b>Channel ID:</b> <code>{channel_id}</code>\n'
            f'{pe(EMOJI_LIGHTNING,"⚡")} <b>Status:</b> Protection active — Premium users silently banned.\n'
            f'<i>No message is ever sent to the user; they are just banned.</i>'
            if added else
            f'{pe(EMOJI_STAR,"🌟")} <b>Channel Already Protected — Details Updated</b>\n'
            f'━━━━━━━━━━━━━━━━━━━━━\n'
            f'{pe(EMOJI_OK,"✅")} <b>Channel Name:</b> {html_escape(title)}\n'
            f'{pe(EMOJI_GEAR,"⚙️")} <b>Channel ID:</b> <code>{channel_id}</code>\n'
            f'<i>No message is ever sent to the user; they are just banned.</i>'
        )
        await open_panel(bot, uid, note + warn)
        return

    if action == "awaiting_add_admin":
        try:
            tid = int(text)
        except ValueError:
            await send_raw_message(bot, uid, f'{pe(EMOJI_SKULL,"💀")} <b>Invalid ID.</b>', cancel_kb_raw())
            return
        if tid == ADMIN_ID:
            note = f'{pe(EMOJI_STAR,"🌟")} <b>That is already the main admin.</b>'
        else:
            ok = await run(db_add_admin, tid)
            note = (f'{pe(EMOJI_OK,"✅")} <b>{tid} added as admin.</b>' if ok
                    else f'{pe(EMOJI_STAR,"🌟")} <b>Already an admin.</b>')
        await open_panel(bot, uid, note)
        return

    if action == "awaiting_remove_admin":
        try:
            tid = int(text)
        except ValueError:
            await send_raw_message(bot, uid, f'{pe(EMOJI_SKULL,"💀")} <b>Invalid ID.</b>', cancel_kb_raw())
            return
        if tid == ADMIN_ID:
            note = f'{pe(EMOJI_SKULL,"💀")} <b>Main admin cannot be removed.</b>'
        else:
            ok = await run(db_remove_admin, tid)
            note = f'{pe(EMOJI_OK,"✅")} <b>Removed.</b>' if ok else f'{pe(EMOJI_STAR,"🌟")} <b>Not found.</b>'
        await open_panel(bot, uid, note)
        return

    # ── Menu buttons ──
    if text == "Add Channel":
        await run(db_set_state, uid, "awaiting_add_channel")
        await send_raw_message(bot, uid,
            f'{pe(EMOJI_ADD,"➕")} <b>Add a channel to protect.</b>\n'
            f'Send its numeric ID (e.g. <code>-1001234567890</code>), or forward any message from it.\n'
            f'{pe(EMOJI_GEAR,"⚙️")} <i>Make sure I am an admin there with "Ban users" permission first.</i>',
            cancel_kb_raw())
        return

    if text == "Remove Channel":
        body, kb = await render_channel_list(remove_mode=True)
        await send_raw_message(bot, uid, body, kb)
        return

    if text == "List Channels":
        body, kb = await render_channel_list()
        await send_raw_message(bot, uid, body, kb)
        return

    if text == "Stats":
        rows = await run(db_list_channels)
        kicks = await run(db_kick_count)
        admins = await run(db_list_admins)
        total_u, prem_u = await run(db_bot_user_counts)
        await send_raw_message(bot, uid,
            f'{pe(EMOJI_CHART,"📊")} <b>Premium Guard Stats</b>\n━━━━━━━━━━━━━━━━━━━━━\n'
            f'{pe(EMOJI_LIST,"📋")} <b>Protected channels:</b> <code>{len(rows)}</code>\n'
            f'{pe(EMOJI_BAN,"⛔")} <b>Premium users banned (all time):</b> <code>{kicks}</code>\n'
            f'{pe(EMOJI_TROPHY,"🏆")} <b>Admins:</b> <code>{len(admins) + 1}</code>\n'
            f'{pe(EMOJI_SHIELD,"🛡")} <b>Tracked users:</b> <code>{total_u}</code> (<code>{prem_u}</code> Premium)',
            panel_kb_raw())
        return

    if text == "Admins" and is_main_admin(uid):
        rows = await run(db_list_admins)
        listing = "\n".join(f"• <code>{a}</code>" for a in rows) if rows else "<i>No extra admins.</i>"
        await send_raw_message(bot, uid,
            f'{pe(EMOJI_TROPHY,"🏆")} <b>Admins</b>\nMain: <code>{ADMIN_ID}</code>\n{listing}',
            ikb([ib("Add Admin", cb="admin_add", style="success", emoji=EMOJI_ADD),
                 ib("Remove Admin", cb="admin_remove", style="danger", emoji=EMOJI_REMOVE)],
                [ib("Close", cb="admin_close", emoji=EMOJI_BACK)]))
        return

    if text == "Back to Panel":
        await open_panel(bot, uid)
        return


async def admin_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    uid = q.from_user.id
    if not is_main_admin(uid):
        await q.edit_message_text(f'{pe(EMOJI_SKULL,"💀")} <b>Only the main admin can manage admins.</b>',
                                  parse_mode="HTML")
        return
    if q.data == "admin_add":
        await run(db_set_state, uid, "awaiting_add_admin")
        await q.edit_message_text(f'{pe(EMOJI_ADD,"➕")} <b>Send the user ID to add as admin</b> (as a normal chat message).',
                                  parse_mode="HTML")
    elif q.data == "admin_remove":
        await run(db_set_state, uid, "awaiting_remove_admin")
        await q.edit_message_text(f'{pe(EMOJI_REMOVE,"➖")} <b>Send the user ID to remove.</b>', parse_mode="HTML")
    elif q.data == "admin_close":
        try:
            await q.delete_message()
        except Exception:
            pass


@reporting
async def panel_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    uid = q.from_user.id
    if not cache_is_admin(uid):
        await q.answer("Admins only.", show_alert=True)
        return
    if q.message is None:
        await q.answer()
        return
    bot = context.bot
    cid, mid = q.message.chat_id, q.message.message_id
    parts = q.data.split(":")
    ns = parts[0]
    act = parts[1] if len(parts) > 1 else ""
    arg = parts[2] if len(parts) > 2 else None
    toast = None

    async def show(view):
        if view:
            await tg_edit(cid, mid, view[0], view[1])

    async def delete_this():
        await _api("deleteMessage", {"chat_id": cid, "message_id": mid}, retries=0)

    if ns == "ch":
        if act == "close":
            await delete_this()
        elif act == "l":
            await show(await render_channel_list())
        elif act == "v":
            view = await render_channel_view(int(arg))
            await show(view) if view else await show(await render_channel_list())
        elif act == "rm":
            cfg = await run(db_channel_cfg, int(arg))
            if not cfg:
                await show(await render_channel_list(remove_mode=True))
            else:
                await tg_edit(cid, mid,
                    f'{pe(EMOJI_SIREN,"🚨")} <b>Stop protecting {html_escape(cfg["title"] or arg)}?</b>\n'
                    f'Tracking for this channel stops immediately.',
                    ikb([ib("Yes, remove", cb=f"ch:rmy:{arg}", style="danger", emoji=EMOJI_REMOVE)],
                        [ib("Back", cb="ch:l", emoji=EMOJI_BACK)]))
        elif act == "rmy":
            ok = await run(db_remove_channel, int(arg))
            toast = "Removed — tracking stopped" if ok else "Not found"
            body, kb = await render_channel_list()
            await tg_edit(cid, mid, body, kb)

    try:
        await q.answer(toast) if toast else await q.answer()
    except TelegramError:
        pass


# ═══════════════════════════════════════════════════════════════════
# CHANNEL SCREENS
# ═══════════════════════════════════════════════════════════════════
async def render_channel_list(remove_mode=False):
    rows = await run(db_list_channels_with_counts)
    if not rows:
        return f'{pe(EMOJI_STAR,"🌟")} <b>No channels are currently protected.</b>', None
    if remove_mode:
        text = f'{pe(EMOJI_REMOVE,"➖")} <b>Tap the channel you want to stop protecting:</b>'
        kb = [[ib((r["title"] or str(r["channel_id"]))[:40], cb=f'ch:rm:{r["channel_id"]}',
                  style="danger", emoji=EMOJI_REMOVE)] for r in rows]
    else:
        text = channel_list_text(rows)
        kb = [[ib(f'{i}. {(r["title"] or str(r["channel_id"]))[:30]}', cb=f'ch:v:{r["channel_id"]}',
                  emoji=EMOJI_SHIELD)] for i, r in enumerate(rows, 1)]
    kb.append([ib("Close", cb="ch:close", style="danger", emoji=EMOJI_CANCEL)])
    return text, ikb(*kb)


async def render_channel_view(channel_id):
    rows = await run(db_list_channels_with_counts)
    r = next((x for x in rows if x["channel_id"] == channel_id), None)
    if not r:
        return None
    text = (f'{pe(EMOJI_SHIELD,"🛡")} <b>{html_escape(r["title"] or str(channel_id))}</b>\n'
            f'━━━━━━━━━━━━━━━━━━━━━\n'
            f'ID: <code>{channel_id}</code>\n'
            f'{pe(EMOJI_BAN,"⛔")} Permanently banned here: <code>{r["kicks"]}</code>\n\n'
            f'<i>Every Premium user who joins or requests to join is permanently banned and their messages are revoked. No message is ever sent to them.</i>')
    kb = ikb(
        [ib("Remove channel", cb=f'ch:rm:{channel_id}', style="danger", emoji=EMOJI_REMOVE)],
        [ib("Back", cb="ch:l", emoji=EMOJI_BACK)],
    )
    return text, kb


# ═══════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════
def main():
    init_db()
    cache_load()

    async def _post_shutdown(app):
        await close_http_session()

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .concurrent_updates(True)
        .post_shutdown(_post_shutdown)
        .build()
    )

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("panel", cmd_start))
    app.add_handler(CommandHandler("diag", cmd_diag))
    app.add_handler(CommandHandler("reban", cmd_reban))
    app.add_handler(MessageHandler(filters.StatusUpdate.NEW_CHAT_MEMBERS, handle_new_chat_members))
    app.add_handler(ChatMemberHandler(handle_chat_member_update, ChatMemberHandler.CHAT_MEMBER))
    app.add_handler(ChatJoinRequestHandler(handle_join_request))
    app.add_handler(CallbackQueryHandler(admin_callback, pattern="^admin_"))
    app.add_handler(CallbackQueryHandler(panel_callback, pattern=r"^ch:"))
    app.add_handler(MessageHandler(
        filters.ALL & ~filters.COMMAND & ~filters.StatusUpdate.NEW_CHAT_MEMBERS, on_message))

    async def _on_error(update, context):
        import traceback
        print("[HANDLER ERROR]", "".join(traceback.format_exception(
            type(context.error), context.error, context.error.__traceback__)))
    app.add_error_handler(_on_error)

    print("◆ PREMIUM GUARD v4 (BAN-ONLY) STARTED — channels loaded:", len(_monitored_cache))
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True)


if __name__ == "__main__":
    main()
