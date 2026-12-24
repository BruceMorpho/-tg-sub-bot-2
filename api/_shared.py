import csv
import html
import io
import logging
import os
import re
from datetime import datetime, timezone
from urllib.parse import quote
from zoneinfo import ZoneInfo

import psycopg
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    ChatMemberHandler,
    CommandHandler,
    ContextTypes,
)

# httpx logs full request URLs, which contain the bot token. Keep it out of logs.
logging.getLogger("httpx").setLevel(logging.WARNING)

BOT_TOKEN = os.environ["BOT_TOKEN"]
CHANNEL_ID = int(os.environ["CHANNEL_ID"])  # e.g. -1001234567890
DATABASE_URL = os.environ["DATABASE_URL"]
ADMIN_IDS = {int(x) for x in os.environ.get("ADMIN_IDS", "").split(",") if x.strip()}
TZ = ZoneInfo(os.environ.get("TZ_NAME", "Asia/Kolkata"))

# Renewal message template. Placeholders: {name} {when} {date}
RENEW_TEXT = os.environ.get(
    "RENEW_TEXT",
    "Hi {name}, unga channel subscription {when} expire aagudhu ({date}). "
    "Continue panna renew pannunga, payment panni reply pannunga.",
)

# Receipt message template. Placeholders: {name} {plan} {date}
RECEIPT_TEXT = os.environ.get(
    "RECEIPT_TEXT",
    "Hi {name}, unga subscription activate aayiduchu. Plan: {plan}. Expiry: {date}. Thank you!",
)

PAGE_SIZE = 30


# ---------------------------------------------------------------- database
_ready = False


def db():
    global _ready
    c = psycopg.connect(DATABASE_URL, autocommit=True)
    if not _ready:
        c.execute(
            """CREATE TABLE IF NOT EXISTS subscriptions (
                   user_id BIGINT PRIMARY KEY,
                   name TEXT,
                   expires_at TIMESTAMPTZ)"""  # expires_at NULL = lifetime
        )
        c.execute("ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS name TEXT")
        c.execute("ALTER TABLE subscriptions ALTER COLUMN expires_at DROP NOT NULL")
        _ready = True
    return c


def set_days(user_id: int, name: str, days: int):
    """Create or extend a timed subscription. Returns new expiry."""
    with db() as c:
        return c.execute(
            """INSERT INTO subscriptions (user_id, name, expires_at)
               VALUES (%s, %s, now() + make_interval(days => %s))
               ON CONFLICT (user_id) DO UPDATE
               SET name = EXCLUDED.name,
                   expires_at = GREATEST(COALESCE(subscriptions.expires_at, now()), now())
                                + make_interval(days => %s)
               RETURNING expires_at""",
            (user_id, name, days, days),
        ).fetchone()[0]


def set_months(user_id: int, name: str, months: int):
    """Create or extend a subscription by calendar months. Returns new expiry."""
    with db() as c:
        return c.execute(
            """INSERT INTO subscriptions (user_id, name, expires_at)
               VALUES (%s, %s, now() + make_interval(months => %s))
               ON CONFLICT (user_id) DO UPDATE
               SET name = EXCLUDED.name,
                   expires_at = GREATEST(COALESCE(subscriptions.expires_at, now()), now())
                                + make_interval(months => %s)
               RETURNING expires_at""",
            (user_id, name, months, months),
        ).fetchone()[0]


def set_lifetime(user_id: int, name: str):
    with db() as c:
        c.execute(
            """INSERT INTO subscriptions (user_id, name, expires_at)
               VALUES (%s, %s, NULL)
               ON CONFLICT (user_id) DO UPDATE
               SET name = EXCLUDED.name, expires_at = NULL""",
            (user_id, name),
        )


def get_row(user_id: int):
    with db() as c:
        return c.execute(
            "SELECT name, expires_at FROM subscriptions WHERE user_id=%s", (user_id,)
        ).fetchone()


def delete_user(user_id: int):
    with db() as c:
        c.execute("DELETE FROM subscriptions WHERE user_id=%s", (user_id,))


def expired_users():
    with db() as c:
        return c.execute(
            """SELECT user_id, name FROM subscriptions
               WHERE expires_at IS NOT NULL AND expires_at < now()"""
        ).fetchall()


def all_users():
    """Every subscriber, soonest expiry first, lifetime last."""
    with db() as c:
        return c.execute(
            """SELECT user_id, name, expires_at FROM subscriptions
               ORDER BY expires_at NULLS LAST, user_id"""
        ).fetchall()


def users_page(page: int):
    """One page of subscribers plus the total count."""
    with db() as c:
        total = c.execute("SELECT count(*) FROM subscriptions").fetchone()[0]
        rows = c.execute(
            """SELECT user_id, name, expires_at FROM subscriptions
               ORDER BY expires_at NULLS LAST, user_id
               LIMIT %s OFFSET %s""",
            (PAGE_SIZE, page * PAGE_SIZE),
        ).fetchall()
    return rows, total


def find_users(term: str):
    """Search by name/username (case-insensitive) or exact user id."""
    with db() as c:
        if term.isdigit():
            return c.execute(
                """SELECT user_id, name, expires_at FROM subscriptions
                   WHERE user_id = %s OR name ILIKE %s
                   ORDER BY expires_at NULLS LAST LIMIT 20""",
                (int(term), f"%{term}%"),
            ).fetchall()
        return c.execute(
            """SELECT user_id, name, expires_at FROM subscriptions
               WHERE name ILIKE %s
               ORDER BY expires_at NULLS LAST LIMIT 20""",
            (f"%{term}%",),
        ).fetchall()


def stats():
    with db() as c:
        return c.execute(
            """SELECT
                 count(*),
                 count(*) FILTER (WHERE expires_at IS NULL),
                 count(*) FILTER (WHERE expires_at IS NOT NULL AND expires_at >= now()),
                 count(*) FILTER (WHERE expires_at >= now()
                                  AND expires_at < now() + interval '7 days'),
                 count(*) FILTER (WHERE expires_at < now())
               FROM subscriptions"""
        ).fetchone()


def expiring_soon(days: int = 3):
    """Read-only: subscriptions that expire within the next `days` days."""
    with db() as c:
        return c.execute(
            """SELECT user_id, name, expires_at FROM subscriptions
               WHERE expires_at IS NOT NULL
                 AND expires_at >= now()
                 AND expires_at < now() + make_interval(days => %s)
               ORDER BY expires_at""",
            (days,),
        ).fetchall()


# ----------------------------------------------------------------- helpers
def fmt(exp) -> str:
    if exp is None:
        return "Lifetime"
    return exp.astimezone(TZ).strftime("%d %b %Y, %I:%M %p")


def display_name(user) -> str:
    name = user.full_name or str(user.id)
    return f"{name} (@{user.username})" if user.username else name


def username_of(name):
    m = re.search(r"\(@(\w+)\)\s*$", name or "")
    return m.group(1) if m else None


def plain_name(name):
    return re.sub(r"\s*\(@\w+\)\s*$", "", name or "").strip() or "there"


def renewal_text(name, exp) -> str:
    left = (exp.astimezone(TZ).date() - datetime.now(TZ).date()).days
    when = "innaiku" if left <= 0 else ("naalaiku" if left == 1 else f"{left} naal-la")
    date = exp.astimezone(TZ).strftime("%d %b %Y")
    try:
        return RENEW_TEXT.format(name=plain_name(name), when=when, date=date)
    except Exception:  # bad RENEW_TEXT env (e.g. stray braces) must never break alerts
        return f"Hi {plain_name(name)}, your subscription expires {date}. Please renew."


def receipt_text(name, exp) -> str:
    plan = "Lifetime" if exp is None else "Timed"
    date = "Never (Lifetime)" if exp is None else exp.astimezone(TZ).strftime("%d %b %Y")
    try:
        return RECEIPT_TEXT.format(name=plain_name(name), plan=plan, date=date)
    except Exception:
        return f"Hi {plain_name(name)}, your subscription is active. Expiry: {date}. Thank you!"


def chat_button(label: str, uid: int, name, text: str) -> InlineKeyboardButton:
    """Button that opens the user's chat with `text` pre-typed (sent from the owner's own account)."""
    uname = username_of(name)
    if uname:
        return InlineKeyboardButton(label, url=f"https://t.me/{uname}?text={quote(text, safe='')}")
    return InlineKeyboardButton(label + " (open chat)", url=f"tg://user?id={uid}")


async def remove_from_channel(bot, user_id: int):
    """Kick, then unban so the user can rejoin later via a new link."""
    await bot.ban_chat_member(CHANNEL_ID, user_id)
    await bot.unban_chat_member(CHANNEL_ID, user_id, only_if_banned=True)


async def notify_admins(bot, text: str, markup=None, parse_mode=None):
    for aid in ADMIN_IDS:
        try:
            await bot.send_message(aid, text, reply_markup=markup, parse_mode=parse_mode)
        except Exception as e:
            print(f"notify {aid} failed: {e}")


async def send_expiry_alerts(bot, rows):
    """One separate message per expiring user, with renewal text + buttons."""
    for uid, name, exp in rows:
        text = renewal_text(name, exp)
        msg = (
            f"<b>Expiring</b>\n{html.escape(name or str(uid))}\n"
            f"ID: <code>{uid}</code>\nExpires: {fmt(exp)}\n\n"
            f"<b>Renewal message:</b>\n<code>{html.escape(text)}</code>"
        )
        via_bot = InlineKeyboardButton("Send via bot", callback_data=f"r:{uid}")
        uname = username_of(name)
        if uname:
            open_btn = InlineKeyboardButton(
                "Open chat with message",
                url=f"https://t.me/{uname}?text={quote(text, safe='')}",
            )
        else:
            open_btn = InlineKeyboardButton("Open chat", url=f"tg://user?id={uid}")
        full = InlineKeyboardMarkup([[open_btn], [via_bot]])
        basic = InlineKeyboardMarkup([[via_bot]])
        for aid in ADMIN_IDS:
            try:
                await bot.send_message(aid, msg, reply_markup=full, parse_mode="HTML")
            except Exception as e:
                print(f"alert {uid} -> {aid} failed, retrying without link: {e}")
                try:
                    await bot.send_message(aid, msg, reply_markup=basic, parse_mode="HTML")
                except Exception as e2:
                    print(f"alert {uid} -> {aid} failed: {e2}")


def is_admin(update: Update) -> bool:
    return bool(update.effective_user and update.effective_user.id in ADMIN_IDS)


# ------------------------------------------------- 1) someone joins channel
async def on_join(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    cm = update.chat_member
    if cm is None or cm.chat.id != CHANNEL_ID:
        return
    old, new = cm.old_chat_member.status, cm.new_chat_member.status
    joined = old in ("left", "kicked") and new == "member"
    user = cm.new_chat_member.user
    if not joined or user.is_bot or user.id in ADMIN_IDS:
        return

    name = display_name(user)
    text = f"New member joined the channel\n\n{name}\nID: {user.id}\n\nHow long is their subscription?"
    row = get_row(user.id)
    if row:
        text += f"\n\n(Already in DB: {fmt(row[1])})"

    uid = user.id
    markup = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("1 Month", callback_data=f"s:{uid}:M1"),
                InlineKeyboardButton("3 Months", callback_data=f"s:{uid}:M3"),
                InlineKeyboardButton("6 Months", callback_data=f"s:{uid}:M6"),
            ],
            [
                InlineKeyboardButton("Lifetime", callback_data=f"s:{uid}:L"),
                InlineKeyboardButton("Remove now", callback_data=f"k:{uid}"),
            ],
        ]
    )
    await notify_admins(ctx.bot, text, markup)


# --------------------------------------------- 2) owner taps a button
async def on_button(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if q.from_user.id not in ADMIN_IDS:
        await q.answer("Not allowed", show_alert=True)
        return
    await q.answer()
    parts = q.data.split(":")

    # Pagination for /list: "p:<page>"
    if parts[0] == "p":
        await send_list_page(q.message, int(parts[1]), edit=True)
        return

    uid = int(parts[1])

    try:
        member = await ctx.bot.get_chat_member(CHANNEL_ID, uid)
        name = display_name(member.user)
    except Exception:
        name = str(uid)

    if parts[0] == "s":
        if parts[2] == "L":
            set_lifetime(uid, name)
            exp = None
            result = "Lifetime"
        elif parts[2].startswith("M"):
            months = int(parts[2][1:])
            exp = set_months(uid, name, months)
            result = f"{months} months, expires {fmt(exp)}"
        else:  # old day-based buttons from earlier messages
            exp = set_days(uid, name, int(parts[2]))
            result = f"{parts[2]} days, expires {fmt(exp)}"
        # Receipt button: opens the user's chat with the receipt pre-typed,
        # so the owner sends it from their own Telegram account.
        receipt = chat_button("Send receipt to user", uid, name, receipt_text(name, exp))
        await q.edit_message_text(
            f"Saved: {name} (ID {uid})\nPlan: {result}",
            reply_markup=InlineKeyboardMarkup([[receipt]]),
        )
    elif parts[0] == "r":
        row = get_row(uid)
        if not row or row[1] is None:
            await q.message.reply_text(f"{uid}: no active expiry found.")
            return
        try:
            await ctx.bot.send_message(uid, renewal_text(row[0], row[1]))
            await q.message.reply_text(f"Renewal message sent to {name}.")
        except Exception:
            await q.message.reply_text(
                f"Couldn't send to {name}. They haven't started the bot. Use Open chat instead."
            )
    elif parts[0] == "k":
        try:
            await remove_from_channel(ctx.bot, uid)
            delete_user(uid)
            await q.edit_message_text(f"Removed: {name} (ID {uid})")
        except Exception as e:
            await q.edit_message_text(f"Couldn't remove {name} (ID {uid}): {e}")


# -------------------------------------------- 3) owner commands
async def start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if is_admin(update):
        await update.message.reply_text(
            "Owner commands:\n"
            "/stats - totals and who expires this week\n"
            "/find <name|id> - search a subscriber\n"
            "/list - subscribers, page by page\n"
            "/export - full list as a CSV file (backup)\n"
            "/expiring [days] - who expires soon (default 3)\n"
            "/add <user_id> <3m|6m|life> - add manually\n"
            "/revoke <user_id> - remove now\n\n"
            "When someone joins the channel, I'll message you here."
        )
    else:
        await update.message.reply_text("This bot manages channel subscriptions.")


async def stats_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    total, life, timed, week, expired = stats()
    await update.message.reply_text(
        "Subscription stats\n\n"
        f"Total: {total}\n"
        f"Lifetime: {life}\n"
        f"Active (timed): {timed}\n"
        f"Expiring in 7 days: {week}\n"
        f"Expired, waiting for removal: {expired}"
    )


async def find_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    term = " ".join(ctx.args).strip().lstrip("@")
    if not term:
        await update.message.reply_text("Usage: /find <name, username or id>")
        return
    rows = find_users(term)
    if not rows:
        await update.message.reply_text(f"No match for '{term}'.")
        return
    lines = [f"{n or uid}\nID: {uid}\nExpires: {fmt(exp)}" for uid, n, exp in rows]
    await update.message.reply_text("\n\n".join(lines))


async def send_list_page(message, page: int, edit: bool = False):
    rows, total = users_page(page)
    pages = max(1, -(-total // PAGE_SIZE))
    page = min(max(page, 0), pages - 1)
    if not rows:
        text = "No subscribers yet."
        markup = None
    else:
        text = f"Subscribers {page * PAGE_SIZE + 1}-{page * PAGE_SIZE + len(rows)} of {total}\n\n"
        text += "\n".join(f"{n or uid} ({uid}) - {fmt(exp)}" for uid, n, exp in rows)
        nav = []
        if page > 0:
            nav.append(InlineKeyboardButton("Prev", callback_data=f"p:{page - 1}"))
        if page < pages - 1:
            nav.append(InlineKeyboardButton("Next", callback_data=f"p:{page + 1}"))
        markup = InlineKeyboardMarkup([nav]) if nav else None
    if edit:
        await message.edit_text(text, reply_markup=markup)
    else:
        await message.reply_text(text, reply_markup=markup)


async def list_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    await send_list_page(update.message, 0)


async def export_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    rows = all_users()
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["user_id", "name", "expires_at_utc", "plan"])
    for uid, name, exp in rows:
        w.writerow([uid, name or "", "" if exp is None else exp.isoformat(), "lifetime" if exp is None else "timed"])
    data = io.BytesIO(buf.getvalue().encode("utf-8"))
    data.name = f"subscribers_{datetime.now(TZ).strftime('%Y%m%d')}.csv"
    life = sum(1 for _, _, e in rows if e is None)
    await update.message.reply_document(
        data, caption=f"Total: {len(rows)} | Lifetime: {life} | Timed: {len(rows) - life}"
    )


async def expiring_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    try:
        days = int(ctx.args[0]) if ctx.args else 3
    except ValueError:
        days = 3
    rows = expiring_soon(days)
    if not rows:
        await update.message.reply_text(f"No subscriptions expiring in the next {days} day(s).")
        return
    await send_expiry_alerts(ctx.bot, rows)


async def add_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    try:
        uid, plan = int(ctx.args[0]), ctx.args[1].lower()
        if plan in ("life", "lifetime"):
            set_lifetime(uid, str(uid))
            await update.message.reply_text(f"{uid}: Lifetime")
        elif plan.endswith("m"):
            exp = set_months(uid, str(uid), int(plan[:-1]))
            await update.message.reply_text(f"{uid}: expires {fmt(exp)}")
        else:
            exp = set_days(uid, str(uid), int(plan))
            await update.message.reply_text(f"{uid}: expires {fmt(exp)}")
    except (IndexError, ValueError):
        await update.message.reply_text("Usage: /add <user_id> <3m|6m|life>")


async def revoke_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    try:
        uid = int(ctx.args[0])
    except (IndexError, ValueError):
        await update.message.reply_text("Usage: /revoke <user_id>")
        return
    try:
        await remove_from_channel(ctx.bot, uid)
        delete_user(uid)
        await update.message.reply_text(f"{uid} removed.")
    except Exception as e:
        await update.message.reply_text(f"Couldn't remove {uid}: {e}")


def build_app() -> Application:
    app = Application.builder().token(BOT_TOKEN).updater(None).build()
    app.add_handler(ChatMemberHandler(on_join, ChatMemberHandler.CHAT_MEMBER))
    app.add_handler(CallbackQueryHandler(on_button, pattern=r"^[skrp]:"))
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("stats", stats_cmd))
    app.add_handler(CommandHandler("find", find_cmd))
    app.add_handler(CommandHandler("list", list_cmd))
    app.add_handler(CommandHandler("export", export_cmd))
    app.add_handler(CommandHandler("expiring", expiring_cmd))
    app.add_handler(CommandHandler("add", add_cmd))
    app.add_handler(CommandHandler("revoke", revoke_cmd))
    return app
