import asyncio
import csv
import html
import io
import logging
import os
import re
import secrets
import json
import time
from datetime import datetime, timezone
from math import ceil
from contextvars import ContextVar
from urllib.parse import quote
from zoneinfo import ZoneInfo

import psycopg
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update, User, BotCommand, BotCommandScopeChat, BotCommandScopeDefault
from telegram.error import BadRequest, Forbidden, RetryAfter, NetworkError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    ChatMemberHandler,
    CommandHandler,
    ContextTypes,
    ExtBot,
)

# httpx logs full request URLs, which contain the bot token. Keep it out of logs.
logging.getLogger("httpx").setLevel(logging.WARNING)

BOT_TOKEN = os.environ["BOT_TOKEN"]
CHANNEL_ID = int(os.environ["CHANNEL_ID"])  # Existing channel; never replaced.
SECOND_CHANNEL_ID = int(os.environ.get("SECOND_CHANNEL_ID") or 0)
if SECOND_CHANNEL_ID == CHANNEL_ID:
    SECOND_CHANNEL_ID = 0
CHANNEL_IDS = (CHANNEL_ID, SECOND_CHANNEL_ID) if SECOND_CHANNEL_ID else (CHANNEL_ID,)
_channel_scope = ContextVar("subscription_channel", default=CHANNEL_ID)


def active_channel():
    return _channel_scope.get()


def channel_label():
    return "Channel 2" if SECOND_CHANNEL_ID and active_channel() == SECOND_CHANNEL_ID else "Channel 1"


def scoped_button(*args, **kwargs):
    data = kwargs.get("callback_data")
    if isinstance(data, str) and SECOND_CHANNEL_ID and active_channel() == SECOND_CHANNEL_ID:
        if not data.startswith("c:"):
            kwargs["callback_data"] = "2|" + data
            if len(kwargs["callback_data"].encode()) > 64:
                raise ValueError("Channel-specific callback too long")
    return InlineKeyboardButton(*args, **kwargs)


def scoped_text(text):
    return f"【{channel_label()}】\n{text}" if SECOND_CHANNEL_ID else text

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

PAGE_SIZE = 8
BACKUP_DAYS = 14


# ---------------------------------------------------------------- database
_ready = False
_extra_ready = set()


def db():
    global _ready
    channel = active_channel()
    if channel not in CHANNEL_IDS:
        raise ValueError("Unknown channel scope")
    extra = channel != CHANNEL_ID
    # Session-level search_path requires an unpooled/direct connection.
    url = (os.environ.get("DATABASE_URL_UNPOOLED") or DATABASE_URL) if extra else DATABASE_URL
    if extra and "-pooler." in url:
        raise RuntimeError("Secondary channel requires a direct database connection")
    c = psycopg.connect(url, autocommit=True)
    schema = "tg_subscription_" + str(abs(channel))
    ready = channel in _extra_ready if extra else _ready
    try:
        if extra:
            # Identifiers are built exclusively from validated integer IDs.
            if not ready:
                with c.transaction():
                    c.execute("SELECT pg_advisory_xact_lock(84932711021)")
                    c.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
            # No public fallback: secondary subscriptions cannot touch primary tables.
            c.execute(f'SET search_path TO "{schema}"')
        if not ready:
            with c.transaction():
                # Concurrent cold starts must not race on schema initialization.
                c.execute("SELECT pg_advisory_xact_lock(84932711021)")
                c.execute("""CREATE TABLE IF NOT EXISTS subscriptions (
                    user_id BIGINT PRIMARY KEY, name TEXT, expires_at TIMESTAMPTZ)""")
                c.execute(
                    "ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS name TEXT"
                )
                c.execute(
                    "ALTER TABLE subscriptions ALTER COLUMN expires_at DROP NOT NULL"
                )
                c.execute(
                    "ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS plan_label TEXT"
                )
                c.execute(
                    """CREATE TABLE IF NOT EXISTS pending_subscriptions (
                    user_id BIGINT PRIMARY KEY, name TEXT NOT NULL,
                    joined_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    action_id TEXT NOT NULL, notified BOOLEAN NOT NULL DEFAULT false)"""
                )
                c.execute("""CREATE TABLE IF NOT EXISTS subscription_actions (
                    action_id TEXT PRIMARY KEY, user_id BIGINT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
                for col, typ in (("receipt_plan","TEXT"), ("receipt_start","TIMESTAMPTZ"),
                                 ("receipt_expiry","TIMESTAMPTZ"), ("receipt_sent_at","TIMESTAMPTZ")):
                    c.execute(f"ALTER TABLE subscription_actions ADD COLUMN IF NOT EXISTS {col} {typ}")
                c.execute(
                    """CREATE TABLE IF NOT EXISTS removal_requests (
                    action_id TEXT PRIMARY KEY, user_id BIGINT NOT NULL,
                    subscription_exists BOOLEAN NOT NULL, expected_expiry TIMESTAMPTZ,
                    pending_action TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now())"""
                )
                c.execute("""CREATE TABLE IF NOT EXISTS renewal_notice_attempts (
                    user_id BIGINT, expires_at TIMESTAMPTZ, result TEXT NOT NULL,
                    attempted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (user_id, expires_at))""")
                if not extra:
                    c.execute("""CREATE TABLE IF NOT EXISTS public.bot_private_users (
                        user_id BIGINT PRIMARY KEY, started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                        announcements BOOLEAN NOT NULL DEFAULT false,
                        reminders BOOLEAN NOT NULL DEFAULT false,
                        blocked BOOLEAN NOT NULL DEFAULT false,
                        started_via_receipt BOOLEAN NOT NULL DEFAULT false)""")
                    c.execute("""ALTER TABLE public.bot_private_users ADD COLUMN IF NOT EXISTS
                                 started_via_receipt BOOLEAN NOT NULL DEFAULT false""")
                    c.execute("""CREATE TABLE IF NOT EXISTS public.bot_member_settings (
                        key TEXT PRIMARY KEY, value TEXT NOT NULL)""")
                    c.execute("""CREATE TABLE IF NOT EXISTS public.broadcast_jobs (
                        job_id TEXT PRIMARY KEY, admin_id BIGINT NOT NULL,
                        update_id BIGINT NOT NULL UNIQUE, source_message BIGINT NOT NULL,
                        state TEXT NOT NULL DEFAULT 'draft',
                        lease TEXT, lease_until TIMESTAMPTZ,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
                    c.execute("""CREATE TABLE IF NOT EXISTS public.broadcast_recipients (
                        job_id TEXT NOT NULL REFERENCES public.broadcast_jobs(job_id),
                        user_id BIGINT NOT NULL, state TEXT NOT NULL DEFAULT 'pending',
                        PRIMARY KEY(job_id,user_id))""")
                c.execute("""CREATE TABLE IF NOT EXISTS recently_expired (
                    expires_at TIMESTAMPTZ NOT NULL, user_id BIGINT NOT NULL,
                    name TEXT, PRIMARY KEY (expires_at,user_id))""")
                c.execute("""CREATE TABLE IF NOT EXISTS subscription_backups (
                    backup_date DATE PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    payload JSONB NOT NULL)""")
            if extra:
                _extra_ready.add(channel)
            else:
                _ready = True
    except Exception:
        c.close()
        raise
    return c


def new_action():
    return secrets.token_hex(8)


def lock_user(c, user_id):
    c.execute("SELECT pg_advisory_xact_lock(%s)", (user_id,))


def parse_plan(plan):
    plan = plan.strip().upper()
    if plan in ("L", "LIFE", "LIFETIME"):
        return "L", 0, "Lifetime"
    if plan.startswith("M") and plan[1:].isdigit():
        kind, amount = "M", int(plan[1:])
    elif plan.endswith("M") and plan[:-1].isdigit():
        kind, amount = "M", int(plan[:-1])
    elif plan.isdigit():
        kind, amount = "D", int(plan)
    else:
        raise ValueError("Invalid plan")
    if not 1 <= amount <= (120 if kind == "M" else 3650):
        raise ValueError("Plan duration out of range")
    return (
        kind,
        amount,
        f"{amount} {'month' if kind == 'M' else 'day'}{'s' if amount != 1 else ''}",
    )


def apply_plan(user_id, name, plan, action_id):
    """Atomic exactly-once plan application for a shared button intent or update."""
    kind, amount, label = parse_plan(plan)
    with db() as c, c.transaction():
        lock_user(c, user_id)
        if action_id.startswith("j"):
            intent = c.execute(
                "SELECT action_id FROM pending_subscriptions WHERE user_id=%s",
                (user_id,),
            ).fetchone()
            seen = c.execute(
                "SELECT 1 FROM subscription_actions WHERE action_id=%s", (action_id,)
            ).fetchone()
            if not seen and (not intent or intent[0] != action_id):
                return False, None, "This join approval is no longer current"
        claimed = c.execute(
            """INSERT INTO subscription_actions(action_id, user_id)
            VALUES (%s, %s) ON CONFLICT DO NOTHING RETURNING created_at""",
            (action_id, user_id),
        ).fetchone()
        current = c.execute(
            "SELECT name, expires_at FROM subscriptions WHERE user_id=%s", (user_id,)
        ).fetchone()
        if not claimed:
            return False, current[1] if current else None, "Already handled"
        if current and current[1] is None and kind != "L":
            c.execute("UPDATE subscription_actions SET receipt_plan=%s,receipt_start=%s WHERE action_id=%s",
                      ("Lifetime (unchanged)", claimed[0], action_id))
            # A timed renewal must never demote a lifetime member by accident.
            c.execute("DELETE FROM pending_subscriptions WHERE user_id=%s", (user_id,))
            return True, None, "Lifetime (unchanged)"
        if kind == "L":
            exp = c.execute(
                """INSERT INTO subscriptions(user_id,name,expires_at,plan_label)
                VALUES (%s,%s,NULL,%s) ON CONFLICT(user_id) DO UPDATE SET
                name=EXCLUDED.name,expires_at=NULL,plan_label=EXCLUDED.plan_label
                RETURNING expires_at""",
                (user_id, name, label),
            ).fetchone()[0]
        else:
            interval = "months" if kind == "M" else "days"
            # interval is selected exclusively from the fixed two values above.
            exp = c.execute(
                f"""INSERT INTO subscriptions(user_id,name,expires_at,plan_label)
                VALUES (%s,%s,now()+make_interval({interval} => %s),%s)
                ON CONFLICT(user_id) DO UPDATE SET name=EXCLUDED.name,
                expires_at=GREATEST(subscriptions.expires_at,now())+make_interval({interval} => %s),
                plan_label=EXCLUDED.plan_label RETURNING expires_at""",
                (user_id, name, amount, label, amount),
            ).fetchone()[0]
        start = (max(current[1], claimed[0])
                 if kind != "L" and current and current[1] is not None else claimed[0])
        c.execute("""UPDATE subscription_actions SET receipt_plan=%s,receipt_start=%s,receipt_expiry=%s
                     WHERE action_id=%s""", (label,start,exp,action_id))
        c.execute("DELETE FROM pending_subscriptions WHERE user_id=%s", (user_id,))
        return True, exp, label


def set_days(user_id: int, name: str, days: int):
    return apply_plan(user_id, name, str(days), new_action())[1]


def set_months(user_id: int, name: str, months: int):
    return apply_plan(user_id, name, f"M{months}", new_action())[1]


def set_lifetime(user_id: int, name: str):
    return apply_plan(user_id, name, "L", new_action())[1]


def record_pending(user_id, name):
    with db() as c, c.transaction():
        lock_user(c, user_id)
        active = c.execute(
            """SELECT 1 FROM subscriptions WHERE user_id=%s
            AND (expires_at IS NULL OR expires_at>=now())""",
            (user_id,),
        ).fetchone()
        if active:
            return (
                new_action(),
                True,
                False,
            )  # active member: optional renewal, not pending
        row = c.execute(
            """INSERT INTO pending_subscriptions(user_id,name,action_id)
            VALUES (%s,%s,%s) ON CONFLICT(user_id) DO UPDATE SET name=EXCLUDED.name
            RETURNING action_id,notified""",
            (user_id, name, "j" + new_action()),
        ).fetchone()
        return row[0], row[1], True


def pending_notified(user_id, action_id):
    with db() as c:
        c.execute(
            "UPDATE pending_subscriptions SET notified=true WHERE user_id=%s AND action_id=%s",
            (user_id, action_id),
        )


def clear_pending(user_id):
    with db() as c, c.transaction():
        lock_user(c, user_id)
        c.execute("DELETE FROM pending_subscriptions WHERE user_id=%s", (user_id,))


def pending_page(page):
    with db() as c:
        total = c.execute("SELECT count(*) FROM pending_subscriptions").fetchone()[0]
        page = min(max(page, 0), max(0, (total - 1) // PAGE_SIZE))
        rows = c.execute(
            """SELECT user_id,name,joined_at,action_id FROM pending_subscriptions
            ORDER BY joined_at,user_id LIMIT %s OFFSET %s""",
            (PAGE_SIZE, page * PAGE_SIZE),
        ).fetchall()
        return rows, total, page


def pending_count():
    with db() as c:
        return c.execute("SELECT count(*) FROM pending_subscriptions").fetchone()[0]


def subscriber_detail(user_id):
    with db() as c:
        return c.execute(
            "SELECT name,expires_at,plan_label FROM subscriptions WHERE user_id=%s",
            (user_id,),
        ).fetchone()


def pending_detail(user_id):
    with db() as c:
        return c.execute(
            "SELECT name,joined_at,action_id FROM pending_subscriptions WHERE user_id=%s",
            (user_id,),
        ).fetchone()


def member_records(user_id):
    """Fetch subscription and pending records in one database round trip."""
    with db() as c:
        record = c.execute(
            """SELECT s.user_id,s.name,s.expires_at,s.plan_label,
                      p.user_id,p.name,p.joined_at,p.action_id
               FROM (VALUES (%s::bigint)) v(uid)
               LEFT JOIN subscriptions s ON s.user_id=v.uid
               LEFT JOIN pending_subscriptions p ON p.user_id=v.uid""",
            (user_id,),
        ).fetchone()
        return (record[1:4] if record[0] is not None else None,
                record[5:8] if record[4] is not None else None)


async def remove_now(bot, user_id, action_id):
    """Direct administrator action; duplicate deliveries cannot remove twice."""
    with db() as c, c.transaction():
        lock_user(c, user_id)
        if c.execute(
            "SELECT 1 FROM subscription_actions WHERE action_id=%s", (action_id,)
        ).fetchone():
            return False
        exists = c.execute(
            """SELECT EXISTS(SELECT 1 FROM subscriptions WHERE user_id=%s)
                   OR EXISTS(SELECT 1 FROM pending_subscriptions WHERE user_id=%s)""",
            (user_id, user_id),
        ).fetchone()[0]
        if not exists:
            return False
        await remove_from_channel(bot, user_id)
        c.execute("DELETE FROM subscriptions WHERE user_id=%s", (user_id,))
        c.execute("DELETE FROM pending_subscriptions WHERE user_id=%s", (user_id,))
        c.execute("DELETE FROM removal_requests WHERE user_id=%s", (user_id,))
        c.execute(
            "INSERT INTO subscription_actions(action_id,user_id) VALUES (%s,%s)",
            (action_id, user_id),
        )
        return True


def request_removal(user_id):
    with db() as c, c.transaction():
        lock_user(c, user_id)
        row = c.execute(
            "SELECT expires_at FROM subscriptions WHERE user_id=%s", (user_id,)
        ).fetchone()
        pending = c.execute(
            "SELECT action_id FROM pending_subscriptions WHERE user_id=%s", (user_id,)
        ).fetchone()
        if not row and not pending:
            return None
        token = new_action()
        c.execute(
            """INSERT INTO removal_requests(action_id,user_id,subscription_exists,expected_expiry,pending_action)
            VALUES (%s,%s,%s,%s,%s)""",
            (
                token,
                user_id,
                bool(row),
                row[0] if row else None,
                pending[0] if pending else None,
            ),
        )
        return token


async def confirm_removal(bot, user_id, token):
    with db() as c, c.transaction():
        lock_user(c, user_id)
        intent = c.execute(
            """SELECT subscription_exists,expected_expiry,pending_action FROM removal_requests
            WHERE action_id=%s AND user_id=%s AND created_at>=now()-interval '15 minutes'""",
            (token, user_id),
        ).fetchone()
        if not intent:
            return False
        row = c.execute(
            "SELECT expires_at FROM subscriptions WHERE user_id=%s", (user_id,)
        ).fetchone()
        pending = c.execute(
            "SELECT action_id FROM pending_subscriptions WHERE user_id=%s", (user_id,)
        ).fetchone()
        if (
            bool(row),
            row[0] if row else None,
            pending[0] if pending else None,
        ) != tuple(intent):
            return False
        await remove_from_channel(bot, user_id)
        c.execute("DELETE FROM subscriptions WHERE user_id=%s", (user_id,))
        c.execute("DELETE FROM pending_subscriptions WHERE user_id=%s", (user_id,))
        c.execute("DELETE FROM removal_requests WHERE user_id=%s", (user_id,))
        return True


async def remove_if_expired(bot, user_id):
    """Re-check under the same lock as renewals; never kick a renewed member."""
    with db() as c, c.transaction():
        lock_user(c, user_id)
        row = c.execute(
            "SELECT name,expires_at FROM subscriptions WHERE user_id=%s AND expires_at<now()",
            (user_id,),
        ).fetchone()
        if not row:
            return False
        # Archive in the same transaction: a failed Telegram removal rolls this back.
        c.execute("""INSERT INTO recently_expired(expires_at,user_id,name)
                     SELECT %s,%s,%s WHERE %s >= now()-interval '7 days'
                     ON CONFLICT(expires_at,user_id) DO NOTHING""",
                  (row[1],user_id,row[0],row[1]))
        await remove_from_channel(bot, user_id)
        c.execute("DELETE FROM subscriptions WHERE user_id=%s", (user_id,))
        c.execute("DELETE FROM pending_subscriptions WHERE user_id=%s", (user_id,))
        return True


def backup_daily():
    """One daily internal recovery snapshot, before destructive expiry work."""
    day = datetime.now(TZ).date()
    with db() as c, c.transaction():
        c.execute(
            """INSERT INTO subscription_backups(backup_date,payload) VALUES (%s,
            jsonb_build_object('subscriptions',COALESCE((SELECT jsonb_agg(to_jsonb(s)) FROM subscriptions s),'[]'::jsonb),
            'pending',COALESCE((SELECT jsonb_agg(to_jsonb(p)) FROM pending_subscriptions p),'[]'::jsonb)))
            ON CONFLICT(backup_date) DO NOTHING""",
            (day,),
        )
        c.execute(
            "DELETE FROM subscription_backups WHERE backup_date < %s - %s",
            (day, BACKUP_DAYS - 1),
        )
        c.execute("DELETE FROM recently_expired WHERE expires_at < now()-interval '7 days'")
        # Old confirmation records are non-sensitive expiry metadata, not subscriber data.
        c.execute(
            "DELETE FROM removal_requests WHERE created_at < now()-interval '1 day'"
        )


def latest_backup():
    with db() as c:
        return c.execute(
            "SELECT backup_date,payload FROM subscription_backups ORDER BY backup_date DESC LIMIT 1"
        ).fetchone()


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
        return c.execute("""SELECT user_id, name FROM subscriptions
               WHERE expires_at IS NOT NULL AND expires_at < now()""").fetchall()


def recently_expired_page(page):
    """Read-only 7-day expiry history, scoped by the existing channel database."""
    with db() as c:
        total = c.execute("""SELECT count(*) FROM recently_expired
                             WHERE expires_at >= now()-interval '7 days'""").fetchone()[0]
        page = min(max(page,0),max(0,(total-1)//PAGE_SIZE))
        rows = c.execute("""SELECT user_id,name,expires_at FROM recently_expired
                            WHERE expires_at >= now()-interval '7 days'
                            ORDER BY expires_at DESC,user_id
                            LIMIT %s OFFSET %s""",(PAGE_SIZE,page*PAGE_SIZE)).fetchall()
        return rows,total


def all_users():
    """Every subscriber, soonest expiry first, lifetime last."""
    with db() as c:
        return c.execute("""SELECT user_id, name, expires_at FROM subscriptions
               ORDER BY expires_at NULLS LAST, user_id""").fetchall()


def users_page(page: int):
    """One page of subscribers plus the total count."""
    with db() as c:
        total = c.execute("SELECT count(*) FROM subscriptions").fetchone()[0]
        page = min(max(page, 0), max(0, (total - 1) // PAGE_SIZE))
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


def stats(include_pending=False):
    with db() as c:
        counts = c.execute("""SELECT
                 count(*),
                 count(*) FILTER (WHERE expires_at IS NULL),
                 count(*) FILTER (WHERE expires_at IS NOT NULL AND expires_at >= now()),
                 count(*) FILTER (WHERE expires_at >= now()
                                  AND expires_at < now() + interval '7 days'),
                 count(*) FILTER (WHERE expires_at < now()),
                 (SELECT count(*) FROM pending_subscriptions)
               FROM subscriptions""").fetchone()
        return counts if include_pending else counts[:5]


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


def renewal_text(name, exp, channel):
    expired = exp < datetime.now(timezone.utc)
    status = "has expired" if expired else "is due to expire"
    return (
        f"Hello {plain_name(name)},\n\n"
        f"Your subscription to {channel} {status}.\n"
        f"Expiry: {fmt(exp)} ({TZ.key})\n\n"
        "Please renew your subscription to continue accessing the channel. "
        "Contact the channel admin to renew. Thank you!"
    )


def receipt_text(name, exp) -> str:
    plan = "Lifetime" if exp is None else "Timed"
    date = (
        "Never (Lifetime)" if exp is None else exp.astimezone(TZ).strftime("%d %b %Y")
    )
    try:
        return RECEIPT_TEXT.format(name=plain_name(name), plan=plan, date=date)
    except Exception:
        return f"Hi {plain_name(name)}, your subscription is active. Expiry: {date}. Thank you!"


RECEIPT_CTA = "Start our official membership bot for subscription details, renewals, reminders and channel updates"


def receipt_block(channel,plan,start,expiry,name):
    # Shared visible field set for both admin and member receipts.
    uname=username_of(name)
    display_name=f"@{uname}" if uname else " ".join(plain_name(name).split())
    return "\n".join(["Subscription Receipt 🧾",f"Channel: {channel}",f"Name: {display_name}",
          f"Plan: {plan}",f"Start: {member_receipt_date(start) if start is not None else 'Not recorded'}",
          f"Expiry: {member_receipt_date(expiry)}"])


def receipt_plaintext(body,bot_username):
    if not isinstance(bot_username,str) or not re.fullmatch(r"[A-Za-z0-9_]+",bot_username):
        raise RuntimeError("Bot username unavailable")
    return f"{body}\n\n{RECEIPT_CTA}:\nhttps://t.me/{bot_username}?start=membership_updates"


def receipt_html(plain):
    body,marker,link=plain.rpartition(f"\n\n{RECEIPT_CTA}:\n")
    if not marker or not re.fullmatch(r"https://t\.me/[A-Za-z0-9_]+\?start=membership_updates",link):
        raise ValueError("Invalid receipt link")
    return (html.escape(body)+f"\n\n{RECEIPT_CTA}: "
            f'<a href="{link}">Start Charon Bot</a>')


def detailed_receipt(channel, plan, assigned, start, expiry, name, bot_username):
    # assigned retained in the signature for existing callers, never displayed.
    return receipt_plaintext(receipt_block(channel,plan,start,expiry,name),bot_username)


_channel_title = None
_extra_channel_titles = {}


async def channel_title(bot):
    global _channel_title
    now = time.monotonic()
    cid = active_channel()
    cached = _channel_title if cid == CHANNEL_ID else _extra_channel_titles.get(cid)
    if cached and now - cached[0] < 300:
        return cached[1]
    chat = await bot.get_chat(cid)
    if not chat.title:
        raise RuntimeError("Channel title unavailable")
    if cid == CHANNEL_ID:
        _channel_title = (now, chat.title)
    else:
        _extra_channel_titles[cid] = (now, chat.title)
    return chat.title


def compact_receipt(text):
    # Compress only exact known single receipt fields; never truncate data/link.
    body,marker,link=text.rpartition(f"\n\n{RECEIPT_CTA}:\n")
    lines=body.splitlines()
    if not marker or not lines or lines[0]!="Subscription Receipt 🧾":
        return None
    if not re.fullmatch(r"https://t\.me/[A-Za-z0-9_]+\?start=membership_updates",link):
        return None
    fields=[]
    for key in ("Channel","Name","Plan","Start","Expiry"):
        matches=[line for line in lines if line.startswith(key+": ")]
        if len(matches)!=1:
            return None
        fields.append(matches[0])
    if len(lines)!=6:
        return None
    def short_date(line):
        label,value=line.split(": ",1)
        if value in ("Lifetime","Not recorded"):
            return line
        tz="IST" if TZ.key=="Asia/Kolkata" else TZ.key
        if not value.endswith(" "+tz):
            return None
        try:
            date=datetime.strptime(value[:-len(tz)-1],"%d %b %Y, %I:%M %p")
        except ValueError:
            return None
        return f"{label}: {date:%Y-%m-%d %H:%M} {tz}"
    dates=[short_date(line) for line in fields[3:]]
    if any(line is None for line in dates):
        return None
    content="\n".join(fields[:3]+dates)
    compact=f"Subscription Receipt 🧾\n{content}\nStart bot: renewals, reminders & channel updates\n{link}"
    if len(compact)>256:
        compact=f"Receipt\n{content}\nStart bot: reminders & channel updates\n{link}"
    return compact if 1<=len(compact)<=256 else None


def receipt_buttons(uid, name, text, copy_label="Copy receipt"):
    rows = []
    if 1 <= len(text) <= 256:
        rows.append([scoped_button(copy_label, api_kwargs={"copy_text":{"text":text}})])
    elif copy_label=="Copy receipt":
        compact=compact_receipt(text)
        if compact:
            rows.append([scoped_button("Copy compact receipt",api_kwargs={"copy_text":{"text":compact}})])
    rows.append([chat_button("Open user chat", uid, name, text)])
    return InlineKeyboardMarkup(rows)


async def prepare_receipt(bot, uid, token):
    """Read exact saved receipt data; only the admin sends the message."""
    title = await channel_title(bot)
    with db() as c:
        row = c.execute("""SELECT created_at,receipt_plan,receipt_start,receipt_expiry
                           FROM subscription_actions WHERE action_id=%s AND user_id=%s""",
                        (token, uid)).fetchone()
        if not row or not row[1]:
            return "unavailable", None, None
        assigned, plan, start, expiry = row
        current = c.execute("SELECT name,expires_at FROM subscriptions WHERE user_id=%s",(uid,)).fetchone()
        if not current or current[1] != expiry:
            return "changed", None, None
        name = current[0] or str(uid)
        # PTB initializes the bot identity via getMe before handling updates.
        username = bot.username
        if not isinstance(username, str) or not re.fullmatch(r"[A-Za-z0-9_]+", username):
            raise RuntimeError("Bot username unavailable")
        return "ready", detailed_receipt(title,plan,assigned,start,expiry,name,username), name


def chat_button(label: str, uid: int, name, text: str) -> InlineKeyboardButton:
    """Button that opens the user's chat with `text` pre-typed (sent from the owner's own account)."""
    uname = username_of(name)
    if uname:
        return scoped_button(
            label, url=f"https://t.me/{uname}?text={quote(text, safe='')}"
        )
    return scoped_button("Open user profile", url=f"tg://user?id={uid}")


async def remove_from_channel(bot, user_id: int):
    """Kick, then unban so the user can rejoin later via a new link."""
    await bot.ban_chat_member(active_channel(), user_id)
    await bot.unban_chat_member(active_channel(), user_id, only_if_banned=True)


async def notify_admins(bot, text: str, markup=None, parse_mode=None):
    delivered = 0
    for aid in ADMIN_IDS:
        try:
            await bot.send_message(
                aid, scoped_text(text), reply_markup=markup, parse_mode=parse_mode
            )
            delivered += 1
        except Exception as e:
            print(f"admin notification failed: {type(e).__name__}")
    return delivered


async def send_expiry_alerts(bot, rows):
    """One separate message per expiring user, with renewal text + buttons."""
    title = await channel_title(bot) if rows else ""
    for uid, name, exp in rows:
        text = renewal_text(name, exp, title)
        msg = (
            f"<b>Expiring</b>\n{html.escape(name or str(uid))}\n"
            f"ID: <code>{uid}</code>\nExpires: {fmt(exp)}\n\n"
            f"<b>Renewal message:</b>\n<code>{html.escape(text)}</code>"
        )
        msg = scoped_text(msg)
        via_bot = scoped_button("Send renewal reminder", callback_data=f"r:{uid}")
        uname = username_of(name)
        if uname:
            open_btn = scoped_button(
                "Open chat with message",
                url=f"https://t.me/{uname}?text={quote(text, safe='')}",
            )
        else:
            open_btn = scoped_button("Open chat", url=f"tg://user?id={uid}")
        full = InlineKeyboardMarkup([[open_btn], [via_bot]])
        basic = InlineKeyboardMarkup([[via_bot]])
        for aid in ADMIN_IDS:
            try:
                await bot.send_message(aid, msg, reply_markup=full, parse_mode="HTML")
            except Exception as e:
                print(f"expiry alert failed, retrying without link: {type(e).__name__}")
                try:
                    await bot.send_message(
                        aid, msg, reply_markup=basic, parse_mode="HTML"
                    )
                except Exception as e2:
                    print(f"expiry alert failed: {type(e2).__name__}")


def is_admin(update: Update) -> bool:
    return bool(
        update.effective_user
        and update.effective_user.id in ADMIN_IDS
        and update.effective_chat
        and update.effective_chat.type == "private"
    )


# ------------------------------------------------- dashboard & member administration


def menu():
    channels = [[
        scoped_button(("✓ " if active_channel() == CHANNEL_ID else "") + "Channel 1", callback_data="c:1"),
        scoped_button(("✓ " if active_channel() == SECOND_CHANNEL_ID else "") + "Channel 2", callback_data="c:2"),
    ]] if SECOND_CHANNEL_ID else []
    return InlineKeyboardMarkup(
        channels + [
            [
                scoped_button("📊 Dashboard", callback_data="d:stats"),
                scoped_button("👥 Subscribers", callback_data="p:0"),
            ],
            [
                scoped_button("🕒 Pending approvals", callback_data="n:0"),
                scoped_button("⏳ Expiring soon", callback_data="d:expiring"),
            ],
            [scoped_button("🕘 Recently expired", callback_data="e:0"),
             InlineKeyboardButton("📢 Broadcast", callback_data="b:help")],
            [scoped_button("👤 Bot Users", callback_data="d:botusers:0")],
            [
                scoped_button("➕ Add / renew", callback_data="d:add"),
                scoped_button("🔎 Find", callback_data="d:find"),
            ],
            [
                scoped_button("💾 Backups", callback_data="d:backup"),
                scoped_button("⚙️ Settings", callback_data="d:settings"),
            ],
        ]
    )


def back():
    return scoped_button("🏠 Menu", callback_data="d:home")


def plan_buttons(uid, token):
    return InlineKeyboardMarkup(
        [
            [
                scoped_button(label, callback_data=f"s:{uid}:{plan}:{token}")
                for label, plan in (
                    ("1 Month", "M1"),
                    ("3 Months", "M3"),
                    ("6 Months", "M6"),
                )
            ],
            [
                scoped_button("Lifetime", callback_data=f"s:{uid}:L:{token}"),
                scoped_button("Remove now", callback_data=f"k:{uid}:{token}"),
            ],
        ]
    )


def dashboard_text():
    total, life, timed, week, expired, pending = stats(include_pending=True)
    return (
        "📊 Subscription dashboard\n\n"
        f"Total: {total}\nLifetime: {life}\nActive (timed): {timed}\n"
        f"Expiring in 7 days: {week}\nExpired, waiting for removal: {expired}\n"
        f"Pending approvals: {pending}\n\nChoose an action below."
    )


async def render(message, text, markup=None, edit=False, **kwargs):
    text = scoped_text(text)
    if SECOND_CHANNEL_ID and active_channel() == SECOND_CHANNEL_ID:
        # Instructions refer to explicit secondary-channel command aliases.
        text = re.sub(r"/(add|find|expiring|revoke)(?![\w])", r"/\g<1>2", text)
    if edit:
        from telegram.error import BadRequest

        try:
            await message.edit_text(text, reply_markup=markup, **kwargs)
        except BadRequest as e:
            reason = str(e).lower()
            if "message is not modified" in reason:
                return
            if "message can't be edited" in reason or "message to edit not found" in reason:
                await message.reply_text(text,reply_markup=markup, **kwargs)
                return
            raise
    else:
        await message.reply_text(text, reply_markup=markup, **kwargs)


async def report_failure(kind, error):
    # Don't expose tokens, connection strings, SQL details, or user messages.
    now = time.monotonic()
    code = ""
    if isinstance(error, BadRequest):
        reason = str(error).lower()
        for marker in ("query is too old", "query id is invalid", "button_user_invalid",
                       "button_url_invalid", "message can't be edited", "message to edit not found",
                       "chat not found", "message is not modified"):
            if marker in reason:
                code = f" ({marker})"
                break
    print(f"{kind} failed: {type(error).__name__}{code}")
    if now - _last_alert.get(kind, -1e9) < 300:
        return
    _last_alert[kind] = now
    try:
        from telegram import Bot

        async with Bot(BOT_TOKEN) as bot:
            await notify_admins(
                bot,
                f"⚠️ {kind} failed ({type(error).__name__}). Check Vercel runtime logs.",
            )
    except Exception as e:
        print(f"failure alert unavailable: {type(e).__name__}")


_last_alert = {}


async def on_join(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    cm = update.chat_member
    if cm is None or cm.chat.id not in CHANNEL_IDS:
        return
    scope = _channel_scope.set(cm.chat.id)
    try:
        await on_join_scoped(update, ctx)
    finally:
        _channel_scope.reset(scope)


async def on_join_scoped(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    cm = update.chat_member
    old, new = cm.old_chat_member.status, cm.new_chat_member.status
    user = cm.new_chat_member.user
    if user.is_bot or user.id in ADMIN_IDS:
        return
    if new in ("left", "kicked"):
        # Preserve subscription history; an unassigned member who left no longer needs approval.
        clear_pending(user.id)
        return
    if not (old in ("left", "kicked") and new == "member"):
        return
    name = display_name(user)
    token, notified, is_pending = record_pending(user.id, name)
    if not is_pending or notified:
        return
    text = f"🆕 New member joined\n\nChannel: {getattr(cm.chat, 'title', None) or cm.chat.id}\n{name}\nID: {user.id}\n\nChoose their subscription duration."
    if await notify_admins(ctx.bot, text, plan_buttons(user.id, token)):
        pending_notified(user.id, token)
    else:
        raise RuntimeError("Join notification could not be delivered")


async def pending_page_ui(message, page=0, edit=False):
    rows, total, page = pending_page(page)
    text = f"🕒 Pending approvals ({total})\n\n"
    buttons = []
    for uid, name, joined, token in rows:
        text += f"• {name[:100]} — since {fmt(joined)}\n"
        buttons.append(
            [scoped_button(f"Review {name[:34]}", callback_data=f"u:{uid}")]
        )
    if not rows:
        text += "Nobody is waiting for approval."
    nav = []
    if page > 0:
        nav.append(scoped_button("‹ Previous", callback_data=f"n:{page-1}"))
    if (page + 1) * PAGE_SIZE < total:
        nav.append(scoped_button("Next ›", callback_data=f"n:{page+1}"))
    if nav:
        buttons.append(nav)
    buttons.append([back()])
    await render(message, text, InlineKeyboardMarkup(buttons), edit)


async def send_pending_reminder(bot):
    rows, total, _ = pending_page(0)
    if not total:
        return 0
    buttons = [
        [scoped_button(f"Review {name[:34]}", callback_data=f"u:{uid}")]
        for uid, name, _, _ in rows
    ]
    buttons.append([scoped_button("All pending approvals", callback_data="n:0")])
    delivered = await notify_admins(
        bot,
        f"🕒 Reminder: {total} channel member(s) still need a subscription decision.",
        InlineKeyboardMarkup(buttons),
    )
    if not delivered:
        raise RuntimeError("Pending reminder could not be delivered")
    return total


async def show_subscriber(message, uid, edit=False):
    row, pending = member_records(uid)
    if pending:
        name, joined, token = pending
        text = f"🕒 Pending approval\n{name[:180]}\nID: {uid}\nJoined: {fmt(joined)}"
        if row:
            text += f"\nPrevious expiry: {fmt(row[1])}"
    elif row:
        name, exp, label = row
        token = new_action()
        status = (
            "Lifetime"
            if exp is None
            else ("Active" if exp >= datetime.now(timezone.utc) else "Expired")
        )
        text = f"👤 {str(name or uid)[:180]}\nID: {uid}\nStatus: {status}\nPlan: {label or ('Lifetime' if exp is None else 'Timed')}\nExpiry: {fmt(exp)}"
    else:
        name = str(uid)
        token = new_action()
        text = f"👤 ID: {uid}\nNo subscription recorded. Select a plan to add this member manually."
    await render(message, text, plan_buttons(uid, token), edit)


async def show_renewal_reminder(message, bot, uid):
    row = get_row(uid)
    if not row or row[1] is None:
        await render(message,"No timed subscription found.",InlineKeyboardMarkup([[back()]]),True)
        return
    name,expiry = row
    text = renewal_text(name or str(uid),expiry,await channel_title(bot))
    controls = receipt_buttons(uid,name or str(uid),text,copy_label="Copy reminder")
    copy_rows = list(controls.inline_keyboard[:-1])
    profile_row = controls.inline_keyboard[-1]
    rows = [*copy_rows, profile_row, [back()]]
    try:
        await render(message,text,InlineKeyboardMarkup(rows),True)
        return
    except BadRequest:
        # A rejected button must not discard every available control.
        if copy_rows:
            try:
                await render(message,text,InlineKeyboardMarkup([profile_row,[back()]]),True)
                return
            except BadRequest:
                pass
        # Telegram may reject a numeric profile link due to privacy settings.
        fallback_text = f"{text}\n\nSubscriber ID: {uid}\nTelegram could not open this profile or chat directly."
        if copy_rows:
            try:
                await render(message,fallback_text,InlineKeyboardMarkup([*copy_rows,[back()]]),True)
                return
            except BadRequest:
                pass
        await render(message,fallback_text,InlineKeyboardMarkup([[back()]]),True)


async def direct_remove(message, bot, uid, token, edit=False):
    removed = await remove_now(bot, uid, token)
    text = (f"✅ Removed member {uid}." if removed
            else f"No active or pending record for {uid}, or already handled.")
    await render(message, text, None, edit)


async def answer_callback(q, *args, **kwargs):
    try:
        await q.answer(*args, **kwargs)
    except BadRequest as e:
        reason = str(e).lower()
        if any(x in reason for x in ("query is too old", "query id is invalid", "query_id_invalid")):
            print("callback acknowledgement expired; continuing safely")
            return
        raise


async def on_button(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_admin(update):
        await answer_callback(q, "Not allowed", show_alert=True)
        return
    data = q.data
    cid = CHANNEL_ID
    if data.startswith("2|"):
        if not SECOND_CHANNEL_ID:
            await answer_callback(q, "Channel not configured", show_alert=True)
            return
        cid, data = SECOND_CHANNEL_ID, data[2:]
    if data.startswith("c:"):
        if data == "c:1":
            cid = CHANNEL_ID
        elif data == "c:2" and SECOND_CHANNEL_ID:
            cid = SECOND_CHANNEL_ID
        else:
            await answer_callback(q, "Channel unavailable", show_alert=True)
            return
        data = "d:home"
    scope = _channel_scope.set(cid)
    try:
        await answer_callback(q)
        await on_button_scoped(update, ctx, data)
    finally:
        _channel_scope.reset(scope)


async def on_button_scoped(update, ctx, data):
    q = update.callback_query
    parts = data.split(":")
    action = parts[0]
    if action == "d":
        view = parts[1]
        if view in ("home", "stats"):
            await render(q.message, dashboard_text(), menu(), True)
        elif view == "botusers":
            page = int(parts[2]) if len(parts)==3 and parts[2].isdigit() else 0
            await send_bot_users_page(q.message,page)
        elif view == "expiring":
            rows = expiring_soon(7)
            text = f"⏳ Expiring within 7 days ({len(rows)})\n\n"
            for uid, name, exp in rows[:PAGE_SIZE]:
                text += f"{str(name or uid)[:100]} — {fmt(exp)}\n"
            buttons = [
                [
                    scoped_button(
                        f"Remind {str(name or uid)[:34]}", callback_data=f"w:{uid}"
                    )
                ]
                for uid, name, _ in rows[:PAGE_SIZE]
            ]
            if len(rows) > PAGE_SIZE:
                text += "\nUse /expiring 7 for all upcoming expirations."
            if not rows:
                text += "No upcoming expirations."
            buttons.append([back()])
            await render(q.message, text, InlineKeyboardMarkup(buttons), True)
        elif view == "add":
            await render(
                q.message,
                "➕ Add or renew\n\nFind an existing subscriber using /find <name or ID>, or enter /add <Telegram user ID> to choose a plan with buttons.\nExample: /add 123456789",
                InlineKeyboardMarkup([[back()]]),
                True,
            )
        elif view == "find":
            await render(
                q.message,
                "🔎 Search subscribers\n\nType /find followed by a name, username or Telegram user ID.",
                InlineKeyboardMarkup([[back()]]),
                True,
            )
        elif view == "settings":
            await render(
                q.message,
                f"⚙️ Settings\n\nTime zone: {TZ.key}\nDaily expiry check: 00:00 UTC\nPending approvals: daily reminder\nBackups: {BACKUP_DAYS} daily internal snapshots\nPayment integration: off\n\nDeployment settings are managed in Vercel.",
                InlineKeyboardMarkup([[back()]]),
                True,
            )
        elif view == "backup":
            snapshot = latest_backup()
            status = (
                f"Last snapshot: {snapshot[0]}"
                if snapshot
                else "First daily snapshot not created yet."
            )
            await render(
                q.message,
                f"💾 Backups\n\n{status}\nDaily snapshots retained for {BACKUP_DAYS} days inside this bot’s database. Export a copy separately for disaster recovery.",
                InlineKeyboardMarkup(
                    [
                        [
                            scoped_button(
                                "Export current CSV", callback_data="d:export"
                            )
                        ],
                        [
                            scoped_button(
                                "Download last snapshot", callback_data="d:snapshot"
                            )
                        ],
                        [back()],
                    ]
                ),
                True,
            )
        elif view == "export":
            await export_message(q.message)
        elif view == "snapshot":
            snapshot = latest_backup()
            if not snapshot:
                await q.message.reply_text("No daily snapshot yet.")
            else:
                payload = io.BytesIO(
                    json.dumps(
                        snapshot[1], ensure_ascii=False, default=str, indent=2
                    ).encode()
                )
                payload.name = f"subscription-backup-{snapshot[0]}.json"
                await q.message.reply_document(
                    payload, caption=f"Daily snapshot: {snapshot[0]}"
                )
        return
    if action == "p":
        await send_list_page(q.message, int(parts[1]), edit=True)
        return
    if action == "e":
        await send_recent_expiry_page(q.message,int(parts[1]))
        return
    if action == "n":
        await pending_page_ui(q.message, int(parts[1]), edit=True)
        return
    uid = int(parts[1])
    if action == "t":
        result, receipt, name = await prepare_receipt(ctx.bot, uid, ":".join(parts[2:]))
        if result == "ready":
            markup=receipt_buttons(uid,name,receipt)
            copy_rows=list(markup.inline_keyboard[:-1])
            display=receipt_html(receipt)
            options={"parse_mode":"HTML","disable_web_page_preview":True}
            if copy_rows:
                help_text="Receipt ready. Use the copy button or open the user's chat to send it from your own Telegram account."
            else:
                help_text="Receipt ready. The full text for manual copying is provided below."
            await q.message.reply_text(help_text)
            try:
                await q.message.reply_text(display,reply_markup=markup,**options)
            except BadRequest:
                # A privacy-rejected profile link must not discard a valid copy button.
                if copy_rows:
                    try:
                        await q.message.reply_text(display,reply_markup=InlineKeyboardMarkup(copy_rows),**options)
                        return
                    except BadRequest:
                        pass
                await q.message.reply_text(display,**options)
                copy_rows=[]
            if not copy_rows:
                # A long press on rendered HTML may drop the hidden link;
                # offer the exact plaintext only when the copy button cannot fit/work.
                await q.message.reply_text("Copy the following plaintext receipt manually (includes the bot link):")
                await q.message.reply_text(receipt,disable_web_page_preview=True)
        else:
            await q.message.reply_text("This receipt is no longer available. Open the current subscription first.")
        return
    if action == "w":
        await show_renewal_reminder(q.message,ctx.bot,uid)
        return
    if action == "u":
        await show_subscriber(q.message, uid, True)
        return
    if action == "k":
        intent = parts[2] if len(parts) > 2 else f"{q.message.chat_id}:{q.message.message_id}"
        await direct_remove(q.message, ctx.bot, uid, f"remove:{uid}:{intent}", True)
        return
    if action == "x":
        if await confirm_removal(ctx.bot, uid, parts[2]):
            await render(q.message, f"✅ Removed member {uid}.", menu(), True)
        else:
            await render(
                q.message,
                "Confirmation expired or the record changed. No one was removed.",
                menu(),
                True,
            )
        return
    if action == "s":
        row, pending = member_records(uid)
        name = (pending[0] if pending else row[0] if row else None)
        if not name:
            try:
                member = await ctx.bot.get_chat_member(active_channel(), uid)
                name = display_name(member.user)
            except Exception:
                name = str(uid)
        # All copies of a new plan prompt have the same random ID. Legacy buttons
        # share one deterministic per-message intent, preventing double taps.
        token = (
            parts[3]
            if len(parts) == 4
            else f"legacy:{q.message.chat_id}:{q.message.message_id}:{uid}"
        )
        applied, exp, label = apply_plan(uid, name, parts[2], token)
        if not applied:
            rows = [[back()]]
            receipt_data = f"t:{uid}:{token}"
            if label == "Already handled" and len(receipt_data.encode()) <= 64:
                rows.insert(0,[scoped_button("Prepare receipt",callback_data=receipt_data)])
            await render(q.message, f"ℹ️ {label}. No duplicate renewal was applied.",
                         InlineKeyboardMarkup(rows), True)
            return
        receipt_data = f"t:{uid}:{token}"
        rows = [[scoped_button("Prepare receipt", callback_data=receipt_data)]] if len(receipt_data.encode()) <= 64 else []
        rows.append([scoped_button("View member", callback_data=f"u:{uid}"),back()])
        await render(
            q.message,
            f"✅ Saved: {name[:180]} (ID {uid})\nPlan: {label}\nExpiry: {fmt(exp)}",
            InlineKeyboardMarkup(rows),
            True,
        )
    elif action == "r":
        row = get_row(uid)
        if not row or row[1] is None:
            await q.message.reply_text(f"{uid}: no timed subscription found.")
            return
        name = row[0] or str(uid)
        text = renewal_text(name,row[1],await channel_title(ctx.bot))
        try:
            await ctx.bot.send_message(uid,text)
            await q.message.reply_text("✅ Renewal reminder sent.")
        except (Forbidden, BadRequest) as e:
            if isinstance(e,BadRequest) and not any(x in str(e).lower() for x in ("chat not found","user is deactivated")):
                raise
            fallback = "Telegram doesn't allow this bot to DM this user yet. You can copy and send the reminder yourself.\n\n"+text
            try:
                await q.message.reply_text(fallback,reply_markup=receipt_buttons(uid,name,text))
            except BadRequest:
                await q.message.reply_text(fallback)


ADMIN_COMMANDS = [
    BotCommand("start","Open subscription dashboard"),
    BotCommand("stats","Show subscription statistics"),
    BotCommand("list","List subscribers"),
    BotCommand("pending","Review pending approvals"),
    BotCommand("expiring","View upcoming expirations"),
    BotCommand("find","Find a subscriber"),
    BotCommand("add","Add or renew a subscription"),
    BotCommand("revoke","Remove a subscriber now"),
    BotCommand("export","Export subscriber records"),
    BotCommand("broadcast","Reply to a message to broadcast"),
    BotCommand("setrenewalcontact","Set renewal contact username"),
]
_command_menu_cache = {}


async def ensure_command_menu(bot, admin_id):
    now = time.monotonic()
    if now - _command_menu_cache.get(admin_id,-1e9) < 3600:
        return
    try:
        await asyncio.gather(
            bot.set_my_commands(ADMIN_COMMANDS + ([BotCommand(c.command + "2", c.description + " (Channel 2)") for c in ADMIN_COMMANDS if c.command not in ("start","broadcast","setrenewalcontact")] if SECOND_CHANNEL_ID else []),scope=BotCommandScopeChat(admin_id)),
            bot.set_my_commands([BotCommand("start","Start the bot")],scope=BotCommandScopeDefault()),
        )
        _command_menu_cache[admin_id] = now
    except Exception as e:
        print(f"command menu registration failed: {type(e).__name__}")


async def start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if is_admin(update):
        await update.message.reply_text(
            ("👋 Subscription manager\n\nChoose Channel 1 (original) or Channel 2 (new).\n"
             "Existing commands target Channel 1; add 2 to a command for Channel 2, e.g. /add2 or /find2."
             if SECOND_CHANNEL_ID else "👋 Subscription manager\n\nChoose an admin action. Existing slash commands still work."),
            reply_markup=menu(),
        )
        await ensure_command_menu(ctx.bot, update.effective_chat.id)
    elif private_member(update):
        user = update.effective_user
        # Only the disclosed receipt button supplies this affirmative opt-in for
        # announcements; ordinary starts never enroll users in promotions.
        record_private_start(user.id, ctx.args == ["membership_updates"])
        await update.message.reply_text(
            member_welcome(user),
            reply_markup=member_menu(user.id),
        )
        await ensure_member_commands(ctx.bot,user.id)


async def stats_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if is_admin(update):
        await render(update.message, dashboard_text(), menu())


async def find_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    term = " ".join(ctx.args).strip().lstrip("@")
    if not term:
        await update.message.reply_text("Usage: /find <name, username or id>")
        return
    rows = find_users(term)
    if not rows:
        await update.message.reply_text(f"No subscriber found for '{term}'.")
        return
    if len(rows) == 1:
        await show_subscriber(update.message, rows[0][0])
        return
    buttons = [
        [scoped_button(f"{str(name or uid)[:34]}", callback_data=f"u:{uid}")]
        for uid, name, _ in rows[:20]
    ]
    buttons.append([back()])
    await render(
        update.message,
        f"🔎 {len(rows)} matching subscribers",
        InlineKeyboardMarkup(buttons),
    )


async def send_list_page(message, page: int, edit: bool = False):
    rows, total = users_page(page)
    pages = max(1, -(-total // PAGE_SIZE))
    page = min(max(page, 0), pages - 1)
    text = f"👥 Subscribers ({total})\nPage {page+1}/{pages}\n\n"
    buttons = []
    for uid, name, exp in rows:
        text += f"• {str(name or uid)[:100]} — {fmt(exp)}\n"
        buttons.append(
            [
                scoped_button(
                    f"View {str(name or uid)[:34]}", callback_data=f"u:{uid}"
                )
            ]
        )
    if not rows:
        text += "No subscribers yet."
    nav = []
    if page > 0:
        nav.append(scoped_button("‹ Previous", callback_data=f"p:{page-1}"))
    if page < pages - 1:
        nav.append(scoped_button("Next ›", callback_data=f"p:{page+1}"))
    if nav:
        buttons.append(nav)
    buttons.append([back()])
    await render(message, text, InlineKeyboardMarkup(buttons), edit)


async def send_recent_expiry_page(message,page):
    rows,total = recently_expired_page(page)
    pages = max(1,-(-total//PAGE_SIZE))
    page = min(max(page,0),pages-1)
    text = f"🕘 Recently expired — last 7 days ({total})\nPage {page+1}/{pages}\n\n"
    for uid,name,expiry in rows:
        text += f"• {str(name or uid)[:100]}\nID: {uid} — Expired: {fmt(expiry)}\n\n"
    if not rows:
        text += "No recorded expirations in the last 7 days. History starts with this update."
    nav = []
    if page > 0:
        nav.append(scoped_button("‹ Previous",callback_data=f"e:{page-1}"))
    if page < pages - 1:
        nav.append(scoped_button("Next ›",callback_data=f"e:{page+1}"))
    await render(message,text,InlineKeyboardMarkup(([nav] if nav else [])+[[back()]]),True)


async def list_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if is_admin(update):
        await send_list_page(update.message, 0)


async def export_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if is_admin(update):
        await export_message(update.message)


def csv_safe(value):
    value = value or ""
    return "'" + value if value.lstrip()[:1] in ("=", "+", "-", "@") else value


async def export_message(message):
    rows = all_users()
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["user_id", "name", "expires_at_utc", "plan"])
    for uid, name, exp in rows:
        w.writerow(
            [
                uid,
                csv_safe(name),
                "" if exp is None else exp.isoformat(),
                "lifetime" if exp is None else "timed",
            ]
        )
    data = io.BytesIO(buf.getvalue().encode("utf-8"))
    data.name = f"subscribers_{datetime.now(TZ).strftime('%Y%m%d')}.csv"
    life = sum(1 for _, _, e in rows if e is None)
    await message.reply_document(
        data,
        caption=f"Total: {len(rows)} | Lifetime: {life} | Timed: {len(rows) - life}",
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
        await update.message.reply_text(
            f"No subscriptions expiring in the next {days} day(s)."
        )
        return
    await send_expiry_alerts(ctx.bot, rows)


async def add_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    try:
        uid = int(ctx.args[0])
        if uid <= 0 or uid > 2**63 - 1:
            raise ValueError()
        if len(ctx.args) == 1:
            await show_subscriber(update.message, uid)
            return
        row = get_row(uid)
        name = (row[0] or str(uid)) if row else str(uid)
        applied, exp, label = apply_plan(
            uid, name, ctx.args[1], f"command:{update.update_id}"
        )
        await update.message.reply_text(
            f"{uid}: {label}. Expiry: {fmt(exp)}" if applied else f"{uid}: {label}."
        )
    except (ValueError, IndexError):
        await update.message.reply_text("Usage: /add <user_id> [1m|3m|6m|life|days]")


async def revoke_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    try:
        uid = int(ctx.args[0])
        if uid <= 0 or uid > 2**63 - 1:
            raise ValueError()
    except (IndexError, ValueError):
        await update.message.reply_text("Usage: /revoke <user_id>")
        return
    await direct_remove(update.message, ctx.bot, uid, f"remove-command:{update.update_id}")


async def pending_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if is_admin(update):
        await pending_page_ui(update.message)


async def capture_processing_error(update, ctx):
    ctx.application.bot_data.setdefault("processing_errors", []).append(ctx.error)


_bot_identity = None


class CachedIdentityBot(ExtBot):
    async def get_me(self, **kwargs):
        global _bot_identity
        now = time.monotonic()
        if (not self._initialized and _bot_identity and
                _bot_identity[0] == self.token and now - _bot_identity[1] < 300):
            self._bot_user = User.de_json(_bot_identity[2], self)
            return self._bot_user
        user = await super().get_me(**kwargs)
        _bot_identity = (self.token, now, user.to_dict())
        return user


def second_channel_command(handler):
    async def scoped(update, ctx):
        if not SECOND_CHANNEL_ID:
            return
        scope = _channel_scope.set(SECOND_CHANNEL_ID)
        try:
            await handler(update, ctx)
        finally:
            _channel_scope.reset(scope)
    return scoped


def build_app() -> Application:
    app = Application.builder().bot(CachedIdentityBot(BOT_TOKEN)).updater(None).build()
    app.add_handler(ChatMemberHandler(on_join, ChatMemberHandler.CHAT_MEMBER))
    app.add_handler(CallbackQueryHandler(on_button, pattern=r"^(?:2\|)?[skrpdunxtwc]:"))
    app.add_handler(CallbackQueryHandler(member_button, pattern=r"^m:"))
    app.add_handler(CallbackQueryHandler(broadcast_button, pattern=r"^b:"))
    app.add_handler(CommandHandler("broadcast", broadcast_cmd))
    app.add_handler(CommandHandler("setrenewalcontact", set_renewal_contact_cmd))
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("subscribe", subscribe_cmd))
    app.add_handler(CommandHandler("reminders", reminders_cmd))
    app.add_handler(CommandHandler("stop", stop_cmd))
    app.add_handler(CommandHandler("stats", stats_cmd))
    app.add_handler(CommandHandler("find", find_cmd))
    app.add_handler(CommandHandler("list", list_cmd))
    app.add_handler(CommandHandler("export", export_cmd))
    app.add_handler(CommandHandler("expiring", expiring_cmd))
    app.add_handler(CommandHandler("add", add_cmd))
    app.add_handler(CommandHandler("revoke", revoke_cmd))
    app.add_handler(CommandHandler("pending", pending_cmd))
    if SECOND_CHANNEL_ID:
        for command, handler in (
            ("stats", stats_cmd), ("find", find_cmd), ("list", list_cmd),
            ("export", export_cmd), ("expiring", expiring_cmd), ("add", add_cmd),
            ("revoke", revoke_cmd), ("pending", pending_cmd),
        ):
            app.add_handler(CommandHandler(command + "2", second_channel_command(handler)))
    app.add_error_handler(capture_processing_error)
    return app



# ------------------------------------------------------ member self-service
# These tables are bot-wide, not per-channel subscription records.
def primary_db():
    scope = _channel_scope.set(CHANNEL_ID)
    try:
        return db()
    finally:
        _channel_scope.reset(scope)


def record_private_start(uid, receipt_opt_in=False):
    # Renewal is transactional membership service. New starts default to a
    # three-day expiry notice; old preferences (including explicit opt-outs
    # and ambiguous legacy false values) remain unchanged on repeated starts.
    with primary_db() as c:
        c.execute("""INSERT INTO public.bot_private_users
                       (user_id,announcements,reminders,started_via_receipt)
                     VALUES (%s,%s,true,%s)
                     ON CONFLICT(user_id) DO UPDATE SET blocked=false""",
                  (uid,receipt_opt_in,receipt_opt_in))


def bot_users_page(page):
    """Bot-wide list of users who actually privately started, not channel joins."""
    admins=list(ADMIN_IDS)
    with primary_db() as c:
        total,blocked,announcements,reminders=c.execute(
            """SELECT count(*),count(*) FILTER(WHERE blocked),
                      count(*) FILTER(WHERE announcements AND NOT blocked),
                      count(*) FILTER(WHERE reminders AND NOT blocked)
               FROM public.bot_private_users WHERE NOT(user_id=ANY(%s::bigint[]))""",(admins,)).fetchone()
        page=min(max(page,0),max(0,(total-1)//PAGE_SIZE))
        rows=c.execute("""SELECT user_id,started_at,blocked,announcements,reminders
                          FROM public.bot_private_users WHERE NOT(user_id=ANY(%s::bigint[]))
                          ORDER BY user_id LIMIT %s OFFSET %s""",
                       (admins,PAGE_SIZE,page*PAGE_SIZE)).fetchall()
    ids=[row[0] for row in rows]
    records=[]
    for cid in CHANNEL_IDS:
        scope=_channel_scope.set(cid)
        try:
            if ids:
                with db() as c:
                    memberships=c.execute("""SELECT v.uid,s.user_id,s.name,s.expires_at,s.plan_label,p.name
                              FROM unnest(%s::bigint[]) v(uid)
                              LEFT JOIN subscriptions s ON s.user_id=v.uid
                              LEFT JOIN pending_subscriptions p ON p.user_id=v.uid""",(ids,)).fetchall()
                    records.append({r[0]:r[1:] for r in memberships})
            else:
                records.append({})
        finally:
            _channel_scope.reset(scope)
    return (total,blocked,announcements,reminders),page,rows,records


async def send_bot_users_page(message,page=0):
    counts,page,rows,records=bot_users_page(page)
    total,blocked,announcements,reminders=counts
    pages=max(1,(total+PAGE_SIZE-1)//PAGE_SIZE)
    lines=[f"Bot Users ({total})",
           f"Recorded blocked: {blocked} | Announcements ON: {announcements} | Reminders ON: {reminders}",
           f"Page {page+1}/{pages} · private bot starts only"]
    now=datetime.now(timezone.utc)
    for uid,started,is_blocked,ann,rem in rows:
        names=[]
        states=[]
        for index,channel_records in enumerate(records,1):
            rec=channel_records.get(uid)
            member,name,expiry,plan,pending=rec if rec else (None,None,None,None,None)
            saved=name or pending
            if saved and saved not in names:
                names.append(saved)
            if member is not None:
                state="Lifetime" if expiry is None else ("Active" if expiry>now else "Expired")
                if plan and plan.lower()!=state.lower():
                    state+=f" · {str(plan)[:80]}"
            elif pending:
                state="Pending approval"
            else:
                state="No subscription recorded"
            states.append(f"Channel {index}: {state}")
        display=" / ".join(" ".join(name.split())[:100] for name in names) or "Name not recorded"
        flags="Blocked" if is_blocked else "Not known blocked"
        lines.append(f"{display}\nID: {uid} | {flags}\nStarted: {fmt(started)}\n"+
                     "\n".join(states))
    if not rows:
        lines.append("No private bot starts recorded yet.")
    buttons=[]
    nav=[]
    if page:
        nav.append(scoped_button("Previous",callback_data=f"d:botusers:{page-1}"))
    if page+1<pages:
        nav.append(scoped_button("Next",callback_data=f"d:botusers:{page+1}"))
    if nav:
        buttons.append(nav)
    buttons.append([back()])
    await render(message,"\n\n".join(lines),InlineKeyboardMarkup(buttons),True)


def member_preferences(uid):
    with primary_db() as c:
        return c.execute("""SELECT announcements,reminders FROM public.bot_private_users
                             WHERE user_id=%s AND NOT blocked""", (uid,)).fetchone()


def set_member_preference(uid, key, enabled):
    # Fixed identifiers only; use the caller ID from a private Telegram update.
    if key not in ("announcements", "reminders"):
        raise ValueError("Unknown preference")
    with primary_db() as c:
        return bool(c.execute(f"""UPDATE public.bot_private_users SET {key}=%s
                     WHERE user_id=%s AND NOT blocked RETURNING user_id""", (enabled, uid)).fetchone())


def block_private_user(uid):
    with primary_db() as c:
        c.execute("""UPDATE public.bot_private_users SET blocked=true,announcements=false,reminders=false
                     WHERE user_id=%s""", (uid,))


MEMBER_COMMANDS = [
    BotCommand("start","Open membership; 3-day expiry reminders for new starts"),
    BotCommand("subscribe","Opt in to occasional channel announcements"),
    BotCommand("reminders","Enable three-day renewal reminders"),
    BotCommand("stop","Disable announcements and renewal reminders"),
]
_member_commands_cache = {}


def private_member(update):
    user, chat = update.effective_user, update.effective_chat
    return bool(user and chat and chat.type=="private" and chat.id==user.id
                and user.id not in ADMIN_IDS)


async def ensure_member_commands(bot,uid):
    now = time.monotonic()
    if now-_member_commands_cache.get(uid,-1e9)<3600:
        return
    try:
        await bot.set_my_commands(MEMBER_COMMANDS,scope=BotCommandScopeChat(uid))
        _member_commands_cache[uid]=now
        if len(_member_commands_cache)>1000:
            _member_commands_cache.clear()
    except Exception as exc:
        print(f"member commands unavailable: {type(exc).__name__}")


async def subscribe_cmd(update,ctx):
    if not private_member(update):
        return
    if set_member_preference(update.effective_user.id,"announcements",True):
        await update.message.reply_text("Subscribed to occasional channel announcements. Use /stop to stop updates.")
    else:
        await update.message.reply_text("Please use /start first.")


async def reminders_cmd(update,ctx):
    if not private_member(update):
        return
    if set_member_preference(update.effective_user.id,"reminders",True):
        await update.message.reply_text("Three-day expiry reminders enabled. Use /stop to stop updates.")
    else:
        await update.message.reply_text("Please use /start first.")


async def stop_cmd(update,ctx):
    if not private_member(update):
        return
    with primary_db() as c:
        c.execute("""UPDATE public.bot_private_users SET announcements=false,reminders=false
                     WHERE user_id=%s""",(update.effective_user.id,))
    await update.message.reply_text("Announcements and renewal reminders are disabled. Use /subscribe or /reminders to opt in again.")


def member_welcome(user):
    return f"Welcome to Charon, {user.first_name or 'member'}.\n\nManage your membership with ease."


def member_menu(uid):
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("My Subscription",callback_data="m:details"),
         InlineKeyboardButton("Expiry Date",callback_data="m:expiry")],
        [InlineKeyboardButton("My Receipt",callback_data="m:receipt"),
         InlineKeyboardButton("Renew Plan",callback_data="m:renew")],
    ])


RENEWAL_PLANS = (("1 Month", "₹199"), ("3 Months", "₹399"),
                 ("6 Months", "₹599"), ("Lifetime", "₹1,299"))


def renewal_draft(channel, row, selection=None):
    if row is None:
        if selection is None:
            return "Hi, I want to subscribe. Please share the available plans."
        plan, price = selection
        return f"Hi, I want to subscribe.\n\nChannel: {channel}\nPlan: {plan}\nPrice: {price}"
    _, expiry, current = row
    date = expiry.astimezone(TZ).strftime("%d %b %Y") if expiry is not None else "No expiry"
    label = current or ("Lifetime" if expiry is None else "Not recorded")
    text = f"Hi, I want to renew my plan.\n\nChannel: {channel}\nCurrent Plan: {label}\nExpiry: {date}"
    if selection is not None:
        plan, price = selection
        text += f"\nRenew for: {plan}\nPrice: {price}"
    return text


def renewal_link(contact, draft):
    return f"https://t.me/{contact}?text={quote(draft,safe='')}"


async def renewal_options(bot,uid,selected=None):
    # Retrieve only the private caller's own record in each configured channel.
    # Do not redirect a dual-channel member to the wrong subscription.
    records=[]
    for index,cid in enumerate(CHANNEL_IDS):
        scope=_channel_scope.set(cid)
        try:
            row,_=member_records(uid)
            records.append((index,row))
        finally:
            _channel_scope.reset(scope)
    existing=[entry for entry in records if entry[1] is not None]
    available=existing
    if selected is not None:
        available=[entry for entry in available if entry[0]==selected]
        if not available:
            return "That channel selection is no longer available.",member_menu(uid)
    contact=renewal_contact()
    if not contact:
        return "Renewal contact is unavailable. Please contact your channel admin.",member_menu(uid)
    async def title_for(index):
        scope=_channel_scope.set(CHANNEL_IDS[index])
        try:
            return await channel_title(bot)
        except Exception:
            return f"Channel {index+1}"
        finally:
            _channel_scope.reset(scope)
    back=InlineKeyboardButton("Back",callback_data="m:back")
    if not available:
        contact_button=InlineKeyboardButton("Contact Admin",url=renewal_link(
            contact,"Hi, I want to subscribe. Please share the available plans."))
        return "No current subscription. Contact Admin for available plans.",InlineKeyboardMarkup([[contact_button],[back]])
    if len(available)>1:
        options=[]
        for index,_ in available:
            options.append([InlineKeyboardButton(await title_for(index),callback_data=f"m:renew:{index}")])
        return "Choose your channel.",InlineKeyboardMarkup(options+[[back]])
    index,row=available[0]
    title=await title_for(index)
    buttons=[InlineKeyboardButton(f"{plan} · {price}",url=renewal_link(contact,renewal_draft(title,row,(plan,price))))
             for plan,price in RENEWAL_PLANS]
    return "Choose your renewal plan.",InlineKeyboardMarkup([buttons[:2],buttons[2:],[back]])


async def subscription_details(bot, uid):
    lines = ["My Subscription"]
    for cid in CHANNEL_IDS:
        scope = _channel_scope.set(cid)
        try:
            row, _ = member_records(uid)
            if not row:
                continue
            title = await channel_title(bot)
            if row:
                name, expiry, plan = row
                now = datetime.now(timezone.utc)
                status = "Lifetime" if expiry is None else ("Active" if expiry >= now else "Expired")
                days = "Unlimited" if expiry is None else str(max(0, ceil((expiry-now).total_seconds()/86400)))
                detail = (f"Plan: {plan or ('Lifetime' if expiry is None else 'Timed')}\n"
                          f"Status: {status}\nExpiry: {fmt(expiry)}\nDays remaining: {days}")
            lines.append(f"{title}\n{detail}")
        finally:
            _channel_scope.reset(scope)
    return "\n\n".join(lines) if len(lines)>1 else "No current subscription."
    

async def expiry_details(bot,uid):
    lines=["Expiry Date"]
    for cid in CHANNEL_IDS:
        scope=_channel_scope.set(cid)
        try:
            row,_=member_records(uid)
            if not row:
                continue
            title=await channel_title(bot)
            if row:
                expiry=row[1]
                now=datetime.now(timezone.utc)
                if expiry is None:
                    detail="Expiry: Lifetime\nDays remaining: Unlimited"
                else:
                    days=max(0,ceil((expiry-now).total_seconds()/86400))
                    detail=f"Expiry: {fmt(expiry)} ({TZ.key})\nDays remaining: {days}"
                    if expiry<now:
                        detail+="\nStatus: Expired (no active subscription)"
            lines.append(f"{title}\n{detail}")
        finally:
            _channel_scope.reset(scope)
    return "\n\n".join(lines) if len(lines)>1 else "No current subscription."


def own_receipt_record(uid):
    # One consistent read of the CURRENT subscription and the most recent
    # matching saved receipt for this private caller only, including Lifetime.
    with db() as c:
        return c.execute("""SELECT s.name,s.plan_label,s.expires_at,a.created_at,
                    a.receipt_plan,a.receipt_start,a.receipt_expiry
                    FROM subscriptions s LEFT JOIN LATERAL (
                       SELECT created_at,receipt_plan,receipt_start,receipt_expiry
                       FROM subscription_actions WHERE user_id=s.user_id
                         AND receipt_plan IS NOT NULL
                         AND receipt_expiry IS NOT DISTINCT FROM s.expires_at
                       ORDER BY created_at DESC,action_id DESC LIMIT 1
                    ) a ON true WHERE s.user_id=%s""",(uid,)).fetchone()


def member_receipt_date(value):
    if value is None:
        return "Lifetime"
    tz="IST" if TZ.key=="Asia/Kolkata" else TZ.key
    return f"{fmt(value)} {tz}"


async def member_receipts(bot,uid):
    # Read only this member's actual subscription(s); do not fetch or reveal
    # the name of a configured channel when no own matching record exists.
    lines=[]
    for cid in CHANNEL_IDS:
        scope=_channel_scope.set(cid)
        try:
            row=own_receipt_record(uid)
            if not row:
                continue
            title=await channel_title(bot)
            name,plan,expiry,assigned,receipt_plan,receipt_start,receipt_expiry=row
            label=receipt_plan or plan or ("Lifetime" if expiry is None else "Not recorded")
            lines.append(receipt_block(title,label,receipt_start,expiry,name or str(uid)))
        finally:
            _channel_scope.reset(scope)
    if not lines:
        return "No current subscription receipt available."
    return receipt_html(receipt_plaintext("\n\n".join(lines),bot.username))


async def member_button(update,ctx):
    q=update.callback_query
    if not private_member(update):
        await answer_callback(q,"Not allowed",show_alert=True)
        return
    uid=update.effective_user.id
    if member_preferences(uid) is None:
        await answer_callback(q,"Please use /start first.",show_alert=True)
        return
    data=q.data
    views={"m:details":subscription_details,"m:expiry":expiry_details,"m:receipt":member_receipts}
    if data in views:
        await answer_callback(q)
        options={"parse_mode":"HTML","disable_web_page_preview":True} if data=="m:receipt" else {}
        await render(q.message,await views[data](ctx.bot,uid),member_menu(uid),True,**options)
    elif data=="m:renew" or re.fullmatch(r"m:renew:[0-9]+",data):
        await answer_callback(q)
        selected=None if data=="m:renew" else int(data.rsplit(":",1)[1])
        text,markup=await renewal_options(ctx.bot,uid,selected)
        await render(q.message,text,markup,True)
    elif data=="m:back":
        await answer_callback(q)
        await render(q.message,member_welcome(update.effective_user),member_menu(uid),True)
    elif re.fullmatch(r"m:(announcements|reminders):(on|off)",data):
        # Old inline buttons may still be visible. OFF remains a valid opt-out;
        # ON requires the new explicit command to avoid ambiguous stale taps.
        _,kind,value=data.split(":")
        if value=="off":
            set_member_preference(uid,kind,False)
        await answer_callback(q,"Use /subscribe, /reminders or /stop to manage updates.")
        await render(q.message,"Manage your membership with ease.",member_menu(uid),True)
    else:
        await answer_callback(q,"Invalid option.",show_alert=True)


# ------------------------------------------------------- broadcast delivery
BROADCAST_HELP = ("📢 Broadcast\n\nSend a text, photo, video or file to this bot. "
                  "Reply to your message with /broadcast. Review the preview and "
                  "recipient count before confirming. Only opted-in users receive announcements.")
BROADCAST_SECONDS = 9.0
BROADCAST_BATCH = 60


def broadcast_for_update(admin_id, update_id):
    with primary_db() as c:
        return c.execute("""SELECT job_id,source_message,state FROM public.broadcast_jobs
                             WHERE admin_id=%s AND update_id=%s""", (admin_id, update_id)).fetchone()


def create_broadcast(admin_id, update_id, source_message):
    token = new_action()
    with primary_db() as c, c.transaction():
        row = c.execute("""INSERT INTO public.broadcast_jobs(job_id,admin_id,update_id,source_message)
                          VALUES(%s,%s,%s,%s) ON CONFLICT(update_id) DO NOTHING RETURNING job_id""",
                        (token,admin_id,update_id,source_message)).fetchone()
        if not row:
            return c.execute("""SELECT job_id FROM public.broadcast_jobs
                                WHERE admin_id=%s AND update_id=%s""", (admin_id,update_id)).fetchone()[0]
        c.execute("""INSERT INTO public.broadcast_recipients(job_id,user_id)
                     SELECT %s,user_id FROM public.bot_private_users
                     WHERE announcements AND NOT blocked AND NOT(user_id=ANY(%s::bigint[]))""",
                  (token, list(ADMIN_IDS)))
        return token


def broadcast_report(admin_id, token):
    with primary_db() as c:
        job = c.execute("""SELECT state,lease_until>now() FROM public.broadcast_jobs
                           WHERE admin_id=%s AND job_id=%s""", (admin_id,token)).fetchone()
        if not job:
            return None
        rows = c.execute("""SELECT state,count(*) FROM public.broadcast_recipients
                             WHERE job_id=%s GROUP BY state""", (token,)).fetchall()
        return job[0], bool(job[1]), dict(rows)


def report_ui(admin_id, token):
    report = broadcast_report(admin_id,token)
    if report is None:
        return "This broadcast is unavailable.", None
    state, running, counts = report
    total = sum(counts.values())
    success = counts.get("sent",0)
    failed = counts.get("failed",0) + counts.get("uncertain",0)
    blocked = counts.get("blocked",0)
    skipped = counts.get("skipped",0)
    pending = counts.get("pending",0) + counts.get("attempting",0)
    if state == "draft":
        buttons = ([InlineKeyboardButton("✅ Send",callback_data=f"b:send:{token}")] if total else [])
        buttons.append(InlineKeyboardButton("❌ Cancel",callback_data=f"b:cancel:{token}"))
        return f"📢 Broadcast Preview\n\nRecipients: {total}", InlineKeyboardMarkup([buttons])
    if state == "cancelled":
        return "Broadcast cancelled. No messages sent.", None
    title = "Broadcast in progress" if pending or running else "Broadcast Completed ✓"
    text = (f"{title}\n\nTotal: {total}\n🟢 Successful: {success}\n"
            f"🚫 Blocked: {blocked}\n🔴 Failed: {failed}")
    if skipped:
        text += f"\nSkipped (opted out): {skipped}"
    if pending:
        text += f"\nPending: {pending}"
    if counts.get("uncertain"):
        text += f"\nUncertain delivery (not retried): {counts['uncertain']}"
    buttons = []
    if pending and not running:
        buttons.append([InlineKeyboardButton("Continue Broadcast",callback_data=f"b:continue:{token}")])
    if counts.get("failed") and not pending and not running:
        buttons.append([InlineKeyboardButton("Retry Failed",callback_data=f"b:retry:{token}")])
    if running:
        buttons.append([InlineKeyboardButton("Refresh",callback_data=f"b:refresh:{token}")])
    buttons.append([InlineKeyboardButton("Main Menu",callback_data="d:home")])
    return text, InlineKeyboardMarkup(buttons)


async def broadcast_cmd(update, ctx):
    if not is_admin(update):
        return
    uid = update.effective_user.id
    mid = update.update_id
    existing = broadcast_for_update(uid,mid)
    if existing:
        text,markup = report_ui(uid,existing[0])
        await update.message.reply_text(text,reply_markup=markup)
        return
    source = update.message.reply_to_message
    if (not source or not source.from_user or source.from_user.id != uid
        or not any((source.text,source.photo,source.video,source.document,source.audio,
                    source.animation,source.voice,source.video_note,source.sticker))):
        await update.message.reply_text(BROADCAST_HELP)
        return
    # Copy into the admin's own bot chat, freezing the exact previewed content.
    # Nothing is sent to members until the separate Send callback.
    try:
        preview = await ctx.bot.copy_message(chat_id=uid, from_chat_id=uid,
                                             message_id=source.message_id)
    except (BadRequest,Forbidden):
        await update.message.reply_text("This message cannot be copied. Send the content again and reply with /broadcast.")
        return
    token = create_broadcast(uid,mid,preview.message_id)
    text,markup = report_ui(uid,token)
    await update.message.reply_text(text,reply_markup=markup)


def cancel_broadcast(uid,token):
    with primary_db() as c:
        c.execute("""UPDATE public.broadcast_jobs SET state='cancelled'
                     WHERE job_id=%s AND admin_id=%s AND state='draft'""",(token,uid))


def acquire_broadcast(uid, token, action):
    """One bounded worker at a time; no re-delivery on lost/ambiguous response."""
    lease = new_action()
    with primary_db() as c, c.transaction():
        row = c.execute("""SELECT state,lease_until>now(),source_message FROM public.broadcast_jobs
                           WHERE job_id=%s AND admin_id=%s FOR UPDATE""",(token,uid)).fetchone()
        if not row or row[1] or row[0]=="cancelled":
            return None
        state, _, source = row
        if ((action=="send" and state!="draft")
            or (action=="continue" and state!="confirmed")
            or (action=="retry" and state!="confirmed")):
            return None
        # A worker could have sent a message just before crashing. Treat its
        # in-flight rows as uncertain, not retryable, to prevent duplicate sends.
        c.execute("""UPDATE public.broadcast_recipients SET state='uncertain'
                     WHERE job_id=%s AND state='attempting'""",(token,))
        if action=="retry":
            pending = c.execute("""SELECT 1 FROM public.broadcast_recipients WHERE job_id=%s AND state='pending' LIMIT 1""",(token,)).fetchone()
            if pending:
                return None
            c.execute("""UPDATE public.broadcast_recipients SET state='pending'
                         WHERE job_id=%s AND state='failed'""",(token,))
        c.execute("""UPDATE public.broadcast_jobs SET state='confirmed',lease=%s,
                     lease_until=now()+interval '90 seconds' WHERE job_id=%s""",(lease,token))
        return lease,source


def claim_recipient(token,lease):
    with primary_db() as c, c.transaction():
        # Claim only under the current lease, commit BEFORE external send.
        job = c.execute("""SELECT 1 FROM public.broadcast_jobs WHERE job_id=%s
                          AND lease=%s AND lease_until>now() FOR UPDATE""",(token,lease)).fetchone()
        if not job:
            return None
        c.execute("""UPDATE public.broadcast_recipients r SET state='skipped'
                     WHERE r.job_id=%s AND r.state='pending'
                       AND NOT EXISTS(SELECT 1 FROM public.bot_private_users u
                                      WHERE u.user_id=r.user_id AND u.announcements AND NOT u.blocked)""",(token,))
        row = c.execute("""UPDATE public.broadcast_recipients SET state='attempting'
                     WHERE job_id=%s AND user_id=(SELECT user_id FROM public.broadcast_recipients
                       WHERE job_id=%s AND state='pending' ORDER BY user_id LIMIT 1)
                     RETURNING user_id""",(token,token)).fetchone()
        return row[0] if row else None


def recipient_result(token,uid,state):
    with primary_db() as c:
        c.execute("""UPDATE public.broadcast_recipients SET state=%s
                     WHERE job_id=%s AND user_id=%s AND state='attempting'""",(state,token,uid))


def release_broadcast(token,lease):
    with primary_db() as c:
        c.execute("""UPDATE public.broadcast_jobs SET lease=NULL,lease_until=NULL
                     WHERE job_id=%s AND lease=%s""",(token,lease))


def explicitly_blocked(error):
    return isinstance(error, Forbidden) and "blocked by" in str(error).lower()


async def deliver_claimed_member(bot, source_chat, source, token, recipient):
    # Hold preference row while making the bounded network request. An opt-out
    # already saved before this request prevents delivery; an in-flight request
    # cannot be recalled. No database transaction contains the original claim.
    with primary_db() as c, c.transaction():
        prefs = c.execute("""SELECT announcements,blocked FROM public.bot_private_users
                          WHERE user_id=%s FOR UPDATE""",(recipient,)).fetchone()
        stop = False
        if not prefs or not prefs[0] or prefs[1]:
            result = "skipped"
        else:
            try:
                await asyncio.wait_for(bot.copy_message(chat_id=recipient,from_chat_id=source_chat,
                                                       message_id=source),timeout=4)
            except RetryAfter:
                result, stop = "failed", True
            except (Forbidden,BadRequest) as exc:
                result = "blocked" if explicitly_blocked(exc) else "failed"
                if result=="blocked":
                    c.execute("""UPDATE public.bot_private_users
                                 SET blocked=true,announcements=false,reminders=false
                                 WHERE user_id=%s""",(recipient,))
            except (NetworkError,TimeoutError):
                result = "uncertain"
            except Exception:
                result = "uncertain"
            else:
                result = "sent"
        c.execute("""UPDATE public.broadcast_recipients SET state=%s
                     WHERE job_id=%s AND user_id=%s AND state='attempting'""",
                  (result,token,recipient))
    return stop


async def deliver_broadcast(bot,uid,token,action):
    worker = acquire_broadcast(uid,token,action)
    if not worker:
        return
    lease, source = worker
    deadline = time.monotonic()+BROADCAST_SECONDS
    try:
        for _ in range(BROADCAST_BATCH):
            if time.monotonic() >= deadline:
                break
            recipient = claim_recipient(token,lease)
            if recipient is None:
                break
            if await deliver_claimed_member(bot,uid,source,token,recipient):
                break
            await asyncio.sleep(.055)  # Stay under free Telegram broadcast rate.
    finally:
        release_broadcast(token,lease)


async def broadcast_button(update,ctx):
    q = update.callback_query
    if not is_admin(update):
        await answer_callback(q,"Not allowed",show_alert=True)
        return
    uid = update.effective_user.id
    parts = q.data.split(":")
    if parts==["b","help"]:
        await answer_callback(q)
        await render(q.message,BROADCAST_HELP,InlineKeyboardMarkup([[back()]]),True)
        return
    if len(parts)!=3 or parts[1] not in ("send","cancel","continue","retry","refresh"):
        await answer_callback(q,"Invalid option.",show_alert=True)
        return
    action, token = parts[1:]
    if broadcast_report(uid,token) is None:
        await answer_callback(q,"Broadcast unavailable.",show_alert=True)
        return
    await answer_callback(q)
    if action=="cancel":
        cancel_broadcast(uid,token)
    elif action in ("send","continue","retry"):
        await deliver_broadcast(ctx.bot,uid,token,action)
    text,markup = report_ui(uid,token)
    await render(q.message,text,markup,True)


# -------------------------------------------- opt-in automatic renewals
def renewal_contact():
    with primary_db() as c:
        row = c.execute("SELECT value FROM public.bot_member_settings WHERE key='renewal_contact'").fetchone()
    username = (row[0] if row else os.environ.get("RENEWAL_CONTACT_USERNAME","")).strip().lstrip("@")
    return username if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{4,31}",username) else ""


async def set_renewal_contact_cmd(update,ctx):
    if not is_admin(update):
        return
    username = (ctx.args[0].strip().lstrip("@") if len(ctx.args)==1 else "")
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{4,31}",username):
        await update.message.reply_text("Usage: /setrenewalcontact @YourPersonalUsername")
        return
    with primary_db() as c:
        c.execute("""INSERT INTO public.bot_member_settings(key,value) VALUES ('renewal_contact',%s)
                    ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value""",(username,))
    await update.message.reply_text(f"Renewal contact set to @{username}.")


def eligible_renewals():
    # Scheduled daily; target the calendar date three days away in configured TZ.
    # Lifetime and expired rows cannot match, and channel scopes stay isolated.
    with db() as c:
        return c.execute("""SELECT s.user_id,s.expires_at FROM subscriptions s
                    JOIN public.bot_private_users u ON u.user_id=s.user_id
                    WHERE u.reminders AND NOT u.blocked AND s.expires_at>now()
                      AND (s.expires_at AT TIME ZONE %s)::date =
                          (now() AT TIME ZONE %s)::date + 3
                      AND NOT EXISTS (SELECT 1 FROM renewal_notice_attempts a
                          WHERE a.user_id=s.user_id AND a.expires_at=s.expires_at)
                    ORDER BY s.expires_at,s.user_id""",(TZ.key,TZ.key)).fetchall()


async def send_due_renewal(bot,uid,expiry,channel,contact):
    # The Telegram membership check rejects users who left but whose historical
    # subscription record is retained. No notice is sent just from joining.
    try:
        member = await asyncio.wait_for(bot.get_chat_member(active_channel(),uid),timeout=4)
    except Exception:
        return False
    if not (member.status in ("member","administrator","creator","owner")
            or (member.status=="restricted" and member.is_member)):
        return False
    # Claim exact expiry cycle durably before any network call. On crash or
    # ambiguous timeout do not send the same notice twice.
    with db() as c, c.transaction():
        lock_user(c,uid)
        row = c.execute("""SELECT s.name,s.plan_label FROM subscriptions s
                      JOIN public.bot_private_users u ON u.user_id=s.user_id
                      WHERE s.user_id=%s AND s.expires_at=%s AND s.expires_at>now()
                        AND u.reminders AND NOT u.blocked
                        AND (s.expires_at AT TIME ZONE %s)::date =
                            (now() AT TIME ZONE %s)::date + 3""",(uid,expiry,TZ.key,TZ.key)).fetchone()
        if not row:
            return False
        name, plan = row
        claimed = c.execute("""INSERT INTO renewal_notice_attempts(user_id,expires_at,result)
                            VALUES(%s,%s,'attempting') ON CONFLICT DO NOTHING RETURNING user_id""",(uid,expiry)).fetchone()
        if not claimed:
            return False
    # Recheck and lock subscription and consent following the durable claim.
    # Renewal cannot change the record between recheck and send.
    with db() as c, c.transaction():
        lock_user(c,uid)
        latest = c.execute("""SELECT s.name,s.plan_label FROM subscriptions s
                            JOIN public.bot_private_users u ON u.user_id=s.user_id
                            WHERE s.user_id=%s AND s.expires_at=%s AND s.expires_at>now()
                              AND u.reminders AND NOT u.blocked
                            FOR UPDATE OF u""",(uid,expiry)).fetchone()
        if not latest:
            result = "skipped"
        else:
            name, plan = latest
            text = renewal_text(name,expiry,channel)
            text = text.replace(f"Expiry: {fmt(expiry)}", f"Plan: {plan or 'Timed'}\nExpiry: {fmt(expiry)}",1)
            markup = InlineKeyboardMarkup([[InlineKeyboardButton("Contact Admin",
                        url=renewal_link(contact,renewal_draft(channel,(name,expiry,plan))))]]) if contact else None
            try:
                await asyncio.wait_for(bot.send_message(uid,text,reply_markup=markup),timeout=4)
            except (Forbidden,BadRequest) as exc:
                result = "blocked" if explicitly_blocked(exc) else "failed"
                if result=="blocked":
                    c.execute("""UPDATE public.bot_private_users SET blocked=true,
                                 announcements=false,reminders=false WHERE user_id=%s""",(uid,))
            except RetryAfter:
                result = "failed"
            except Exception:
                result = "uncertain"
            else:
                result = "sent"
        c.execute("""UPDATE renewal_notice_attempts SET result=%s
                     WHERE user_id=%s AND expires_at=%s""",(result,uid,expiry))

    return result=="sent"


async def send_due_renewals(bot):
    rows = eligible_renewals()
    if not rows:
        return 0
    channel = await channel_title(bot)
    contact = renewal_contact()
    # Keep the original daily removal job responsive. A small queue is expected;
    # explicit rate limit and bounded per request, no mass user test messages.
    count = 0
    for uid, expiry in rows:
        try:
            count += bool(await send_due_renewal(bot,uid,expiry,channel,contact))
        except Exception as exc:
            print(f"Member renewal notice failed: {type(exc).__name__}")
        await asyncio.sleep(.055)
    return count
