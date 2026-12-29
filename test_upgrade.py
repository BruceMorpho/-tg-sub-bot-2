"""Local integration tests: real disposable Postgres, mocked Telegram network."""

import asyncio
import io
import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from urllib.parse import urlsplit, parse_qs

import psycopg
import pytest

os.environ.update(
    BOT_TOKEN="12345:TEST_TOKEN_ONLY",
    CHANNEL_ID="-1001234567890",
    DATABASE_URL="postgresql://unused",
    ADMIN_IDS="42",
    WEBHOOK_SECRET="test-secret",
    CRON_SECRET="test-cron-secret",
    TZ_NAME="Asia/Kolkata",
)
from api import _shared as bot  # noqa: E402
from api import index, webhook, cron  # noqa: E402


@pytest.fixture(scope="session")
def database(tmp_path_factory):
    # Only a locally hosted, explicitly named disposable CI database is accepted.
    supplied = os.environ.get("TEST_DATABASE_URL")
    server = None
    if supplied:
        cfg = psycopg.conninfo.conninfo_to_dict(supplied)
        assert (
            cfg.get("host") in ("localhost", "127.0.0.1")
            and cfg.get("dbname") == "bot_test"
        )
        uri = supplied
    else:
        import pgserver

        server = pgserver.get_server(
            tmp_path_factory.mktemp("postgres"), cleanup_mode="stop"
        )
        uri = server.get_uri()
    bot.DATABASE_URL = uri
    bot._ready = False
    yield uri
    if server is not None:
        server.cleanup()


@pytest.fixture
def clean(database):
    with bot.db() as conn:
        conn.execute(
            "TRUNCATE subscriptions,pending_subscriptions,subscription_actions,removal_requests,subscription_backups,recently_expired,renewal_notice_attempts"
        )
        conn.execute("TRUNCATE public.broadcast_recipients,public.broadcast_jobs,public.bot_private_users,public.bot_member_settings")


def test_admin_menu_and_private_chat_guard():
    labels = [b.text for row in bot.menu().inline_keyboard for b in row]
    assert any("Pending" in b for b in labels)
    assert any("Backups" in b for b in labels)
    assert all(
        len(b.callback_data.encode()) <= 64
        for row in bot.menu().inline_keyboard
        for b in row
    )
    assert bot.is_admin(
        SimpleNamespace(
            effective_user=SimpleNamespace(id=42),
            effective_chat=SimpleNamespace(type="private"),
        )
    )
    assert not bot.is_admin(
        SimpleNamespace(
            effective_user=SimpleNamespace(id=42),
            effective_chat=SimpleNamespace(type="group"),
        )
    )
    assert not bot.is_admin(
        SimpleNamespace(
            effective_user=SimpleNamespace(id=43),
            effective_chat=SimpleNamespace(type="private"),
        )
    )


@pytest.mark.usefixtures("clean")
def test_pending_and_reminder():
    token, notified, pending = bot.record_pending(101, "Fresh member")
    assert pending and not notified and token.startswith("j")
    same, _, _ = bot.record_pending(101, "Fresh member")
    assert same == token and bot.pending_count() == 1
    fake = SimpleNamespace(send_message=AsyncMock())
    assert asyncio.run(bot.send_pending_reminder(fake)) == 1
    fake.send_message.assert_awaited_once()
    assert "1 channel member" in fake.send_message.call_args.args[1]
    assert bot.stats()[0] == 0 and "Total: 0" in bot.dashboard_text()
    bot.pending_notified(101, token)
    assert bot.record_pending(101, "Fresh member")[1]
    bot.clear_pending(101)
    assert bot.pending_count() == 0
    assert not bot.apply_plan(101, "Fresh member", "M1", token)[0]


@pytest.mark.usefixtures("clean")
def test_duplicate_approval_is_atomic():
    token, _, _ = bot.record_pending(102, "Example subscriber")
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(
            pool.map(
                lambda _: bot.apply_plan(102, "Example subscriber", "M1", token),
                range(2),
            )
        )
    assert sum(r[0] for r in results) == 1
    assert results[0][1] == results[1][1]
    assert bot.pending_count() == 0 and bot.stats()[0] == 1
    first = bot.get_row(102)[1]
    assert not bot.apply_plan(102, "Example subscriber", "M6", token)[0]
    assert bot.get_row(102)[1] == first
    assert bot.apply_plan(102, "Example subscriber", "M1", bot.new_action())[1] > first


@pytest.mark.usefixtures("clean")
def test_lifetime_never_downgraded_and_plan_validation():
    bot.apply_plan(103, "Lifetime member", "L", bot.new_action())
    assert bot.apply_plan(103, "Lifetime member", "M1", bot.new_action())[1] is None
    assert bot.get_row(103)[1] is None
    for bad in ("M0", "-10", "0", "M9999", "blah"):
        with pytest.raises(ValueError):
            bot.parse_plan(bad)


@pytest.mark.usefixtures("clean")
def test_removal_requires_confirmation_and_invalidates_if_renewed():
    bot.apply_plan(104, "Member", "M1", bot.new_action())
    first = bot.request_removal(104)
    tg = SimpleNamespace(ban_chat_member=AsyncMock(), unban_chat_member=AsyncMock())
    assert not asyncio.run(bot.confirm_removal(tg, 104, "invalid"))
    bot.apply_plan(104, "Member", "M1", bot.new_action())
    assert not asyncio.run(bot.confirm_removal(tg, 104, first))
    tg.ban_chat_member.assert_not_awaited()
    second = bot.request_removal(104)
    assert asyncio.run(bot.confirm_removal(tg, 104, second))
    assert not asyncio.run(bot.confirm_removal(tg, 104, second))
    tg.ban_chat_member.assert_awaited_once_with(bot.CHANNEL_ID, 104)
    assert bot.get_row(104) is None


@pytest.mark.usefixtures("clean")
def test_cron_rechecks_expiry_and_keeps_lifetime():
    tg = SimpleNamespace(ban_chat_member=AsyncMock(), unban_chat_member=AsyncMock())
    bot.apply_plan(105, "Member", "M1", bot.new_action())
    bot.apply_plan(106, "Lifetime", "L", bot.new_action())
    assert not asyncio.run(bot.remove_if_expired(tg, 105))
    assert not asyncio.run(bot.remove_if_expired(tg, 106))
    with bot.db() as c:
        c.execute(
            "UPDATE subscriptions SET expires_at=now()-interval '1 day' WHERE user_id=105"
        )
    assert asyncio.run(bot.remove_if_expired(tg, 105))
    assert bot.get_row(105) is None and bot.get_row(106)


@pytest.mark.usefixtures("clean")
def test_snapshot_is_daily_and_before_removal():
    bot.apply_plan(107, "Member", "M1", bot.new_action())
    bot.record_pending(108, "Pending")
    bot.backup_daily()
    date, snapshot = bot.latest_backup()
    assert len(snapshot["subscriptions"]) == 1 and len(snapshot["pending"]) == 1
    bot.apply_plan(109, "Another", "L", bot.new_action())
    bot.backup_daily()
    assert bot.latest_backup() == (date, snapshot)
    assert bot.csv_safe("=1+1") == "'=1+1"


@pytest.mark.usefixtures("clean")
def test_pagination_out_of_range_and_member_details():
    bot.apply_plan(110, "Member", "M1", bot.new_action())
    assert bot.users_page(999)[0][0][0] == 110
    message = SimpleNamespace(reply_text=AsyncMock(), edit_text=AsyncMock())
    asyncio.run(bot.send_list_page(message, 999))
    assert "Page 1/1" in message.reply_text.call_args.args[0]
    asyncio.run(bot.show_subscriber(message, 110))
    assert "Plan: 1 month" in message.reply_text.call_args.args[0]


def make_handler(secret="test-secret", body=b'{"update_id": 1}'):
    request = index.handler.__new__(index.handler)
    request.path = "/api/webhook"
    request.headers = {
        "X-Telegram-Bot-Api-Secret-Token": secret,
        "Content-Length": str(len(body)),
    }
    request.rfile = io.BytesIO(body)
    request._reply = Mock()
    return request


def test_webhook_returns_failure_for_retry_and_alerts(monkeypatch):
    monkeypatch.setattr(
        index, "process", AsyncMock(side_effect=RuntimeError("sensitive details"))
    )
    alert = AsyncMock()
    monkeypatch.setattr(index, "report_failure", alert)
    handler = make_handler()
    handler.do_POST()
    handler._reply.assert_called_once_with(503)
    alert.assert_awaited_once()
    handler = make_handler("wrong")
    handler.do_POST()
    handler._reply.assert_called_once_with(403)
    handler = make_handler(body=b"not JSON")
    handler.do_POST()
    handler._reply.assert_called_once_with(400)
    monkeypatch.setattr(index, "WEBHOOK_SECRET", "")
    handler = make_handler("")
    handler.do_POST()
    handler._reply.assert_called_once_with(403)


def test_ptb_handler_errors_propagate(monkeypatch):
    async def fake_update(_):
        app.bot_data["processing_errors"] = [ValueError("test")]

    app = SimpleNamespace(
        initialize=AsyncMock(),
        shutdown=AsyncMock(),
        process_update=fake_update,
        bot=Mock(),
        bot_data={},
    )
    monkeypatch.setattr(webhook, "build_app", lambda: app)
    monkeypatch.setattr(webhook.Update, "de_json", lambda data, b: object())
    with pytest.raises(ValueError):
        asyncio.run(webhook.process({"update_id": 1}))
    app.shutdown.assert_awaited_once()


def test_preview_cannot_run_cron_or_reset_webhook(monkeypatch):
    monkeypatch.setenv("VERCEL_ENV", "preview")
    for path in ("/api/cron", "/api/setup?key=test-secret"):
        req = make_handler()
        req.path = path
        req.headers["Authorization"] = "Bearer test-cron-secret"
        req.do_GET()
        assert req._reply.call_args.args[0] == 403


def test_app_registers_expected_callbacks():
    app = bot.build_app()
    patterns = [h.pattern for h in app.handlers[0] if getattr(h, "pattern", None)]
    for tag in ("d:home", "n:0", "u:1", "x:1:abc", "s:1:M1:abc", "p:0", "r:1", "k:1"):
        assert any(p.match(tag) for p in patterns), tag


def test_plan_menu_has_only_requested_buttons():
    buttons = [b for row in bot.plan_buttons(123, "abc").inline_keyboard for b in row]
    assert [b.text for b in buttons] == [
        "1 Month", "3 Months", "6 Months", "Lifetime", "Remove now"
    ]
    assert buttons[-1].callback_data == "k:123:abc"


@pytest.mark.usefixtures("clean")
def test_remove_now_one_tap_is_idempotent():
    bot.apply_plan(201, "Member", "M1", bot.new_action())
    tg = SimpleNamespace(ban_chat_member=AsyncMock(), unban_chat_member=AsyncMock())
    message = SimpleNamespace(chat_id=42, message_id=12, edit_text=AsyncMock())
    q = SimpleNamespace(data="k:201:abc", answer=AsyncMock(), message=message)
    update = SimpleNamespace(callback_query=q, effective_user=SimpleNamespace(id=42),
                             effective_chat=SimpleNamespace(type="private"))
    ctx = SimpleNamespace(bot=tg)
    asyncio.run(bot.on_button(update, ctx))
    tg.ban_chat_member.assert_awaited_once_with(bot.CHANNEL_ID, 201)
    assert bot.get_row(201) is None
    assert "Removed member" in message.edit_text.call_args.args[0]
    assert message.edit_text.call_args.kwargs["reply_markup"] is None
    bot.apply_plan(201, "Member", "M1", bot.new_action())
    asyncio.run(bot.on_button(update, ctx))
    tg.ban_chat_member.assert_awaited_once()
    assert bot.get_row(201) is not None


@pytest.mark.usefixtures("clean")
def test_approval_uses_stored_member_name_without_telegram_lookup():
    token, _, _ = bot.record_pending(202, "New Member (@new_member)")
    message = SimpleNamespace(chat_id=42, message_id=13, edit_text=AsyncMock())
    q = SimpleNamespace(data=f"s:202:M1:{token}", answer=AsyncMock(), message=message)
    update = SimpleNamespace(callback_query=q, effective_user=SimpleNamespace(id=42),
                             effective_chat=SimpleNamespace(type="private"))
    tg = SimpleNamespace(get_chat_member=AsyncMock())
    asyncio.run(bot.on_button(update, SimpleNamespace(bot=tg)))
    tg.get_chat_member.assert_not_awaited()
    assert bot.get_row(202)[0] == "New Member (@new_member)"
    assert "Saved:" in message.edit_text.call_args.args[0]


def test_expired_callback_ack_does_not_drop_action():
    from telegram.error import BadRequest
    q = SimpleNamespace(answer=AsyncMock(side_effect=BadRequest("Query is too old and response timeout expired or query ID is invalid")))
    asyncio.run(bot.answer_callback(q))


def test_cached_bot_identity_no_additional_network(monkeypatch):
    from telegram import User
    b = bot.CachedIdentityBot(bot.BOT_TOKEN)
    identity = User(12345,"Test bot",True,username="example_bot")
    monkeypatch.setattr(bot,"_bot_identity",(bot.BOT_TOKEN,bot.time.monotonic(),identity.to_dict()))
    assert asyncio.run(b.get_me()).id == 12345
    assert b.bot.username == "example_bot"


@pytest.mark.usefixtures("clean")
def test_receipt_prepares_dates_without_sending_or_marking(monkeypatch):
    monkeypatch.setattr(bot,"_channel_title",None)
    action=bot.new_action()
    bot.apply_plan(301,"Member (@member)", "M1", action)
    tg=SimpleNamespace(username="CharonTestBot",get_chat=AsyncMock(return_value=SimpleNamespace(title="Example channel")),send_message=AsyncMock())
    outcome,text,name=asyncio.run(bot.prepare_receipt(tg,301,action))
    assert outcome=="ready"
    assert all(x in text for x in ("Example channel", "Start:", "Expiry:")) and "Activated:" not in text
    buttons=[b for row in bot.receipt_buttons(301,name,text).inline_keyboard for b in row]
    # The full receipt stays selectable; the compact copy retains all fields and the official link.
    assert "https://t.me/CharonTestBot" in text and "Thank you" not in text and "Activated:" not in text
    copied=[b.to_dict()["copy_text"]["text"] for b in buttons if "copy_text" in b.to_dict()]
    assert len(copied)==1 and len(copied[0])<=256
    assert any(b.text=="Copy compact receipt" for b in buttons)
    assert all(x in copied[0] for x in ("Example channel","Start:","Expiry:","CharonTestBot?start=membership_updates","channel updates"))
    assert any(b.url and b.url.startswith("https://t.me/member?text=") for b in buttons)
    assert asyncio.run(bot.prepare_receipt(tg,301,action))[0]=="ready"
    tg.send_message.assert_not_awaited()
    with bot.db() as c:
        assert c.execute("SELECT receipt_sent_at FROM subscription_actions WHERE action_id=%s",(action,)).fetchone()[0] is None
    bot.apply_plan(301,"Member (@member)","M1",bot.new_action())
    assert asyncio.run(bot.prepare_receipt(tg,301,action))[0]=="changed"


@pytest.mark.usefixtures("clean")
def test_receipt_with_no_username_and_previously_marked_sent(monkeypatch):
    monkeypatch.setattr(bot,"_channel_title",None)
    action=bot.new_action()
    bot.apply_plan(302,"Unknown member","L",action)
    with bot.db() as c:
        c.execute("UPDATE subscription_actions SET receipt_sent_at=now() WHERE action_id=%s",(action,))
    tg=SimpleNamespace(username="CharonTestBot",get_chat=AsyncMock(return_value=SimpleNamespace(title="Example channel")),send_message=AsyncMock())
    outcome,text,name=asyncio.run(bot.prepare_receipt(tg,302,action))
    assert outcome=="ready" and "Lifetime" in text
    buttons=[b for row in bot.receipt_buttons(302,name,text).inline_keyboard for b in row]
    # The full receipt stays selectable; the compact copy retains all fields and the official link.
    assert "https://t.me/CharonTestBot" in text and "Thank you" not in text and "Activated:" not in text
    copied=[b.to_dict()["copy_text"]["text"] for b in buttons if "copy_text" in b.to_dict()]
    assert len(copied)==1 and len(copied[0])<=256
    assert any(b.text=="Copy compact receipt" for b in buttons)
    assert all(x in copied[0] for x in ("Example channel","Start:","Expiry:","CharonTestBot?start=membership_updates","channel updates"))
    assert any(b.url=="tg://user?id=302" and b.text=="Open user profile" for b in buttons)
    tg.send_message.assert_not_awaited()


def test_renewal_reminder_is_english_and_has_channel_expiry():
    exp=datetime.now(timezone.utc)+timedelta(days=3)
    text=bot.renewal_text("Example (@example) ", exp, "Example Channel")
    assert "Example Channel" in text and "due to expire" in text and bot.fmt(exp) in text
    assert "has expired" in bot.renewal_text("Example",datetime.now(timezone.utc)-timedelta(days=1),"Example Channel")


def test_admin_commands_are_scoped_not_public(monkeypatch):
    monkeypatch.setattr(bot,"_command_menu_cache",{})
    tg=SimpleNamespace(set_my_commands=AsyncMock())
    asyncio.run(bot.ensure_command_menu(tg,42))
    calls=tg.set_my_commands.await_args_list
    admin=next(c for c in calls if getattr(c.kwargs["scope"],"chat_id",None)==42)
    public=next(c for c in calls if c.kwargs["scope"].type=="default")
    assert "revoke" in [x.command for x in admin.args[0]]
    assert [x.command for x in public.args[0]]==["start"]


def test_expiring_review_prepares_reminder_not_plan_actions(monkeypatch):
    expiry=datetime.now(timezone.utc)+timedelta(days=2)
    monkeypatch.setattr(bot,"get_row",lambda uid:("Member (@member)",expiry))
    monkeypatch.setattr(bot,"expiring_soon",lambda days:[(123,"Member (@member)",expiry)])
    monkeypatch.setattr(bot,"_channel_title",None)
    tg=SimpleNamespace(get_chat=AsyncMock(return_value=SimpleNamespace(title="First Channel")),send_message=AsyncMock())
    msg=SimpleNamespace(edit_text=AsyncMock())
    q=SimpleNamespace(data="d:expiring",answer=AsyncMock(),message=msg)
    update=SimpleNamespace(callback_query=q,effective_user=SimpleNamespace(id=42),effective_chat=SimpleNamespace(type="private"))
    ctx=SimpleNamespace(bot=tg)
    asyncio.run(bot.on_button(update,ctx))
    buttons=[b for row in msg.edit_text.call_args.kwargs["reply_markup"].inline_keyboard for b in row]
    assert buttons[0].callback_data=="w:123" and buttons[-1].callback_data=="d:home"
    q.data="w:123"
    asyncio.run(bot.on_button(update,ctx))
    args=msg.edit_text.call_args
    assert "First Channel" in args.args[0] and "due to expire" in args.args[0]
    buttons=[b for row in args.kwargs["reply_markup"].inline_keyboard for b in row]
    assert buttons[-1].text=="🏠 Menu" and buttons[-1].callback_data=="d:home"
    assert any(b.text=="Copy reminder" for b in buttons)
    assert not any(b.callback_data and b.callback_data.startswith(("s:","k:")) for b in buttons)
    tg.send_message.assert_not_awaited()


@pytest.fixture
def two_channels(clean, monkeypatch):
    second = -1002222222222
    monkeypatch.setattr(bot, "SECOND_CHANNEL_ID", second)
    monkeypatch.setattr(bot, "CHANNEL_IDS", (bot.CHANNEL_ID, second))
    monkeypatch.setattr(cron, "CHANNEL_IDS", (bot.CHANNEL_ID, second))
    monkeypatch.delenv("DATABASE_URL_UNPOOLED", raising=False)
    tok = bot._channel_scope.set(second)
    try:
        with bot.db() as conn:
            conn.execute("TRUNCATE subscriptions,pending_subscriptions,subscription_actions,removal_requests,subscription_backups,recently_expired,renewal_notice_attempts")
    finally:
        bot._channel_scope.reset(tok)
    return second


def test_isolated_records_and_expiry(two_channels):
    uid = 500
    bot.apply_plan(uid, "Original", "L", bot.new_action())
    bot.backup_daily()
    fake = SimpleNamespace(ban_chat_member=AsyncMock(), unban_chat_member=AsyncMock())
    scope = bot._channel_scope.set(two_channels)
    try:
        assert bot.get_row(uid) is None
        assert bot.latest_backup() is None
        bot.apply_plan(uid, "Secondary", "M1", bot.new_action())
        bot.backup_daily()
        with bot.db() as c:
            c.execute("UPDATE subscriptions SET expires_at=now()-interval '1 day' WHERE user_id=%s", (uid,))
        assert asyncio.run(bot.remove_if_expired(fake, uid))
        assert bot.get_row(uid) is None
    finally:
        bot._channel_scope.reset(scope)
    fake.ban_chat_member.assert_awaited_once_with(two_channels, uid)
    assert bot.get_row(uid)[0] == "Original"
    assert bot.get_row(uid)[1] is None
    assert bot.latest_backup()[1]["subscriptions"][0]["name"] == "Original"


def test_secondary_join_and_button_are_scoped(two_channels):
    member = SimpleNamespace(id=501, is_bot=False, full_name="New visitor", username=None)
    cm = SimpleNamespace(chat=SimpleNamespace(id=two_channels, title="Secondary"), old_chat_member=SimpleNamespace(status="left"), new_chat_member=SimpleNamespace(status="member", user=member))
    fake = SimpleNamespace(send_message=AsyncMock(), get_chat_member=AsyncMock(), ban_chat_member=AsyncMock(), unban_chat_member=AsyncMock())
    ctx = SimpleNamespace(bot=fake)
    asyncio.run(bot.on_join(SimpleNamespace(chat_member=cm),ctx))
    assert bot.pending_count() == 0
    markup = fake.send_message.call_args.kwargs["reply_markup"]
    data = markup.inline_keyboard[0][0].callback_data
    assert data.startswith("2|s:501:")
    assert all(len(b.callback_data.encode()) <= 64 for row in markup.inline_keyboard for b in row)
    msg = SimpleNamespace(chat_id=42,message_id=12,edit_text=AsyncMock())
    q = SimpleNamespace(data=data,answer=AsyncMock(),message=msg)
    upd = SimpleNamespace(callback_query=q,effective_user=SimpleNamespace(id=42),effective_chat=SimpleNamespace(type="private"))
    asyncio.run(bot.on_button(upd,ctx))
    assert bot.get_row(501) is None
    assert bot.active_channel() == bot.CHANNEL_ID
    assert "Channel 2" in msg.edit_text.call_args.args[0]
    scope = bot._channel_scope.set(two_channels)
    try:
        assert bot.get_row(501)[0] == "New visitor"
        data = bot.plan_buttons(501,bot.new_action()).inline_keyboard[-1][-1].callback_data
    finally:
        bot._channel_scope.reset(scope)
    q.data = data
    asyncio.run(bot.on_button(upd,ctx))
    fake.ban_chat_member.assert_awaited_once_with(two_channels,501)


def test_cron_visits_both_channels(two_channels,monkeypatch):
    visited=[]
    async def fake():
        visited.append(bot.active_channel())
        return {"removed":1,"failed":0,"pending":0}
    monkeypatch.setattr(cron,"run_channel",fake)
    monkeypatch.setattr(cron,"run_member_notices",AsyncMock())
    assert asyncio.run(cron.run()) == {"removed":2,"failed":0,"pending":0}
    assert visited == [bot.CHANNEL_ID,two_channels]
    assert bot.active_channel() == bot.CHANNEL_ID


def test_channel_switch_and_legacy_callback(two_channels):
    msg=SimpleNamespace(chat_id=42,message_id=13,edit_text=AsyncMock())
    q=SimpleNamespace(data="c:2",answer=AsyncMock(),message=msg)
    update=SimpleNamespace(callback_query=q,effective_user=SimpleNamespace(id=42),effective_chat=SimpleNamespace(type="private"))
    asyncio.run(bot.on_button(update,SimpleNamespace(bot=Mock())))
    markup=msg.edit_text.call_args.kwargs["reply_markup"]
    assert "Channel 2" in msg.edit_text.call_args.args[0]
    assert any(b.callback_data=="2|p:0" for row in markup.inline_keyboard for b in row)
    q.data="p:0"
    asyncio.run(bot.on_button(update,SimpleNamespace(bot=Mock())))
    assert "Channel 1" in msg.edit_text.call_args.args[0]


@pytest.mark.usefixtures("clean")
def test_recent_expiry_archives_only_successful_expiry():
    tg=SimpleNamespace(ban_chat_member=AsyncMock(),unban_chat_member=AsyncMock())
    failed=SimpleNamespace(ban_chat_member=AsyncMock(side_effect=RuntimeError("test failure")),unban_chat_member=AsyncMock())
    bot.apply_plan(780,"Expired visitor","M1",bot.new_action())
    bot.apply_plan(781,"Never expired","L",bot.new_action())
    bot.apply_plan(782,"Removal failure","M1",bot.new_action())
    with bot.db() as c:
        c.execute("UPDATE subscriptions SET expires_at=now()-interval '1 day' WHERE user_id IN (780,782)")
    assert not asyncio.run(bot.remove_if_expired(tg,781))
    with pytest.raises(RuntimeError):
        asyncio.run(bot.remove_if_expired(failed,782))
    assert bot.get_row(782) is not None
    assert bot.recently_expired_page(0)==([],0)
    assert asyncio.run(bot.remove_if_expired(tg,780))
    assert bot.get_row(780) is None
    rows,total=bot.recently_expired_page(0)
    assert total==1 and rows[0][:2]==(780,"Expired visitor")
    assert not asyncio.run(bot.remove_if_expired(tg,780))
    assert bot.recently_expired_page(0)[1]==1


@pytest.mark.usefixtures("clean")
def test_recent_expiry_filters_and_purges_only_old_history():
    with bot.db() as c:
        c.execute("INSERT INTO recently_expired VALUES (now()-interval '8 days',785,'Old'),(now()-interval '6 days',786,'Recent')")
    bot.apply_plan(787,"Active visitor","L",bot.new_action())
    rows,total=bot.recently_expired_page(0)
    assert total==1 and rows[0][0]==786
    bot.backup_daily()
    with bot.db() as c:
        assert c.execute("SELECT user_id FROM recently_expired").fetchall()==[(786,)]
    assert bot.get_row(787)==("Active visitor",None)


def test_recent_expiry_archive_and_ui_are_channel_scoped(two_channels):
    uid=789
    bot.apply_plan(uid,"First member","L",bot.new_action())
    scope=bot._channel_scope.set(two_channels)
    try:
        bot.apply_plan(uid,"Second expired","M1",bot.new_action())
        with bot.db() as c:
            c.execute("UPDATE subscriptions SET expires_at=now()-interval '1 day' WHERE user_id=%s",(uid,))
        tg=SimpleNamespace(ban_chat_member=AsyncMock(),unban_chat_member=AsyncMock())
        assert asyncio.run(bot.remove_if_expired(tg,uid))
        assert bot.recently_expired_page(0)[0][0][:2]==(uid,"Second expired")
    finally:
        bot._channel_scope.reset(scope)
    assert bot.get_row(uid)==("First member",None)
    assert bot.recently_expired_page(0)==([],0)
    msg=SimpleNamespace(edit_text=AsyncMock())
    q=SimpleNamespace(data="2|e:0",answer=AsyncMock(),message=msg)
    update=SimpleNamespace(callback_query=q,effective_user=SimpleNamespace(id=42),effective_chat=SimpleNamespace(type="private"))
    asyncio.run(bot.on_button(update,SimpleNamespace(bot=Mock())))
    assert "Channel 2" in msg.edit_text.call_args.args[0]
    assert "Second expired" in msg.edit_text.call_args.args[0]
    assert "First member" not in msg.edit_text.call_args.args[0]
    assert msg.edit_text.call_args.kwargs["reply_markup"].inline_keyboard[-1][0].callback_data=="2|d:home"



# Member/broadcast regression tests use the same disposable database and fake
# Telegram calls; never contact the production bot.
@pytest.mark.usefixtures("clean")
def test_private_opt_in_does_not_import_join_records_or_send_before_confirm():
    bot.apply_plan(700,"Channel join only","L",bot.new_action())
    bot.record_private_start(701)
    bot.record_private_start(702)
    bot.record_private_start(703)
    bot.record_private_start(42)
    assert bot.set_member_preference(701,"announcements",True)
    assert bot.set_member_preference(703,"reminders",True)
    bot.set_member_preference(42,"announcements",True)
    token = bot.create_broadcast(42,111,10)
    assert bot.create_broadcast(42,111,11)==token
    assert bot.broadcast_report(42,token)[2]=={"pending":1}
    assert bot.broadcast_report(99,token) is None
    tg=SimpleNamespace(copy_message=AsyncMock())
    asyncio.run(bot.deliver_broadcast(tg,42,token,"continue"))
    tg.copy_message.assert_not_awaited()
    asyncio.run(bot.deliver_broadcast(tg,42,token,"send"))
    assert tg.copy_message.await_count==1
    assert tg.copy_message.call_args.kwargs["chat_id"]==701
    asyncio.run(bot.deliver_broadcast(tg,42,token,"send"))
    asyncio.run(bot.deliver_broadcast(tg,42,token,"retry"))
    assert tg.copy_message.await_count==1
    assert bot.broadcast_report(42,token)[2]=={"sent":1}
    assert bot.get_row(700) is not None


@pytest.mark.usefixtures("clean")
def test_broadcast_report_blocked_retry_and_uncertain(monkeypatch):
    from telegram.error import Forbidden,BadRequest,TimedOut
    for uid in range(801,806):
        bot.record_private_start(uid)
        bot.set_member_preference(uid,"announcements",True)
    token=bot.create_broadcast(42,112,20)
    bot.set_member_preference(805,"announcements",False)
    async def fake_copy(**kw):
        uid=kw["chat_id"]
        if uid==802:
            raise Forbidden("Forbidden: bot was blocked by the user")
        if uid==803:
            raise BadRequest("Bad Request: test")
        if uid==804:
            raise TimedOut()
    tg=SimpleNamespace(copy_message=AsyncMock(side_effect=fake_copy))
    asyncio.run(bot.deliver_broadcast(tg,42,token,"send"))
    report=bot.broadcast_report(42,token)[2]
    assert report=={"sent":1,"blocked":1,"failed":1,"uncertain":1,"skipped":1}
    assert bot.member_preferences(802) is None
    text,_=bot.report_ui(42,token)
    assert "Successful: 1" in text and "Blocked: 1" in text and "Failed: 2" in text
    tg.copy_message=AsyncMock()
    asyncio.run(bot.deliver_broadcast(tg,42,token,"retry"))
    assert [x.kwargs["chat_id"] for x in tg.copy_message.await_args_list]==[803]
    assert bot.broadcast_report(42,token)[2]["sent"]==2


@pytest.mark.usefixtures("clean")
def test_broadcast_lease_cancel_and_resumption():
    for uid in (811,812):
        bot.record_private_start(uid)
        bot.set_member_preference(uid,"announcements",True)
    cancelled=bot.create_broadcast(42,113,21)
    bot.cancel_broadcast(42,cancelled)
    assert bot.acquire_broadcast(42,cancelled,"send") is None
    token=bot.create_broadcast(42,114,22)
    first=bot.acquire_broadcast(42,token,"send")
    assert first and bot.acquire_broadcast(42,token,"continue") is None
    attempted=bot.claim_recipient(token,first[0])
    with bot.primary_db() as c:
        c.execute("UPDATE public.broadcast_jobs SET lease_until=now()-interval '1 minute' WHERE job_id=%s",(token,))
    tg=SimpleNamespace(copy_message=AsyncMock())
    asyncio.run(bot.deliver_broadcast(tg,42,token,"continue"))
    assert tg.copy_message.await_count==1
    assert tg.copy_message.call_args.kwargs["chat_id"]!=attempted
    assert bot.broadcast_report(42,token)[2]=={"sent":1,"uncertain":1}


def test_member_and_broadcast_callback_guards(monkeypatch):
    q=SimpleNamespace(data="b:send:fake",answer=AsyncMock())
    update=SimpleNamespace(callback_query=q,effective_user=SimpleNamespace(id=999),
                           effective_chat=SimpleNamespace(id=999,type="private"))
    tg=SimpleNamespace(copy_message=AsyncMock())
    asyncio.run(bot.broadcast_button(update,SimpleNamespace(bot=tg)))
    tg.copy_message.assert_not_awaited()
    q.data="m:details"
    update.effective_chat.type="group"
    asyncio.run(bot.member_button(update,SimpleNamespace(bot=tg)))
    assert q.answer.await_count==2


def test_broadcast_command_is_admin_only_and_requires_reply():
    reply=AsyncMock()
    update=SimpleNamespace(effective_user=SimpleNamespace(id=43),effective_chat=SimpleNamespace(type="private"),message=SimpleNamespace(reply_text=reply),update_id=1)
    tg=SimpleNamespace(copy_message=AsyncMock())
    asyncio.run(bot.broadcast_cmd(update,SimpleNamespace(bot=tg)))
    reply.assert_not_awaited()
    tg.copy_message.assert_not_awaited()


def test_receipt_has_dynamic_bot_link_and_member_name():
    now=datetime.now(timezone.utc)
    receipt=bot.detailed_receipt("Sample", "1 month",now,now,now+timedelta(days=30),"Member (@sample)","SampleBot")
    assert receipt.startswith("Subscription Receipt 🧾")
    assert "Name: @sample" in receipt and "https://t.me/SampleBot" in receipt
    assert "Thank you" not in receipt and "Activated:" not in receipt


@pytest.mark.usefixtures("clean")
def test_renewals_opt_in_calendar_day_and_duplicate_suppression(monkeypatch):
    for uid in (820,821,822,823,824):
        bot.record_private_start(uid)
        bot.set_member_preference(uid,"reminders", uid !=821)
        bot.apply_plan(uid,"Member","L" if uid==822 else "M1",bot.new_action())
    with bot.db() as c:
        c.execute("UPDATE subscriptions SET expires_at=now()+interval '3 days' WHERE user_id IN (820,821,823)")
        c.execute("UPDATE subscriptions SET expires_at=now()+interval '2 days' WHERE user_id=824")
    assert {x[0] for x in bot.eligible_renewals()}=={820,823}
    tg=SimpleNamespace(get_chat=AsyncMock(return_value=SimpleNamespace(title="First")),
                       get_chat_member=AsyncMock(side_effect=lambda c,u: SimpleNamespace(status="left" if u==823 else "member")),
                       send_message=AsyncMock())
    monkeypatch.setattr(bot,"_channel_title",None)
    monkeypatch.setenv("RENEWAL_CONTACT_USERNAME","TestAdminExample")
    assert asyncio.run(bot.send_due_renewals(tg))==1
    assert tg.send_message.await_count==1
    args=tg.send_message.call_args
    assert args.args[0]==820 and "Plan:" in args.args[1] and "Expiry:" in args.args[1]
    url=args.kwargs["reply_markup"].inline_keyboard[0][0].url
    assert urlsplit(url).netloc=="t.me"
    assert urlsplit(url).path=="/TestAdminExample"
    draft=parse_qs(urlsplit(url).query)["text"][0]
    assert draft.startswith("Hi, I want to renew my plan.\n\nChannel: First\nCurrent Plan: ")
    assert "Expiry: " in draft and "Renew for:" not in draft and "Price:" not in draft
    assert asyncio.run(bot.send_due_renewals(tg))==0
    assert tg.send_message.await_count==1


def test_member_details_reads_only_caller_in_each_scope(monkeypatch):
    called=[]
    second=-1003333333333
    monkeypatch.setattr(bot,"CHANNEL_IDS",(bot.CHANNEL_ID,second))
    def records(uid):
        called.append((bot.active_channel(),uid))
        return (("Member",None,"Lifetime"),None)
    monkeypatch.setattr(bot,"member_records",records)
    monkeypatch.setattr(bot,"channel_title",AsyncMock(return_value="Test channel"))
    text=asyncio.run(bot.subscription_details(SimpleNamespace(),1001))
    assert called==[(bot.CHANNEL_ID,1001),(second,1001)]
    assert text.count("Unlimited")==2
    assert bot.active_channel()==bot.CHANNEL_ID


def test_member_upgrade_preserves_existing_records_and_both_channels(two_channels):
    # Both scopes contain existing subscriber data before initializing new
    # tables; repeat the additive bootstrap and exercise the new paths.
    scopes=bot.CHANNEL_IDS
    def snapshot():
        result={}
        for cid in scopes:
            marker=bot._channel_scope.set(cid)
            try:
                with bot.db() as c:
                    result[cid]=c.execute("SELECT user_id,name,expires_at,plan_label FROM subscriptions ORDER BY user_id").fetchall()
            finally:
                bot._channel_scope.reset(marker)
        return result
    bot.apply_plan(9991,"Existing primary","M3",bot.new_action())
    marker=bot._channel_scope.set(two_channels)
    try:
        bot.apply_plan(9991,"Existing secondary","L",bot.new_action())
        bot.apply_plan(9992,"Existing second member","M1",bot.new_action())
    finally:
        bot._channel_scope.reset(marker)
    before=snapshot()
    assert [len(before[c]) for c in scopes]==[1,2]
    bot._ready=False
    bot._extra_ready.discard(two_channels)
    assert snapshot()==before
    bot.record_private_start(9991)
    bot.set_member_preference(9991,"announcements",True)
    token=bot.create_broadcast(42,115,23)
    tg=SimpleNamespace(copy_message=AsyncMock())
    asyncio.run(bot.deliver_broadcast(tg,42,token,"send"))
    assert tg.copy_message.await_count==1
    assert bot.CHANNEL_IDS==scopes
    assert snapshot()==before


@pytest.mark.usefixtures("clean")
def test_clean_member_start_and_disclosed_receipt_enrollment(monkeypatch):
    monkeypatch.setenv("RENEWAL_CONTACT_USERNAME","TestAdminExample")
    monkeypatch.setattr(bot,"_member_commands_cache",{})
    tg=SimpleNamespace(set_my_commands=AsyncMock())
    msg=SimpleNamespace(reply_text=AsyncMock())
    uid=9101
    update=SimpleNamespace(message=msg,effective_user=SimpleNamespace(id=uid,first_name="Example"),
                           effective_chat=SimpleNamespace(id=uid,type="private"))
    asyncio.run(bot.start(update,SimpleNamespace(bot=tg,args=[])))
    assert msg.reply_text.call_args.args[0]=="Welcome to Charon, Example.\n\nManage your membership with ease."
    keys=msg.reply_text.call_args.kwargs["reply_markup"].inline_keyboard
    assert [[b.text for b in row] for row in keys]==[
        ["My Subscription","Expiry Date"],["My Receipt","Renew Plan"]]
    assert keys[1][1].callback_data=="m:renew" and keys[1][1].url is None
    assert bot.member_preferences(uid)==(False,True)
    assert [x.command for x in tg.set_my_commands.await_args.args[0]]==["start","subscribe","reminders","stop"]
    # An existing non-promotional opt-out is not silently changed by a Start.
    asyncio.run(bot.stop_cmd(update,SimpleNamespace(bot=tg)))
    asyncio.run(bot.start(update,SimpleNamespace(bot=tg,args=["membership_updates"])))
    assert bot.member_preferences(uid)==(False,False)
    # A new user starts via a receipt that disclosed announcements and reminders.
    new_uid=9102
    update.effective_user.id=new_uid
    update.effective_chat.id=new_uid
    asyncio.run(bot.start(update,SimpleNamespace(bot=tg,args=["membership_updates"])))
    assert bot.member_preferences(new_uid)==(True,True)
    now=datetime.now(timezone.utc)
    receipt=bot.detailed_receipt("Example","1 month",now,now,now+timedelta(days=30),"Member","SampleBot")
    assert "channel updates" in receipt and "reminders" in receipt
    assert "https://t.me/SampleBot?start=membership_updates" in receipt
    asyncio.run(bot.stop_cmd(update,SimpleNamespace(bot=tg)))
    assert bot.member_preferences(new_uid)==(False,False)
    asyncio.run(bot.subscribe_cmd(update,SimpleNamespace(bot=tg)))
    assert bot.member_preferences(new_uid)==(True,False)
    asyncio.run(bot.reminders_cmd(update,SimpleNamespace(bot=tg)))
    assert bot.member_preferences(new_uid)==(True,True)


@pytest.mark.usefixtures("clean")
def test_additive_member_preference_migration_no_silent_reenrollment():
    # Simulate v1 schema in disposable CI database only; old consent survives.
    bot.record_private_start(9111)
    bot.set_member_preference(9111,"reminders",False)
    bot.set_member_preference(9111,"announcements",False)
    bot.record_private_start(9112,True)
    with bot.primary_db() as c:
        c.execute("ALTER TABLE public.bot_private_users DROP COLUMN started_via_receipt")
    bot._ready=False
    bot.record_private_start(9111,True)
    bot.record_private_start(9112,False)
    assert bot.member_preferences(9111)==(False,False)
    assert bot.member_preferences(9112)==(True,True)
    with bot.primary_db() as c:
        assert c.execute("SELECT started_via_receipt FROM public.bot_private_users WHERE user_id=9111").fetchone()==(False,)


def test_own_expiry_and_receipt_two_channel_scope_preserves_records(two_channels,monkeypatch):
    uid=9121
    other_uid=9122
    bot.apply_plan(uid,"Own primary","M1",bot.new_action())
    bot.apply_plan(other_uid,"Different user name","M6",bot.new_action())
    marker=bot._channel_scope.set(two_channels)
    try:
        # Legacy lifetime record without a saved receipt timestamp.
        with bot.db() as c:
            c.execute("INSERT INTO subscriptions(user_id,name,expires_at,plan_label) VALUES(%s,%s,NULL,%s)",
                      (uid,"Own legacy second","Lifetime"))
        bot.apply_plan(other_uid,"Other secret member","M3",bot.new_action())
    finally:
        bot._channel_scope.reset(marker)
    async def title(_):
        return "Primary" if bot.active_channel()==bot.CHANNEL_ID else "Secondary"
    monkeypatch.setattr(bot,"channel_title",title)
    tg=SimpleNamespace(username="SampleBot")
    receipts=asyncio.run(bot.member_receipts(tg,uid))
    assert "Name: Own primary" in receipts and "Start:" in receipts
    assert "Secondary" in receipts and "Start: Not recorded" in receipts
    assert "Other secret member" not in receipts and "Different user name" not in receipts
    assert receipts.count("https://t.me/SampleBot?start=membership_updates")==1 and "Thank you" not in receipts
    expiry=asyncio.run(bot.expiry_details(tg,uid))
    assert "Primary" in expiry and "Secondary" in expiry and "Days remaining: Unlimited" in expiry
    assert bot.get_row(other_uid)[0]=="Different user name"
    assert bot.active_channel()==bot.CHANNEL_ID


def test_member_menu_exact_and_renewal_fallback(monkeypatch):
    monkeypatch.setattr(bot,"renewal_contact",lambda:"")
    rows=bot.member_menu(999).inline_keyboard
    assert [[b.text for b in row] for row in rows]==[
        ["My Subscription","Expiry Date"],["My Receipt","Renew Plan"]]
    assert rows[1][1].callback_data=="m:renew"


def test_renewal_chooser_own_channel_and_prices(monkeypatch):
    first=bot.CHANNEL_ID
    second=-1003333333333
    monkeypatch.setattr(bot,"CHANNEL_IDS",(first,second))
    monkeypatch.setattr(bot,"renewal_contact",lambda:"TestAdminExample")
    now=datetime(2027,1,28,5,tzinfo=timezone.utc)
    records={(first,1001):("Own primary","ignored","1 Month"),(second,1001):("Own second",None,"Lifetime"),
             (first,1002):("Other",now,"3 Months")}
    records[(first,1001)]=("Own primary",now,"1 Month")
    called=[]
    def own(uid):
        called.append((bot.active_channel(),uid))
        return records.get((bot.active_channel(),uid)),None
    monkeypatch.setattr(bot,"member_records",own)
    async def title(_):
        return "Primary actual" if bot.active_channel()==first else "Secondary actual"
    monkeypatch.setattr(bot,"channel_title",title)
    tg=SimpleNamespace()
    text,markup=asyncio.run(bot.renewal_options(tg,1001))
    assert text=="Choose your channel."
    assert [x[0].text for x in markup.inline_keyboard]==["Primary actual","Secondary actual","Back"]
    assert called==[(first,1001),(second,1001)]
    text,markup=asyncio.run(bot.renewal_options(tg,1001,0))
    assert text=="Choose your renewal plan."
    keys=markup.inline_keyboard
    assert [[b.text for b in row] for row in keys]==[
        ["1 Month · ₹199","3 Months · ₹399"],["6 Months · ₹599","Lifetime · ₹1,299"],["Back"]]
    assert keys[2][0].callback_data=="m:back"
    for b,(plan,price) in zip([*keys[0],*keys[1]],bot.RENEWAL_PLANS):
        assert urlsplit(b.url).path=="/TestAdminExample"
        assert parse_qs(urlsplit(b.url).query)["text"]==[
          f"Hi, I want to renew my plan.\n\nChannel: Primary actual\nCurrent Plan: 1 Month\nExpiry: 28 Jan 2027\nRenew for: {plan}\nPrice: {price}"]
    _,markup=asyncio.run(bot.renewal_options(tg,1001,1))
    assert "Expiry: No expiry" in parse_qs(urlsplit(markup.inline_keyboard[0][0].url).query)["text"][0]
    text,markup=asyncio.run(bot.renewal_options(tg,1002))
    assert text=="Choose your renewal plan."
    text,_=asyncio.run(bot.renewal_options(tg,1002,1))
    assert text=="That channel selection is no longer available."
    text,markup=asyncio.run(bot.renewal_options(tg,1003))
    assert text=="No current subscription. Contact Admin for available plans."
    assert parse_qs(urlsplit(markup.inline_keyboard[0][0].url).query)["text"]==[
      "Hi, I want to subscribe. Please share the available plans."]
    text,_=asyncio.run(bot.renewal_options(tg,1003,1))
    assert text=="That channel selection is no longer available."
    assert bot.active_channel()==first


def test_renewal_callback_and_back_private_guard(monkeypatch):
    uid=1005
    monkeypatch.setattr(bot,"member_preferences",lambda uid:(False,True))
    monkeypatch.setattr(bot,"renewal_options",AsyncMock(return_value=("Choose your renewal plan.",bot.member_menu(uid))))
    monkeypatch.setattr(bot,"render",AsyncMock())
    q=SimpleNamespace(data="m:renew",message=SimpleNamespace(),answer=AsyncMock())
    update=SimpleNamespace(callback_query=q,effective_user=SimpleNamespace(id=uid,first_name="Example"),
                           effective_chat=SimpleNamespace(id=uid,type="private"))
    tg=SimpleNamespace()
    ctx=SimpleNamespace(bot=tg)
    asyncio.run(bot.member_button(update,ctx))
    bot.renewal_options.assert_awaited_once_with(tg,uid,None)
    q.data="m:back"
    asyncio.run(bot.member_button(update,ctx))
    assert bot.render.await_args.args[1]=="Welcome to Charon, Example.\n\nManage your membership with ease."
    q.data="m:renew:1"
    update.effective_chat.type="group"
    asyncio.run(bot.member_button(update,ctx))
    assert bot.renewal_options.await_count==1


def test_receipt_copy_limit_name_and_link_preservation():
    now=datetime(2026,12,28,0,30,tzinfo=timezone.utc)
    receipt=bot.detailed_receipt("Example channel","1 month",now,now,now+timedelta(days=31),"Example (@example)","CharonTestBot")
    compact=bot.compact_receipt(receipt)
    assert compact and len(compact)<=256
    assert "Name: @example" in compact and "Plan: 1 month" in compact
    assert "Start: 2026-12-28 06:00 IST" in compact and "Expiry: 2027-01-28 06:00 IST" in compact and "Activated:" not in compact
    assert "Start bot:" in compact and "https://t.me/CharonTestBot?start=membership_updates" in compact
    rows=bot.receipt_buttons(301,"Member",receipt).inline_keyboard
    assert rows[0][0].text=="Copy compact receipt"
    assert rows[0][0].to_dict()["copy_text"]["text"]==compact
    exact=bot.receipt_buttons(301,"Member","X"*256).inline_keyboard
    assert exact[0][0].text=="Copy receipt" and exact[0][0].to_dict()["copy_text"]["text"]=="X"*256
    impossible=bot.detailed_receipt("A"*200,"1 month",now,now,now,"B"*50,"CharonTestBot")
    assert bot.compact_receipt(impossible) is None
    assert len(bot.receipt_buttons(301,"Member",impossible).inline_keyboard)==1


def test_receipt_privacy_fallback_retains_compact_copy(monkeypatch):
    from telegram.error import BadRequest
    now=datetime(2026,12,28,0,30,tzinfo=timezone.utc)
    receipt=bot.detailed_receipt("Example channel","1 month",now,now,now+timedelta(days=31),"Example","CharonTestBot")
    monkeypatch.setattr(bot,"prepare_receipt",AsyncMock(return_value=("ready",receipt,"Example")))
    reply=AsyncMock(side_effect=[None,BadRequest("BUTTON_USER_PRIVACY_RESTRICTED"),None])
    q=SimpleNamespace(data="t:301:abc",answer=AsyncMock(),message=SimpleNamespace(reply_text=reply))
    update=SimpleNamespace(callback_query=q,effective_user=SimpleNamespace(id=42),effective_chat=SimpleNamespace(id=42,type="private"))
    asyncio.run(bot.on_button(update,SimpleNamespace(bot=SimpleNamespace())))
    assert reply.await_count==3 and reply.await_args.args[0]==bot.receipt_html(receipt)
    assert reply.await_args.kwargs["parse_mode"]=="HTML" and reply.await_args.kwargs["disable_web_page_preview"] is True
    assert reply.await_args.kwargs["reply_markup"].inline_keyboard[0][0].text=="Copy compact receipt"


def test_bot_users_scope_pagination_and_preservation(two_channels):
    uid=10000
    for offset in range(bot.PAGE_SIZE+2):
        bot.record_private_start(uid+offset)
    bot.record_private_start(42) # accidental admin entry does not count
    bot.apply_plan(uid,"Private member (@private_member)","M1",bot.new_action())
    bot.apply_plan(9000,"Channel-only member","M1",bot.new_action())
    bot.set_member_preference(uid,"announcements",True)
    bot.block_private_user(uid+1)
    marker=bot._channel_scope.set(two_channels)
    try:
        bot.apply_plan(uid,"Private member secondary","L",bot.new_action())
        bot.apply_plan(uid+1,"Second only","M3",bot.new_action())
        bot.apply_plan(9001,"Secondary join only","M6",bot.new_action())
    finally:
        bot._channel_scope.reset(marker)
    with bot.primary_db() as c:
        before=c.execute("SELECT * FROM public.bot_private_users ORDER BY user_id").fetchall()
    counts,page,rows,records=bot.bot_users_page(0)
    assert counts==(bot.PAGE_SIZE+2,1,1,bot.PAGE_SIZE+1)
    assert page==0 and len(rows)==bot.PAGE_SIZE
    assert records[0][uid][1]=="Private member (@private_member)" and records[1][uid][2] is None
    assert all(r[0]>=uid for r in rows)
    message=SimpleNamespace(edit_text=AsyncMock())
    q=SimpleNamespace(data="2|d:botusers:0",answer=AsyncMock(),message=message)
    update=SimpleNamespace(callback_query=q,effective_user=SimpleNamespace(id=42),effective_chat=SimpleNamespace(id=42,type="private"))
    asyncio.run(bot.on_button(update,SimpleNamespace(bot=SimpleNamespace())))
    text=message.edit_text.await_args.args[0]
    assert "Bot Users (10)" in text and "Channel 1: Active" in text and "Channel 2: Lifetime" in text
    assert "Channel-only member" not in text and "Secondary join only" not in text
    buttons=message.edit_text.await_args.kwargs["reply_markup"].inline_keyboard
    assert buttons[0][0].callback_data=="2|d:botusers:1" and buttons[-1][0].callback_data=="2|d:home"
    q.data="2|d:botusers:1"
    asyncio.run(bot.on_button(update,SimpleNamespace(bot=SimpleNamespace())))
    assert "Page 2/2" in message.edit_text.await_args.args[0]
    assert "Previous" in [b.text for row in message.edit_text.await_args.kwargs["reply_markup"].inline_keyboard for b in row]
    with bot.primary_db() as c:
        assert c.execute("SELECT * FROM public.bot_private_users ORDER BY user_id").fetchall()==before
    assert bot.get_row(9000)[0]=="Channel-only member"
    assert bot.active_channel()==bot.CHANNEL_ID


def test_bot_users_admin_guard(monkeypatch):
    assert any(b.text=="👤 Bot Users" for row in bot.menu().inline_keyboard for b in row)
    page=AsyncMock()
    monkeypatch.setattr(bot,"send_bot_users_page",page)
    q=SimpleNamespace(data="d:botusers:0",answer=AsyncMock())
    for uid,chat in [(999,"private"),(42,"group")]:
        update=SimpleNamespace(callback_query=q,effective_user=SimpleNamespace(id=uid),effective_chat=SimpleNamespace(id=uid,type=chat))
        asyncio.run(bot.on_button(update,SimpleNamespace()))
    page.assert_not_awaited()


def test_member_views_hide_unsubscribed_channel_names_at_callback(monkeypatch):
    first=bot.CHANNEL_ID
    second=-1003333333333
    monkeypatch.setattr(bot,"CHANNEL_IDS",(first,second))
    monkeypatch.setattr(bot,"member_preferences",lambda uid:(False,True))
    monkeypatch.setattr(bot,"renewal_contact",lambda:"TestAdminExample")
    now=datetime(2026,12,28,0,30,tzinfo=timezone.utc)
    expiry=now+timedelta(days=31)
    own={first:("Own name",expiry,"1 month")}
    title_calls=[]
    lookup_calls=[]
    def records(uid):
        lookup_calls.append(uid)
        return own.get(bot.active_channel()) if uid==1001 else None,None
    def receipt(uid):
        lookup_calls.append(uid)
        if uid==1001 and bot.active_channel()==first:
            return ("Own name","1 month",expiry,now-timedelta(days=2),"1 month",now,expiry)
        return None
    async def title(_):
        title_calls.append(bot.active_channel())
        return "Private Primary" if bot.active_channel()==first else "Private Secondary"
    monkeypatch.setattr(bot,"member_records",records)
    monkeypatch.setattr(bot,"own_receipt_record",receipt)
    monkeypatch.setattr(bot,"channel_title",title)
    q=SimpleNamespace(data="",message=SimpleNamespace(edit_text=AsyncMock()),answer=AsyncMock())
    update=SimpleNamespace(callback_query=q,effective_user=SimpleNamespace(id=1001,first_name="Member"),
                           effective_chat=SimpleNamespace(id=1001,type="private"))
    ctx=SimpleNamespace(bot=SimpleNamespace(username="CharonTestBot"))
    for data in ("m:details","m:expiry","m:receipt","m:renew"):
        q.data=data
        asyncio.run(bot.member_button(update,ctx))
        text=q.message.edit_text.await_args.args[0]
        markup=q.message.edit_text.await_args.kwargs["reply_markup"]
        assert "Private Secondary" not in text and "Private Secondary" not in str(markup)
        if data!="m:renew":
            assert "Private Primary" in text
        if data=="m:receipt":
            assert "Subscription Receipt" in text and "Name: Own name" in text and "Plan: 1 month" in text
            assert "Start: 28 Dec 2026, 06:00 AM IST" in text and "Expiry: 28 Jan 2027, 06:00 AM IST" in text
            assert "Activated:" not in text and "Thank you" not in text
            assert "Start our official membership bot for subscription details, renewals, reminders and channel updates: " in text
            assert '<a href="https://t.me/CharonTestBot?start=membership_updates">Start Charon Bot</a>' in text
            assert q.message.edit_text.await_args.kwargs["parse_mode"]=="HTML"
            assert q.message.edit_text.await_args.kwargs["disable_web_page_preview"] is True
    assert title_calls==[first]*4 and lookup_calls==[1001]*8
    update.effective_user.id=1002;update.effective_chat.id=1002
    title_calls.clear()
    for data in ("m:details","m:expiry","m:receipt","m:renew","m:renew:1"):
        q.data=data
        asyncio.run(bot.member_button(update,ctx))
        text=q.message.edit_text.await_args.args[0]
        markup=q.message.edit_text.await_args.kwargs["reply_markup"]
        assert "Private" not in text and "Private" not in str(markup)
    assert title_calls==[]
    previous=q.message.edit_text.await_count
    update.effective_chat.type="group"
    q.data="m:receipt"
    asyncio.run(bot.member_button(update,ctx))
    assert q.message.edit_text.await_count==previous
    assert bot.active_channel()==first


def test_member_receipt_html_escapes_dynamic_fields(monkeypatch):
    now=datetime(2026,12,28,0,30,tzinfo=timezone.utc)
    monkeypatch.setattr(bot,"CHANNEL_IDS",(bot.CHANNEL_ID,))
    monkeypatch.setattr(bot,"own_receipt_record",lambda uid:("<b>Member & test</b>","1 month",now,now,"1 month",now,now))
    monkeypatch.setattr(bot,"channel_title",AsyncMock(return_value="Channel <x> & Y"))
    result=asyncio.run(bot.member_receipts(SimpleNamespace(username="CharonTestBot"),12345))
    assert "Channel &lt;x&gt; &amp; Y" in result
    assert "&lt;b&gt;Member &amp; test&lt;/b&gt;" in result
    assert result.count("<a href=")==1 and result.count("</a>")==1
    assert "Start Charon Bot</a>" in result


def test_admin_receipt_matches_member_and_keeps_link(monkeypatch):
    now=datetime(2026,12,28,0,30,tzinfo=timezone.utc)
    expiry=now+timedelta(days=31)
    raw=bot.detailed_receipt("Channel <x> & Y","1 month",now-timedelta(days=2),now,expiry,"<b>Member & Test</b>","CharonTestBot")
    assert "Activated" not in raw
    monkeypatch.setattr(bot,"prepare_receipt",AsyncMock(return_value=("ready",raw,"<b>Member & Test</b>")))
    monkeypatch.setattr(bot,"CHANNEL_IDS",(bot.CHANNEL_ID,))
    monkeypatch.setattr(bot,"own_receipt_record",lambda uid:("<b>Member & Test</b>","1 month",expiry,now,"1 month",now,expiry))
    monkeypatch.setattr(bot,"channel_title",AsyncMock(return_value="Channel <x> & Y"))
    member=asyncio.run(bot.member_receipts(SimpleNamespace(username="CharonTestBot"),301))
    reply=AsyncMock()
    q=SimpleNamespace(data="t:301:abc",answer=AsyncMock(),message=SimpleNamespace(reply_text=reply))
    update=SimpleNamespace(callback_query=q,effective_user=SimpleNamespace(id=42),effective_chat=SimpleNamespace(id=42,type="private"))
    asyncio.run(bot.on_button(update,SimpleNamespace(bot=SimpleNamespace())))
    assert reply.await_count==2 and reply.await_args.args[0]==member
    assert "Channel &lt;x&gt; &amp; Y" in member and "&lt;b&gt;Member &amp; Test&lt;/b&gt;" in member
    assert "Activated:" not in member and "[Channel" not in member
    assert member.endswith('<a href="https://t.me/CharonTestBot?start=membership_updates">Start Charon Bot</a>')
    assert reply.await_args.kwargs["parse_mode"]=="HTML" and reply.await_args.kwargs["disable_web_page_preview"] is True
    buttons=reply.await_args.kwargs["reply_markup"].inline_keyboard
    assert any(b.to_dict().get("copy_text",{}).get("text","").endswith("https://t.me/CharonTestBot?start=membership_updates") for row in buttons for b in row)
    # Nonadmin and group cannot fetch or display another member's receipt.
    for uid,chat in [(999,"private"),(42,"group")]:
        update.effective_user.id=uid;update.effective_chat.type=chat
        asyncio.run(bot.on_button(update,SimpleNamespace(bot=SimpleNamespace())))
    assert bot.prepare_receipt.await_count==1 and reply.await_count==2


def test_admin_long_receipt_plaintext_fallback_includes_link(monkeypatch):
    now=datetime(2026,12,28,0,30,tzinfo=timezone.utc)
    raw=bot.detailed_receipt("A"*200,"1 month",now,now,now,"B"*50,"CharonTestBot")
    monkeypatch.setattr(bot,"prepare_receipt",AsyncMock(return_value=("ready",raw,"B"*50)))
    reply=AsyncMock()
    q=SimpleNamespace(data="t:301:abc",answer=AsyncMock(),message=SimpleNamespace(reply_text=reply))
    update=SimpleNamespace(callback_query=q,effective_user=SimpleNamespace(id=42),effective_chat=SimpleNamespace(id=42,type="private"))
    asyncio.run(bot.on_button(update,SimpleNamespace(bot=SimpleNamespace())))
    assert reply.await_count==4
    assert reply.await_args_list[1].args[0]==bot.receipt_html(raw)
    assert reply.await_args_list[1].kwargs["parse_mode"]=="HTML"
    assert reply.await_args.args[0]==raw and "https://t.me/CharonTestBot?start=membership_updates" in raw
    assert "parse_mode" not in reply.await_args.kwargs
