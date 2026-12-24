# Telegram channel subscription bot - second channel (GitHub + Vercel)

Flow:
1. Someone joins your channel using your invite link.
2. Bot messages **you only** (no DM to the user): "Who joined, how long?"
3. You tap **1 Month / 3 Months / 6 Months / Lifetime / Remove now**.
4. Daily cron removes anyone whose time is up. Lifetime users are never removed.

## 1. Telegram setup
- Create a NEW bot with @BotFather -> `BOT_TOKEN`
- Add the bot to the new channel as **admin** (needs "Ban users" + "Invite users").
  Being admin is also what makes Telegram send join events to the bot.
- `CHANNEL_ID`: looks like `-100xxxxxxxxxx`. Easy way: forward a channel post to @RawDataBot.
- `ADMIN_IDS`: your own Telegram user ID (get it from @userinfobot).
- Open the bot once and press Start, otherwise it can't message you.
- Use a **private invite link** for subscribers (not a public @username channel).

## 2. Database
Create a NEW Neon database (separate from the first bot) -> gives `DATABASE_URL`.
Tables are created automatically.

## 3. Deploy
1. Import this repo in Vercel as a new project.
2. Add environment variables:
   `BOT_TOKEN, CHANNEL_ID, DATABASE_URL, ADMIN_IDS, WEBHOOK_SECRET, CRON_SECRET, TZ_NAME`
3. Deploy, then register the webhook **once** (note `chat_member` in allowed_updates):

```
curl -X POST "https://api.telegram.org/bot<BOT_TOKEN>/setWebhook" \
  -H "Content-Type: application/json" \
  -d '{"url":"https://<your-app>.vercel.app/api/webhook","secret_token":"<WEBHOOK_SECRET>","allowed_updates":["message","callback_query","chat_member"]}'
```

## 4. Owner commands
- `/list` - all subscribers with expiry
- `/expiring [days]` - who expires soon
- `/add <user_id> <3m|6m|life>` - add manually
- `/revoke <user_id>` - remove now

## Notes
- Cron: `vercel.json` runs `/api/cron` daily at 00:00 UTC (05:30 AM IST).
- Removal = ban then unban, so the person can rejoin with a new link after renewing.
- If a removal fails, the user stays in the DB and is retried next day.

## Admin dashboard and reliability

- Open the bot in a **private chat** and run `/start` to access Dashboard,
  Subscribers, Pending approvals, Expiring soon, Add / renew, Find, Backups,
  and Settings. Existing slash commands remain supported; `/pending` shows
  new members awaiting a decision and `/add <id>` opens a plan picker.
- Unassigned new members are tracked until a plan is assigned or they leave;
  the daily check reminds admins about outstanding approvals. No automatic
  removal is performed solely for a pending approval.
- A plan prompt uses a shared, atomic action ID, so duplicate taps and webhook
  retries do not extend the same subscription twice. Existing lifetime members
  are not accidentally shortened to a timed plan.
- Manual removal is an immediate admin-only action (one tap), protected against
  repeat delivery of the same button. The expiry job checks the record again before
  removing a member. Subscriber details are accessible only in configured
  admins' private chats.
- Webhook processing failures return a retryable HTTP status instead of
  silently acknowledging failed updates. Webhook/cron failures attempt to notify
  configured admins and log the error type without revealing secrets.
- Before the daily removal job, a snapshot of subscriptions and pending approvals
  is saved in the **second bot's own database**, with 14 daily dates retained.
  The Backups menu can download the latest JSON snapshot or export the current
  list as CSV; keep an exported copy separately if you need recovery after
  complete database loss. No external payment or backup service is configured.
- Preview deployments cannot process Telegram webhooks, change webhook
  registration, or run cron jobs. The existing production webhook does not
  need to change for a normal redeployment.

The schema upgrade is additive and initialized automatically on first database
access. It does **not** replace or delete existing subscription records. Keep
this bot connected to its dedicated database, never the first bot's database.

### Tests

Run `pip install -r requirements-dev.txt` and `python -m pytest -q`. Tests use a
throwaway local PostgreSQL server (or the CI-provided `bot_test` database), fake
Telegram credentials, and mocked network operations, not the live bot. GitHub
Actions runs these checks on pushes and pull requests.
