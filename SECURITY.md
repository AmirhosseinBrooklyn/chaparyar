# Security policy

## Reporting a vulnerability

Please do not open a public issue. Use **Security → Report a vulnerability** on this repository
(private vulnerability reporting). Only the latest release is supported.

## What to protect

| File | Why |
| --- | --- |
| `data/*.session` | Full access to your Telegram account |
| `.env` | API ID, API hash and admin IDs |
| `data/database.db`, `data/autoreply_stats.json`, logs | Personal data of the people who message you |

Keep them outside any web root, readable only by the service user, and out of backups you share.

## If a session file or API hash leaks

1. In Telegram open **Settings → Devices** and terminate the userbot session.
2. Turn on two-step verification.
3. Delete the `.session` file and log in again.
4. Treat a leaked `API_HASH` as public: it cannot be rotated freely, so watch the account.
