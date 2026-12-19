<div align="center">

[**English**](README.md) · [فارسی](README.fa.md)

<img src="assets/banner.jpg" alt="Chaparyar: a self-hosted Telegram userbot that queues broadcasts to private chats and sends keyword auto-replies" width="100%">

# <img src="assets/logo.svg" width="36" alt=""> Chaparyar

**Your personal Telegram courier, self-hosted.**

[![CI](https://github.com/AmirhosseinBrooklyn/chaparyar/actions/workflows/ci.yml/badge.svg)](https://github.com/AmirhosseinBrooklyn/chaparyar/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-f5b942?style=flat-square)](LICENSE)
![Python](https://img.shields.io/badge/Python-3.9%20–%203.12-3776ab?style=flat-square&logo=python&logoColor=white)
![Pyrogram](https://img.shields.io/badge/Pyrogram-2.0.106-38bdf8?style=flat-square)
![SQLite](https://img.shields.io/badge/SQLite-local-003b57?style=flat-square&logo=sqlite&logoColor=white)

</div>

Chaparyar is an open-source **Telegram userbot for personal account automation**. It runs on your own server, logs in as *your* account, sends queued broadcasts to your private chats and answers incoming messages by keyword. You control it with commands from your own admin accounts. Data stays in a local SQLite database.

The name comes from the *chapar*, the relay couriers of ancient Persia.

> [!WARNING]
> Userbots act as your personal account. Bulk or unsolicited messaging can get the account limited or banned. Message only people who expect to hear from you, and follow the [Telegram Terms of Service](https://telegram.org/tos) and [API Terms](https://core.telegram.org/api/terms). This project is not affiliated with or endorsed by Telegram.

## Contents

[Features](#-features) · [How it works](#️-how-it-works) · [Requirements](#-requirements) · [Quick start](#-quick-start) · [Configuration](#-configuration) · [Deployment](#-deployment) · [Commands](#-commands) · [Project layout](#-project-layout) · [Security](#-security-and-privacy) · [Limitations](#️-limitations) · [Troubleshooting](#-troubleshooting) · [Contributing](#-contributing)

## ✨ Features

- 📤 **Queued broadcasts** to your private chats, as a new message or a forward
- 🔤 **Personalisation** with `{name}`, `{last_name}`, `{full_name}`, `{username}`, `{mention}`, `{id}`
- ⏱ **Batch size and interval** per broadcast, with a live progress message
- ⏯ **Pause, resume, stop and cancel**
- 🤖 **Keyword auto-replies**: exact or contains; copy, forward or reply
- 📊 **Reports and statistics** for auto-replies, sent to the admins
- 🔁 **FloodWait handling** and a limited number of retries per user
- 🗄 **Automatic setup** of the database on first run

## ⚙️ How it works

```mermaid
flowchart LR
    A[Admin account] -- commands --> B[Chaparyar<br>logged in as you]
    B --> Q[(SQLite<br>users · queue · rules)]
    Q --> S[Scheduler<br>every 10 s]
    S -- batches --> U[Private chats]
    I[Incoming private message] --> M{Keyword<br>match?}
    M -- yes --> R[FIFO worker] --> U
```

1. `/sync` stores the users from your private dialogs.
2. Reply to a message with `/send` or `/forward`. The broadcast is queued.
3. A scheduler sends one batch whenever its interval has passed.
4. Incoming private messages from non-admins go through a FIFO queue and are matched against your rules. A successful reply marks the chat read; a failed one marks it unread.

**Architecture.** `main.py` holds `DatabaseManager` (SQLite), `MessageProcessor` (variables and command parsing) and `BroadcastBot` (handlers, scheduler, auto-reply worker). `config.py` reads the environment. Built with [Pyrogram](https://github.com/pyrogram/pyrogram), TgCrypto, aiosqlite, AioClock and python-dotenv.

## 📋 Requirements

- Python **3.9 – 3.12** (3.11 recommended)
- An API ID and hash from [my.telegram.org](https://my.telegram.org/apps)
- Your numeric user ID, and terminal (SSH) access for the first login
- A C compiler if there is no prebuilt TgCrypto wheel for your Python version

## 🚀 Quick start

```bash
git clone https://github.com/AmirhosseinBrooklyn/chaparyar.git
cd chaparyar
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env    # then fill in API_ID, API_HASH, ADMIN_IDS
python main.py
```

On the first run Pyrogram asks for your phone number, the login code and, if enabled, your two-step password. The session is saved in `data/`. Then send `/help` from an admin account.

## 🔧 Configuration

| Variable | Required | Default | Description |
| --- | :---: | --- | --- |
| `API_ID` | ✅ | | Telegram API ID |
| `API_HASH` | ✅ | | Telegram API hash |
| `ADMIN_IDS` | ✅ | | Comma-separated numeric IDs allowed to run commands |
| `SESSION_NAME` | | `chaparyar` | Session file name |
| `DATA_DIR` | | `data` | Folder for session, database and statistics |

**Which account is the admin?** Use a second account you own, and send commands in a private chat from it to the userbot account. Start that chat once so Telegram knows the peer. You can also list the userbot's own ID and run `/send` in Saved Messages.

Sending defaults (40 users per batch, 60 minutes, 3 tries, 0.8 s between messages) are constants at the top of `main.py`.

## 🌍 Deployment

The userbot is a long-running process, **not a web app**: it needs no domain, port or WSGI file.

### VPS with systemd

```bash
sudo useradd -r -m -d /opt/chaparyar chaparyar
```

Clone into `/opt/chaparyar`, create the virtualenv and `.env` as that user, run `python main.py` once to log in, then install [`deploy/chaparyar.service`](deploy/chaparyar.service):

```bash
sudo cp deploy/chaparyar.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now chaparyar
```

### Shared host (cPanel) with cron

Your host must allow long-running processes and outgoing connections to Telegram.

1. Upload the project **outside** `public_html`.
2. Create a virtualenv (cPanel **Setup Python App** or `python3 -m venv .venv`) and install the requirements.
3. Create `.env`, then run `python main.py` once in the terminal to log in. Stop it with `Ctrl+C`.
4. Add this cron job. `flock` keeps a single copy running and restarts it if it stops:

```cron
* * * * * cd /home/USER/chaparyar && flock -n bot.lock /home/USER/chaparyar/.venv/bin/python -u main.py >> bot.log 2>&1
```

Rotate or truncate `bot.log` from time to time.

## 💬 Commands

Send commands from an admin account.

| Command | What it does |
| --- | --- |
| `/sync` | Save users from private dialogs |
| `/send [rate] [interval]` | Reply to a message: broadcast it with variables |
| `/forward [rate] [interval]` | Reply to a message: forward it to everyone |
| `/queue` · `/stats` | Active broadcasts · counters |
| `/pause [id]` · `/resume [id]` | Pause or resume one or all |
| `/stop <id>` · `/cancel` | Stop one · clear the whole queue |
| `/autoreply [w] [f\|r] keywords` | Reply to a message: create a rule |
| `/rulesmsg` | List rules |
| `/addkw<ID> words` · `/delkw<ID> words` | Add or remove keywords |
| `/del<ID>` | Delete a rule and its statistics |
| `/reportmsg on` · `errors on` · `off` | Live auto-reply reports |
| `/statsmsg` | Auto-reply statistics |
| `/help` | In-chat help |

Flags: `w` matches when the message *contains* the keyword, `f` forwards, `r` sends as a reply.

```text
/send 20 30                          → 20 users every 30 minutes
Hello {name}!                        → the message you replied to
/autoreply wr price, how much        → reply when a message contains either
```

## 📁 Project layout

```text
chaparyar/
├── main.py              # userbot
├── config.py            # environment configuration
├── requirements.txt
├── .env.example
├── tests/               # offline tests
├── deploy/              # systemd unit
├── assets/              # logo and banners
└── data/                # created at runtime, never committed
```

## 🔐 Security and privacy

- `data/*.session` is the key to your account. Never share or commit it.
- The database and statistics hold other people's Telegram IDs and names. Collect only what you need and delete it when you no longer do.
- Enable two-step verification on the account.
- New data files are created readable by their owner only.
- See [SECURITY.md](SECURITY.md) for reporting and leak response.

## ⚠️ Limitations

- Pyrogram 2.0.106 is no longer maintained. Very new chat types or IDs may fail with `PEER_ID_INVALID`.
- Telegram applies flood limits that no setting can remove.
- `/sync` includes every private dialog (bots too) and resets each user's sending state, so avoid it during a broadcast.
- Sent and failed counters are shared by all queued broadcasts and reset when one finishes, so run one broadcast at a time.
- `autoreply_stats.json` is rewritten on each attempt and grows without bound.
- The incoming-message queue is in memory and is lost on restart.
- Bot replies are in English.

## 🩺 Troubleshooting

| Symptom | Fix |
| --- | --- |
| `Configuration error: ... is not set` | Fill in `.env` |
| `Network is unreachable` / connection retries | The host blocks Telegram; use another server or ask the provider |
| `PEER_ID_INVALID` for an admin | Send one message from the admin to the userbot account |
| `database is locked` | Two copies are running; keep one (`flock` or systemd) |
| `AUTH_KEY_DUPLICATED` / logged out | Do not use one session on two servers; delete it and log in again |
| TgCrypto fails to build | Use Python 3.11 or install a compiler and Python headers |

## 🤝 Contributing

Issues and pull requests are welcome. Read [CONTRIBUTING.md](CONTRIBUTING.md), then run:

```bash
python -m unittest discover -s tests
```

## 📜 License and author

[MIT](LICENSE). Dependencies keep their own licenses (Pyrogram and TgCrypto are LGPL-3.0).

Built by [Amirhossein Beheshti (Brooklyn)](https://github.com/AmirhosseinBrooklyn).
