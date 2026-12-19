# Contributing

Bug reports, ideas and pull requests are welcome. مشارکت به فارسی هم خوش‌آمد است.

1. Fork the repository and create a branch from `main`.
2. Set up: `python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt`
3. Make a focused change and add a test in `tests/`.
4. Run `python -m unittest discover -s tests`. Tests never contact Telegram; keep it that way.
5. Use [Conventional Commits](https://www.conventionalcommits.org/) (`fix: ...`, `feat: ...`, `docs: ...`).

Never put session files, `.env`, databases, logs, phone numbers or user IDs in an issue or pull request.

Features whose main purpose is unsolicited bulk messaging or evading Telegram limits will not be accepted.
