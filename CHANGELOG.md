# Changelog

All notable changes are listed here. The project follows [Semantic Versioning](https://semver.org/).

## [1.0.0] - 2026-12-19

First public release.

- Queued broadcasts (`/send`, `/forward`) with rate, interval, variables, pause, resume, stop and cancel.
- Keyword auto-replies with exact or contains matching and copy, forward or reply-copy modes.
- Configuration through environment variables or `.env`; runtime data kept in `data/`.
- Validation of `/send` and `/forward` arguments.
- Offline test suite and CI for Python 3.9 to 3.12.
