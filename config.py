"""Runtime configuration, read from environment variables and an optional .env file."""

import os
import sys
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")


def _fail(message: str):
    sys.exit(f"Configuration error: {message}\nCopy .env.example to .env and fill it in.")


def _required(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        _fail(f"{name} is not set.")
    return value


def _integer(name: str, value: str) -> int:
    try:
        return int(value)
    except ValueError:
        _fail(f"{name} must contain only integers.")


API_ID = _integer("API_ID", _required("API_ID"))
API_HASH = _required("API_HASH")
ADMIN_IDS = [
    _integer("ADMIN_IDS", part.strip())
    for part in _required("ADMIN_IDS").split(",")
    if part.strip()
]
if not ADMIN_IDS:
    _fail("ADMIN_IDS must list at least one numeric Telegram user ID.")

SESSION_NAME = os.getenv("SESSION_NAME", "").strip() or "chaparyar"

# Session, database and statistics live here. Relative paths start at the project folder.
DATA_DIR = BASE_DIR / (os.getenv("DATA_DIR", "").strip() or "data")
DB_PATH = str(DATA_DIR / "database.db")
AUTO_REPLY_STATS_PATH = str(DATA_DIR / "autoreply_stats.json")
