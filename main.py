import html
from time import time
import re
import json
import os
import secrets
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

from pyrogram import Client, filters, idle
from pyrogram.types import Message
from pyrogram.enums import ChatType
from pyrogram.errors import FloodWait, UserIsBlocked, UserDeactivated, InputUserDeactivated, PeerIdInvalid
import aiosqlite
from aioclock import AioClock, Every
import asyncio

from config import (
    ADMIN_IDS,
    API_HASH,
    API_ID,
    AUTO_REPLY_STATS_PATH,
    DATA_DIR,
    DB_PATH,
    SESSION_NAME,
)

# Rate/Interval
DEFAULT_RATE = 40
DEFAULT_INTERVAL = 60  # minutes
MAX_TRIES = 3
PROCESSING_INTERVAL = 10  # seconds
MESSAGE_DELAY = 0.8  # seconds between messages
AUTO_REPLY_MESSAGE_DELAY = 0.8
AUTO_REPLY_MAX_RETRIES = 5
AUTO_REPLY_ID_MIN = 10000000
AUTO_REPLY_ID_MAX = 99999999


@dataclass
class BroadcastStats:
    """Statistics for broadcast operations."""
    total: int
    sent: int
    failed: int
    pending: int


@dataclass
class QueueItem:
    """Queue item representing a broadcast job."""
    id: int
    is_normal: bool
    chat_id: int
    msg_id: int
    progress_id: int
    rate: int
    interval: int
    last_batch_time: Optional[int]
    status: str


@dataclass
class AutoReplyRule:
    """Auto-reply rule with ordered keywords."""
    rule_id: int
    source_chat_id: int
    source_message_id: int
    contains_match: bool
    send_mode: str
    created_at: int
    keywords: list[str]


@dataclass
class AutoReplyQueueItem:
    """Incoming private message queued for auto-reply processing."""
    chat_id: int
    message_id: int
    user_id: int
    first_name: str
    last_name: Optional[str]
    username: Optional[str]
    content: str


@dataclass
class AutoReplyCommand:
    """Parsed auto-reply command data."""
    contains_match: bool
    send_mode: str
    keywords: list[str]


class DatabaseManager:
    """Handles all database operations efficiently."""

    def __init__(self, db_path: str):
        self.db_path = db_path
        self._connection = None

    @asynccontextmanager
    async def get_connection(self):
        """Get a database connection with proper cleanup."""
        conn = await aiosqlite.connect(self.db_path)
        await conn.execute("PRAGMA foreign_keys = ON")
        try:
            yield conn
        finally:
            await conn.close()

    async def init_db(self):
        """Initialize database with required tables and indexes."""
        async with self.get_connection() as db:
            await db.execute("""
                             CREATE TABLE IF NOT EXISTS users
                             (
                                 user_id    INTEGER PRIMARY KEY,
                                 first_name TEXT,
                                 last_name  TEXT,
                                 username   TEXT,
                                 broadcast  INTEGER DEFAULT 0,
                                 tries      INTEGER DEFAULT 3,
                                 is_blocked INTEGER DEFAULT 0
                             )
                             """)

            await db.execute("""
                             CREATE TABLE IF NOT EXISTS queue
                             (
                                 id              INTEGER PRIMARY KEY AUTOINCREMENT,
                                 is_normal       INTEGER NOT NULL,
                                 chat_id         INTEGER NOT NULL,
                                 msg_id          INTEGER NOT NULL,
                                 progress_id     INTEGER,
                                 rate            INTEGER NOT NULL,
                                 interval        INTEGER NOT NULL,
                                 last_batch_time INTEGER,
                                 status          TEXT DEFAULT 'pending'
                             )
                             """)

            await db.execute("""
                             CREATE TABLE IF NOT EXISTS auto_reply_rules
                             (
                                 order_id          INTEGER PRIMARY KEY AUTOINCREMENT,
                                 rule_id           INTEGER UNIQUE NOT NULL,
                                 source_chat_id    INTEGER NOT NULL,
                                 source_message_id INTEGER NOT NULL,
                                 contains_match    INTEGER NOT NULL DEFAULT 0,
                                 send_mode         TEXT NOT NULL DEFAULT 'copy',
                                 created_at        INTEGER NOT NULL
                             )
                             """)

            await db.execute("""
                             CREATE TABLE IF NOT EXISTS auto_reply_keywords
                             (
                                 id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                                 rule_id            INTEGER NOT NULL,
                                 keyword            TEXT NOT NULL,
                                 keyword_normalized TEXT NOT NULL,
                                 FOREIGN KEY (rule_id) REFERENCES auto_reply_rules(rule_id) ON DELETE CASCADE,
                                 UNIQUE (rule_id, keyword_normalized)
                             )
                             """)

            await db.execute("""
                             CREATE TABLE IF NOT EXISTS auto_reply_settings
                             (
                                 setting_key   TEXT PRIMARY KEY,
                                 setting_value TEXT NOT NULL
                             )
                             """)

            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_broadcast ON users(broadcast, tries, is_blocked)"
            )
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_queue_status ON queue(status)"
            )
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_auto_reply_rules_order ON auto_reply_rules(order_id)"
            )
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_auto_reply_keywords_rule ON auto_reply_keywords(rule_id, id)"
            )
            await db.execute(
                "INSERT OR IGNORE INTO auto_reply_settings (setting_key, setting_value) VALUES ('reportmsg', 'off')"
            )
            await db.commit()

    async def get_stats(self) -> BroadcastStats:
        """Get current broadcast statistics with a single optimized query."""
        async with self.get_connection() as db:
            async with db.execute("""
                                  SELECT COUNT(*)                                                                        as total,
                                         SUM(CASE WHEN broadcast = 1 THEN 1 ELSE 0 END)                                  as sent,
                                         SUM(CASE WHEN broadcast = 0 AND tries = 0 THEN 1 ELSE 0 END)                    as failed,
                                         SUM(CASE WHEN broadcast = 0 AND tries > 0 AND is_blocked = 0 THEN 1 ELSE 0 END) as pending
                                  FROM users
                                  """) as cursor:
                row = await cursor.fetchone()
                return BroadcastStats(
                    total=row[0] or 0,
                    sent=row[1] or 0,
                    failed=row[2] or 0,
                    pending=row[3] or 0
                )

    async def get_next_queue_item(self) -> Optional[QueueItem]:
        """Get the next queue item to process (only items that are ready)."""
        async with self.get_connection() as db:
            now = int(time())
            async with db.execute(
                    """SELECT *
                       FROM queue
                       WHERE status IN ('pending', 'processing')
                         AND (last_batch_time IS NULL OR ? - last_batch_time >= interval * 60)
                       ORDER BY id
                       LIMIT 1""",
                    (now,)
            ) as cursor:
                row = await cursor.fetchone()
                if not row:
                    return None
                return QueueItem(*row)

    async def get_batch_users(self, rate: int) -> list:
        """Get a batch of users to send messages to."""
        async with self.get_connection() as db:
            async with db.execute(
                    """SELECT user_id, first_name, last_name, username
                       FROM users
                       WHERE broadcast = 0
                         AND tries > 0
                         AND is_blocked = 0
                       LIMIT ?""",
                    (rate,)
            ) as cursor:
                return await cursor.fetchall()

    async def update_queue_status(self, queue_id: int, status: str):
        """Update queue item status."""
        async with self.get_connection() as db:
            await db.execute(
                "UPDATE queue SET status = ? WHERE id = ?",
                (status, queue_id)
            )
            await db.commit()

    async def update_batch_time(self, queue_id: int, timestamp: int):
        """Update last batch processing time."""
        async with self.get_connection() as db:
            await db.execute(
                "UPDATE queue SET last_batch_time = ? WHERE id = ?",
                (timestamp, queue_id)
            )
            await db.commit()

    async def mark_user_sent(self, user_id: int):
        """Mark user as successfully sent."""
        async with self.get_connection() as db:
            await db.execute(
                "UPDATE users SET broadcast = 1 WHERE user_id = ?",
                (user_id,)
            )
            await db.commit()

    async def decrement_tries(self, user_id: int, mark_blocked: bool = False):
        """Decrement user tries and optionally mark as blocked."""
        async with self.get_connection() as db:
            if mark_blocked:
                await db.execute(
                    "UPDATE users SET tries = tries - 1, is_blocked = 1 WHERE user_id = ?",
                    (user_id,)
                )
            else:
                await db.execute(
                    "UPDATE users SET tries = tries - 1 WHERE user_id = ?",
                    (user_id,)
                )
            await db.commit()

    async def reset_broadcast_state(self):
        """Reset all users for a new broadcast."""
        async with self.get_connection() as db:
            await db.execute(
                f"UPDATE users SET broadcast = 0, tries = {MAX_TRIES}"
            )
            await db.commit()

    async def delete_queue_item(self, queue_id: int):
        """Delete a queue item."""
        async with self.get_connection() as db:
            await db.execute("DELETE FROM queue WHERE id = ?", (queue_id,))
            await db.commit()

    async def clear_queue(self):
        """Clear all queue items."""
        async with self.get_connection() as db:
            await db.execute("DELETE FROM queue")
            await db.commit()

    async def add_queue_item(self, is_normal: bool, chat_id: int, msg_id: int,
                             progress_id: int, rate: int, interval: int):
        """Add a new item to the queue."""
        async with self.get_connection() as db:
            await db.execute(
                """INSERT INTO queue (is_normal, chat_id, msg_id, progress_id, rate, interval)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (is_normal, chat_id, msg_id, progress_id, rate, interval)
            )
            await db.commit()

    async def upsert_user(self, user_id: int, first_name: str, last_name: Optional[str],
                          username: Optional[str]):
        """Insert or update a user."""
        async with self.get_connection() as db:
            await db.execute(
                """INSERT OR REPLACE INTO users 
                   (user_id, first_name, last_name, username, broadcast, tries, is_blocked) 
                   VALUES (?, ?, ?, ?, 0, ?, 0)""",
                (user_id, first_name, last_name, username, MAX_TRIES)
            )
            await db.commit()

    async def delete_users(self):
        """Delete users."""
        async with self.get_connection() as db:
            await db.execute('DELETE FROM users')
            await db.commit()

    async def get_queue_count(self) -> int:
        """Get count of queued broadcasts."""
        async with self.get_connection() as db:
            async with db.execute("SELECT COUNT(*) FROM queue") as cursor:
                return (await cursor.fetchone())[0]

    async def get_queue_params(self, queue_id: int) -> Optional[tuple]:
        """Get rate and interval for a queue item."""
        async with self.get_connection() as db:
            async with db.execute(
                    "SELECT rate, interval FROM queue WHERE id = ?",
                    (queue_id,)
            ) as cursor:
                return await cursor.fetchone()

    # New methods for pause/resume/stop functionality
    async def pause_queue(self, queue_id: int):
        """Pause a specific broadcast."""
        async with self.get_connection() as db:
            await db.execute(
                "UPDATE queue SET status = 'paused' WHERE id = ? AND status IN ('pending', 'processing')",
                (queue_id,)
            )
            await db.commit()

    async def pause_all_queues(self):
        """Pause all active broadcasts."""
        async with self.get_connection() as db:
            await db.execute(
                "UPDATE queue SET status = 'paused' WHERE status IN ('pending', 'processing')"
            )
            await db.commit()

    async def resume_queue(self, queue_id: int):
        """Resume a paused broadcast."""
        async with self.get_connection() as db:
            await db.execute(
                "UPDATE queue SET status = 'processing' WHERE id = ? AND status = 'paused'",
                (queue_id,)
            )
            await db.commit()

    async def resume_all_queues(self):
        """Resume all paused broadcasts."""
        async with self.get_connection() as db:
            await db.execute(
                "UPDATE queue SET status = 'processing' WHERE status = 'paused'"
            )
            await db.commit()

    async def stop_queue(self, queue_id: int):
        """Stop a broadcast (soft delete - marks as stopped)."""
        async with self.get_connection() as db:
            await db.execute(
                "UPDATE queue SET status = 'stopped' WHERE id = ?",
                (queue_id,)
            )
            await db.commit()

    async def get_active_queues(self) -> list:
        """Get all active (not stopped) queue items with their details."""
        async with self.get_connection() as db:
            async with db.execute(
                "SELECT id, status FROM queue WHERE status != 'stopped' ORDER BY id"
            ) as cursor:
                return await cursor.fetchall()

    # Auto-reply methods
    async def auto_reply_rule_exists(self, rule_id: int) -> bool:
        """Check whether an auto-reply rule exists."""
        async with self.get_connection() as db:
            async with db.execute(
                    "SELECT 1 FROM auto_reply_rules WHERE rule_id = ?",
                    (rule_id,)
            ) as cursor:
                return await cursor.fetchone() is not None

    async def add_auto_reply_rule(self, rule: AutoReplyRule, normalized_keywords: list[str]):
        """Insert a new auto-reply rule and its keywords."""
        async with self.get_connection() as db:
            await db.execute(
                """INSERT INTO auto_reply_rules
                   (rule_id, source_chat_id, source_message_id, contains_match, send_mode, created_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (
                    rule.rule_id,
                    rule.source_chat_id,
                    rule.source_message_id,
                    int(rule.contains_match),
                    rule.send_mode,
                    rule.created_at
                )
            )
            await db.executemany(
                """INSERT INTO auto_reply_keywords
                   (rule_id, keyword, keyword_normalized)
                   VALUES (?, ?, ?)""",
                [
                    (rule.rule_id, keyword, normalized)
                    for keyword, normalized in zip(rule.keywords, normalized_keywords)
                ]
            )
            await db.commit()

    async def get_auto_reply_rules(self) -> list[AutoReplyRule]:
        """Get all auto-reply rules in creation order."""
        async with self.get_connection() as db:
            async with db.execute(
                    """SELECT r.rule_id, r.source_chat_id, r.source_message_id,
                              r.contains_match, r.send_mode, r.created_at, k.keyword
                       FROM auto_reply_rules r
                       LEFT JOIN auto_reply_keywords k ON k.rule_id = r.rule_id
                       ORDER BY r.order_id, k.id"""
            ) as cursor:
                rows = await cursor.fetchall()

            rules_by_id = {}
            for row in rows:
                rule = rules_by_id.get(row[0])
                if not rule:
                    rule = AutoReplyRule(
                        rule_id=row[0],
                        source_chat_id=row[1],
                        source_message_id=row[2],
                        contains_match=bool(row[3]),
                        send_mode=row[4],
                        created_at=row[5],
                        keywords=[]
                    )
                    rules_by_id[row[0]] = rule

                if row[6] is not None:
                    rule.keywords.append(row[6])

            return list(rules_by_id.values())

    async def get_auto_reply_rule(self, rule_id: int) -> Optional[AutoReplyRule]:
        """Get one auto-reply rule by ID."""
        async with self.get_connection() as db:
            async with db.execute(
                    """SELECT r.rule_id, r.source_chat_id, r.source_message_id,
                              r.contains_match, r.send_mode, r.created_at, k.keyword
                       FROM auto_reply_rules r
                       LEFT JOIN auto_reply_keywords k ON k.rule_id = r.rule_id
                       WHERE r.rule_id = ?
                       ORDER BY k.id""",
                    (rule_id,)
            ) as cursor:
                rows = await cursor.fetchall()

            if not rows:
                return None

            row = rows[0]

            return AutoReplyRule(
                rule_id=row[0],
                source_chat_id=row[1],
                source_message_id=row[2],
                contains_match=bool(row[3]),
                send_mode=row[4],
                created_at=row[5],
                keywords=[result[6] for result in rows if result[6] is not None]
            )

    async def delete_auto_reply_rule(self, rule_id: int) -> bool:
        """Delete an auto-reply rule and its keywords."""
        async with self.get_connection() as db:
            cursor = await db.execute(
                "DELETE FROM auto_reply_rules WHERE rule_id = ?",
                (rule_id,)
            )
            await db.commit()
            return cursor.rowcount > 0

    async def add_auto_reply_keywords(self, rule_id: int, keywords: list[str],
                                      normalized_keywords: list[str]) -> int:
        """Add keywords to an existing auto-reply rule."""
        async with self.get_connection() as db:
            before = db.total_changes
            await db.executemany(
                """INSERT OR IGNORE INTO auto_reply_keywords
                   (rule_id, keyword, keyword_normalized)
                   VALUES (?, ?, ?)""",
                [
                    (rule_id, keyword, normalized)
                    for keyword, normalized in zip(keywords, normalized_keywords)
                ]
            )
            await db.commit()
            return db.total_changes - before

    async def remove_auto_reply_keywords(self, rule_id: int, normalized_keywords: list[str]) -> int:
        """Remove keywords from an existing auto-reply rule."""
        if not normalized_keywords:
            return 0

        placeholders = ",".join("?" for _ in normalized_keywords)
        async with self.get_connection() as db:
            cursor = await db.execute(
                f"""DELETE FROM auto_reply_keywords
                    WHERE rule_id = ?
                      AND keyword_normalized IN ({placeholders})""",
                [rule_id, *normalized_keywords]
            )
            await db.commit()
            return cursor.rowcount

    async def get_auto_reply_keyword_count(self, rule_id: int) -> int:
        """Get the keyword count for an auto-reply rule."""
        async with self.get_connection() as db:
            async with db.execute(
                    "SELECT COUNT(*) FROM auto_reply_keywords WHERE rule_id = ?",
                    (rule_id,)
            ) as cursor:
                return (await cursor.fetchone())[0]

    async def set_auto_reply_reporting(self, mode: str):
        """Persist the live auto-reply reporting mode."""
        if mode not in {'all', 'errors', 'off'}:
            raise ValueError("Invalid auto-reply reporting mode")

        stored_value = 'on' if mode == 'all' else mode
        async with self.get_connection() as db:
            await db.execute(
                """INSERT INTO auto_reply_settings (setting_key, setting_value)
                   VALUES ('reportmsg', ?)
                   ON CONFLICT(setting_key) DO UPDATE SET setting_value = excluded.setting_value""",
                (stored_value,)
            )
            await db.commit()

    async def get_auto_reply_reporting(self) -> str:
        """Get the persisted live auto-reply reporting mode."""
        async with self.get_connection() as db:
            async with db.execute(
                    "SELECT setting_value FROM auto_reply_settings WHERE setting_key = 'reportmsg'"
            ) as cursor:
                row = await cursor.fetchone()
                value = row[0] if row else 'off'
                if value == 'on':
                    return 'all'
                if value == 'errors':
                    return 'errors'
                return 'off'


class MessageProcessor:
    """Handles message processing and variable substitution."""

    @staticmethod
    def substitute_variables(
            text: str,
            user_id: int,
            first_name: str,
            last_name: Optional[str],
            username: Optional[str]
    ) -> str:
        """Replace variables in text with user data."""
        first_name = first_name or ""
        last_name = last_name or ""
        full_name = f"{first_name}{' ' + last_name if last_name else ''}"
        mention = f'<a href="tg://user?id={user_id}">{html.escape(first_name)}</a>'

        replacements = {
            "{name}": first_name,
            "{last_name}": last_name,
            "{full_name}": full_name,
            "{username}": f"@{username}" if username else mention,
            "{mention}": mention,
            "{id}": str(user_id)
        }

        for key, value in replacements.items():
            text = text.replace(key, value)

        return text

    @staticmethod
    def normalize_text(text: str) -> str:
        """Normalize text for keyword matching."""
        return re.sub(r"\s+", " ", text or "").strip().casefold()

    @classmethod
    def parse_keywords(cls, text: str) -> tuple[list[str], list[str]]:
        """Parse, normalize, and deduplicate comma or line-separated keywords."""
        keywords = []
        normalized_keywords = []
        seen = set()

        for item in re.split(r"[,\n]+", text or ""):
            keyword = re.sub(r"\s+", " ", item).strip()
            normalized = cls.normalize_text(keyword)
            if normalized and normalized not in seen:
                keywords.append(keyword)
                normalized_keywords.append(normalized)
                seen.add(normalized)

        return keywords, normalized_keywords

    @classmethod
    def parse_auto_reply_command(cls, text: str) -> AutoReplyCommand:
        """Parse auto-reply flags and keywords."""
        body = re.sub(
            r"^/autoreply(?:@\w+)?",
            "",
            text or "",
            count=1,
            flags=re.IGNORECASE
        )
        flags_found = set()

        while True:
            match = re.match(r"^\s*([wfr]{1,3})(?=\s|$)", body, re.IGNORECASE)
            if not match:
                break
            flags_found.update(match.group(1).casefold())
            body = body[match.end():]

        if 'f' in flags_found and 'r' in flags_found:
            raise ValueError("Flags <code>f</code> and <code>r</code> cannot be used together.")

        keywords, _ = cls.parse_keywords(body)
        if not keywords:
            raise ValueError("Add at least one keyword after <code>/autoreply</code>.")

        send_mode = 'forward' if 'f' in flags_found else 'reply' if 'r' in flags_found else 'copy'
        return AutoReplyCommand(
            contains_match='w' in flags_found,
            send_mode=send_mode,
            keywords=keywords
        )


def parse_batch_options(text: str) -> tuple[int, int]:
    """Read the optional [rate] [interval] arguments of /send and /forward."""
    parts = text.split()
    values = [DEFAULT_RATE, DEFAULT_INTERVAL]
    for index, part in enumerate(parts[1:3]):
        digits = re.sub(r"\D", "", part)
        if not digits or int(digits) < 1:
            raise ValueError("Rate and interval must be positive numbers.")
        values[index] = int(digits)
    return values[0], values[1]


class BroadcastBot:
    """Main bot class handling broadcast operations."""

    def __init__(self):
        self.clock = AioClock()
        self.db = DatabaseManager(DB_PATH)
        self.processor = MessageProcessor()
        self.block_list = [777000]  # Telegram service account
        self.auto_reply_queue = asyncio.Queue()
        self.auto_reply_stats_lock = asyncio.Lock()
        self.auto_reply_rule_lock = asyncio.Lock()
        self.auto_reply_worker_task = None

    # Auto-reply methods
    @staticmethod
    def _read_auto_reply_stats_file() -> list[dict]:
        """Read auto-reply statistics from disk."""
        if not os.path.exists(AUTO_REPLY_STATS_PATH):
            return []

        try:
            with open(AUTO_REPLY_STATS_PATH, "r", encoding="utf-8") as stats_file:
                data = json.load(stats_file)
                return data if isinstance(data, list) else []
        except (OSError, json.JSONDecodeError):
            return []

    @staticmethod
    def _write_auto_reply_stats_file(entries: list[dict]):
        """Write auto-reply statistics to disk atomically."""
        temp_path = f"{AUTO_REPLY_STATS_PATH}.tmp"
        with open(temp_path, "w", encoding="utf-8") as stats_file:
            json.dump(entries, stats_file, ensure_ascii=False, indent=2)
        os.replace(temp_path, AUTO_REPLY_STATS_PATH)

    async def get_auto_reply_stats_entries(self) -> list[dict]:
        """Get all auto-reply statistics entries."""
        async with self.auto_reply_stats_lock:
            return await asyncio.to_thread(self._read_auto_reply_stats_file)

    async def append_auto_reply_stat(self, item: AutoReplyQueueItem, rule: AutoReplyRule,
                                     keyword: str, success: bool, error: Optional[str]):
        """Append one auto-reply send attempt to the JSON log."""
        entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "user_id": item.user_id,
            "rule_id": rule.rule_id,
            "keyword": keyword,
            "status": "success" if success else "failure",
            "error": error if not success else None
        }

        async with self.auto_reply_stats_lock:
            entries = await asyncio.to_thread(self._read_auto_reply_stats_file)
            entries.append(entry)
            await asyncio.to_thread(self._write_auto_reply_stats_file, entries)

    async def remove_auto_reply_stats_for_rule(self, rule_id: int):
        """Remove all JSON statistics entries for a deleted rule."""
        async with self.auto_reply_stats_lock:
            entries = await asyncio.to_thread(self._read_auto_reply_stats_file)
            filtered = [entry for entry in entries if entry.get("rule_id") != rule_id]
            await asyncio.to_thread(self._write_auto_reply_stats_file, filtered)

    async def generate_auto_reply_rule_id(self) -> int:
        """Generate a unique eight-digit auto-reply rule ID."""
        while True:
            rule_id = secrets.randbelow(AUTO_REPLY_ID_MAX - AUTO_REPLY_ID_MIN + 1) + AUTO_REPLY_ID_MIN
            if not await self.db.auto_reply_rule_exists(rule_id):
                return rule_id

    def match_auto_reply_rule(self, rule: AutoReplyRule, content: str) -> Optional[str]:
        """Return the first keyword matched by a rule."""
        normalized_content = self.processor.normalize_text(content)
        if not normalized_content:
            return None

        for keyword in rule.keywords:
            normalized_keyword = self.processor.normalize_text(keyword)
            if rule.contains_match:
                if normalized_keyword in normalized_content:
                    return keyword
            elif normalized_content == normalized_keyword:
                return keyword

        return None

    async def send_admin_message(self, text: str):
        """Send an HTML message to all configured admins."""
        for admin_id in ADMIN_IDS:
            retry_count = 0
            while True:
                try:
                    await self.app.send_message(admin_id, text)
                    break
                except FloodWait as e:
                    if retry_count >= AUTO_REPLY_MAX_RETRIES:
                        print(f"Admin report FloodWait limit reached for {admin_id}")
                        break
                    retry_count += 1
                    await asyncio.sleep(e.value)
                except Exception as e:
                    print(f"Admin report failed for {admin_id}: {e}")
                    break

    async def mark_auto_reply_unread(self, chat_id: int):
        """Mark a private chat as unread after an auto-reply failure."""
        retry_count = 0
        while True:
            try:
                await self.app.mark_chat_unread(chat_id)
                return
            except FloodWait as e:
                if retry_count >= AUTO_REPLY_MAX_RETRIES:
                    print(f"Unread FloodWait limit reached for chat {chat_id}")
                    return
                retry_count += 1
                await asyncio.sleep(e.value)
            except Exception as e:
                print(f"Failed to mark chat {chat_id} unread: {e}")
                return

    async def mark_auto_reply_read(self, chat_id: int, message_id: int):
        """Mark a private chat read through the triggering message."""
        retry_count = 0
        while True:
            try:
                await self.app.read_chat_history(chat_id, message_id)
                return
            except FloodWait as e:
                if retry_count >= AUTO_REPLY_MAX_RETRIES:
                    print(f"Read FloodWait limit reached for chat {chat_id}")
                    return
                retry_count += 1
                await asyncio.sleep(e.value)
            except Exception as e:
                print(f"Failed to mark chat {chat_id} read: {e}")
                return

    async def send_auto_reply(self, item: AutoReplyQueueItem, rule: AutoReplyRule,
                              retry_count: int = 0) -> tuple[bool, Optional[str]]:
        """Send one auto-reply rule with FloodWait retries."""
        try:
            if rule.send_mode == 'forward':
                await self.app.forward_messages(
                    item.chat_id,
                    rule.source_chat_id,
                    rule.source_message_id
                )
            else:
                reply_to_message_id = item.message_id if rule.send_mode == 'reply' else None
                await self.app.copy_message(
                    item.chat_id,
                    rule.source_chat_id,
                    rule.source_message_id,
                    reply_to_message_id=reply_to_message_id
                )
            return True, None
        except FloodWait as e:
            if retry_count >= AUTO_REPLY_MAX_RETRIES:
                return False, f"FloodWait retry limit reached after {e.value} seconds"

            await asyncio.sleep(e.value)
            return await self.send_auto_reply(item, rule, retry_count + 1)
        except Exception as e:
            return False, str(e)

    async def report_auto_reply_attempt(self, item: AutoReplyQueueItem, rule: AutoReplyRule,
                                        keyword: str, success: bool, error: Optional[str]):
        """Send a live auto-reply attempt report to admins."""
        name = html.escape(" ".join(filter(None, [item.first_name, item.last_name])) or "Unknown")
        username = f"@{html.escape(item.username)}" if item.username else "—"
        status = "✅ Success" if success else "❌ Failure"
        error_text = html.escape((error or "Unknown error")[:1000])
        error_line = f"\n└ Error: <code>{error_text}</code>" if not success else ""
        await self.send_admin_message(
            f"🤖 <b>Auto-Reply Report</b>\n\n"
            f"├ User: <b>{name}</b>\n"
            f"├ User ID: <code>{item.user_id}</code>\n"
            f"├ Username: <code>{username}</code>\n"
            f"├ Keyword: <code>{html.escape(keyword)}</code>\n"
            f"├ Rule: <code>{rule.rule_id}</code>\n"
            f"└ Status: <b>{status}</b>{error_line}"
        )

    async def report_auto_reply_error(self, item: AutoReplyQueueItem, rule: AutoReplyRule,
                                      keyword: str, error: Optional[str]):
        """Send an auto-reply failure alert to admins."""
        name = html.escape(" ".join(filter(None, [item.first_name, item.last_name])) or "Unknown")
        username = f"@{html.escape(item.username)}" if item.username else "—"
        error_text = html.escape((error or "Unknown error")[:1000])
        await self.send_admin_message(
            f"🚨 <b>Auto-Reply Failed</b>\n\n"
            f"├ User: <b>{name}</b>\n"
            f"├ User ID: <code>{item.user_id}</code>\n"
            f"├ Username: <code>{username}</code>\n"
            f"├ Keyword: <code>{html.escape(keyword)}</code>\n"
            f"├ Rule: <code>{rule.rule_id}</code>\n"
            f"└ Error: <code>{error_text}</code>"
        )

    async def process_auto_reply_item(self, item: AutoReplyQueueItem):
        """Process one queued private message against all auto-reply rules."""
        async with self.auto_reply_rule_lock:
            await self.process_auto_reply_item_locked(item)

    async def process_auto_reply_item_locked(self, item: AutoReplyQueueItem):
        """Process one queued private message while rule changes are locked."""
        rules = await self.db.get_auto_reply_rules()
        matches = []

        for rule in rules:
            keyword = self.match_auto_reply_rule(rule, item.content)
            if keyword:
                matches.append((rule, keyword))

        if not matches:
            return

        reporting_mode = await self.db.get_auto_reply_reporting()
        all_succeeded = True

        for rule, keyword in matches:
            success, error = await self.send_auto_reply(item, rule)
            await self.append_auto_reply_stat(item, rule, keyword, success, error)

            if reporting_mode == 'all':
                await self.report_auto_reply_attempt(item, rule, keyword, success, error)
            elif reporting_mode == 'errors' and not success:
                await self.report_auto_reply_error(item, rule, keyword, error)

            if not success:
                all_succeeded = False

            await asyncio.sleep(AUTO_REPLY_MESSAGE_DELAY)

        if all_succeeded:
            await self.mark_auto_reply_read(item.chat_id, item.message_id)
        else:
            await self.mark_auto_reply_unread(item.chat_id)

    async def process_auto_reply_queue(self):
        """Process queued private messages in strict FIFO order."""
        while True:
            item = await self.auto_reply_queue.get()
            try:
                await self.process_auto_reply_item(item)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"Auto-reply queue error for {item.user_id}: {e}")
                await self.mark_auto_reply_unread(item.chat_id)
                name = html.escape(" ".join(filter(None, [item.first_name, item.last_name])) or "Unknown")
                username = f"@{html.escape(item.username)}" if item.username else "—"
                await self.send_admin_message(
                    f"🚨 <b>Auto-Reply Queue Error</b>\n\n"
                    f"├ User: <b>{name}</b>\n"
                    f"├ User ID: <code>{item.user_id}</code>\n"
                    f"├ Username: <code>{username}</code>\n"
                    f"└ Error: <code>{html.escape(str(e)[:1000])}</code>"
                )
            finally:
                self.auto_reply_queue.task_done()

    async def send_html_chunks(self, message: Message, chunks: list[str]):
        """Send HTML text chunks without exceeding Telegram limits."""
        current = ""
        for chunk in chunks:
            if current and len(current) + len(chunk) > 3800:
                await message.reply_text(current)
                current = chunk
            else:
                current += chunk

        if current:
            await message.reply_text(current)

    async def update_progress(self, progress_id: int, chat_id: int, queue_id: int):
        """Update progress message with current stats."""
        stats = await self.db.get_stats()
        params = await self.db.get_queue_params(queue_id)

        if not params:
            return

        rate, interval = params
        total = stats.sent + stats.failed
        progress_pct = int((total / stats.total * 100)) if stats.total > 0 else 0

        progress_text = (
            f"📊 <b>Broadcasting...</b>\n\n"
            f"📈 Progress: {total}/{stats.total} ({progress_pct}%)\n"
            f"✅ Sent: <code>{stats.sent}</code>\n"
            f"❌ Failed: <code>{stats.failed}</code>\n"
            f"⏳ Pending: <code>{stats.pending}</code>\n"
            f"⚡ Rate: <code>{rate}</code> users/batch\n"
            f"⏱ Interval: <code>{interval}</code> minutes"
        )

        try:
            await self.app.edit_message_text(chat_id, progress_id, progress_text)
        except Exception as e:
            print(f"Progress update failed: {e}")

    async def finalize_broadcast(self, queue_id: int, chat_id: int, msg_id: int, progress_id: int):
        """Complete broadcast and send final report."""
        stats = await self.db.get_stats()

        final_text = (
            f"✅ <b>Broadcast Completed!</b>\n\n"
            f"📊 <b>Results:</b>\n"
            f"✅ Sent: <code>{stats.sent}</code>\n"
            f"❌ Failed: <code>{stats.failed}</code>\n"
            f"📈 Total: <code>{stats.total}</code>"
        )

        await self.db.delete_queue_item(queue_id)
        await self.db.reset_broadcast_state()

        try:
            await self.app.delete_messages(chat_id, progress_id)
        except:
            pass

        try:
            await self.app.send_message(chat_id, final_text, reply_to_message_id=msg_id)
        except:
            pass

    async def _send_message_internal(self, user_id: int, first_name: str, last_name: Optional[str],
                                     username: Optional[str], source_msg: Message, is_normal: bool):
        """Internal method to actually send the message."""
        if is_normal:
            if source_msg.text:
                text = self.processor.substitute_variables(
                    source_msg.text.html, user_id, first_name, last_name, username
                )
                await self.app.send_message(user_id, text)
            elif source_msg.caption:
                caption = self.processor.substitute_variables(
                    source_msg.caption.html, user_id, first_name, last_name, username
                )
                await source_msg.copy(user_id, caption=caption)
            else:
                await source_msg.copy(user_id)
        else:
            await self.app.forward_messages(user_id, source_msg.chat.id, source_msg.id)

    async def send_to_user(self, user_id: int, first_name: str, last_name: Optional[str],
                           username: Optional[str], source_msg: Message, is_normal: bool,
                           retry_count: int = 0, max_retries: int = 5) -> bool:
        """Send message to a single user with recursive retry on FloodWait. Returns True on success."""
        try:
            if not first_name or user_id in self.block_list:
                await self.db.mark_user_sent(user_id)
                return True

            await self._send_message_internal(user_id, first_name, last_name, username, source_msg, is_normal)
            await self.db.mark_user_sent(user_id)
            return True

        except FloodWait as e:
            if retry_count >= max_retries:
                print(f"Max retries reached for user {user_id}")
                await self.db.decrement_tries(user_id)
                return False

            print(f"FloodWait: {e.value}s (retry {retry_count + 1}/{max_retries}) for user {user_id}")
            await asyncio.sleep(e.value)

            return await self.send_to_user(
                user_id, first_name, last_name, username, source_msg, is_normal,
                retry_count + 1, max_retries
            )

        except (UserIsBlocked, UserDeactivated, InputUserDeactivated, PeerIdInvalid):
            await self.db.decrement_tries(user_id, mark_blocked=True)
            return False

        except Exception as e:
            print(f"Error sending to {user_id}: {e}")
            await self.db.decrement_tries(user_id)
            return False

    async def process_broadcasts(self):
        """Main broadcast processing loop - processes all ready queues."""
        queue_item = await self.db.get_next_queue_item()

        if not queue_item:
            return

        # Skip if paused or stopped
        if queue_item.status == 'paused':
            return

        if queue_item.status == 'stopped':
            await self.db.delete_queue_item(queue_item.id)
            return

        if queue_item.status == 'pending':
            await self.db.update_queue_status(queue_item.id, 'processing')

        batch = await self.db.get_batch_users(queue_item.rate)

        if not batch:
            await self.finalize_broadcast(
                queue_item.id, queue_item.chat_id, queue_item.msg_id, queue_item.progress_id
            )
            return

        try:
            source_msg = await self.app.get_messages(queue_item.chat_id, queue_item.msg_id)
        except Exception as e:
            print(f"Failed to get source message: {e}")
            await self.db.delete_queue_item(queue_item.id)
            return

        for user_id, first_name, last_name, username in batch:
            await self.send_to_user(
                user_id, first_name, last_name, username, source_msg, queue_item.is_normal
            )
            await asyncio.sleep(MESSAGE_DELAY)

        now = int(time())
        await self.db.update_batch_time(queue_item.id, now)
        await self.update_progress(queue_item.progress_id, queue_item.chat_id, queue_item.id)

    def setup_handlers(self):
        """Register all command handlers."""

        @self.app.on_message(filters.command("sync") & filters.user(ADMIN_IDS))
        async def sync_users(client: Client, message: Message):
            """Sync users from dialogs to database."""
            status_msg = await message.reply_text("🔄 Syncing users...")
            count = 0

            async for dialog in client.get_dialogs():
                if dialog.chat.type == ChatType.PRIVATE:
                    await self.db.upsert_user(
                        dialog.chat.id,
                        dialog.chat.first_name,
                        dialog.chat.last_name,
                        dialog.chat.username
                    )
                    count += 1

            await status_msg.edit_text(f"✅ Synced {count} users!")

        @self.app.on_message(filters.command("send") & filters.user(ADMIN_IDS) & filters.reply)
        async def send_broadcast(_: Client, message: Message):
            """Start normal broadcast (with variable substitution)."""
            try:
                rate, interval = parse_batch_options(message.text)
            except ValueError as e:
                await message.reply_text(f"❌ {e}")
                return

            progress_msg = await message.reply_text("📤 Starting broadcast...")

            stats = await self.db.get_stats()

            if stats.pending == 0:
                await progress_msg.edit_text("❌ No users found! Use /sync first.")
                return

            await self.db.add_queue_item(
                True, message.chat.id, message.reply_to_message.id,
                progress_msg.id, rate, interval
            )

            await progress_msg.edit_text(
                f"✅ <b>Broadcast Queued</b>\n\n"
                f"👥 Total Users: <code>{stats.total}</code>\n"
                f"⚡ Rate: <code>{rate}</code> users/batch\n"
                f"⏱ Interval: <code>{interval}</code> minutes\n"
                f"📝 Type: <b>Normal (with variables)</b>\n\n"
                f"⏳ Starting soon..."
            )

        @self.app.on_message(filters.command("forward") & filters.user(ADMIN_IDS) & filters.reply)
        async def forward_broadcast(_: Client, message: Message):
            """Start forward broadcast."""
            try:
                rate, interval = parse_batch_options(message.text)
            except ValueError as e:
                await message.reply_text(f"❌ {e}")
                return

            progress_msg = await message.reply_text("📤 Starting broadcast...")

            stats = await self.db.get_stats()

            if stats.pending == 0:
                await progress_msg.edit_text("❌ No users found! Use /sync first.")
                return

            await self.db.add_queue_item(
                False, message.chat.id, message.reply_to_message.id,
                progress_msg.id, rate, interval
            )

            await progress_msg.edit_text(
                f"✅ <b>Broadcast Queued</b>\n\n"
                f"👥 Total Users: <code>{stats.total}</code>\n"
                f"⚡ Rate: <code>{rate}</code> users/batch\n"
                f"⏱ Interval: <code>{interval}</code> minutes\n"
                f"📝 Type: <b>Forward</b>\n\n"
                f"⏳ Starting soon..."
            )

        @self.app.on_message(filters.command("pause") & filters.user(ADMIN_IDS))
        async def pause_broadcast(_: Client, message: Message):
            """Pause active broadcasts."""
            parts = message.text.split()

            if len(parts) > 1:
                # Pause specific queue by ID
                try:
                    queue_id = int(parts[1])
                    await self.db.pause_queue(queue_id)
                    await message.reply_text(f"⏸ Paused broadcast #{queue_id}")
                except ValueError:
                    await message.reply_text("❌ Invalid queue ID! Use: /pause &lt;queue_id&gt;")
            else:
                # Pause all active broadcasts
                await self.db.pause_all_queues()
                await message.reply_text("⏸ All broadcasts paused!")

        @self.app.on_message(filters.command("resume") & filters.user(ADMIN_IDS))
        async def resume_broadcast(_: Client, message: Message):
            """Resume paused broadcasts."""
            parts = message.text.split()

            if len(parts) > 1:
                # Resume specific queue by ID
                try:
                    queue_id = int(parts[1])
                    await self.db.resume_queue(queue_id)
                    await message.reply_text(f"▶️ Resumed broadcast #{queue_id}")
                except ValueError:
                    await message.reply_text("❌ Invalid queue ID! Use: /resume &lt;queue_id&gt;")
            else:
                # Resume all paused broadcasts
                await self.db.resume_all_queues()
                await message.reply_text("▶️ All broadcasts resumed!")

        @self.app.on_message(filters.command("stop") & filters.user(ADMIN_IDS))
        async def stop_broadcast(_: Client, message: Message):
            """Stop a broadcast permanently (cannot be resumed)."""
            parts = message.text.split()

            if len(parts) > 1:
                try:
                    queue_id = int(parts[1])
                    await self.db.stop_queue(queue_id)
                    await self.db.reset_broadcast_state()
                    await message.reply_text(f"⏹ Stopped broadcast #{queue_id}")
                except ValueError:
                    await message.reply_text("❌ Invalid queue ID!")
            else:
                await message.reply_text("❌ Usage: /stop &lt;queue_id&gt;\n\nUse /queue to see active broadcasts.")

        @self.app.on_message(filters.command("queue") & filters.user(ADMIN_IDS))
        async def show_queue(_: Client, message: Message):
            """Show all active broadcasts in queue."""
            queues = await self.db.get_active_queues()

            if not queues:
                await message.reply_text("📋 Queue is empty!")
                return

            queue_text = "📋 <b>Active Broadcasts:</b>\n\n"
            for queue_id, status in queues:
                status_emoji = {
                    'pending': '⏳',
                    'processing': '▶️',
                    'paused': '⏸'
                }.get(status, '❓')
                queue_text += f"{status_emoji} ID: <code>{queue_id}</code> - {status.upper()}\n"

            await message.reply_text(queue_text)

        @self.app.on_message(filters.command("stats") & filters.user(ADMIN_IDS))
        async def show_stats(_: Client, message: Message):
            """Show database statistics."""
            stats = await self.db.get_stats()
            queued = await self.db.get_queue_count()

            await message.reply_text(
                f"📊 <b>Statistics</b>\n\n"
                f"👥 Total Users: <code>{stats.total}</code>\n"
                f"✅ Last Broadcast Sent: <code>{stats.sent}</code>\n"
                f"❌ Last Broadcast Failed: <code>{stats.failed}</code>\n"
                f"⏳ Pending: <code>{stats.pending}</code>\n"
                f"📋 Queued Broadcasts: <code>{queued}</code>"
            )

        @self.app.on_message(filters.command("cancel") & filters.user(ADMIN_IDS))
        async def cancel_broadcast(_: Client, message: Message):
            """Cancel current broadcast."""
            await self.db.clear_queue()
            await self.db.reset_broadcast_state()
            await message.reply_text("✅ Broadcast cancelled and queue cleared!")

        @self.app.on_message(
            filters.command("autoreply") & filters.user(ADMIN_IDS) & filters.private & filters.reply
        )
        async def create_auto_reply(_: Client, message: Message):
            """Create a keyword-triggered auto-reply rule."""
            try:
                command = self.processor.parse_auto_reply_command(message.text or "")
            except ValueError as e:
                await message.reply_text(f"❌ <b>Invalid Auto-Reply Rule</b>\n\n{e}")
                return

            keywords, normalized_keywords = self.processor.parse_keywords(",".join(command.keywords))
            async with self.auto_reply_rule_lock:
                rule_id = await self.generate_auto_reply_rule_id()
                rule = AutoReplyRule(
                    rule_id=rule_id,
                    source_chat_id=message.reply_to_message.chat.id,
                    source_message_id=message.reply_to_message.id,
                    contains_match=command.contains_match,
                    send_mode=command.send_mode,
                    created_at=int(time() * 1000),
                    keywords=keywords
                )
                await self.db.add_auto_reply_rule(rule, normalized_keywords)

            match_label = "Wide / contains" if rule.contains_match else "Exact"
            send_label = {
                'copy': 'Copy',
                'forward': 'Forward',
                'reply': 'Reply-copy'
            }[rule.send_mode]
            keyword_text = "\n".join(
                f"• <code>{html.escape(keyword)}</code>" for keyword in rule.keywords
            )
            await message.reply_text(
                f"✅ <b>Auto-Reply Rule Created</b>\n\n"
                f"├ Rule ID: <code>{rule.rule_id}</code>\n"
                f"├ Match: <b>{match_label}</b>\n"
                f"├ Send: <b>{send_label}</b>\n"
                f"└ Keywords:\n{keyword_text}\n\n"
                f"🗑 Delete: <code>/del{rule.rule_id}</code>"
            )

        @self.app.on_message(filters.command("reportmsg") & filters.user(ADMIN_IDS) & filters.private)
        async def toggle_auto_reply_reporting(_: Client, message: Message):
            """Set the live auto-reply reporting mode."""
            parts = [part.casefold() for part in (message.text or "").split()]
            mode = None

            if len(parts) == 2 and parts[1] in {'on', 'off'}:
                mode = 'all' if parts[1] == 'on' else 'off'
            elif len(parts) == 3 and parts[1] == 'errors' and parts[2] in {'on', 'off'}:
                mode = 'errors' if parts[2] == 'on' else 'off'

            if mode is None:
                current = await self.db.get_auto_reply_reporting()
                current_label = {
                    'all': 'ALL REPORTS',
                    'errors': 'ERRORS ONLY',
                    'off': 'OFF'
                }[current]
                await message.reply_text(
                    f"❌ <b>Usage:</b>\n"
                    f"<code>/reportmsg on</code> — all attempts\n"
                    f"<code>/reportmsg errors on</code> — failures only\n"
                    f"<code>/reportmsg off</code> — disable reports\n\n"
                    f"Current status: <b>{current_label}</b>"
                )
                return

            await self.db.set_auto_reply_reporting(mode)
            if mode == 'all':
                text = "✅ <b>Live Auto-Reply Reports Enabled</b>\n\nAll successful and failed attempts will be reported."
            elif mode == 'errors':
                text = "🚨 <b>Error-Only Reports Enabled</b>\n\nOnly failed auto-reply attempts will be sent with full details."
            else:
                text = "🔕 <b>Live Auto-Reply Reports Disabled</b>"

            await message.reply_text(text)

        @self.app.on_message(filters.command("statsmsg") & filters.user(ADMIN_IDS) & filters.private)
        async def show_auto_reply_stats(_: Client, message: Message):
            """Show auto-reply JSON statistics."""
            entries = await self.get_auto_reply_stats_entries()
            total = len(entries)
            successes = sum(1 for entry in entries if entry.get("status") == "success")
            failures = total - successes
            success_rate = (successes / total * 100) if total else 0
            triggers = Counter(
                (entry.get("rule_id"), entry.get("keyword"))
                for entry in entries
                if entry.get("rule_id") is not None and entry.get("keyword")
            )

            if triggers:
                (top_rule, top_keyword), top_count = triggers.most_common(1)[0]
                top_line = (
                    f"\n🔥 Most Triggered: Rule <code>{top_rule}</code> — "
                    f"<code>{html.escape(str(top_keyword))}</code> (<code>{top_count}</code>)"
                )
            else:
                top_line = ""

            await message.reply_text(
                f"📊 <b>Auto-Reply Statistics</b>\n\n"
                f"📨 Total Attempts: <code>{total}</code>\n"
                f"✅ Successes: <code>{successes}</code>\n"
                f"❌ Failures: <code>{failures}</code>\n"
                f"📈 Success Rate: <code>{success_rate:.2f}%</code>"
                f"{top_line}"
            )

        @self.app.on_message(filters.command("rulesmsg") & filters.user(ADMIN_IDS) & filters.private)
        async def list_auto_reply_rules(_: Client, message: Message):
            """List all active auto-reply rules and management commands."""
            rules = await self.db.get_auto_reply_rules()
            if not rules:
                await message.reply_text("📭 <b>No active auto-reply rules.</b>")
                return

            chunks = [f"🤖 <b>Active Auto-Reply Rules</b> — <code>{len(rules)}</code>\n\n"]
            for rule in rules:
                match_label = "Wide / contains" if rule.contains_match else "Exact"
                send_label = {
                    'copy': 'Copy',
                    'forward': 'Forward',
                    'reply': 'Reply-copy'
                }.get(rule.send_mode, rule.send_mode)
                keyword_text = "\n".join(
                    f"│ • <code>{html.escape(keyword)}</code>" for keyword in rule.keywords
                ) or "│ • <i>No keywords</i>"
                chunks.append(
                    f"<b>Rule #{rule.rule_id}</b>\n"
                    f"├ Match: <b>{match_label}</b>\n"
                    f"├ Send: <b>{send_label}</b>\n"
                    f"├ Source: <code>{rule.source_chat_id}/{rule.source_message_id}</code>\n"
                    f"├ Keywords:\n{keyword_text}\n"
                    f"├ Delete: <code>/del{rule.rule_id}</code>\n"
                    f"├ Add keyword: <code>/addkw{rule.rule_id} keyword</code>\n"
                    f"└ Remove keyword: <code>/delkw{rule.rule_id} keyword</code>\n\n"
                )

            await self.send_html_chunks(message, chunks)

        @self.app.on_message(
            filters.regex(r"^/del(\d{8})(?:@\w+)?(?:\s|$)") & filters.user(ADMIN_IDS) & filters.private
        )
        async def delete_auto_reply(_: Client, message: Message):
            """Delete an auto-reply rule and its JSON statistics."""
            rule_id = int(message.matches[0].group(1))
            async with self.auto_reply_rule_lock:
                deleted = await self.db.delete_auto_reply_rule(rule_id)
                if deleted:
                    await self.remove_auto_reply_stats_for_rule(rule_id)

            if not deleted:
                await message.reply_text(f"❌ Rule <code>{rule_id}</code> was not found.")
                return
            await message.reply_text(
                f"✅ <b>Rule Deleted</b>\n\n"
                f"Rule <code>{rule_id}</code> and all related JSON statistics were removed."
            )

        @self.app.on_message(
            filters.regex(r"^/addkw(\d{8})(?:@\w+)?(?:\s|$)") & filters.user(ADMIN_IDS) & filters.private
        )
        async def add_auto_reply_keyword(_: Client, message: Message):
            """Add individual keywords to an auto-reply rule."""
            rule_id = int(message.matches[0].group(1))
            body = re.sub(
                rf"^/addkw{rule_id}(?:@\w+)?",
                "",
                message.text or "",
                count=1,
                flags=re.IGNORECASE
            ).strip()
            keywords, normalized_keywords = self.processor.parse_keywords(body)
            if not keywords:
                await message.reply_text(
                    f"❌ <b>Usage:</b> <code>/addkw{rule_id} keyword one, keyword two</code>"
                )
                return

            async with self.auto_reply_rule_lock:
                rule = await self.db.get_auto_reply_rule(rule_id)
                if not rule:
                    added = None
                else:
                    added = await self.db.add_auto_reply_keywords(rule_id, keywords, normalized_keywords)

            if added is None:
                await message.reply_text(f"❌ Rule <code>{rule_id}</code> was not found.")
                return
            await message.reply_text(
                f"✅ Added <code>{added}</code> new keyword(s) to rule <code>{rule_id}</code>."
            )

        @self.app.on_message(
            filters.regex(r"^/delkw(\d{8})(?:@\w+)?(?:\s|$)") & filters.user(ADMIN_IDS) & filters.private
        )
        async def remove_auto_reply_keyword(_: Client, message: Message):
            """Remove individual keywords from an auto-reply rule."""
            rule_id = int(message.matches[0].group(1))
            body = re.sub(
                rf"^/delkw{rule_id}(?:@\w+)?",
                "",
                message.text or "",
                count=1,
                flags=re.IGNORECASE
            ).strip()
            keywords, normalized_keywords = self.processor.parse_keywords(body)
            if not keywords:
                await message.reply_text(
                    f"❌ <b>Usage:</b> <code>/delkw{rule_id} keyword one, keyword two</code>"
                )
                return

            async with self.auto_reply_rule_lock:
                rule = await self.db.get_auto_reply_rule(rule_id)
                if not rule:
                    removed = None
                    remaining = 0
                else:
                    removed = await self.db.remove_auto_reply_keywords(rule_id, normalized_keywords)
                    remaining = await self.db.get_auto_reply_keyword_count(rule_id)

            if removed is None:
                await message.reply_text(f"❌ Rule <code>{rule_id}</code> was not found.")
                return
            await message.reply_text(
                f"✅ Removed <code>{removed}</code> keyword(s) from rule <code>{rule_id}</code>.\n"
                f"📌 Remaining keywords: <code>{remaining}</code>"
            )

        @self.app.on_message(filters.private & filters.incoming & ~filters.user(ADMIN_IDS))
        async def enqueue_auto_reply_message(_: Client, message: Message):
            """Queue an incoming private message for auto-reply processing."""
            if not message.from_user or message.from_user.id in self.block_list:
                return

            await self.auto_reply_queue.put(AutoReplyQueueItem(
                chat_id=message.chat.id,
                message_id=message.id,
                user_id=message.from_user.id,
                first_name=message.from_user.first_name or "",
                last_name=message.from_user.last_name,
                username=message.from_user.username,
                content=message.text or message.caption or ""
            ))

        @self.app.on_message(filters.command("help") & filters.user(ADMIN_IDS))
        async def show_help(_: Client, message: Message):
            """Show help message with all available commands."""
            help_text = f"""
📚 <b>Help</b>

<b>📋 Commands:</b>

<b>/sync</b>
└ <i>Sync users from your private dialogs</i>

<b>/send [rate] [interval]</b>
├ Send broadcast with variable substitution
├ Reply to a message to broadcast it
├ <code>rate</code>: users per batch (default: {DEFAULT_RATE})
└ <code>interval</code>: minutes between batches (default: {DEFAULT_INTERVAL})

<b>/forward [rate] [interval]</b>
├ Forward message to all users
├ Reply to a message to forward it
├ <code>rate</code>: users per batch (default: {DEFAULT_RATE})
└ <code>interval</code>: minutes between batches (default: {DEFAULT_INTERVAL})

<b>/pause [queue_id]</b>
├ Pause broadcast(s)
└ <i>Without ID: pauses all broadcasts</i>

<b>/resume [queue_id]</b>
├ Resume paused broadcast(s)
└ <i>Without ID: resumes all broadcasts</i>

<b>/stop &lt;queue_id&gt;</b>
└ <i>Stop a broadcast permanently</i>

<b>/queue</b>
└ <i>Show all active broadcasts</i>

<b>/stats</b>
└ <i>Show database and broadcast statistics</i>

<b>/cancel</b>
└ <i>Cancel ALL broadcasts and clear queue</i>

<b>/help</b>
└ <i>Show this help message</i>

<b>🔤 Variables (for /send only):</b>

<code>{{name}}</code> → User's first name
<code>{{last_name}}</code> → User's last name
<code>{{full_name}}</code> → User's full name
<code>{{username}}</code> → @username or mention
<code>{{mention}}</code> → HTML mention link
<code>{{id}}</code> → User ID

<b>📌 Example:</b>
<i>Message:</i> "Hello {{name}}! Your ID: {{id}}"
<i>Result:</i> "Hello John! Your ID: 123456789"

<b>⚠️ Notes:</b>
• Always run /sync before broadcast
• Use appropriate rate/interval to avoid flood limits
• <b>Pause</b>: Temporarily stops, can be resumed
• <b>Stop</b>: Permanently ends broadcast
• <b>Cancel</b>: Clears entire queue

➖➖➖➖

<b>🤖 Keyword Auto-Reply:</b>

<b>/autoreply [flags] keywords</b>
├ Reply to the target message before running this command
├ No flag: exact match and plain copy
├ <code>w</code>: contains/wide match
├ <code>f</code>: forward the target message
├ <code>r</code>: copy as a reply to the triggering message
├ Combine: <code>wf</code>, <code>wr</code>, <code>w f</code>, or <code>w r</code>
└ <code>f</code> and <code>r</code> cannot be combined

<b>Examples:</b>
<code>/autoreply free course, buy course</code>
<code>/autoreply wf buy course</code>
<code>/autoreply w r free course</code>

<b>/rulesmsg</b>
└ List rules with unique delete/add/remove commands

<b>/del&lt;rule_id&gt;</b>
└ Delete a rule and its related JSON statistics

<b>/addkw&lt;rule_id&gt; keywords</b>
└ Add comma or line-separated keywords to a rule

<b>/delkw&lt;rule_id&gt; keywords</b>
└ Remove individual keywords from a rule

<b>/reportmsg on</b>
└ Report all successful and failed attempts

<b>/reportmsg errors on</b>
└ Report only failed attempts with full details

<b>/reportmsg off</b>
└ Disable live auto-reply reports

<b>/statsmsg</b>
└ Show auto-reply send statistics
            """
            await message.reply_text(help_text)

    async def run(self):
        self.app = Client(SESSION_NAME, api_id=API_ID, api_hash=API_HASH, workdir=str(DATA_DIR))
        async with self.app:
            print("Bot started...")

            info = await self.app.get_me()
            self.block_list.append(info.id)

            await self.db.init_db()

            self.setup_handlers()
            self.auto_reply_worker_task = asyncio.create_task(self.process_auto_reply_queue())

            @self.clock.task(trigger=Every(seconds=PROCESSING_INTERVAL))
            async def process_broadcasts():
                await self.process_broadcasts()

            try:
                await self.clock.serve()

                await idle()
            finally:
                self.auto_reply_worker_task.cancel()
                await asyncio.gather(self.auto_reply_worker_task, return_exceptions=True)


async def main():
    # The session file grants full account access: keep new files owner-only.
    os.umask(0o077)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    bot = BroadcastBot()
    await bot.run()


if __name__ == "__main__":
    asyncio.run(main())
