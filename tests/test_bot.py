"""Offline tests: Telegram is replaced by a fake client, so nothing is ever sent."""

import asyncio
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

_TMP = tempfile.TemporaryDirectory()
os.environ.update(API_ID="1", API_HASH="test-hash", ADMIN_IDS="1000,1001", DATA_DIR=_TMP.name)
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import main  # noqa: E402


class FakeApp:
    def __init__(self):
        self.calls = []
        self.handlers = []

    def on_message(self, message_filter=None):
        def register(function):
            self.handlers.append(function)
            return function
        return register

    async def get_messages(self, chat_id, message_id):
        return FakeSource()

    def __getattr__(self, name):
        async def record(*args, **kwargs):
            self.calls.append((name, args, kwargs))
        return record


class FakeText(str):
    @property
    def html(self):
        return str(self)


class FakeSource:
    text = FakeText("Hi {name}, id {id}")
    caption = None
    id = 7

    class chat:
        id = 1000


class BotTestCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db_path = os.path.join(folder.name, "database.db")
        stats = mock.patch.object(main, "AUTO_REPLY_STATS_PATH", os.path.join(folder.name, "stats.json"))
        delays = mock.patch.multiple(main, MESSAGE_DELAY=0, AUTO_REPLY_MESSAGE_DELAY=0)
        for patcher in (stats, delays):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.bot = main.BroadcastBot()
        self.bot.db = main.DatabaseManager(self.db_path)
        self.bot.app = FakeApp()
        await self.bot.db.init_db()

    async def test_database_is_created_automatically(self):
        self.assertTrue(os.path.exists(self.db_path))
        self.assertEqual((await self.bot.db.get_stats()).total, 0)
        self.assertEqual(await self.bot.db.get_auto_reply_reporting(), "off")
        await self.bot.db.init_db()  # safe to run again

    async def test_handlers_register(self):
        self.bot.setup_handlers()
        self.assertEqual(len(self.bot.app.handlers), 18)

    async def test_broadcast_substitutes_variables_and_finishes(self):
        db = self.bot.db
        await db.upsert_user(2001, "Sara", None, None)
        await db.upsert_user(2002, "Ali", "R", "ali")
        await db.add_queue_item(True, 1000, 7, 8, 10, 0)

        await self.bot.process_broadcasts()
        sent = [args for name, args, _ in self.bot.app.calls if name == "send_message"]
        self.assertEqual(sent, [(2001, "Hi Sara, id 2001"), (2002, "Hi Ali, id 2002")])

        await self.bot.process_broadcasts()  # nothing left: finalize
        self.assertEqual(await db.get_queue_count(), 0)

    async def test_paused_broadcast_sends_nothing(self):
        await self.bot.db.upsert_user(2001, "Sara", None, None)
        await self.bot.db.add_queue_item(True, 1000, 7, 8, 10, 0)
        await self.bot.db.pause_all_queues()
        await self.bot.process_broadcasts()
        self.assertEqual(self.bot.app.calls, [])

    async def test_auto_reply_matches_sends_and_records(self):
        command = self.bot.processor.parse_auto_reply_command("/autoreply w r price, buy")
        self.assertEqual((command.contains_match, command.send_mode), (True, "reply"))
        keywords, normalized = self.bot.processor.parse_keywords(",".join(command.keywords))
        rule = main.AutoReplyRule(12345678, 1000, 7, True, "reply", 0, keywords)
        await self.bot.db.add_auto_reply_rule(rule, normalized)

        item = main.AutoReplyQueueItem(2001, 5, 2001, "Sara", None, None, "What is the PRICE?")
        await self.bot.process_auto_reply_item(item)

        self.assertEqual([name for name, _, _ in self.bot.app.calls], ["copy_message", "read_chat_history"])
        self.assertEqual(len(await self.bot.get_auto_reply_stats_entries()), 1)
        self.assertTrue(await self.bot.db.delete_auto_reply_rule(12345678))


class ParsingTests(unittest.TestCase):
    def test_batch_options(self):
        self.assertEqual(main.parse_batch_options("/send"), (40, 60))
        self.assertEqual(main.parse_batch_options("/send 10 5m"), (10, 5))
        for text in ("/send abc", "/send 0", "/send 10 0"):
            with self.assertRaises(ValueError):
                main.parse_batch_options(text)

    def test_conflicting_flags(self):
        with self.assertRaises(ValueError):
            main.MessageProcessor.parse_auto_reply_command("/autoreply fr hello")

    def test_names_are_escaped_in_mentions(self):
        text = main.MessageProcessor.substitute_variables("{mention}", 1, "<b>", None, None)
        self.assertEqual(text, '<a href="tg://user?id=1">&lt;b&gt;</a>')


if __name__ == "__main__":
    unittest.main()
