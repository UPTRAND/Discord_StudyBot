import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import main
from study_backup import BackupError, FILE_NAME, MAX_SIZE, read_backup, seed_missing_file
from tests.news_fakes import Bot, context


URL = "https://discord.com/channels/1/11/777"


class StudyBackupTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "study.json"
        self.data = main.DataStore(str(self.path))
        self.bot = Bot()
        ch = self.bot.add_channel()
        self.bot.fetch_channel = AsyncMock(return_value=ch)
        self.ctx = context(ch)
        self.ctx.author.display_name = "스터디원"
        self.ctx.bot = self.bot
        self.payload = {"version": 2, "guilds": {}}
        guild = main.ensure_guild(self.payload, 1)
        guild["panel"] = {"channel_id": 99, "message_id": 9821}
        main.ensure_user(guild, self.ctx.author)["weekly_total_sec"] = 12345
        main.ensure_guild(self.payload, 2)
        raw = json.dumps(self.payload).encode()
        self.file = SimpleNamespace(size=len(raw), filename=FILE_NAME, read=AsyncMock(return_value=raw))
        self.msg = SimpleNamespace(id=777, guild=ch.guild, channel=ch, author=self.bot.user,
                                   webhook_id=None, attachments=[self.file])
        ch.messages.append(self.msg)

    async def restore(self, confirm="확인"):
        with patch.object(main, "store", self.data):
            await main.restore_study_data.callback(self.ctx, URL, confirm)

    async def test_cold_start_old_snapshot_and_newer_local_save(self):
        self.assertTrue(await seed_missing_file(self.bot, self.path, URL))
        self.assertEqual(json.loads(self.path.read_text(encoding="utf8")), self.payload)
        self.path.write_bytes(b"newer-local-save")
        self.assertFalse(await seed_missing_file(self.bot, self.path, URL))
        self.assertEqual(self.path.read_bytes(), b"newer-local-save")
        self.bot.fetch_channel.assert_awaited_once_with(11)

    async def test_invalid_url_or_other_server_never_fetches(self):
        for url in (URL + "?x", URL.replace("discord.com", "discord.com.example.org"),
                    "https://cdn.discordapp.com/attachments/1/2/3", URL.replace("/1/", "/2/")):
            with self.assertRaises(BackupError):
                await read_backup(self.bot, url, only_guild=1)
        self.bot.fetch_channel.assert_not_awaited()

    async def test_foreign_webhook_or_wrong_type_and_size_do_not_download(self):
        for obj, attr, new in ((self.msg, "webhook_id", 3),
                               (self.msg, "author", SimpleNamespace(id=999)),
                               (self.file, "filename", "anything.json"),
                               (self.file, "size", MAX_SIZE + 1)):
            with patch.object(obj, attr, new), self.assertRaises(BackupError):
                await seed_missing_file(self.bot, self.path, URL)
        self.file.read.assert_not_awaited()
        self.assertFalse(self.path.exists())

    async def test_bad_data_fails_before_creating_empty_store(self):
        for raw in (b"{", b'{"version":2,"guilds":{}}',
                    b'{"version":2,"guilds":{"1":{"panel":{},"users":[]}}}',
                    b'{"version":2,"guilds":{"1":{"panel":{},"users":{},"users":{}}}}'):
            self.file.size = len(raw)
            self.file.read.return_value = raw
            with self.assertRaises(BackupError):
                await seed_missing_file(self.bot, self.path, URL)
        self.assertFalse(self.path.exists())

    async def test_verification_then_scoped_restore_and_no_overwrite(self):
        await self.restore("")
        self.assertFalse(self.path.exists())
        self.assertIn("검증 완료", self.ctx.author.send.await_args.args[0])
        await self.restore()
        data = json.loads(self.path.read_text(encoding="utf8"))
        self.assertEqual(set(data["guilds"]), {"1"})
        self.assertEqual(data["guilds"]["1"], self.payload["guilds"]["1"])
        self.data.data["guilds"]["1"]["users"].clear()
        await self.restore()
        self.assertIn("이미", self.ctx.author.send.await_args.args[0])
        self.assertEqual(self.data.data["guilds"]["1"]["users"], {})
        self.ctx.send.assert_not_awaited()

    async def test_disk_error_and_news_conflict_rollback(self):
        with patch.object(main, "news_protection", return_value=(True, None)):
            await self.restore()
        self.assertIn("겹쳐", self.ctx.author.send.await_args.args[0])
        with patch.object(self.data, "save_now_locked", side_effect=OSError):
            await self.restore()
        self.assertEqual(self.data.data["guilds"], {})
        self.assertIn("취소", self.ctx.author.send.await_args.args[0])

    async def test_admin_only_and_no_other_guild_in_new_backup(self):
        self.ctx.author.guild_permissions.administrator = False
        await self.restore()
        self.bot.fetch_channel.assert_not_awaited()
        self.ctx.author.guild_permissions.administrator = True
        self.data.data = self.payload
        await self.data.save_now()
        with patch.object(main, "store", self.data), patch.object(main, "DATA_FILE", str(self.path)):
            await main.backup_study_data.callback(self.ctx)
        backup = self.ctx.send.await_args.kwargs["file"]
        try:
            self.assertEqual(set(json.load(backup.fp)["guilds"]), {"1"})
        finally:
            backup.close()
