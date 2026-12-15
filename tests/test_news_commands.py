import asyncio
from contextlib import ExitStack
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, Mock, patch
from uuid import UUID

import discord

import main
from game_news.cog import NewsCog
from tests.news_fakes import (Bot, DAY, KEY, READY, SAMPLE, Response, Session,
                              at, batch, context)


def settings(path):
    return {
        "NEWS_ENABLED": "true", "NEWS_DRY_RUN": "false", "NEWS_STORE_CONFIRMED": "true",
        "NEWS_NOTION_TOKEN": "offline-fixture", "NEWS_DATA_SOURCE_ID": str(UUID(int=1)),
        "NEWS_READER_HOSTS": "reader.hanpan.mock,example.org", "NEWS_STORE": str(path),
    }


class CommandTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "news.sqlite3"
        self.env = settings(self.path)
        self.bot = Bot()
        self.channel = self.bot.add_channel()
        self.other = self.bot.add_channel(2, 21)
        self.ctx = context(self.channel)
        self.now = at(8, 59)
        self.session = Session()

    async def load(self, env=None):
        cog = NewsCog(self.bot, lambda: self.now, main.is_admin_ctx, self.env if env is None else env)
        with patch("game_news.cog.aiohttp.ClientSession", return_value=self.session):
            await cog.cog_load()
        self.addAsyncCleanup(cog.cog_unload)
        self.cog = cog
        return cog

    async def invoke(self, command, ctx=None, **kwargs):
        await getattr(self.cog, command).callback(self.cog, ctx or self.ctx, **kwargs)

    def reply(self):
        return self.ctx.author.send.await_args.args[0]

    async def test_disabled_by_default_no_db_network_or_replies(self):
        for env in ({}, {**self.env, "NEWS_ENABLED": "false"}, {**self.env, "NEWS_ENABLED": "1"}):
            cog = await self.load(env)
            self.assertFalse(cog.live())
            self.assertIsNone(cog.session)
            for command in ("configure", "start", "stop", "preview", "status"):
                await self.invoke(command)
            await cog.poll()
        self.ctx.author.send.assert_not_awaited()
        self.ctx.send.assert_not_awaited()
        self.channel.send.assert_not_awaited()
        self.assertFalse(self.path.exists())
        self.assertEqual(self.session.calls, [])

    async def test_missing_settings_and_unconfirmed_storage_fail_closed(self):
        for key in self.env:
            env = self.env.copy()
            del env[key]
            cog = await self.load(env)
            self.assertFalse(cog.live(), key)
            await cog.poll()
        for overrides in [
            {"NEWS_DRY_RUN": "no"}, {"NEWS_READER_HOSTS": "*.hanpan.mock"},
            {"NEWS_DATA_SOURCE_ID": "../wrong"}, {"NEWS_STORE": ":memory:"},
            {"NEWS_STORE": "relative.db"}, {"NEWS_STORE": str(self.path.with_suffix(".json"))},
            {"NEWS_STORE": str(self.path / "bad.db")},
        ]:
            cog = await self.load({**self.env, **overrides})
            self.assertFalse(cog.live())
        self.assertFalse(self.path.exists())
        self.channel.send.assert_not_awaited()
        self.assertFalse(self.session.calls)

    async def test_dry_run_private_validation_only(self):
        self.env.pop("NEWS_DRY_RUN")
        await self.load()
        self.session.row = SAMPLE
        await self.invoke("configure", channel="11")
        await self.invoke("start")
        await self.invoke("preview")
        reply = self.reply()
        for visible in (DAY.isoformat(), "초안", "공유 미확인"):
            self.assertIn(visible, reply)
        for hidden in (SAMPLE["독자 링크"], SAMPLE["대표 소식"], self.env["NEWS_NOTION_TOKEN"]):
            self.assertNotIn(hidden, reply)
        self.ctx.send.assert_not_awaited()
        self.channel.send.assert_not_awaited()
        self.assertFalse(self.path.exists())
        self.assertEqual(len(self.session.calls), 1)

    async def test_draft_without_public_link_does_not_block_setup_or_get_posted(self):
        await self.load()
        self.session.row = {**READY, "상태": "초안", "공유 확인": False, "독자 링크": None}
        await self.invoke("configure", channel="11")
        await self.invoke("start")
        self.assertIn("뉴스 구독 시작", self.reply())
        for action in ("diagnose", "preview"):
            await self.invoke(action)
            self.assertIn("초안", self.reply())
            self.assertIn("공유 미확인", self.reply())
            self.assertNotIn(READY["대표 소식"], self.reply())
        self.now = at(9)
        await self.cog.service.tick()
        self.channel.send.assert_not_awaited()

    async def test_existing_store_without_unique_key_disables_news(self):
        db = sqlite3.connect(self.path)
        db.execute("CREATE TABLE deliveries (guild_id INTEGER, issue_key TEXT, state TEXT)")
        db.close()
        cog = await self.load()
        self.assertFalse(cog.live())
        await self.invoke("status")
        self.assertIn("저장소", self.reply())
        self.assertNotIn(str(self.path), self.reply())
        self.assertFalse(self.session.calls)

    async def test_no_public_fallback_or_ledger_change_in_preview(self):
        cog = await self.load()
        await self.invoke("configure", channel="11")
        await self.invoke("start")
        changes = cog.service.store.db.total_changes
        self.session.row = SAMPLE
        self.ctx.author.send.side_effect = discord.Forbidden(Mock(status=403, reason="closed"), "closed")
        await self.invoke("preview")
        self.ctx.send.assert_not_awaited()
        self.channel.send.assert_not_awaited()
        self.assertEqual(cog.service.store.db.total_changes, changes)

    async def test_non_admin_dm_and_wrong_membership(self):
        cog = await self.load()
        outsider = context(self.channel)
        outsider.author.guild = self.other.guild
        dm = context(self.channel)
        dm.guild = None
        for ctx in (context(self.channel, admin=False), outsider, dm):
            for command in ("configure", "start", "stop", "preview", "status"):
                await self.invoke(command, ctx, **({"channel": "11"} if command == "configure" else {}))
            ctx.author.send.assert_not_awaited()
            ctx.send.assert_not_awaited()
        self.assertIsNone(cog.service.store.subscription(1))
        self.assertFalse(self.session.calls)

    async def test_only_explicit_local_regular_text_channel(self):
        cog = await self.load()
        store = cog.service.store
        for raw in ("게임뉴스", "#게임뉴스", "", "<#21>", "21", "<#11> 21", "11>", "<#11", "@everyone"):
            await self.invoke("configure", channel=raw)
            self.assertIsNone(store.subscription(1))
        self.channel.type = discord.ChannelType.news
        await self.invoke("configure", channel="<#11>")
        self.assertIsNone(store.subscription(1))
        self.channel.type = discord.ChannelType.text
        self.channel.permissions_for.return_value.read_message_history = False
        await self.invoke("configure", channel="11")
        self.assertIsNone(store.subscription(1))
        self.channel.permissions_for.return_value.read_message_history = True
        self.ctx.author.guild_permissions.administrator = False
        self.ctx.author.guild_permissions.manage_guild = True
        await self.invoke("configure", channel="<#11>")
        self.assertEqual(store.subscription(1).channel_id, 11)
        self.assertIsNone(store.subscription(1).starts_on)

    async def test_start_stop_reconfiguration_and_guild_status(self):
        cog = await self.load()
        store = cog.service.store
        await self.invoke("configure", channel="11")
        self.session.queue = [batch()]
        await self.invoke("start")
        self.assertEqual(store.subscription(1).starts_on, DAY.isoformat())
        self.now = at()
        await cog.poll()
        self.channel.send.assert_awaited_once()
        self.assertEqual(store.delivery(1, KEY).state, "sent")
        other_ctx = context(self.other)
        await self.invoke("configure", other_ctx, channel="<#21>")
        await self.invoke("status", other_ctx)
        other_text = other_ctx.author.send.await_args.args[0]
        self.assertIn("<#21>", other_text)
        self.assertNotIn("<#11>", other_text)
        self.assertNotIn("게시 완료", other_text)
        await self.invoke("status")
        self.assertIn("게시 완료", self.reply())
        self.assertIn("<#11>", self.reply())
        self.assertIn(at(days=1).date().isoformat(), self.reply())
        await self.invoke("stop")
        self.assertIsNone(store.subscription(1).starts_on)
        self.assertIsNotNone(store.delivery(1, KEY))
        self.now = at(9, 1)
        await self.invoke("start")
        self.assertEqual(store.subscription(1).starts_on, at(days=1).date().isoformat())
        self.bot.add_channel(1, 12)
        await self.invoke("configure", channel="12")
        self.assertIsNone(store.subscription(1).starts_on)
        self.assertEqual(store.delivery(1, KEY).channel_id, 11)
        self.ctx.send.assert_not_awaited()

    async def test_stop_while_start_checks_access_wins(self):
        cog = await self.load()
        await self.invoke("configure", channel="11")
        self.session.queue = [lambda: (cog.service.store.stop(1), batch(READY))[1]]
        await self.invoke("start")
        self.assertIsNone(cog.service.store.subscription(1).starts_on)

    async def test_auth_failure_stops_and_redacts(self):
        cog = await self.load()
        await self.invoke("configure", channel="11")
        self.session.queue = [Response({"message": "private body"}, 401)]
        await self.invoke("start")
        await self.invoke("status")
        self.assertIn("조회 중지", self.reply())
        for value in ("private body", str(self.path), self.env["NEWS_NOTION_TOKEN"]):
            self.assertNotIn(value, self.reply())
        self.assertIsNone(cog.service.store.subscription(1).starts_on)
        await cog.poll()
        self.assertEqual(len(self.session.calls), 1)

    async def test_live_flags_checked_again_before_writes(self):
        cog = await self.load()
        await self.invoke("configure", channel="11")
        await self.invoke("start")
        self.now = at()
        self.session.queue = [batch(READY), lambda: (self.env.update(NEWS_DRY_RUN="true"), batch(READY))[1]]
        await cog.poll()
        self.channel.send.assert_not_awaited()
        self.assertIsNone(cog.service.store.delivery(1, KEY))


class StudyRegressionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.study_file = Path(directory.name) / "study_data.json"
        self.news_file = Path(directory.name) / "news.db"
        self.data = main.DataStore(str(self.study_file))

    async def test_setup_twice_and_cleanup_without_login(self):
        for enabled in (False, True):
            with ExitStack() as stack:
                env = settings(self.news_file) if enabled else {}
                stack.enter_context(patch.dict(os.environ, env, clear=True))
                stack.enter_context(patch.object(main, "store", self.data))
                stack.enter_context(patch.object(main, "ping_self", AsyncMock()))
                for task in (main.auto_dashboard_refresh, main.auto_weekly_settlement, main.study_safety_alerts):
                    stack.enter_context(patch.object(task, "start"))
                session = Session()
                stack.enter_context(patch("game_news.cog.aiohttp.ClientSession", return_value=session))
                async with main.MyBot(command_prefix="!", intents=main.INTENTS) as bot:
                    await bot.setup_hook()
                    cog = bot.get_cog("NewsCog")
                    task = cog.poll.get_task()
                    await bot.setup_hook()
                    await asyncio.sleep(0)
                    self.assertIs(cog.poll.get_task(), task)
                    self.assertEqual(cog.poll.is_running(), enabled)
                    for name in ("뉴스채널설정", "뉴스시작", "뉴스중지", "뉴스상태", "뉴스미리보기"):
                        self.assertIsNotNone(bot.get_command(name))
                    self.assertIsNone(bot.get_command("뉴스재발송"))
                self.assertEqual(session.closed, enabled)
                self.assertFalse(cog.poll.is_running())
                self.assertFalse(session.calls)
                self.assertEqual(self.news_file.exists(), enabled)
                self.assertEqual(json.loads(self.study_file.read_text("utf-8")), {"version": 2, "guilds": {}})
        self.assertEqual((await main.health_check(None)).text, "OK")

    async def test_study_backup_reset_dashboard_and_settlement(self):
        bot = Bot()
        channel = bot.add_channel()
        ctx = context(channel)
        ctx.author.id, ctx.author.display_name = 3, "공부"
        guild = main.ensure_guild(self.data.data, 1)
        user = main.ensure_user(guild, ctx.author)
        user["daily_sec"] = {DAY.isoformat(): 3600}
        main.recompute_lifetime_total(user)
        main.recompute_weekly_total(user, at())
        self.assertEqual((user["weekly_total_sec"], user["lifetime_total_sec"]), (3600, 3600))
        self.assertIn("스터디", main.build_dashboard_text(guild))
        guild["log_channel_id"] = bot.add_channel(1, 12).id
        await main.run_weekly_settlement(channel.guild, guild, channel)
        self.assertEqual(user["weekly_total_sec"], 0)
        self.assertIsNotNone(guild["last_weekly_reset_log_id"])
        await self.data.save_now()
        with patch.object(main, "store", self.data), patch.object(main, "DATA_FILE", str(self.study_file)):
            await main.backup_study_data.callback(ctx)
            backup = ctx.send.await_args.kwargs["file"]
            try:
                data = json.load(backup.fp)
                self.assertEqual(data, self.data.data)
                self.assertEqual(set(data), {"version", "guilds"})
                self.assertNotIn("news", json.dumps(data))
            finally:
                backup.close()
            await main.reset_study_data.callback(ctx, "확인")
            self.assertEqual(user["lifetime_total_sec"], 0)
            self.assertEqual(guild["log_channel_id"], 12)
