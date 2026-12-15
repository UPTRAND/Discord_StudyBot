import json
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import discord

import main
from game_news.cog import NewsCog
from game_news.store import NewsStore
from game_news.issue import render
from game_news.presentation import compose
from tests.news_fakes import HOSTS, DAY, READY_V2


MONDAY = datetime(2026, 12, 14, tzinfo=main.KST)


class StudyPanelTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "study_data.json"
        self.store = main.DataStore(str(self.path))
        self.enterContext(patch.object(main, "store", self.store))
        self.clock = self.enterContext(patch.object(main, "now_kst", return_value=MONDAY))
        self.guild = SimpleNamespace(id=1, me=SimpleNamespace(id=7, bot=True))
        self.panel, self.log, self.ranking = [Mock(spec=discord.TextChannel) for _ in range(3)]
        channels = {}
        for i, ch in enumerate((self.panel, self.log, self.ranking), 10):
            ch.guild, ch.id = self.guild, i
            channels[i] = ch
        self.guild.get_channel = channels.get
        self.enterContext(patch.object(main, "bot", guilds=[self.guild], is_ready=lambda: True))
        self.panel.permissions_for.return_value = discord.Permissions.all()
        self.old = self.message(101, self.guild.me, pinned=True)
        self.old.embeds = [discord.Embed(title="📅 스터디 현황판")]
        self.new = self.message(102, self.guild.me, when=MONDAY)
        self.panel.fetch_message.return_value = self.old
        self.panel.send.return_value = self.new
        self.g = main.ensure_guild(self.store.data, self.guild.id)
        self.g.update(panel={"channel_id": self.panel.id, "message_id": self.old.id},
                      log_channel_id=self.log.id, settlement_channel_id=self.ranking.id)
        self.member = Mock(spec=discord.Member, id=8, display_name="공부", mention="<@8>", bot=False)
        self.member.guild_permissions = discord.Permissions.all()

    def message(self, mid, author, pinned=False, when=None):
        return SimpleNamespace(id=mid, author=author, pinned=pinned, delete=AsyncMock(),
                               edit=AsyncMock(), created_at=when or MONDAY - timedelta(days=20))

    def ledger(self):
        path = self.path.with_name("news.db")
        ledger = NewsStore(path)
        self.addCleanup(ledger.close)
        news = NewsCog(main.bot, self.clock, main.is_admin_ctx, {"NEWS_STORE": str(path)})
        news.service = SimpleNamespace(store=ledger)
        main.bot.get_cog.return_value = news
        return news, ledger

    async def test_conflict_keeps_news_and_maintains_weekly_totals(self):
        _, ledger = self.ledger()
        ledger.configure(1, self.panel.id)
        ledger.stop(1)
        user = main.ensure_user(self.g, self.member)
        user["weekly_total_sec"] = 3600
        await main.auto_weekly_settlement()
        self.panel.purge.assert_not_awaited()
        self.old.edit.assert_awaited_once()
        self.assertEqual(user["weekly_total_sec"], 0)
        self.ranking.send.assert_awaited()
        self.assertEqual(self.g["last_settlement_week_start"], "2026-12-14")

    async def test_read_only_disabled_ledger_after_move_protects_unknown_id_and_all_news(self):
        news, ledger = self.ledger()
        ledger.configure(1, self.panel.id)
        with ledger.db:
            ledger.db.execute("""INSERT INTO deliveries VALUES
                (1, 'hanpan-2026-12-13', 10, 1, 1, 'hash', 'reader', 'time', 'unknown', 77, NULL, 1)""")
        ledger.configure(1, self.ranking.id)
        ledger.close()
        news.service = None
        await main.refresh_weekly_panel(self.guild, self.g, MONDAY)
        check = self.panel.purge.await_args.kwargs["check"]
        self.assertTrue(check(self.old))
        for pinned in (False, True):
            old = self.message(75, self.guild.me, pinned)
            old.content = "🗞️ 한 판 더  ·  12월 13일"
            embed = self.message(76, self.guild.me, pinned)
            embed.embeds = [compose(render(READY_V2, DAY, HOSTS), True).embed]
            tracked = self.message(77, self.guild.me, pinned)
            tracked.content = "☕ <@8>님이 휴식을 시작했습니다."
            for keep in (old, embed, tracked, self.new, self.message(78, self.guild.me)):
                self.assertFalse(check(keep))

    async def test_unavailable_ledger_skips_cleanup(self):
        _, ledger = self.ledger()
        ledger.close()
        await main.auto_weekly_settlement()
        self.panel.purge.assert_not_awaited()
        self.ranking.send.assert_awaited()

    async def test_recheck_just_before_purge(self):
        _, ledger = self.ledger()

        async def change(**kwargs):
            ledger.configure(1, self.panel.id)
            return self.new

        self.panel.send.side_effect = change
        await main.refresh_weekly_panel(self.guild, self.g, MONDAY)
        self.panel.send.assert_awaited_once()
        self.panel.purge.assert_not_awaited()

    async def test_break_buttons_and_reminders_notify_but_only_attendance_is_logged(self):
        view = main.StudyView()
        interaction = SimpleNamespace(guild=self.guild, user=self.member,
                                      response=Mock(), followup=AsyncMock())
        interaction.response.is_done.return_value = True
        pending = []
        self.enterContext(patch.object(main, "schedule_after_response", pending.append))

        async def press(button, minute):
            self.clock.return_value = MONDAY + timedelta(minutes=minute)
            await button.callback(interaction)
            await pending.pop()

        await press(view.checkin, 0)
        await press(view.toggle_break, 10)
        for minute in (40, 45, 70, 75):
            self.clock.return_value = MONDAY + timedelta(minutes=minute)
            await main.study_safety_alerts()
        await press(view.toggle_break, 80)
        await press(view.checkout, 90)

        alerts = [call.args[0] for call in self.panel.send.await_args_list]
        self.assertEqual(len(alerts), 4)
        for alert, expected in zip(alerts, ("휴식을 시작", "30분째", "60분째", "복귀")):
            self.assertIn(expected, alert)
            self.assertIn(self.member.mention, alert)
        logs = [main.parse_log_line(call.args[0]) for call in self.log.send.await_args_list]
        self.assertEqual([evt["action"] for evt in logs], ["checkin", "checkout"])
        self.assertEqual(logs[1]["studied_sec"], "1200")
        self.assertEqual(self.g["users"]["8"]["daily_break_sec"], {"2026-12-14": 4200})

    async def test_weekly_replaces_panel_and_only_deletes_confirmed_study_posts_including_pins(self):
        self.panel.permissions_for.return_value.manage_messages = False
        other_bot = SimpleNamespace(id=9, bot=True)
        own = self.message(91, self.guild.me)
        own.content = "☕ <@8>님이 휴식을 시작했습니다."
        keep = [self.message(92, other_bot), self.message(93, self.member, pinned=True),
                self.message(94, self.member), self.message(95, self.guild.me, when=MONDAY), self.new,
                self.message(96, self.guild.me)]

        async def history(**kwargs):
            self.assertIsNone(kwargs["limit"])
            self.assertEqual(kwargs["before"], MONDAY)
            saved = json.loads(self.path.read_text(encoding="utf-8"))["guilds"]["1"]
            self.assertEqual(saved["panel"]["message_id"], self.new.id)
            for msg in [self.old, own, *keep]:
                if msg.created_at < kwargs["before"]:
                    yield msg

        self.panel.history.side_effect = history
        self.panel.purge.side_effect = discord.TextChannel.purge.__get__(self.panel)
        self.clock.return_value = MONDAY + timedelta(seconds=2)
        await main.auto_weekly_settlement()
        await main.auto_weekly_settlement()
        self.panel.purge.assert_awaited_once()
        self.assertFalse(self.panel.purge.await_args.kwargs["bulk"])
        self.old.delete.assert_awaited_once()
        own.delete.assert_awaited_once()
        for msg in keep:
            msg.delete.assert_not_awaited()
        self.panel.send.assert_awaited_once()
        self.assertTrue(self.panel.send.await_args.kwargs["view"].is_persistent())
        self.ranking.send.assert_awaited()
        self.ranking.purge.assert_not_awaited()
        self.log.purge.assert_not_awaited()
        self.log.send.assert_not_awaited()

    async def test_no_deletion_if_replacement_fails_or_panel_is_unverified(self):
        self.panel.send.side_effect = discord.Forbidden(Mock(status=403), "forbidden")
        await main.refresh_weekly_panel(self.guild, self.g, MONDAY)
        self.panel.send.assert_awaited_once()
        self.assertEqual(self.g["panel"]["message_id"], self.old.id)
        self.old.author = self.member
        await main.refresh_weekly_panel(self.guild, self.g, MONDAY)
        self.panel.send.assert_awaited_once()
        self.panel.purge.assert_not_awaited()

    async def test_bulk_cleanup_checks_author_and_keeps_new_panel_after_purge_failure(self):
        self.panel.purge.side_effect = discord.Forbidden(Mock(status=403), "forbidden")
        self.panel.fetch_message.side_effect = [self.old, self.new]
        await main.auto_weekly_settlement()
        options = self.panel.purge.await_args.kwargs
        self.assertTrue(options["bulk"])
        self.assertTrue(options["check"](self.old))
        self.assertFalse(options["check"](self.new))
        self.assertFalse(options["check"](self.message(99, self.member)))
        self.assertEqual(self.g["panel"]["message_id"], self.new.id)
        self.assertEqual(self.g["last_settlement_week_start"], "2026-12-14")
        self.new.edit.assert_awaited_once()

    async def test_log_only_server_settles_without_messages_or_deletions(self):
        self.g["panel"] = {"channel_id": None, "message_id": None}
        self.g["settlement_channel_id"] = None
        user = main.ensure_user(self.g, self.member)
        user["weekly_total_sec"] = 3600
        await main.auto_weekly_settlement()
        self.assertEqual(user["weekly_total_sec"], 0)
        self.assertEqual(self.g["last_weekly_reset_log_id"], discord.utils.time_snowflake(MONDAY))
        self.log.send.assert_not_awaited()
        self.log.purge.assert_not_awaited()

    async def test_no_purge_on_other_days_or_manual_settlement(self):
        self.clock.return_value = MONDAY + timedelta(days=1)
        await main.auto_weekly_settlement()
        self.ranking.send.assert_not_awaited()
        ctx = SimpleNamespace(guild=self.guild, author=self.member, send=AsyncMock())
        await main.weekly_settlement_cmd.callback(ctx)
        self.ranking.send.assert_awaited()
        self.panel.purge.assert_not_awaited()
        self.panel.send.assert_not_awaited()
