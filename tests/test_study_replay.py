import unittest
from copy import deepcopy
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import discord

import main


NOW = datetime(2026, 12, 16, 20, tzinfo=main.KST)
TODAY = NOW.date().isoformat()


class ReplayTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = self.enterContext(TemporaryDirectory())
        self.store = main.DataStore(str(Path(directory) / "study.json"))
        self.enterContext(patch.object(main, "store", self.store))
        self.enterContext(patch.object(main, "now_kst", return_value=NOW))
        self.dashboard = self.enterContext(patch.object(main, "update_dashboard", new_callable=AsyncMock))
        self.log = Mock(spec=discord.TextChannel, id=42)
        self.bot = SimpleNamespace(id=7)
        self.member = SimpleNamespace(id=8, display_name="스터디")
        self.guild = SimpleNamespace(id=1, me=self.bot, get_channel={42: self.log}.get,
                                     get_member=Mock(return_value=None))
        author = Mock(spec=discord.Member, guild_permissions=discord.Permissions.all())
        self.ctx = SimpleNamespace(guild=self.guild, author=author, send=AsyncMock(),
                                   message=discord.Object(id=discord.utils.time_snowflake(NOW)))
        self.g = main.ensure_guild(self.store.data, self.guild.id)
        self.g["log_channel_id"] = self.log.id
        self.messages = []

        async def history(*, limit, after, before, oldest_first):
            self.assertIsNone(limit)
            self.assertTrue(oldest_first)
            for msg in self.messages:
                if (not after or msg.id > after.id) and msg.id < before.id:
                    yield msg

        self.log.history.side_effect = history

    def event(self, action, minutes, **fields):
        when = NOW - timedelta(minutes=minutes)
        msg = SimpleNamespace(author=self.bot, webhook_id=None,
                              id=discord.utils.time_snowflake(when) + len(self.messages) + 1,
                              content=main.make_log(action, self.member, when, **fields))
        self.messages.append(msg)
        return msg

    async def replay(self, scope="전체"):
        await main.replay_from_logs.callback(self.ctx, scope)
        return self.ctx.send.await_args.args[0]

    async def test_full_history_without_member_cache_rebuilds_every_view_once(self):
        self.event("checkout", 45 * 1440, studied_sec=7200, streak=6)
        for _ in range(2001):
            self.event("ignored", 5 * 1440).content = "채팅"
        self.event("checkout", 1440, studied_sec=1800, streak=1)
        self.event("checkin", 140)
        self.event("checkout", 80, studied_sec=3600, streak=2)
        self.event("checkout", 10, studied_sec="900.0", streak=2)
        self.assertIn("퇴근 4건", await self.replay())
        saved = deepcopy(self.g["users"])
        u = saved["8"]
        self.assertEqual(u["name"], "스터디")
        self.assertEqual(u["daily_sec"][TODAY], 4500)
        self.assertEqual(u["weekly_total_sec"], 6300)
        self.assertEqual(u["lifetime_total_sec"], 13500)
        self.assertEqual((u["streak"], u["best_streak"]), (2, 6))
        self.assertIn("1시간 15분", main.build_today_summary_text(u, u["name"], NOW))
        self.assertIn("1시간 45분", main.build_weekly_info_text(u, u["name"], NOW))
        text = main.build_total_info_text(u, u["name"], NOW)
        self.assertIn("1시간 45분", text)
        self.assertIn("3시간 45분", text)
        await self.replay()
        await self.replay("")
        self.assertEqual(self.g["users"], saved)
        disk = main.DataStore(self.store.path)
        await disk.load_once()
        self.assertEqual(disk.data["guilds"]["1"]["users"], saved)

    async def test_repair_previous_double_count_and_keep_active_break_and_unlogged_dates(self):
        u = main.ensure_user(self.g, self.member)
        u.update(status="break", start_time=main.dt_to_iso(NOW - timedelta(minutes=5)),
                 break_start=main.dt_to_iso(NOW - timedelta(minutes=2)), weekly_total_sec=10800,
                 daily_sec={TODAY: 600, "2026-12-01": 7200}, lifetime_total_sec=7800)
        self.event("checkout", 180, studied_sec=3000)
        self.event("checkout", 60, studied_sec=600)
        self.event("checkin", 5)
        await self.replay()
        restored = self.g["users"]["8"]
        self.assertEqual(restored["weekly_total_sec"], 3600)
        self.assertEqual(restored["lifetime_total_sec"], 10800)
        self.assertEqual(restored["status"], "break")
        self.assertEqual(restored["break_start"], u["break_start"])

    async def test_week_boundary_manual_settlement_legacy_breaks_and_unclosed_sessions(self):
        self.event("checkin", 1500)
        self.event("break_start", 1480)
        self.event("break_end", 1470)
        self.event("checkout", 1440, studied_sec=3000)
        reset = self.event("weekly_reset", 500)
        reset.content = reset.content.replace("uid=8", "uid=SYSTEM")
        self.event("checkout", 200, studied_sec=400)
        self.event("checkin", 30)
        self.event("break_start", 10)
        await self.replay()
        self.assertEqual(self.g["last_weekly_reset_log_id"], reset.id)
        u = self.g["users"]["8"]
        self.assertEqual(u["daily_break_sec"], {"2026-12-15": 600})
        self.assertEqual(u["weekly_total_sec"], 400)
        self.assertEqual(u["lifetime_total_sec"], 3400)
        self.assertEqual(u["status"], "break")
        self.assertEqual(main.calc_effective_study_sec(u, NOW), 1200)

    async def test_empty_untrusted_or_broken_logs_do_not_reset_anyone(self):
        self.event("checkin", 3 * 1440)
        self.event("checkout", 70, studied_sec=3600).author = self.member
        self.event("checkout", 50, studied_sec=3600).webhook_id = 123
        self.event("checkout", 40, studied_sec="-30")
        self.event("checkout", 10, studied_sec="abc")
        main.ensure_user(self.g, self.member)["status"] = "work"
        original = deepcopy(self.g)
        self.assertIn("기존 데이터는 유지", await self.replay())
        self.assertEqual(self.g, original)
        self.dashboard.assert_not_awaited()

    async def test_failure_or_simultaneous_edit_never_commits_partial_history(self):
        message = self.event("checkout", 5, studied_sec=900)
        with patch.object(self.store, "save_now_locked", side_effect=OSError):
            self.assertIn("저장에 실패", await self.replay())
        self.assertFalse(self.g["users"])

        async def interrupted(**kwargs):
            yield message
            raise discord.Forbidden(Mock(status=403), "권한 없음")

        self.log.history.side_effect = interrupted
        self.assertIn("읽지 못해", await self.replay())
        self.assertFalse(self.g["users"])

        async def modified(**kwargs):
            yield message
            main.ensure_user(self.g, self.member)["weekly_total_sec"] = 123

        self.log.history.side_effect = modified
        self.assertIn("변경", await self.replay())
        self.assertEqual(self.g["users"]["8"]["weekly_total_sec"], 123)
        self.dashboard.assert_not_awaited()
