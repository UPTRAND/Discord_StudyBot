import asyncio
from copy import copy
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from uuid import UUID

from game_news.issue import render
from game_news.presentation import fingerprint
from game_news.notion import Inbox
from game_news.service import NewsService
from game_news.store import NewsStore
from tests.news_fakes import (Bot, CORRECTION, DAY, HOSTS, KEY, READY, SAMPLE,
                              Response, Session, at, batch)


class DeliveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "news.db"
        self.now = at()
        self.live = True
        self.bot = Bot()
        self.channel = self.bot.add_channel()
        self.log = self.bot.add_channel(1, 12)
        self.panel = self.bot.add_channel(1, 13)
        self.other = self.bot.add_channel(2, 21)
        self.session = Session()
        self.inbox = Inbox(self.session, "mock", UUID(int=1), HOSTS, lambda: self.now)
        self.restart()
        self.subscribe(self.channel)

    def service_for(self, store):
        return NewsService(self.bot, store, self.inbox, lambda: self.now, lambda: self.live)

    def restart(self):
        if hasattr(self, "store"):
            self.store.close()
        self.store = NewsStore(self.path)
        self.addCleanup(self.store.close)
        self.service = self.service_for(self.store)

    def subscribe(self, channel):
        self.store.configure(channel.guild.id, channel.id)
        self.assertTrue(self.store.start(self.store.subscription(channel.guild.id), DAY))

    def record(self):
        return self.store.delivery(1, KEY)

    async def tick(self, **changes):
        self.session.row = {**READY, **changes}
        await self.service.tick()

    async def test_window_start_and_restart(self):
        self.now = at(8, 54)
        await self.tick()
        self.assertFalse(self.session.calls)
        self.now = at(8, 59)
        await self.tick()
        self.assertEqual(len(self.session.calls), 1)
        self.channel.send.assert_not_awaited()
        self.now = at(9)
        await self.tick(월간="월간 결론")
        message, = self.channel.messages
        self.assertIn("주간", message.content)
        self.assertIn("월간", message.content)
        self.assertEqual(message.content.count(READY["독자 링크"]), 1)
        sent = self.record()
        self.assertEqual((sent.state, sent.revision, sent.message_id), ("sent", 1, message.id))
        self.assertEqual(sent.jump_url, message.jump_url)
        self.assertEqual(sent.body_hash, fingerprint(message.content, [], 1))
        self.assertEqual(sent.updated_at, self.now.isoformat())
        args = self.channel.send.await_args.kwargs
        self.assertTrue(args["suppress_embeds"])
        self.assertEqual(args["allowed_mentions"].to_dict(), {"parse": []})
        self.restart()
        self.now = at(9, 29)
        await self.tick(개정=3)
        self.channel.send.assert_awaited_once()
        message.edit.assert_not_awaited()

    async def test_catchup_at_0929(self):
        self.now = at(9, 29)
        self.restart()
        await self.tick()
        self.channel.send.assert_awaited_once()

    async def test_deadline_midnight_and_wrong_day(self):
        for self.now in (at(9, 30), at(23, 59), at(0, 0, 1), at(8, 59, 1), at(9, 0, 1)):
            await self.tick()
        self.channel.send.assert_not_awaited()
        self.assertIsNone(self.record())

    async def test_ineligible_inputs_and_paginated_duplicate(self):
        damaged = batch(READY)
        damaged["results"][0]["properties"]["대표 소식"]["rich_text"][1]["type"] = "mention"
        for pages in [
            [batch()], [batch(READY, cursor="next"), batch(SAMPLE)], [damaged],
            [batch(READY, cursor="next"), dict(batch(), has_more=True)],
            [batch(SAMPLE)], [batch({**SAMPLE, "상태": "준비", "공유 확인": True})],
        ]:
            self.session.queue = pages
            await self.service.tick()
        for change in [
            {"상태": "초안"}, {"상태": "보류"}, {"상태": "정정", "개정": 3}, {"공유 확인": False},
            {"대표 소식": "시범호"}, {"주간": "@everyone"}, {"발행 키": "hanpan-2026-12-15"},
            {"기준일": "2026-12-15"}, {"개정": -1}, {"독자 링크": "https://other.mock/post"},
        ]:
            await self.tick(**change)
        self.channel.send.assert_not_awaited()
        self.assertIsNone(self.record())

    async def test_concurrent_workers_compete_for_send_and_edit(self):
        peer = NewsStore(self.path)
        self.addCleanup(peer.close)
        other = self.service_for(peer)
        await asyncio.gather(self.service.tick(), other.tick())
        self.channel.send.assert_awaited_once()
        self.session.row = CORRECTION
        await asyncio.gather(self.service.tick(), other.tick())
        self.channel.messages[0].edit.assert_awaited_once()
        self.channel.send.assert_awaited_once()
        self.assertEqual(self.record().revision, 2)

    async def test_shared_reads_and_strict_channel_isolation(self):
        await self.tick()
        self.other.send.assert_not_awaited()
        self.subscribe(self.other)
        self.now = at(9, 5)
        self.session.calls.clear()
        await self.tick()
        self.assertEqual(len(self.session.calls), 2)
        self.assertEqual(self.store.delivery(2, KEY).channel_id, self.other.id)
        self.assertEqual(self.record().channel_id, self.channel.id)
        self.store.stop(1)
        await self.tick(**CORRECTION)
        self.channel.messages[0].edit.assert_not_awaited()
        self.other.messages[0].edit.assert_awaited_once()
        for ch in (self.channel, self.other):
            ch.send.assert_awaited_once()
        for ch in (self.log, self.panel):
            ch.send.assert_not_awaited()

    async def test_no_fallback_for_foreign_channel_or_lost_permissions(self):
        guild = self.channel.guild
        guild.channels[11] = self.other
        await self.tick()
        guild.channels[11] = self.channel
        for flag in ("view_channel", "send_messages", "read_message_history"):
            perms = self.channel.permissions_for.return_value
            setattr(perms, flag, False)
            await self.tick()
            setattr(perms, flag, True)
        for ch in (self.channel, self.log, self.panel, self.other):
            ch.send.assert_not_awaited()
        self.assertIsNone(self.record())
        await self.tick()
        self.channel.send.assert_awaited_once()

    async def test_failed_send_isolated_from_other_guilds(self):
        self.subscribe(self.other)
        self.channel.send.side_effect = PermissionError()
        await self.tick()
        self.assertEqual(len(self.session.calls), 2)
        self.assertEqual(self.record().state, "unknown")
        self.assertEqual(self.store.delivery(2, KEY).state, "sent")
        self.other.send.assert_awaited_once()
        self.log.send.assert_not_awaited()
        self.panel.send.assert_not_awaited()

    async def test_recheck_issue_before_claim(self):
        for changed in ({"개정": 2}, {"공유 확인": False}, {"상태": "보류"}, {"주간": "변경"}):
            self.session.queue = [batch(READY), batch({**READY, **changed})]
            await self.tick()
        self.session.queue = [batch(READY), Response(status=500)]
        await self.tick()
        self.channel.send.assert_not_awaited()
        self.assertIsNone(self.record())

    async def test_final_time_stop_and_permission_guards(self):
        for change in [
            lambda: setattr(self, "now", at(9, 30)),
            lambda: setattr(self, "live", False),
            lambda: setattr(self.channel.permissions_for.return_value, "send_messages", False),
            lambda: self.store.stop(1),
            lambda: self.store.configure(1, self.log.id),
        ]:
            self.now, self.live = at(), True
            self.channel.permissions_for.return_value.send_messages = True
            self.subscribe(self.channel)
            self.session.queue = [batch(READY), lambda: (change(), batch(READY))[1]]
            await self.tick()
            self.channel.send.assert_not_awaited()
            self.log.send.assert_not_awaited()
            self.assertIsNone(self.record())

    async def test_stop_and_channel_roundtrip_never_create_a_second_key(self):
        await self.tick()
        self.store.stop(1)
        await self.tick(**CORRECTION)
        self.subscribe(self.log)
        await self.tick()
        await self.tick(**CORRECTION)
        self.subscribe(self.channel)
        await self.tick(**CORRECTION)
        self.channel.send.assert_awaited_once()
        self.channel.messages[0].edit.assert_not_awaited()
        self.log.send.assert_not_awaited()
        self.assertEqual(self.record().revision, 1)

    async def test_correction_only_same_message_and_increasing_revision(self):
        await self.tick()
        msg, = self.channel.messages
        self.now = at(12, 0)
        await self.tick(개정=2)
        await self.tick(상태="정정")
        await self.tick(**{**CORRECTION, "공유 확인": False})
        await self.tick(**{**CORRECTION, "독자 링크": READY["독자 링크"] + "/different"})
        msg.edit.assert_not_awaited()
        await self.tick(**CORRECTION)
        await self.tick(**CORRECTION)
        self.assertIn("정정", msg.content)
        self.assertEqual(self.record().message_id, msg.id)
        self.assertEqual(self.record().jump_url, msg.jump_url)
        self.assertEqual(self.record().body_hash, fingerprint(msg.content, [], 2))
        self.assertEqual(self.record().revision, 2)
        msg.edit.assert_awaited_once()
        self.assertTrue(msg.edit.await_args.kwargs["suppress"])
        self.assertEqual(msg.edit.await_args.kwargs["allowed_mentions"].to_dict(), {"parse": []})
        self.now = at(23, 55)
        await self.tick(상태="정정", 개정=3)
        self.assertEqual(msg.edit.await_count, 2)
        self.now = at(0, 0, 1)
        await self.tick(상태="정정", 개정=4)
        self.now = at(9, 0, 1)
        await self.tick(상태="정정", 개정=4)
        self.assertEqual(msg.edit.await_count, 2)
        self.channel.send.assert_awaited_once()

    async def test_tampered_foreign_or_missing_original(self):
        await self.tick()
        msg, = self.channel.messages
        for key, value in (("author", SimpleNamespace(id=9)), ("created_at", at(days=-1)),
                           ("channel", self.other), ("webhook_id", 3), ("content", "변경됨")):
            with patch.object(msg, key, value):
                await self.tick(**CORRECTION)
        self.channel.messages.clear()
        await self.tick(**CORRECTION)
        self.channel.send.assert_awaited_once()
        msg.edit.assert_not_awaited()
        self.assertEqual(self.record().revision, 1)

    async def test_midnight_during_correction(self):
        await self.tick()
        self.now = at(23, 55)
        self.session.queue = [batch(CORRECTION),
                              lambda: (setattr(self, "now", at(0, 0, 1)), batch(CORRECTION))[1]]
        await self.tick()
        self.channel.messages[0].edit.assert_not_awaited()

    async def test_last_minute_correction_and_lower_frequency(self):
        await self.tick()
        self.now = at(23, 58)
        await self.tick(**CORRECTION)
        self.channel.messages[0].edit.assert_not_awaited()
        self.now = at(23, 59)
        await self.tick(**CORRECTION)
        self.channel.messages[0].edit.assert_awaited_once()
        self.channel.send.assert_awaited_once()

    async def test_stop_during_correction_prevents_edit(self):
        await self.tick()
        self.session.queue = [batch(CORRECTION), lambda: (self.store.stop(1), batch(CORRECTION))[1]]
        await self.tick()
        self.channel.messages[0].edit.assert_not_awaited()
        self.assertEqual(self.record().revision, 1)

    async def test_response_lost_recovers_one_exact_message(self):
        send = self.channel.send.side_effect

        async def lost(*args, **kwargs):
            await send(*args, **kwargs)
            raise TimeoutError()

        self.channel.send.side_effect = lost
        await self.tick()
        self.assertEqual(self.record().state, "unknown")
        self.restart()
        await self.tick(**CORRECTION)
        self.channel.send.assert_awaited_once()
        self.channel.messages[0].edit.assert_not_awaited()
        self.assertEqual(self.record().state, "sent")
        self.assertEqual(self.record().message_id, self.channel.messages[0].id)

    async def test_missing_result_never_retries(self):
        self.channel.send.side_effect = TimeoutError()
        await self.tick()
        await self.tick()
        self.restart()
        await self.tick(**CORRECTION)
        self.assertEqual(self.record().state, "unknown")
        self.assertTrue(self.record().review)
        self.channel.send.assert_awaited_once()

    async def test_recovery_rejects_incomplete_history(self):
        with patch.object(self.store, "confirm", side_effect=sqlite3.OperationalError()):
            await self.tick()
        unrelated = copy(self.channel.messages[0])
        unrelated.content = "다른 게시물"
        self.channel.messages.extend([unrelated] * 500)
        await self.tick()
        self.assertTrue(self.record().review)
        self.assertEqual(self.record().state, "unknown")
        self.channel.send.assert_awaited_once()

    async def test_unknown_requires_same_bot_day_reader_and_content(self):
        with patch.object(self.store, "confirm", side_effect=sqlite3.OperationalError()):
            await self.tick()
        msg = self.channel.messages.pop()
        for key, value in (("author", SimpleNamespace(id=8)), ("created_at", at(days=-1)),
                           ("content", msg.content.replace(READY["독자 링크"], "다른 링크")),
                           ("content", msg.content + " 변경")):
            impostor = copy(msg)
            setattr(impostor, key, value)
            self.channel.messages.append(impostor)
        await self.tick()
        self.assertTrue(self.record().review)
        self.assertEqual(self.record().state, "unknown")
        self.channel.send.assert_awaited_once()

    async def test_commit_failure_and_ambiguous_history_remain_on_hold(self):
        with patch.object(self.store, "confirm", side_effect=sqlite3.OperationalError()):
            await self.tick()
        self.assertEqual(self.record().state, "unknown")
        duplicate = copy(self.channel.messages[0])
        duplicate.id += 1
        duplicate.jump_url = "https://discord.com/channels/1/11/102"
        self.channel.messages.append(duplicate)
        await self.tick(**CORRECTION)
        self.channel.messages.pop()
        self.restart()
        await self.tick(**CORRECTION)
        self.channel.messages[0].edit.assert_not_awaited()
        self.channel.send.assert_awaited_once()
        self.assertEqual(self.record().state, "unknown")
        self.assertTrue(self.record().review)

    async def test_crash_with_sending_and_no_message(self):
        issue = render(READY, DAY, HOSTS)
        self.assertTrue(self.store.claim(self.store.subscription(1), issue, None, self.now))
        self.restart()
        self.assertEqual(self.record().state, "unknown")
        await self.tick()
        self.channel.send.assert_not_awaited()
        self.assertTrue(self.record().review)

    async def test_edit_timeout_does_not_resend_or_retry_edit(self):
        await self.tick()
        msg, = self.channel.messages
        msg.edit.side_effect = TimeoutError()
        await self.tick(**CORRECTION)
        self.assertEqual(self.record().state, "unknown")
        await self.tick(**CORRECTION)
        await self.tick(상태="정정", 개정=3)
        msg.edit.assert_awaited_once()
        self.channel.send.assert_awaited_once()
        self.assertEqual(self.record().state, "unknown")
