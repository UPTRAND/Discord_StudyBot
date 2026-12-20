import asyncio
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch
from uuid import UUID

from game_news.archive import FILE
from game_news.issue import key_for
from game_news.cog import NewsCog
from tests.news_fakes import Bot, DAY, KEY, READY, READY_V2, Session, at, context


def file_view(file):
    content = file.fp.read()
    file.close()
    return SimpleNamespace(filename=file.filename, size=len(content),
                           read=AsyncMock(return_value=content))


class ArchiveTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.bot = Bot()
        self.public = self.bot.add_channel(1, 11)
        self.room = self.bot.add_channel(1, 12)
        self.room.name = "한판더-보관함"
        self.bot.get_channel = self.room.guild.get_channel
        self.ctx = context(self.room)
        guild = self.room.guild
        guild.owner_id = self.ctx.author.id
        guild.default_role = object()
        guild.text_channels = [self.room]
        self.room.overwrites = {}
        self.private = True
        self.room.permissions_for.side_effect = lambda role: SimpleNamespace(
            view_channel=role != guild.default_role or not self.private,
            read_message_history=True, attach_files=True, send_messages=True)
        send = self.room.send.side_effect

        async def save(content, file, **kwargs):
            msg = await send(content=content)
            msg.attachments = [file_view(file)]

            async def replace(content, attachments, **kwargs):
                await asyncio.sleep(0)
                msg.content = content
                msg.attachments = [file_view(attachments[0])]
                return msg
            msg.edit.side_effect = replace
            return msg
        self.room.send.side_effect = save
        self.now = at(8, 50)
        self.env = dict(NEWS_ENABLED="true", NEWS_DRY_RUN="false", NEWS_STORE_CONFIRMED="true",
                        NEWS_NOTION_TOKEN="offline-test", NEWS_DATA_SOURCE_ID=str(UUID(int=2)),
                        NEWS_READER_HOSTS="reader.hanpan.mock", NEWS_ARCHIVE_CHANNEL="12")
        self.session = Session()
        self.session.row = READY

    async def load(self):
        cog = NewsCog(self.bot, lambda: self.now, lambda c: c.author.guild_permissions.administrator, self.env)
        with patch("game_news.cog.aiohttp.ClientSession", return_value=self.session):
            await cog.cog_load()
        self.addAsyncCleanup(cog.cog_unload)
        with patch.object(cog.poll, "start"):
            await cog.on_ready()
        return cog

    async def activate(self):
        cog = await self.load()
        self.assertFalse(cog.live())
        self.room.send.assert_not_awaited()
        with patch.object(cog.poll, "start"):
            await cog._command(self.ctx, "archive", "확인")
        self.assertTrue(cog.live(), cog.problem)
        await cog._command(self.ctx, "configure", "11")
        await cog._command(self.ctx, "start")
        self.assertEqual(cog.service.store.active(DAY)[0].channel_id, 11)
        return cog

    async def test_restore_subscription_and_receipt_after_loss_of_disk(self):
        cog = await self.activate()
        self.now = at(9)
        await cog.poll()
        self.public.send.assert_awaited_once()
        restored = await self.load()
        self.assertTrue(restored.live(), restored.problem)
        self.assertEqual(restored.service.store.delivery(1, KEY).state, "sent")
        await restored.poll()
        self.public.send.assert_awaited_once()
        self.room.send.assert_awaited_once()
        file = self.room.messages[0].attachments[0]
        self.assertEqual(file.filename, FILE)
        text = (await file.read()).decode()
        for private in (READY["대표 소식"], READY["독자 링크"], "offline-test", "guilds", "users"):
            self.assertNotIn(private, text)
        await restored._command(self.ctx, "stop")
        reboot = await self.load()
        self.assertFalse(reboot.service.store.active(DAY))

    async def test_daily_delivery_with_and_without_restart_and_archive_timeout(self):
        cog = await self.activate()
        send = self.public.send.side_effect
        async def dated_send(**kwargs):
            message = await send(**kwargs)
            message.created_at = self.now
            return message
        self.public.send.side_effect = dated_send
        self.public.permissions_for.return_value.embed_links = True
        for n in range(4):
            self.now = at(9, 0, n)
            if n == 2:
                cog = await self.load()
            day = self.now.date()
            self.session.row = {**READY_V2, "기준일": str(day), "발행 키": key_for(day),
                                "대표 기사": f"https://articles.mock/news/{n}", "종합 요약": "하루의 요약"}
            if n == 0:
                edit = self.room.messages[0].edit
                normal = edit.side_effect
                async def timeout_after_save(**kwargs):
                    await normal(**kwargs)
                    if self.public.send.await_count:
                        raise TimeoutError()
                edit.side_effect = timeout_after_save
            await cog.poll()
            if n == 0:
                self.assertFalse(cog.live())
                edit.side_effect = normal
            self.now = at(9, 2, n)
            await cog.poll()
            self.assertTrue(cog.live())
            self.assertEqual(self.public.send.await_count, n + 1)
            self.assertEqual(cog.service.store.delivery(1, key_for(day)).state, "sent")
            self.assertEqual(self.public.messages[-1].embeds[0].url, self.session.row["대표 기사"])

    async def test_public_channel_invalid_invocation_and_other_server_refused(self):
        cog = await self.load()
        await cog._command(context(self.public), "archive", "확인")
        await cog._command(self.ctx, "archive", "")
        self.private = False
        await cog._command(self.ctx, "archive", "확인")
        self.room.send.assert_not_awaited()
        self.assertFalse(cog.live())
        self.private = True
        cog = await self.activate()
        self.assertFalse(cog.authorized(context(self.bot.add_channel(2, 21))))
        await cog._command(self.ctx, "configure", "12")
        self.assertEqual(cog.service.store.subscription(1).channel_id, 11)

    async def test_missing_write_or_channel_privacy_prevents_news(self):
        cog = await self.activate()
        self.now = at(9)
        self.private = False
        await cog.poll()
        self.public.send.assert_not_awaited()
        self.assertFalse(cog.live())
        self.private = True
        restarted = await self.load()
        self.room.messages[0].edit.side_effect = TimeoutError()
        await restarted.poll()
        self.public.send.assert_not_awaited()
        self.assertFalse(restarted.live())

    async def test_ambiguous_claim_is_not_sent_twice(self):
        cog = await self.activate()
        self.now = at(9)
        send = self.public.send.side_effect

        async def sent_but_no_receipt(*args, **kwargs):
            record = json.loads(await self.room.messages[0].attachments[0].read())
            self.assertEqual(record["deliveries"][0][8], "sending")
            msg = await send(*args, **kwargs)
            self.room.messages[0].edit.side_effect = TimeoutError()
            return msg

        self.public.send.side_effect = sent_but_no_receipt
        await cog.poll()
        self.assertFalse(cog.live())
        restored = await self.load()
        self.assertEqual(restored.service.store.delivery(1, KEY).state, "unknown")
        await restored.poll()
        self.public.send.assert_awaited_once()
        self.assertEqual(restored.service.store.delivery(1, KEY).state, "sent")

    async def test_corrupt_or_duplicate_private_record_never_initializes(self):
        await self.activate()
        msg = self.room.messages[0]
        msg.attachments[0].read.return_value = b"corrupt"
        self.assertFalse((await self.load()).live())
        self.room.messages.append(msg)
        cog = await self.load()
        await cog._command(self.ctx, "archive", "확인")
        self.assertFalse(cog.live())
        self.room.send.assert_awaited_once()

    async def test_readonly_and_missing_confirmation_never_open_archive(self):
        for key, value in (("NEWS_DRY_RUN", "true"), ("NEWS_STORE_CONFIRMED", "false")):
            with patch.dict(self.env, {key: value}):
                cog = await self.load()
                await cog._command(self.ctx, "archive", "확인")
                self.assertFalse(cog.live())
        self.room.history.assert_not_called()
        self.room.send.assert_not_awaited()

    async def test_archive_changed_by_another_instance(self):
        first = await self.activate()
        stale = await self.load()
        await first._command(self.ctx, "stop")
        self.now = at(9)
        await stale.poll()
        self.assertFalse(stale.live())
        self.now = at(9, 3)
        await stale.poll()
        self.assertFalse(stale.live())
        self.public.send.assert_not_awaited()

    async def test_startup_read_only_once_no_private_content_and_no_study_lockout(self):
        self.env["NEWS_STARTUP_CHECK"] = "true"
        self.session.row = {**READY_V2, "상태": "초안", "공유 확인": False, "독자 링크": None}
        with patch("builtins.print") as logged:
            cog = await self.load()
            await cog.on_ready()
        logged.assert_called_once_with(
            "[NEWS] notion=connected required=True optional=False issue=held ledger=waiting", flush=True)
        self.assertEqual(len(self.session.calls), 2)
        self.assertEqual(cog.protection(1, 11), (False, set()))
        self.assertEqual(cog.protection(1, 12), (True, set()))
        self.room.send.assert_not_awaited()
        self.public.send.assert_not_awaited()

    async def test_koyeb_named_room_restore_and_public_role_prevents_creation(self):
        self.env["NEWS_ARCHIVE_CHANNEL"] = self.room.name
        self.bot.guilds = [self.room.guild]
        self.bot.get_guild = lambda gid: self.room.guild if gid == 1 else None
        self.public.name = "게임뉴스"
        role = type("Role", (), {"id": 18, "permissions": SimpleNamespace(administrator=False)})()
        self.room.overwrites = {role: SimpleNamespace(view_channel=True)}
        cog = await self.load()
        await cog._command(self.ctx, "archive", "확인")
        self.room.send.assert_not_awaited()
        role.tags = SimpleNamespace(bot_id=self.bot.user.id)
        await self.activate()
        self.assertTrue((await self.load()).live())
