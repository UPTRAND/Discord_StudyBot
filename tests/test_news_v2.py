"""v2 acceptance tests. No bot login, network calls, or persistent production data."""
import asyncio
from datetime import timedelta
from html import unescape
import json
from pathlib import Path
import re
import sqlite3
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import discord

import main
from game_news.cog import NewsCog
from game_news.issue import Hold, digest, key_for, render
from game_news.notion import flatten
from game_news.presentation import compose, fingerprint, units
from tests.news_fakes import (Bot, DAY, HOSTS, KEY, READY, READY_V2, SAMPLE_V2,
                              Response, Session, at, batch, context, page)
from tests.test_news_commands import settings


IMAGES = frozenset({"media.hanpan.mock"})


class LayoutTests(unittest.TestCase):
    def test_linked_title_separate_community_overview_and_image(self):
        row = {**READY_V2, "대표 기사": "https://publisher.mock/games/party",
               "종합 요약": "방 코드로 합류합니다. " + "모바일과 PC의 순위 변화도 담았습니다. " * 3 + "마지막 문장입니다."}
        issue = render(flatten(page(row)), DAY, HOSTS, IMAGES)
        embed = compose(issue, True).embed
        self.assertEqual(embed.url, row["대표 기사"])
        self.assertIn(row["종합 요약"], embed.description)
        self.assertEqual(embed.image.url, row["대표 이미지"])
        self.assertIn(row["원글"], str(embed.fields))
        for link in ("대표 기사", "독자 링크"):
            self.assertIn(row[link], embed.fields[-1].value)
            self.assertIn(row[link], issue.content)
        for bad in ("https://app.notion.com/p/private", "http://plain.mock/post",
                    "https://editor.mock/post?token=hidden"):
            with self.assertRaises(Hold):
                render({**row, "대표 기사": bad}, DAY, HOSTS)

    def test_offline_document_uses_the_exact_publications(self):
        preview = Path(__file__).parents[1] / "docs/game-news/v2/preview-v2.html"
        html = preview.read_text(encoding="utf-8")
        self.assertNotRegex(html, r"<(?:img|script|iframe)\b|\s(?:src|href)=")
        embed, text = [unescape(value) for value in re.findall("<pre>(.*?)</pre>", html, re.S)]
        issue = render(READY_V2, DAY, HOSTS, IMAGES)
        self.assertEqual(json.loads(embed), compose(issue, True).embed.to_dict())
        self.assertEqual(text, compose(issue, False).content)

    def test_fixture_and_optional_schema(self):
        self.assertEqual(flatten(page(SAMPLE_V2)), SAMPLE_V2)
        for changes in ({}, {"상태": "준비", "공유 확인": True}):
            self.assertTrue(render({**SAMPLE_V2, **changes}, DAY, HOSTS, IMAGES).hold_reason)
        self.assertIsNotNone(compose(render(READY, DAY, HOSTS), True).embed)
        fields = {**READY_V2, "월간": "이달의 결론"}
        issue = render(flatten(page(fields)), DAY, HOSTS, IMAGES)
        embed = compose(issue, True).embed
        self.assertEqual(embed.image.url, fields["대표 이미지"])
        self.assertEqual(embed.url, fields["독자 링크"])
        self.assertEqual(embed.title, fields["대표 소식"])
        for key in ("대표 요약", "이미지 제공", "이미지 출처"):
            self.assertIn(fields[key], embed.description)
        self.assertIn("오늘의 뉴스 전체 보기", embed.fields[-1].value)
        for output in (str(embed.to_dict()), issue.content):
            for key in ("소식 2", "소식 3", "커뮤니티", "커뮤니티 2", "커뮤니티 3",
                        "독자 링크", "원글", "주간", "월간"):
                expected = 2 if key == "독자 링크" and output != issue.content else 1
                self.assertEqual(output.count(fields[key]), expected)
            for label in ("모바일", "PC", "일간", "주간", "상승", "유지"):
                self.assertIn(label, output)

    def test_image_failures_drop_only_credit_and_image(self):
        for overrides, hosts in [
            ({}, set()), ({"대표 이미지": None}, IMAGES), ({"이미지 제공": "가"*41}, IMAGES),
            ({"이미지 제공": "@everyone"}, IMAGES), ({"이미지 출처": "http://private.local/a"}, IMAGES),
            ({"대표 이미지": "https://media.hanpan.mock/p.png?token=hidden"}, IMAGES),
            ({"대표 이미지": "https://reader.hanpan.mock/p.jpg"}, IMAGES),
            ({"대표 이미지": "https://media.hanpan.mock/page"}, IMAGES),
        ]:
            issue = render({**READY_V2, **overrides}, DAY, HOSTS, hosts)
            embed = compose(issue, True).embed
            self.assertFalse(embed.image.url)
            self.assertNotIn("사진 제공", embed.description)
            self.assertIn(issue.reader, embed.fields[-1].value)
        malformed = page(READY_V2)
        malformed["properties"]["이미지 제공"]["rich_text"][0]["type"] = "mention"
        self.assertIsNone(render(flatten(malformed), DAY, HOSTS, IMAGES).image)

    def test_extended_validation_and_whole_optional_item_removal(self):
        for change in ({"커뮤니티 2": ""}, {"PC 차트": "@here"}, {"대표 요약": "문장\n둘"},
                       {"모바일 차트": "가"*81}, {"커뮤니티": "", "원글": None}):
            with self.assertRaises(Hold):
                render({**READY_V2, **change}, DAY, HOSTS, IMAGES)
        issue = render({**READY_V2, "원글": "https://source.mock/" + "x"*1660}, DAY, HOSTS, IMAGES)
        for use_embed in (False, True):
            output = compose(issue, use_embed)
            body = str(output.embed.to_dict()) if output.embed else output.content
            self.assertIn(issue.reader, body)
            self.assertIn(issue.headline, body)
            self.assertNotIn("source.mock", body)
            if output.embed:
                self.assertLessEqual(len(output.embed), 1800)
                self.assertTrue(all(units(f.value) <= 1024 for f in output.embed.fields))
            else:
                self.assertLessEqual(units(body), 1800)

    def test_fingerprint_stable_proxy_but_sensitive_to_image_revision_and_link(self):
        issue = render(READY_V2, DAY, HOSTS, IMAGES)
        output = compose(issue, True)
        original = output.hash(1)
        data = output.embed.to_dict()
        data["image"].update(width=200, height=80, proxy_url="https://proxy.mock/p")
        self.assertEqual(original, fingerprint("", [discord.Embed.from_dict(data)], 1))
        self.assertNotEqual(original, output.hash(2))
        for key in ("대표 이미지", "독자 링크", "커뮤니티 2"):
            new = {**READY_V2, key: READY_V2[key].replace("party", "game") if key == "대표 이미지"
                   else READY_V2[key] + "2"}
            changed = compose(render(new, DAY, HOSTS, IMAGES), True)
            self.assertNotEqual(original, changed.hash(1))


class V2Tests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "test.db"
        self.env = {**settings(self.path), "NEWS_IMAGE_HOSTS": "media.hanpan.mock"}
        self.now = at()
        self.bot = Bot()
        self.session = Session()
        self.session.row = READY_V2
        self.channel = self.bot.add_channel()
        self.channel.permissions_for.return_value.embed_links = True
        self.ctx = context(self.channel)
        self.other = self.bot.add_channel(2, 21)
        self.ctx2 = context(self.other)
        self.panels = {}
        self.enterContext(patch("game_news.cog.aiohttp.ClientSession", return_value=self.session))
        await self.restart()
        self.addAsyncCleanup(self.close)

    async def close(self):
        await self.cog.cog_unload()

    async def restart(self):
        if hasattr(self, "cog"):
            await self.close()
        self.cog = NewsCog(self.bot, lambda: self.now, main.is_admin_ctx, self.env, panel_for=self.panels.get)
        self.bot.get_cog = lambda name: self.cog
        await self.cog.cog_load()
        self.store = self.cog.service.store if self.cog.service else None

    def subscribe(self, channel=None):
        ch = channel or self.channel
        self.store.configure(ch.guild.id, ch.id)
        self.assertTrue(self.store.start(self.store.subscription(ch.guild.id), DAY))

    async def command(self, name, ctx=None, **kwargs):
        ctx = ctx or self.ctx
        await getattr(self.cog, name).callback(self.cog, ctx, **kwargs)
        args = ctx.author.send.await_args
        return args.args[0] if args and args.args else None

    async def test_posted_hold_ready_and_restart(self):
        self.subscribe()
        for minute, state in [(0, "준비"), (5, "보류"), (10, "준비")]:
            self.now = at(9, minute)
            self.session.row = {**READY_V2, "상태": state}
            await self.cog.poll()
            reply = await self.command("status")
            self.assertIn("09:00 게시 완료", reply)
            self.assertIn(f"{state} · 개정 1 · 09:{minute:02} 확인", reply)
        await self.restart()
        reply = await self.command("status")
        self.assertIn("09:10 확인", reply)
        self.assertNotIn("보류", reply)
        self.assertIn(self.channel.messages[0].jump_url, reply)
        self.channel.send.assert_awaited_once()
        self.now = at(0, 0, 1)
        reply = await self.command("status")
        self.assertIn("미발송", reply)
        self.assertIn("원고   미확인", reply)
        self.assertNotIn("09:10 확인", reply)

    async def test_error_cleared_on_success(self):
        self.subscribe()
        self.session.queue = [Response(status=503)]
        await self.cog.poll()
        self.assertIn("일시 오류", await self.command("status"))
        self.now = at(9, 1)
        await self.cog.poll()
        status = await self.command("status")
        self.assertIn("게시 완료", status)
        self.assertNotIn("오류", status)

    async def test_diagnostics_preview_history_are_private_and_read_only(self):
        self.subscribe()
        changes = self.store.db.total_changes
        check = await self.command("diagnose")
        for expected in ("필수 13개 열   정상", "선택 10개 열   누락·형식 확인 · 대표 기사, 종합 요약", "중복 없음", "표시 가능", "영속"):
            self.assertIn(expected, check)
        await self.command("preview")
        kwargs = self.ctx.author.send.await_args.kwargs
        self.assertEqual(kwargs["embed"].image.url, READY_V2["대표 이미지"])
        self.assertFalse(kwargs["suppress_embeds"])
        self.assertEqual(kwargs["allowed_mentions"].to_dict(), {"parse": []})
        self.session.row = READY
        check = await self.command("diagnose")
        self.assertIn("누락", check)
        self.assertIn("대표 이미지", check)
        self.session.queue = [batch(READY, cursor="next"), batch(SAMPLE_V2)]
        self.assertIn("중복 있음", await self.command("diagnose"))
        for raw in (SAMPLE_V2, {**READY_V2, "공유 확인": False}, {**READY_V2, "상태": "보류"}):
            self.session.row = raw
            reply = await self.command("preview")
            self.assertNotIn(raw["대표 소식"], reply)
            self.assertNotIn("https", reply)
            self.assertNotIn("https", await self.command("diagnose"))
        self.session.row = READY_V2
        self.ctx.author.send.side_effect = discord.Forbidden(SimpleNamespace(status=403, reason="closed"), "closed")
        for name in ("preview", "diagnose", "history"):
            await self.command(name)
        self.ctx.send.assert_not_awaited()
        self.channel.send.assert_not_awaited()
        self.assertEqual(self.store.db.total_changes, changes)

    async def test_history_link_uses_original_channel_permissions_and_guild(self):
        self.subscribe()
        await self.cog.poll()
        link = self.channel.messages[0].jump_url
        self.store.configure(1, self.bot.add_channel(1, 12).id)
        self.now = at(days=6)
        history = await self.command("history")
        self.assertIn(link, history)
        self.assertEqual(len(history.splitlines()), 8)
        for index, row in enumerate(history.splitlines()[1:]):
            self.assertTrue(row.startswith(at(days=6-index).date().isoformat()))
        self.assertNotIn(link, await self.command("history", self.ctx2))
        self.channel.permissions_for.return_value.view_channel = False
        self.assertNotIn(link, await self.command("history"))
        self.assertNotIn(link, await self.command("status"))
        self.now = at(days=7)
        self.assertNotIn(DAY.isoformat(), await self.command("history"))

    async def test_image_replacement_removal_and_format_switch(self):
        self.subscribe()
        await self.command("preview")
        preview = self.ctx.author.send.await_args.kwargs["embed"]
        await self.cog.poll()
        msg, = self.channel.messages
        self.assertEqual(msg.embeds[0].to_dict(), preview.to_dict())
        self.assertFalse(self.channel.send.await_args.kwargs["suppress_embeds"])
        for revision in (2, 3, 4, 5):
            self.now = at(9, revision * 5)
            url = "https://media.hanpan.mock/game.png" if revision != 3 else None
            self.session.row = {**READY_V2, "개정": revision, "상태": "정정", "대표 이미지": url}
            self.channel.permissions_for.return_value.embed_links = revision != 4
            await self.cog.poll()
            args = msg.edit.await_args.kwargs
            self.assertEqual(args["allowed_mentions"].to_dict(), {"parse": []})
            if revision == 4:
                self.assertIn("정정 · 개정 4", msg.content)
                self.assertEqual(msg.embeds, [])
                self.assertTrue(args["suppress"])
            else:
                self.assertFalse(msg.content)
                self.assertFalse(args["suppress"])
                self.assertEqual(msg.embeds[0].image.url, url)
                self.assertIn(f"정정 · 개정 {revision}", msg.embeds[0].author.name)
            self.assertEqual(self.store.delivery(1, KEY).message_id, msg.id)
        self.channel.send.assert_awaited_once()
        self.assertEqual(msg.edit.await_count, 4)

    async def test_embed_timeout_never_falls_back_or_accepts_different_reader(self):
        self.subscribe()
        send = self.channel.send.side_effect

        async def lost(**kwargs):
            msg = await send(**kwargs)
            msg.embeds[0].set_field_at(-1, name="📖 읽기", value="[다른 주소](https://reader.hanpan.mock/2)")
            raise TimeoutError()

        self.channel.send.side_effect = lost
        await self.cog.poll()
        self.channel.permissions_for.return_value.embed_links = False
        await self.restart()
        await self.cog.poll()
        self.channel.send.assert_awaited_once()
        self.assertTrue(self.store.delivery(1, KEY).review)
        self.assertIn("확인 필요", await self.command("history"))
        self.assertIn("확인 필요", await self.command("status"))

    async def test_embed_recovers_with_proxy_metadata(self):
        self.subscribe()
        with patch.object(self.store, "confirm", side_effect=sqlite3.OperationalError()):
            await self.cog.poll()
        msg = self.channel.messages[0]
        data = msg.embeds[0].to_dict()
        data["image"].update(width=800, proxy_url="https://proxy.mock/asset")
        msg.embeds = [discord.Embed.from_dict(data)]
        await self.restart()
        await self.cog.poll()
        self.assertEqual(self.store.delivery(1, KEY).state, "sent")
        self.channel.send.assert_awaited_once()

    async def test_legacy_database_copy_recovers_plain_text(self):
        self.subscribe()
        content = "🗞️ 한 판 더  ·  12월 16일\n**예전 기사**\n📖 오늘의 기사와 차트  <" + READY["독자 링크"] + ">"
        message = await self.channel.send(content)
        self.channel.send.reset_mock()
        with self.store.db:
            self.store.db.execute("""INSERT INTO deliveries VALUES
                (1, ?, 11, 2, 1, ?, ?, ?, 'sending', NULL, NULL, 0)""",
                (KEY, digest(content), digest(READY["독자 링크"]), at().isoformat()))
        copy = self.path.with_name("legacy-copy.db")
        db = sqlite3.connect(copy)
        self.store.db.backup(db)
        for name in ("alerts", "observations", "recipients"):
            db.execute(f"DROP TABLE {name}")
        db.close()
        self.env["NEWS_STORE"] = str(copy)
        await self.restart()
        await self.cog.poll()
        self.assertEqual(self.store.delivery(1, KEY).message_id, message.id)
        self.channel.send.assert_not_awaited()
        self.session.row = {**READY_V2, "상태": "정정", "개정": 2}
        await self.cog.poll()
        message.edit.assert_awaited_once()
        self.assertFalse(message.content)
        self.assertTrue(message.embeds)

    async def test_warning_once_then_on_time_and_separate_failure(self):
        self.subscribe()
        await self.command("recipient", option="등록")
        admin = self.ctx.author
        admin.send.reset_mock()
        self.session.row = SAMPLE_V2
        self.now = at(8, 54)
        await self.cog.poll()
        self.assertFalse(self.session.calls)
        self.now = at(8, 55)
        await asyncio.gather(self.cog.poll(), self.cog.poll())
        admin.send.assert_awaited_once()
        self.assertIn("준비 지연", admin.send.await_args.args[0])
        self.assertNotIn(SAMPLE_V2["대표 소식"], admin.send.await_args.args[0])
        await self.restart()
        self.now = at(8, 56)
        await self.cog.poll()
        self.session.row = READY_V2
        self.now = at(8, 59)
        await self.cog.poll()
        self.channel.send.assert_not_awaited()
        self.now = at()
        await self.cog.poll()
        self.channel.send.assert_awaited_once()
        self.other.send.assert_not_awaited()
        admin.send.assert_awaited_once()
        self.channel.messages[0].edit.side_effect = TimeoutError()
        self.session.row = {**READY_V2, "개정": 2, "상태": "정정"}
        self.now = at(9, 5)
        await self.cog.poll()
        await self.restart()
        await self.cog.poll()
        self.assertEqual(admin.send.await_count, 2)
        self.assertIn("발송 장애", admin.send.await_args.args[0])
        self.assertIn("확인 필요", admin.send.await_args.args[0])
        self.assertEqual(len(self.store.alerts(1, KEY)), 2)
        self.channel.send.assert_awaited_once()

    async def test_guild_specific_recipients_and_one_shared_query(self):
        self.subscribe()
        self.subscribe(self.other)
        for ctx in (self.ctx, self.ctx2):
            await self.command("recipient", ctx, option="등록")
            ctx.author.send.reset_mock()
        self.now = at(8, 55)
        self.session.queue = [batch(READY_V2, cursor="next"), batch(SAMPLE_V2)]
        await self.cog.poll()
        self.assertEqual(len(self.session.calls), 2)
        for ctx in (self.ctx, self.ctx2):
            ctx.author.send.assert_awaited_once()
            body = ctx.author.send.await_args.args[0]
            self.assertIn(f"서버 {ctx.guild.id}", body)
            self.assertIn("중복", body)
        self.store.stop(1)
        self.now = at()
        await self.cog.poll()
        self.assertEqual(len(self.session.calls), 4)
        self.channel.send.assert_not_awaited()
        self.other.send.assert_awaited_once()

    async def test_missing_revoked_or_closed_recipient_visible_in_diagnostics(self):
        self.subscribe()
        self.subscribe(self.other)
        await self.command("recipient", option="등록")
        self.ctx.author.send.reset_mock()
        self.ctx.author.guild_permissions.administrator = False
        self.session.queue = [batch()]
        self.now = at(8, 55)
        await self.cog.poll()
        self.ctx.author.send.assert_not_awaited()
        self.ctx2.author.send.assert_not_awaited()
        self.ctx.author.guild_permissions.administrator = True
        self.assertIn("권한 없음", await self.command("diagnose"))
        self.assertIn("수신자 미설정", await self.command("diagnose", self.ctx2))
        self.now = at()
        self.channel.permissions_for.return_value.send_messages = False
        self.ctx.author.send.reset_mock()
        self.ctx.author.send.side_effect = discord.Forbidden(SimpleNamespace(status=403, reason="closed"), "closed")
        await self.cog.poll()
        await self.cog.poll()
        self.ctx.author.send.assert_awaited_once()
        self.ctx.author.send.side_effect = None
        self.assertIn("DM 실패", await self.command("diagnose"))
        self.ctx.send.assert_not_awaited()
        self.channel.send.assert_not_awaited()

    async def test_outage_no_duplicate_alert_on_restart(self):
        self.subscribe()
        await self.command("recipient", option="등록")
        self.ctx.author.send.reset_mock()
        self.session.queue = [Response(status=503)]
        self.now = at(8, 55)
        await self.cog.poll()
        self.assertIn("일시 오류", self.ctx.author.send.await_args.args[0])
        await self.restart()
        self.session.queue = [batch()]
        await self.cog.poll()
        self.ctx.author.send.assert_awaited_once()
        self.assertIsNone(self.store.delivery(1, KEY))

    async def test_disabled_dry_run_and_unsubscribed_no_automatic_actions(self):
        self.subscribe()
        await self.command("recipient", option="등록")
        self.ctx.author.send.reset_mock()
        self.session.row = SAMPLE_V2
        for changes in ({"NEWS_DRY_RUN": "true"}, {"NEWS_ENABLED": "false"}):
            self.env.update(changes)
            await self.restart()
            for self.now in (at(8, 55), at()):
                await self.cog.poll()
            self.assertTrue(self.cog.protection(1, 11)[0])
        self.env.update(NEWS_ENABLED="true", NEWS_DRY_RUN="false")
        await self.restart()
        self.store.stop(1)
        self.now = at(8, 55)
        await self.cog.poll()
        self.ctx.author.send.assert_not_awaited()
        self.channel.send.assert_not_awaited()
        self.assertFalse(self.session.calls)

    async def test_no_admin_no_new_commands(self):
        self.subscribe()
        self.ctx.author.guild_permissions.administrator = False
        for action in ("diagnose", "history", "recipient", "preview"):
            await self.command(action, **({"option": "등록"} if action == "recipient" else {}))
        self.assertIsNone(self.store.recipient(1))
        self.assertFalse(self.session.calls)
        self.ctx.author.send.assert_not_awaited()

    async def test_old_channel_conflict_blocks_send_and_is_reported(self):
        self.subscribe()
        self.panels[1] = self.channel.id
        await self.cog.poll()
        self.assertIn("현황판 채널 충돌", await self.command("diagnose"))
        self.assertIsNone(self.store.delivery(1, KEY))
        self.channel.send.assert_not_awaited()
        self.store.stop(1)
        self.assertIn("충돌", await self.command("start"))
        self.assertIsNone(self.store.subscription(1).starts_on)
        self.panels.clear()
        self.subscribe()
        self.session.queue = [batch(READY_V2), lambda: (self.panels.update({1: 11}), batch(READY_V2))[1]]
        await self.cog.poll()
        self.channel.send.assert_not_awaited()

    def bind_study(self):
        study = main.DataStore(str(self.path.with_name("study_data.json")))
        self.enterContext(patch.object(main, "store", study))
        self.enterContext(patch.object(main, "bot", self.bot))
        self.cog.panel_for = main.panel_channel_id
        self.cog.service.panel_for = main.panel_channel_id
        self.ctx.send.return_value = SimpleNamespace(channel=self.channel, id=901)
        return main.ensure_guild(study.data, 1)

    async def test_news_configured_first_even_stopped_blocks_panel_and_recovery(self):
        g = self.bind_study()
        await self.command("configure", channel="11")
        await self.command("stop")
        await main.install_panel.callback(self.ctx)
        await main.recover_panel.callback(self.ctx)
        self.assertFalse(g["panel"]["channel_id"])
        self.channel.history.assert_not_called()
        self.ctx.send.assert_not_awaited()
        self.assertIn("보류", self.ctx.author.send.await_args.args[0])

    async def test_panel_first_blocks_news_and_recovery_first_blocks_news(self):
        g = self.bind_study()
        await main.install_panel.callback(self.ctx)
        self.assertEqual(g["panel"]["channel_id"], 11)
        self.assertIn("충돌", await self.command("configure", channel="<#11>"))
        self.assertIsNone(self.store.subscription(1))
        g["panel"] = {"channel_id": None, "message_id": None}
        await self.channel.send(embed=discord.Embed(title="📅 스터디 현황판"))
        await main.recover_panel.callback(self.ctx)
        self.assertEqual(g["panel"]["channel_id"], 11)
        self.assertIn("충돌", await self.command("configure", channel="11"))

    async def test_simultaneous_install_and_news_setting(self):
        g = self.bind_study()
        entered, release = asyncio.Event(), asyncio.Event()

        async def install(*args, **kwargs):
            if "embed" in kwargs:
                entered.set()
                await release.wait()
                return SimpleNamespace(channel=self.channel, id=901)

        self.ctx.send.side_effect = install
        installing = asyncio.create_task(main.install_panel.callback(self.ctx))
        await asyncio.wait_for(entered.wait(), timeout=2)
        configuring = asyncio.create_task(self.command("configure", channel="11"))
        await asyncio.sleep(0)
        release.set()
        await installing
        self.assertIn("충돌", await configuring)
        self.assertEqual(g["panel"]["channel_id"], 11)
        self.assertIsNone(self.store.subscription(1))

    async def test_dry_run_reads_existing_channel_without_modifying_ledger(self):
        self.subscribe()
        self.channel.permissions_for.return_value.embed_links = False
        await self.cog.poll()
        link = self.channel.messages[0].jump_url
        self.env["NEWS_DRY_RUN"] = "true"
        await self.restart()
        self.assertFalse(self.cog.live())
        await self.command("preview")
        options = self.ctx.author.send.await_args.kwargs
        self.assertIsNone(options["embed"])
        self.assertEqual(options["content"], self.channel.messages[0].content)
        self.assertIn(link, await self.command("history"))
        self.assertIn("텍스트 전용", await self.command("diagnose"))
        self.assertIn("미리보기 전용", await self.command("status"))
        self.assertEqual(self.store.db.total_changes, 0)
        self.channel.send.assert_awaited_once()

    async def test_no_private_info_in_missing_field_or_failed_inspection(self):
        self.subscribe()
        self.session.row = {**SAMPLE_V2, "독자 링크": None, "대표 소식": ""}
        preview = await self.command("preview")
        self.assertIn("대표 소식", preview)
        self.assertIn("독자 링크", preview)
        self.assertNotIn("https", preview)
        self.assertNotIn(SAMPLE_V2["대표 요약"], preview)
        self.session.get = lambda *a, **kw: Response({"message": "hidden"}, status=403)
        report = await self.command("diagnose")
        for field in ("필수 13개 열   미확인", "선택 10개 열   미확인", "중복 미확인"):
            self.assertIn(field, report)
        self.assertNotIn("hidden", report)
        self.assertNotIn(self.env["NEWS_NOTION_TOKEN"], report)
        self.assertEqual(self.store.alerts(1, KEY), [])

    async def test_embed_two_workers_single_post_and_edit(self):
        self.subscribe()
        await asyncio.gather(self.cog.poll(), self.cog.poll())
        self.session.row = {**READY_V2, "개정": 2, "상태": "정정"}
        self.now = at(9, 5)
        await asyncio.gather(self.cog.poll(), self.cog.poll())
        self.channel.send.assert_awaited_once()
        self.channel.messages[0].edit.assert_awaited_once()
        self.assertEqual(self.store.delivery(1, KEY).revision, 2)

    async def test_preflight_distinguishes_unready_causes(self):
        self.subscribe()
        await self.command("recipient", option="등록")
        for index, (rows, reason) in enumerate([
                (batch(), "원고 없음"), (batch(SAMPLE_V2), "초안"),
                (batch({**READY_V2, "상태": "보류"}), "보류"),
                (batch({**READY_V2, "공유 확인": False}), "공유 미확인")]):
            day = DAY + timedelta(days=index)
            for item in rows["results"]:
                props = item["properties"]
                props["기준일"]["date"]["start"] = day.isoformat()
                props["발행 키"] = page({"발행 키": key_for(day)})["properties"]["발행 키"]
            self.now = at(8, 55, index)
            self.session.queue = [rows]
            await self.cog.poll()
            self.assertIn(reason, self.ctx.author.send.await_args.args[0])
            self.assertIsNone(self.store.delivery(1, key_for(day)))
        self.channel.send.assert_not_awaited()
