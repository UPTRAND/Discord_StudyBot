import unittest
from datetime import timedelta
from uuid import UUID

from game_news.issue import Hold, render
from game_news.notion import Inbox, OPTIONAL, SCHEMA, flatten
from tests.news_fakes import DAY, HOSTS, KEY, READY, SAMPLE, Response, Session, at, batch, page


class IssueTests(unittest.TestCase):
    def test_reader_link_can_be_pending_only_on_unshared_drafts(self):
        for value in (None, ""):
            draft = {**READY, "상태": "초안", "공유 확인": False, "독자 링크": value}
            issue = render(flatten(page(draft)), DAY, HOSTS)
            self.assertEqual(issue.hold_reason, "공유 미확인")
            with self.assertRaises(Hold):
                _ = issue.content
            for override in ({"공유 확인": True}, {"상태": "준비"}, {"상태": "정정"},
                             {"상태": "보류"}, {"독자 링크": "https://other.mock/invalid"}):
                with self.subTest(override=override), self.assertRaises(Hold):
                    render({**draft, **override}, DAY, HOSTS)

    def test_sample_and_split_text(self):
        self.assertEqual(flatten(page(SAMPLE)), SAMPLE)
        issue = render(SAMPLE, DAY, HOSTS)
        self.assertTrue(issue.hold_reason)
        self.assertIn("**" + SAMPLE["대표 소식"] + "**", issue.content)
        self.assertNotIn("월간", issue.content)
        self.assertEqual(issue.content.count(SAMPLE["독자 링크"]), 1)
        self.assertTrue(render({**SAMPLE, "상태": "준비", "공유 확인": True}, DAY, HOSTS).sample)

    def test_minimal_and_escaped(self):
        row = {**READY, **dict.fromkeys(("소식 2", "소식 3", "커뮤니티", "주간"), ""),
               "대표 소식": "*게임* _출시_ | [체험]", "원글": None}
        msg = render(flatten(page(row)), DAY, HOSTS).content
        self.assertIn(r"\*게임\* \_출시\_ \| \[체험\]", msg)
        self.assertEqual(len(msg.splitlines()), 3)
        self.assertNotIn("커뮤니티", msg)

    def test_fields(self):
        for patch in [
            {"대표 소식": ""}, {"소식 2": ""}, {"원글": None}, {"커뮤니티": ""},
            {"주간": "가"*81}, {"개정": 0}, {"개정": 2.5}, {"개정": True},
            {"기준일": "2026-12-16T00:00:00"}, {"발행 키": "한판"}, {"상태": "공개"},
            {"공유 확인": 1}, {"공유 확인": "true"}, {"월간": " 공개"}, {"소식 2": "a\u200bb"},
            {"대표 소식": "가\n나"}, {"대표 소식": "a\x00b"}, {"주간": "@everyone"},
            {"주간": "<@&1>"}, {"월간": "링크 https://site.mock/a"}, {"소식 3": "www.site.mock"},
            {"월간": "site.mock/path"}, {"독자 링크": "https://reader.hanpan.mock.evil/path"},
            {"독자 링크": "https://reader.hanpan.mock/" + "x" * 1620 + "🎮"*80},
        ]:
            with self.subTest(patch=patch), self.assertRaises(Hold):
                render({**READY, **patch}, DAY, HOSTS)
        with self.assertRaises(Hold):
            render(READY, DAY, frozenset())

    def test_url_validation(self):
        source = "https://post.mock:443/@author/123"
        self.assertIn(source, render({**READY, "원글": source}, DAY, HOSTS).content)
        for uri in [
            "http://post.mock/1", "https://post.mock/", "https://post.mock:8080/1",
            "https://user:pass@post.mock/1", "https://127.0.0.1/a", "https://[::1]/a",
            "https://local.internal/a", "https://host.local/a", "https://localhost/a",
            "https://localhost.localdomain/a", "https://post.mock/@everyone/1",
            "https://post.mock/%20a", "https://post.mock/%3E", "https://post.mock/a\nb",
            "https://post.mock/<>", "https://post.mock/a\\b", "https://post.mock/admin/1",
            "https://post.mock/%65dit/1", "https://post.mock/x?X-Amz-Signature=fake",
            "https://post.mock/x?token=hidden", "https://post.mock/..?sig=x",
            "https://post.mock/a?url=https%3A%2F%2Flocalhost", "https://post.mock/../",
        ]:
            with self.subTest(uri=uri), self.assertRaises(Hold):
                render({**READY, "원글": uri}, DAY, HOSTS)

    def test_damaged_notion_properties(self):
        for mutate in [
            lambda p: p.pop("개정"), lambda p: p["독자 링크"].update(type="text"),
            lambda p: p["기준일"]["date"].update(end=DAY.isoformat()),
            lambda p: p["기준일"]["date"].update(time_zone="Asia/Seoul"),
            lambda p: p["발행 키"]["title"][0].update(type="mention"),
            lambda p: p["대표 소식"]["rich_text"][0].update(href="hidden"),
            lambda p: p["주간"]["rich_text"][0]["text"].update(link={"url": "hidden"}),
            lambda p: p["소식 3"].update(rich_text=None),
        ]:
            data = page(READY)
            mutate(data["properties"])
            with self.assertRaises(Hold):
                flatten(data)


class InboxTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.now = at()
        self.session = Session()
        self.inbox = Inbox(self.session, "mock", UUID(int=1), HOSTS, lambda: self.now)

    async def test_query_and_pagination(self):
        self.session.queue = [batch(READY, cursor="next"), batch(SAMPLE)]
        with self.assertRaisesRegex(Hold, "중복"):
            await self.inbox.read(DAY)
        (url, first), (_, second) = self.session.calls
        self.assertEqual(url, f"https://api.notion.com/v1/data_sources/{UUID(int=1)}/query")
        self.assertFalse(first["allow_redirects"])
        self.assertEqual(first["headers"]["Notion-Version"], "2026-12-01")
        self.assertEqual(set(first["params"]["filter_properties"]), set(SCHEMA) | set(OPTIONAL))
        self.assertEqual(first["params"], second["params"])
        self.assertEqual(first["json"], {"filter": {"or": [
            {"property": "발행 키", "title": {"equals": KEY}},
            {"property": "기준일", "date": {"equals": DAY.isoformat()}},
        ]}})
        self.assertEqual(second["json"]["start_cursor"], "next")
        self.session.queue = [batch()]
        self.assertIsNone(await self.inbox.read(DAY))

    async def test_partial_page_not_accepted(self):
        for pages in [
            [dict(batch(READY), has_more=True)],
            [batch(READY, cursor="x"), batch(cursor="x")],
            [dict(batch(READY), request_status={"type": "incomplete"})],
            [dict(batch(READY), has_more=0)],
            [batch(READY, cursor="next"), {}],
        ]:
            self.session.queue = pages
            with self.assertRaises(Hold):
                await self.inbox.read(DAY)

    async def test_december_title_only_default_and_legacy_source(self):
        # Since Notion 2026-12-01, omitting filter_properties only returns a page title.
        class December(Session):
            def post(self, url, **opts):
                wanted = opts.get("params", {}).get("filter_properties", ["발행 키"])
                data = batch(READY)
                props = data["results"][0]["properties"]
                self.wanted = set(wanted)
                data["results"][0]["properties"] = {k: v for k, v in props.items() if k in wanted}
                return Response(data)
        session = December()
        session.row = READY
        inbox = Inbox(session, "offline", UUID(int=1), HOSTS, lambda: self.now)
        await inbox.schema()
        self.assertEqual((await inbox.read(DAY)).headline, READY["대표 소식"])
        self.assertEqual(session.wanted, set(SCHEMA))

    async def test_backoff_and_retry_after(self):
        self.session.queue = [Response(status=429, headers={"Retry-After": "170"}),
                              TimeoutError("hidden"), Response(status=503)]
        for calls, delay in enumerate((170, 120, 240), 1):
            with self.assertRaisesRegex(Hold, "재조회"):
                await self.inbox.read(DAY)
            self.now += timedelta(seconds=delay - 1)
            with self.assertRaisesRegex(Hold, "재조회"):
                await self.inbox.read(DAY)
            self.assertEqual(len(self.session.calls), calls)
            self.now += timedelta(seconds=1)
        self.assertEqual((await self.inbox.read(DAY)).revision, 1)
        self.assertEqual(self.inbox.failures, 0)

    async def test_auth_failure_pauses_then_rechecks_without_restart(self):
        self.session.queue = [Response({"message": "hidden"}, 403)]
        for _ in range(2):
            with self.assertRaisesRegex(Hold, "조회 중지") as failure:
                await self.inbox.read(DAY)
            self.assertNotIn("hidden", str(failure.exception))
        self.assertEqual(len(self.session.calls), 1)
        self.now += timedelta(minutes=5)
        self.assertEqual((await self.inbox.read(DAY)).key, KEY)
        self.assertFalse(self.inbox.blocked)
