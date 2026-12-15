import json
import unittest
from pathlib import Path
from preview import inspect, render

row = json.loads(Path(__file__).with_name("sample.json").read_text(encoding="utf-8"))
ready = {**row, "상태": "준비", "공유 확인": True}
day = row["기준일"]
hosts = {"example.org"}


class PreviewTests(unittest.TestCase):
    def test_mock_does_not_pass(self):
        with self.assertRaises(ValueError):
            inspect([row], day, hosts)

    def test_both_reports(self):
        kind, msg = inspect([{**ready, "월간": "월간 예시"}], day, hosts)
        self.assertEqual(kind, "신규 예시")
        self.assertIn("주간", msg)
        self.assertIn("월간", msg)
        self.assertEqual(msg.count(row["독자 링크"]), 1)

    def test_duplicate_even_with_draft(self):
        for batch in ([], [ready, row], [ready, {**row, "발행 키": "wrong"}]):
            with self.assertRaises(ValueError):
                inspect(batch, day, hosts)

    def test_hold(self):
        for change in [{"상태": "초안"}, {"상태": "보류"}, {"공유 확인": False},
                       {"기준일": "2026-12-15"}, {"상태": "정정"}, {"개정": True}]:
            with self.assertRaises(ValueError):
                inspect([{**ready, **change}], day, hosts)

    def test_no_second_post(self):
        for change in ({}, {"상태": "정정"}, {"개정": 2}):
            with self.assertRaises(ValueError):
                inspect([{**ready, **change}], day, hosts, 1)
        result = inspect([{**ready, "상태": "정정", "개정": 2}], day, hosts, 1)
        self.assertEqual(result[0], "수정 예시")
        self.assertIn("정정", result[1])

    def test_bad_inputs(self):
        for change in [{"대표 소식": ""}, {"소식 2": ""}, {"원글": ""}, {"커뮤니티": ""},
                       {"월간": "가"*81}, {"주간": "@everyone"}, {"대표 소식": "가\n나"},
                       {"독자 링크": "https://example.org.invalid/page"},
                       {"원글": "https://127.0.0.1/path"}, {"원글": "https://example.org/" + "x"*1800}]:
            with self.assertRaises(ValueError):
                render({**row, **change}, hosts)

    def test_minimal(self):
        msg = render({**row, **dict.fromkeys(("소식 2", "소식 3", "커뮤니티", "원글", "주간"), "")}, hosts)
        self.assertNotIn("커뮤니티", msg)
        self.assertNotIn("주간", msg)
        self.assertIn(row["대표 소식"], msg)


if __name__ == "__main__":
    unittest.main()
