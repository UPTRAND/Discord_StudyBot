"""Read just the current issue from the private Notion data source."""
import asyncio
from datetime import date, timedelta
from uuid import UUID

import aiohttp

from .issue import EXTRAS, IMAGE_FIELDS, Hold, Issue, TEXT_FIELDS, key_for, render, require

VERSION = "2026-12-01"
FORMAT_ERROR = "발송함 속성 오류"
PAGE_ERROR = "발송함 조회 결과 불완전"
SCHEMA = {
    "발행 키": "title", "기준일": "date", "상태": "select", "개정": "number",
    "공유 확인": "checkbox", "독자 링크": "url", "원글": "url",
    **dict.fromkeys(TEXT_FIELDS, "rich_text"),
}
OPTIONAL = {**dict.fromkeys(EXTRAS, "rich_text"), "대표 이미지": "url",
            "이미지 제공": "rich_text", "이미지 출처": "url",
            "대표 기사": "url", "종합 요약": "rich_text"}


def read_property(prop, kind):
    require(prop["type"] == kind, FORMAT_ERROR)
    value = prop[kind]
    if kind in ("title", "rich_text"):
        require(isinstance(value, list), FORMAT_ERROR)
        parts = []
        for part in value:
            require(part["type"] == "text" and part.get("href") is None
                    and part["text"].get("link") is None
                    and isinstance(part["plain_text"], str), FORMAT_ERROR)
            parts.append(part["plain_text"])
        return "".join(parts)
    if kind == "select":
        return value["name"]
    if kind == "date":
        require(value.get("end") is None and value.get("time_zone") is None, FORMAT_ERROR)
        return value["start"]
    return value


def flatten(page: dict) -> dict:
    """Reject missing or malformed properties, including links hidden in text parts."""
    try:
        require(page["object"] == "page" and not any(
            page.get(key) for key in ("archived", "is_archived", "in_trash")
        ), FORMAT_ERROR)
        props = page["properties"]
        missing = [name for name in SCHEMA if name not in props]
        require(not missing, "필수 열 누락 · " + ", ".join(missing))
        row = {name: read_property(props[name], kind) for name, kind in SCHEMA.items()}
        for name, kind in OPTIONAL.items():
            if name not in props:
                continue
            try:
                row[name] = read_property(props[name], kind)
            except (Hold, AttributeError, KeyError, TypeError):
                if name not in IMAGE_FIELDS:
                    raise Hold(name + " 형식 오류") from None
        return row
    except (AttributeError, KeyError, TypeError):
        raise Hold(FORMAT_ERROR) from None


class Inbox:
    """Share rate limits and authentication failures across commands and all guilds."""

    def __init__(self, session, token: str, source: UUID, hosts: frozenset[str], now,
                 image_hosts=frozenset()):
        self.session = session
        self._token = token
        self.url = f"https://api.notion.com/v1/data_sources/{source}/query"
        self.hosts = hosts
        self.image_hosts = image_hosts
        self.now = now
        self.lock = asyncio.Lock()
        self.blocked = ""
        self.recheck_at = None
        self.retry_at = None
        self.failures = 0
        self.columns = list(SCHEMA | OPTIONAL)
        self.last_http_status = None

    def _defer(self, retry_after=None):
        self.failures = min(self.failures + 1, 5)
        delay = 60 * 2 ** (self.failures - 1)
        if retry_after and retry_after.isascii() and retry_after.isdigit():
            delay = max(delay, int(retry_after))
        self.retry_at = self.now() + timedelta(seconds=delay)
        raise Hold("발송함 일시 오류 · 재조회 대기")

    async def _query(self, payload: dict | None) -> dict:
        if self.blocked:
            if not self.recheck_at or self.now() < self.recheck_at:
                raise Hold(self.blocked)
            self.blocked = ""
            self.recheck_at = None
        if self.retry_at and self.now() < self.retry_at:
            raise Hold("발송함 재조회 대기")
        try:
            options = dict(allow_redirects=False,
                headers={"Authorization": "Bearer " + self._token, "Notion-Version": VERSION},
                timeout=aiohttp.ClientTimeout(total=10),
            )
            # The December 2026 API returns only titles unless the query string selects columns.
            self.last_http_status = None
            request = (self.session.get(self.url.removesuffix("/query"), **options) if payload is None
                       else self.session.post(self.url, params={"filter_properties": self.columns},
                                              json=payload, **options))
            async with request as response:
                self.last_http_status = response.status
                if response.status in (408, 409, 429) or 500 <= response.status < 600:
                    self._defer(response.headers.get("Retry-After"))
                if response.status != 200:
                    self.recheck_at = self.now() + timedelta(minutes=5)
                    self.blocked = "발송함 인증·접근·설정 확인 필요 · 조회 중지"
                    raise Hold(self.blocked)
                return await response.json()
        except Hold:
            raise
        except (aiohttp.ClientError, TimeoutError, OSError, ValueError):
            self._defer()

    async def schema(self):
        async with self.lock:
            data = await self._query(None)
            require(isinstance(data, dict) and isinstance(data.get("properties"), dict), PAGE_ERROR)
            self.columns = [*SCHEMA, *(name for name in OPTIONAL if name in data["properties"])]
            return data["properties"]

    async def read(self, day: date) -> Issue | None:
        async with self.lock:
            payload = {"filter": {"or": [
                {"property": "발행 키", "title": {"equals": key_for(day)}},
                {"property": "기준일", "date": {"equals": day.isoformat()}},
            ]}}
            cursors = set()
            rows = []
            while True:
                batch = await self._query(payload)
                require(isinstance(batch, dict) and batch.get("object") == "list"
                        and isinstance(batch.get("results"), list)
                        and type(batch.get("has_more")) is bool, PAGE_ERROR)
                status = batch.get("request_status", {"type": "complete"})
                require(isinstance(status, dict) and status.get("type") == "complete", PAGE_ERROR)
                rows.extend(batch["results"])
                cursor = batch.get("next_cursor")
                if not batch["has_more"]:
                    require(cursor is None, PAGE_ERROR)
                    break
                require(isinstance(cursor, str) and cursor and cursor not in cursors, PAGE_ERROR)
                cursors.add(cursor)
                payload = {**payload, "start_cursor": cursor}
            self.failures = 0
            self.retry_at = None
            if not rows:
                return None
            require(len(rows) == 1, "발송함 중복")
            return render(flatten(rows[0]), day, self.hosts, self.image_hosts)
