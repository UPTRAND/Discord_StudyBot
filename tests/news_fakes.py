"""Only in-memory HTTP and Discord doubles. All IDs and addresses are synthetic."""
import asyncio
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import discord

SAMPLE = json.loads((Path(__file__).parents[1] / "docs/game-news/sample.json").read_text("utf-8"))
SAMPLE_V2 = json.loads((Path(__file__).parents[1] / "docs/game-news/v2/sample-v2.json").read_text("utf-8"))
DAY = date.fromisoformat(SAMPLE["기준일"])
KEY = SAMPLE["발행 키"]
KST = timezone(timedelta(hours=9))
HOSTS = frozenset({"reader.hanpan.mock", "example.org"})
READY = {**SAMPLE, "공유 확인": True, "상태": "준비",
         "독자 링크": "https://reader.hanpan.mock/daily/" + DAY.isoformat(),
         "원글": "https://community.hanpan.mock/post/1"}
CORRECTION = {**READY, "상태": "정정", "개정": 2, "대표 소식": "장비 두 개가 남는다"}
READY_V2 = {**SAMPLE_V2, "상태": "준비", "공유 확인": True,
            "대표 소식": SAMPLE_V2["대표 소식"].removeprefix("시범호 · "),
            "독자 링크": READY["독자 링크"], "원글": READY["원글"],
            "대표 이미지": "https://media.hanpan.mock/party.jpg",
            "이미지 출처": "https://studio.hanpan.mock/press/party"}


def at(hour=9, minute=0, days=0):
    return datetime(DAY.year, DAY.month, DAY.day, hour, minute, tzinfo=KST) + timedelta(days=days)


def page(row):
    fields = {}
    for name, value in row.items():
        if name == "기준일":
            kind, value = "date", {"start": value, "end": None, "time_zone": None}
        elif name == "상태":
            kind, value = "select", {"name": value}
        elif name == "개정":
            kind = "number"
        elif name == "공유 확인":
            kind = "checkbox"
        elif name in ("원글", "독자 링크", "대표 이미지", "이미지 출처", "대표 기사"):
            kind = "url"
        else:
            kind = "title" if name == "발행 키" else "rich_text"
            value = [{"type": "text", "text": {"content": piece, "link": None},
                      "href": None, "plain_text": piece} for piece in (value[:3], value[3:]) if piece]
        fields[name] = {"type": kind, kind: value}
    return {"object": "page", "properties": fields}


def batch(*rows, cursor=None):
    return {"object": "list", "results": [page(row) for row in rows],
            "has_more": cursor is not None, "next_cursor": cursor}


class Response:
    def __init__(self, data=None, status=200, headers=None):
        self.data = data
        self.status = status
        self.headers = headers or {}

    async def __aenter__(self):
        await asyncio.sleep(0)
        return self

    async def __aexit__(self, *args):
        pass

    async def json(self):
        return self.data


class Session:
    def __init__(self):
        self.row = READY
        self.queue = []
        self.calls = []
        self.closed = False

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        if not self.queue:
            return Response(batch(self.row))
        item = self.queue.pop(0)
        if isinstance(item, Exception):
            raise item
        if callable(item):
            item = item()
        return item if isinstance(item, Response) else Response(item)

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return Response({"properties": page(self.row)["properties"]})

    async def close(self):
        self.closed = True


class Bot:
    def __init__(self):
        self.user = SimpleNamespace(id=7)
        self.guilds = {}
        self.is_ready = Mock(return_value=True)
        self.wait_until_ready = AsyncMock()

    def get_guild(self, guild_id):
        return self.guilds.get(guild_id)

    def add_channel(self, guild_id=1, channel_id=11):
        if guild_id not in self.guilds:
            guild = SimpleNamespace(id=guild_id, me=self.user, channels={}, members={})
            guild.fetch_member = AsyncMock(side_effect=lambda mid: guild.members[mid])
            guild.get_channel = guild.channels.get
            self.guilds[guild_id] = guild
        guild = self.guilds[guild_id]
        ch = Mock(spec=discord.TextChannel)
        ch.id, ch.guild, ch.type = channel_id, guild, discord.ChannelType.text
        ch.messages = []
        ch.permissions_for.return_value = SimpleNamespace(
            view_channel=True, send_messages=True, read_message_history=True, embed_links=False
        )

        async def send(content=None, **kwargs):
            await asyncio.sleep(0)
            mid = 101 + len(ch.messages)
            msg = SimpleNamespace(id=mid, channel=ch, guild=guild, content=content or "",
                                  embeds=[kwargs["embed"]] if kwargs.get("embed") else [],
                                  author=self.user, webhook_id=None, created_at=at(),
                                  jump_url=f"https://discord.com/channels/{guild_id}/{channel_id}/{mid}")

            async def edit(content, **kwargs):
                await asyncio.sleep(0)
                msg.content = content or ""
                msg.embeds = [kwargs["embed"]] if kwargs.get("embed") else []
                return msg

            msg.edit = AsyncMock(side_effect=edit)
            ch.messages.append(msg)
            return msg

        async def fetch(mid):
            return next(m for m in ch.messages if m.id == mid)

        async def history(**kwargs):
            for message in ch.messages[:kwargs["limit"]]:
                yield message

        ch.send = AsyncMock(side_effect=send)
        ch.fetch_message = AsyncMock(side_effect=fetch)
        ch.history = Mock(side_effect=history)
        guild.channels[ch.id] = ch
        return ch


def context(channel, admin=True):
    member = Mock(spec=discord.Member)
    member.guild = channel.guild
    member.id, member.bot = 50 + channel.guild.id, False
    channel.guild.members[member.id] = member
    member.guild_permissions = SimpleNamespace(administrator=admin, manage_guild=False)
    member.send = AsyncMock()
    return SimpleNamespace(guild=channel.guild, channel=channel, author=member, send=AsyncMock())
