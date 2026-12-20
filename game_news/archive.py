"""Single-writer, single-guild delivery journal for hosts with disposable disks."""
import asyncio
from hashlib import sha256
from io import BytesIO
import json

import discord

from .issue import require
from .store import NewsStore


TITLE = "한 판 더 · 발송 기록 v1"
FILE = "hanpan-deliveries.json"
PRIVATE = "뉴스 보관함은 봇과 서버 관리자만 보는 전용 비공개 텍스트 채널이어야 합니다."
FAILED = "뉴스 보관함 확인 실패 · 발송 중지"
EMPTY = "보관 기록 없음 · 새 보관함에서만 !뉴스보관함 확인"
TABLES = {"subscriptions": 4, "deliveries": 12, "recipients": 2, "alerts": 6}
MAX_BYTES = 2_000_000


def resolve(bot, target):
    if target.isdecimal():
        channel = bot.get_channel(int(target))
    else:
        # A channel name is unambiguous only for a single-server bot.
        require(len(bot.guilds) == 1, "여러 서버에서는 보관함의 숫자 ID를 지정하세요.")
        channels = [c for c in bot.guilds[0].text_channels if c.name == target]
        require(len(channels) == 1, "지정한 비공개 뉴스 보관함 한 곳을 확인하세요.")
        channel = channels[0]
    require(isinstance(channel, discord.TextChannel) and channel.type == discord.ChannelType.text, PRIVATE)
    guild = channel.guild
    require(guild.me and guild.me.id == bot.user.id and not channel.permissions_for(guild.default_role).view_channel,
            PRIVATE)
    for principal, overwrite in channel.overwrites.items():
        if overwrite.view_channel and principal.id not in (bot.user.id, guild.owner_id):
            if getattr(getattr(principal, "tags", None), "bot_id", None) == bot.user.id:
                continue  # The Discord-managed role belongs only to this bot.
            perms = getattr(principal, "permissions", None) or getattr(principal, "guild_permissions", None)
            require(perms and perms.administrator, PRIVATE)
    perms = channel.permissions_for(guild.me)
    require(perms.view_channel and perms.read_message_history and perms.send_messages and perms.attach_files,
            "보관함에서 봇의 보기·기록 읽기·쓰기·첨부 권한을 확인하세요.")
    return channel


def snapshot(store, gid):
    # Exclude study records, issue bodies, API credentials and the per-minute polling log.
    data = {"version": 1, "guild": gid}
    for table in TABLES:
        order = "1" if table in ("subscriptions", "recipients") else "2 DESC"
        if table == "alerts":
            order += ", 3"
        sql = f"SELECT * FROM {table} WHERE guild_id=? ORDER BY {order} LIMIT 450"
        data[table] = [list(row) for row in store.db.execute(sql, (gid,))]
    return json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode()


def load_snapshot(store, gid, payload):
    obj = json.loads(payload)
    require(obj["version"] == 1 and obj["guild"] == gid, FAILED)
    with store.db:
        for name, width in TABLES.items():
            for row in obj[name]:
                require(type(row) is list and len(row) == width and row[0] == gid, FAILED)
                store.db.execute(f"INSERT INTO {name} VALUES ({','.join('?' * width)})", row)
        # Any request interrupted between the remote claim and confirmation needs reconciliation.
        store.db.execute("UPDATE deliveries SET state='unknown' WHERE state='sending'")


def label(payload):
    return TITLE + " · " + sha256(payload).hexdigest()


def options(payload):
    require(len(payload) <= MAX_BYTES, FAILED)
    return dict(content=label(payload), allowed_mentions=discord.AllowedMentions.none())


class Archive:
    def __init__(self, bot, target, channel):
        self.bot = bot
        self.target = target
        self.channel_id = channel.id
        self.guild_id = channel.guild.id
        self.lock = asyncio.Lock()
        self.message_id = None
        self.previous = None
        self.pending = None
        self.store = NewsStore(None, archive_cache=True)

    def channel(self):
        channel = resolve(self.bot, self.target)
        require(channel.id == self.channel_id and channel.guild.id == self.guild_id, FAILED)
        return channel

    def check(self, msg, expected):
        require(msg.author.id == self.bot.user.id and msg.webhook_id is None
                and msg.channel.id == self.channel_id and msg.guild.id == self.guild_id
                and msg.id == self.message_id and msg.content == expected
                and len(msg.attachments) == 1 and msg.attachments[0].filename == FILE
                and 0 < msg.attachments[0].size <= MAX_BYTES, FAILED)

    async def open(self, *, create=False):
        channel = self.channel()
        history = [m async for m in channel.history(limit=101)]
        require(len(history) <= 100, "전용 보관함의 기록 범위를 확인하세요.")
        rows = [m for m in history if m.author.id == self.bot.user.id and
                (m.content.startswith(TITLE) or any(a.filename == FILE for a in m.attachments))]
        require(len(rows) <= 1, "뉴스 보관 기록 중복 · 발송 중지")
        if not rows:
            require(create, EMPTY)
            payload = snapshot(self.store, self.guild_id)
            msg = await self.channel().send(**options(payload), file=discord.File(BytesIO(payload), filename=FILE))
            self.message_id = msg.id
            msg = await self.channel().fetch_message(msg.id)
            self.check(msg, label(payload))
        else:
            msg = rows[0]
            self.message_id = msg.id
            self.check(msg, msg.content)
        raw = await msg.attachments[0].read()
        require(len(raw) == msg.attachments[0].size and label(raw) == msg.content, FAILED)
        load_snapshot(self.store, self.guild_id, raw)
        self.previous = label(raw)

    async def flush(self):
        async with self.lock:
            raw = snapshot(self.store, self.guild_id)
            if label(raw) == self.previous:
                return
            msg = await self.channel().fetch_message(self.message_id)
            self.check(msg, self.previous)
            self.channel()
            self.pending = label(raw)
            await msg.edit(**options(raw), attachments=[discord.File(BytesIO(raw), filename=FILE)])
            saved = await self.channel().fetch_message(self.message_id)
            self.check(saved, label(raw))
            require(await saved.attachments[0].read() == raw, FAILED)
            self.previous = label(raw)
            self.pending = None

    async def reconcile(self):
        """Resume only after reading a verified version written by this instance."""
        async with self.lock:
            msg = await self.channel().fetch_message(self.message_id)
            self.check(msg, msg.content)
            require(msg.content in (self.previous, self.pending), FAILED)
            raw = await msg.attachments[0].read()
            require(len(raw) == msg.attachments[0].size and label(raw) == msg.content, FAILED)
            self.previous = msg.content
            self.pending = None
            # An interrupted claim must never become a second initial post.
            with self.store.db:
                self.store.db.execute("UPDATE deliveries SET state='unknown' WHERE state='sending'")
        await self.flush()
