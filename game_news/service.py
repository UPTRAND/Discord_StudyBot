"""One KST poll for all subscribers. Discord writes happen only after a durable claim."""
import asyncio
from datetime import datetime, time, timedelta
import sqlite3

import discord

from .issue import Hold, Issue, digest, key_for, require
from .notion import Inbox
from .presentation import Publication, compose, fingerprint
from .store import Delivery, NewsStore, Subscription


CHANNEL_ERROR = "지정 채널 또는 보기·쓰기·기록 읽기 권한 확인 필요"
UNKNOWN = "결과 미상 · 확인 필요"
REVIEW = "원본 확인 불가 · 운영자 검토 필요"
CONFLICT = "현황판 채널 충돌 · 뉴스 게시 및 일괄 삭제 보류"


def destination(bot, guild_id: int, channel_id: int) -> discord.TextChannel:
    guild = bot.get_guild(guild_id)
    require(guild and guild.id == guild_id and guild.me and bot.user
            and guild.me.id == bot.user.id, CHANNEL_ERROR)
    channel = guild.get_channel(channel_id)
    require(isinstance(channel, discord.TextChannel) and channel.type == discord.ChannelType.text
            and channel.guild.id == guild_id and channel.id == channel_id, CHANNEL_ERROR)
    perms = channel.permissions_for(guild.me)
    require(perms.view_channel and perms.send_messages and perms.read_message_history, CHANNEL_ERROR)
    return channel


def matches(message, bot_id: int, sub: Subscription, day_start: datetime, body_hash: str,
            revision: int) -> bool:
    if body_hash.startswith("v2:"):
        actual = fingerprint(message.content, message.embeds, revision)
    else:
        actual = digest(message.content or "")  # v1 text ledger
    return (type(message.id) is int and message.id > 0
            and message.author.id == bot_id and message.webhook_id is None
            and message.guild.id == sub.guild_id and message.channel.id == sub.channel_id
            and day_start <= message.created_at < day_start + timedelta(days=1)
            and actual == body_hash
            and message.jump_url == f"https://discord.com/channels/{sub.guild_id}/{sub.channel_id}/{message.id}")


async def _publish(channel, issue: Issue, original, publication: Publication):
    if issue.state == "정정":
        require(original is not None, REVIEW)
        return await original.edit(**publication.options(edit=True))
    require(issue.state == "준비" and original is None, REVIEW)
    # Keep the same Discord nonce even across HTTP retries inside discord.py.
    nonce = digest(f"{channel.guild.id}/{issue.key}")[:24]
    return await channel.send(**publication.options(), nonce=nonce)


def describe(issue):
    if not issue:
        return "오늘 원고 없음"
    parts = [issue.state, f"개정 {issue.revision}"]
    if not issue.shared:
        parts.append("공유 미확인")
    if issue.sample:
        parts.append("시범호")
    return " · ".join(parts)


def delivery_result(record):
    if not record:
        return "미발송"
    stamp = datetime.fromisoformat(record.updated_at).strftime("%H:%M")
    label = "게시 완료" if record.state == "sent" else UNKNOWN
    return f"{stamp} {label} · 개정 {record.revision}"


class NewsService:
    def __init__(self, bot, store: NewsStore, inbox: Inbox, now, live, panel_for=lambda gid: None,
                 *, checkpoint=None):
        self.bot = bot
        self.store = store
        self.inbox = inbox
        self.now = now
        self.live = live
        self.panel_for = panel_for
        self.checkpoint = checkpoint

    def channel(self, sub):
        require(self.panel_for(sub.guild_id) != sub.channel_id, CONFLICT)
        return destination(self.bot, sub.guild_id, sub.channel_id)

    def result(self, sub: Subscription) -> str:
        key = key_for(self.now().date())
        posted = delivery_result(self.store.delivery(sub.guild_id, key))
        return f"오늘 게시   {posted}\n현재 원고   {self.current(sub.guild_id, key)}"

    def current(self, guild_id, key):
        row = self.store.observation(guild_id, key)
        if not row:
            return "미확인"
        stamp = datetime.fromisoformat(row["checked_at"]).strftime("%H:%M")
        return f"{row['summary']} · {stamp} 확인"

    async def _alert(self, sub, day, kind, reason):
        now = self.now()
        if (not self.live() or now.date() != day or self.store.subscription(sub.guild_id) != sub
                or (kind == "준비 지연" and not time(8, 55) <= now.time() < time(9))):
            return
        key = key_for(day)
        if not self.store.claim_alert(sub.guild_id, key, kind, reason, now):
            return
        if self.checkpoint:
            await self.checkpoint()
        result = "수신자 미설정"
        member_id = self.store.recipient(sub.guild_id)
        if member_id:
            try:
                guild = self.bot.get_guild(sub.guild_id)
                member = await guild.fetch_member(member_id)
                perms = member.guild_permissions
                if (member.id != member_id or member.guild.id != sub.guild_id or member.bot
                        or not (perms.administrator or perms.manage_guild)):
                    result = "관리 권한 없음"
                elif (not self.live() or self.store.subscription(sub.guild_id) != sub
                      or self.store.recipient(sub.guild_id) != member.id
                      or self.now().date() != day
                      or (kind == "준비 지연" and self.now().time() >= time(9))):
                    result = "설정 또는 시각 변경 · 중지"
                else:
                    await member.send(f"한 판 더 · 서버 {sub.guild_id} · {day} · {kind}\n{reason}",
                                      allowed_mentions=discord.AllowedMentions.none(), suppress_embeds=True)
                    result = "DM 완료"
            except Exception:
                result = "권한 확인 또는 DM 실패"
        self.store.finish_alert(sub.guild_id, key, kind, result)
        if self.checkpoint:
            await self.checkpoint()

    async def _read(self, day, subscribers):
        try:
            issue = await self.inbox.read(day)
            summary = describe(issue)
        except Hold as exc:
            issue, summary = None, str(exc)
        now = self.now()
        if self.live() and now.date() == day:
            for sub in subscribers:
                if self.store.subscription(sub.guild_id) == sub:
                    self.store.observe(sub.guild_id, key_for(day), summary, now)
        return issue, summary

    async def _recover(self, sub: Subscription, record: Delivery, start: datetime):
        if record.review:
            return
        channel = self.channel(sub)
        found = []
        # Never accept a unique match from a truncated history.
        count = 0
        async for message in channel.history(after=start, before=start + timedelta(days=1), limit=501):
            count += 1
            if matches(message, self.bot.user.id, sub, start, record.body_hash, record.revision):
                found.append(message)
            if len(found) > 1:
                break
        if not self.live() or self.store.subscription(sub.guild_id) != sub:
            return
        if count > 500 or len(found) != 1 or (record.message_id and found[0].id != record.message_id):
            self.store.require_review(record)
            return
        message = found[0]
        posted_at = getattr(message, "edited_at", None) or message.created_at
        self.store.confirm(sub.guild_id, record.issue_key, record.revision,
                           message.id, message.jump_url, posted_at.astimezone(start.tzinfo), recover=True)

    async def _prepare(self, sub: Subscription, prior: Delivery | None, issue: Issue, start: datetime):
        if prior and (issue.state != "정정" or issue.revision <= prior.revision):
            return None
        if not prior and issue.state != "준비":
            return None
        try:
            channel = self.channel(sub)
            if not prior:
                return sub, None, None
            require(prior.message_id and digest(issue.reader) == prior.reader_hash, REVIEW)
            original = await channel.fetch_message(prior.message_id)
            require(original.id == prior.message_id and
                    matches(original, self.bot.user.id, sub, start, prior.body_hash, prior.revision), REVIEW)
            return sub, prior, original
        except Hold as exc:
            await self._alert(sub, issue.day, "발송 장애", str(exc))
        except Exception:
            await self._alert(sub, issue.day, "발송 장애", REVIEW)
        return None

    async def _deliver(self, sub: Subscription, prior: Delivery | None,
                       original: discord.Message | None, issue: Issue, start: datetime):
        if not self.live() or self.inbox.blocked or not self.bot.is_ready():
            return
        try:
            channel = self.channel(sub)
            publication = compose(issue, channel.permissions_for(channel.guild.me).embed_links)
            body_hash = publication.hash(issue.revision)
            if not self.store.claim(sub, issue, prior, self.now(), publication_hash=body_hash):
                return
        except Hold as exc:
            await self._alert(sub, issue.day, "발송 장애", str(exc))
            return
        except sqlite3.Error:
            await self._alert(sub, issue.day, "발송 장애", "저장소 점유 실패 · 발송 보류")
            return

        # Local SQLite commits are synchronous. A remote journal must acknowledge the claim
        # before Discord is contacted, and any setting changed during that wait wins.
        if self.checkpoint:
            await self.checkpoint()
            now = self.now()
            if (not self.live() or self.inbox.blocked or not self.bot.is_ready()
                    or self.store.subscription(sub.guild_id) != sub or now.date() != issue.day
                    or now.time() < time(9) or (prior is None and now.time() >= time(9, 30))
                    or self.channel(sub).id != channel.id):
                self.store.unknown(sub.guild_id, issue, now)
                await self.checkpoint()
                return
        try:
            message = await _publish(channel, issue, original, publication)
            require((not prior or prior.message_id == message.id) and
                    matches(message, self.bot.user.id, sub, start, body_hash, issue.revision), UNKNOWN)
            self.store.confirm(sub.guild_id, issue.key, issue.revision,
                               message.id, message.jump_url, self.now())
            if self.checkpoint:
                await self.checkpoint()
        except (Exception, asyncio.CancelledError) as exc:
            # A failed response or commit does not prove that Discord rejected the request.
            try:
                self.store.unknown(sub.guild_id, issue, self.now())
            except sqlite3.Error:
                pass  # A surviving 'sending' becomes 'unknown' at next startup.
            if isinstance(exc, asyncio.CancelledError):
                raise
            await self._alert(sub, issue.day, "발송 장애", UNKNOWN)

    async def tick(self):
        now = self.now()
        if not self.live() or not self.bot.is_ready() or now.time() < time(8, 55):
            return
        day = now.date()
        subscribers = self.store.active(day)
        if not subscribers:
            return
        if now.time() < time(9):
            issue, summary = await self._read(day, subscribers)
            if not issue or issue.hold_reason or issue.state != "준비":
                await asyncio.gather(*(self._alert(s, day, "준비 지연", summary) for s in subscribers))
            return

        start = datetime.combine(day, time.min, tzinfo=now.tzinfo)
        pending = []
        for sub in subscribers:
            prior = self.store.delivery(sub.guild_id, key_for(day))
            if not prior:
                if now.time() < time(9, 30):
                    pending.append((sub, None))
                continue
            if prior.channel_id != sub.channel_id or prior.generation != sub.generation:
                continue
            if prior.state == "unknown":
                try:
                    await self._recover(sub, prior, start)
                except Exception:
                    # A failed history read must neither retry delivery nor block another guild.
                    pass
                if self.store.delivery(sub.guild_id, prior.issue_key).state == "unknown":
                    await self._alert(sub, day, "발송 장애", UNKNOWN)
            elif prior.state == "sent" and (now.minute % 5 == 0 or now.time() >= time(23, 59)):
                pending.append((sub, prior))

        if not pending or not self.live():
            return
        batch = [sub for sub, _ in pending]
        issue, _ = await self._read(day, batch)
        if not issue or issue.hold_reason:
            return
        candidates = await asyncio.gather(*(
            self._prepare(sub, prior, issue, start) for sub, prior in pending
        ))
        if not any(candidates) or not self.live():
            return
        # Fetch once more for the entire batch after any Discord preflight reads.
        latest, _ = await self._read(day, batch)
        if latest != issue:
            return
        await asyncio.gather(*(
            self._deliver(*candidate, latest, start) for candidate in candidates if candidate
        ))
