"""Guild-admin commands, configuration gates and lifecycle for 한 판 더."""
import asyncio
from collections import defaultdict
from contextlib import closing, suppress
from datetime import datetime, time, timedelta
import os
from pathlib import Path
import re
import sqlite3
from uuid import UUID

import aiohttp
import discord
from discord.ext import commands, tasks

from . import archive
from .issue import Hold, key_for, require, valid_host
from .notion import Inbox, OPTIONAL, SCHEMA
from .presentation import Publication, compose
from .service import CONFLICT, NewsService, delivery_result, describe, destination
from .store import NewsStore, protection


def next_morning(now: datetime) -> datetime:
    today = datetime.combine(now.date(), time(9), tzinfo=now.tzinfo)
    return today if now <= today else today + timedelta(days=1)


def visible_link(ctx, record):
    if not record or record.state != "sent" or record.guild_id != ctx.guild.id:
        return ""
    channel = ctx.guild.get_channel(record.channel_id)
    if (not isinstance(channel, discord.TextChannel) or channel.guild.id != ctx.guild.id
            or channel.id != record.channel_id or not record.message_id):
        return ""
    perms = channel.permissions_for(ctx.author)
    expected = f"https://discord.com/channels/{ctx.guild.id}/{record.channel_id}/{record.message_id}"
    if perms.view_channel and perms.read_message_history and record.jump_url == expected:
        return f" · [게시물 열기](<{expected}>)"
    return ""


def schema_report(properties, expected):
    if properties is None:
        return "미확인"
    missing = [name for name, kind in expected.items()
               if not isinstance(properties.get(name), dict) or properties[name].get("type") != kind]
    return "정상" if not missing else "누락·형식 확인 · " + ", ".join(missing)


class NewsCog(commands.Cog):
    def __init__(self, bot, now, is_admin, env=None, *, panel_for=lambda gid: None):
        self.bot = bot
        self.now = now
        self.is_admin = is_admin
        self.env = os.environ if env is None else env
        self.session = None
        self.inbox = None
        self.service = None
        self.problem = "뉴스 비활성"
        self.poll_error = ""
        self.channel_locks = defaultdict(asyncio.Lock)
        self.panel_for = panel_for
        self.archive_target = ""
        self.archive = None
        self.archive_lock = asyncio.Lock()
        self.checked_startup = False
        self.retry_archive_at = None
        self.last_log = None

    def protection(self, guild_id, channel_id):
        """Study commands can consult an existing ledger even while publishing is disabled."""
        try:
            if self.archive_target:
                if not self.archive:
                    # A not-yet-created journal must not lock the entire existing study bot.
                    channel = self.bot.get_channel(channel_id)
                    if self.archive_target in (str(channel_id), getattr(channel, "name", None)):
                        return True, set()
                    return False, set()
                if self.archive.channel_id == channel_id:
                    return True, set()
            if self.service:
                return protection(self.service.store.db, guild_id, channel_id)
            if not self.env.get("NEWS_STORE"):
                return False, set()
            path = Path(self.env["NEWS_STORE"])
            if not path.is_absolute() or path.suffix.lower() not in (".db", ".sqlite", ".sqlite3"):
                return True, None
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0)) as db:
                return protection(db, guild_id, channel_id)
        except (sqlite3.Error, OSError, ValueError):
            return True, None

    def enabled(self):
        return self.env.get("NEWS_ENABLED", "").lower() == "true"

    def live(self):
        return (self.enabled() and self.env.get("NEWS_DRY_RUN", "").lower() == "false"
                and self.env.get("NEWS_STORE_CONFIRMED", "").lower() == "true"
                and self.service is not None and not self.problem)

    async def cog_load(self):
        if not self.enabled():
            return
        self.problem = "발송함 또는 독자 호스트 설정 확인 필요"
        try:
            source = UUID(self.env.get("NEWS_DATA_SOURCE_ID", ""))
            token = self.env.get("NEWS_NOTION_TOKEN", "").strip()
            hosts = frozenset(h.strip().lower() for h in self.env.get("NEWS_READER_HOSTS", "").split(","))
            if not token or not token.isprintable() or not all(map(valid_host, hosts)):
                return
            self.session = aiohttp.ClientSession()
            defaults = ("shared.akamai.steamstatic.com,shared.fastly.steamstatic.com,"
                        "shared.cloudflare.steamstatic.com,cdn.akamai.steamstatic.com,i.ytimg.com")
            images = frozenset(h.strip().lower() for h in self.env.get("NEWS_IMAGE_HOSTS", defaults).split(","))
            self.inbox = Inbox(self.session, token, source, hosts, self.now,
                               images if all(map(valid_host, images)) else frozenset())
            path = Path(self.env.get("NEWS_STORE", ""))
            dry = self.env.get("NEWS_DRY_RUN", "").lower() != "false"
            if dry:
                self.problem = "미리보기 전용 · 발송 중지"
                if not path.is_absolute() or not path.is_file():
                    return
            else:
                self.problem = "단일 인스턴스 및 뉴스 영속 저장소 확인 필요"
                target = self.env.get("NEWS_ARCHIVE_CHANNEL", "").strip()
                if target and not self.env.get("NEWS_STORE"):
                    if self.env.get("NEWS_STORE_CONFIRMED", "").lower() == "true":
                        self.archive_target = target
                        self.problem = "비공개 뉴스 보관함 연결 대기"
                    return
            if self.env.get("NEWS_STORE_CONFIRMED", "").lower() != "true" or not path.is_absolute():
                return
            store = NewsStore(path.resolve(), read_only=dry)
            self.service = NewsService(self.bot, store, self.inbox, self.now, self.live, self.panel_for)
            if not dry:
                self.problem = ""
        except Exception:
            # Leave the study bot running. Never print a token, store path or raw response.
            return

    async def checkpoint(self):
        try:
            require(self.archive and self.live(), archive.FAILED)
            await self.archive.flush()
        except Exception:
            self.problem = archive.FAILED
            self.retry_archive_at = self.now() + timedelta(minutes=1)
            raise Hold(self.problem) from None

    async def open_archive(self, ctx=None):
        async with self.archive_lock:
            candidate = None
            try:
                require(self.archive_target and self.enabled()
                        and self.env.get("NEWS_DRY_RUN", "").lower() == "false"
                        and self.env.get("NEWS_STORE_CONFIRMED", "").lower() == "true",
                        "비공개 보관함 모드가 꺼져 있습니다.")
                channel = archive.resolve(self.bot, self.archive_target)
                require(self.panel_for(channel.guild.id) != channel.id, CONFLICT)
                if ctx is not None:
                    require(self.authorized(ctx) and ctx.channel.id == channel.id
                            and ctx.guild.id == channel.guild.id and ctx.author.guild_permissions.administrator,
                            archive.PRIVATE)
                if self.service:
                    return
                candidate = archive.Archive(self.bot, self.archive_target, channel)
                await candidate.open(create=ctx is not None)
                sub = candidate.store.subscription(channel.guild.id)
                require(not sub or sub.channel_id != channel.id, CONFLICT)
                self.archive = candidate
                self.service = NewsService(self.bot, candidate.store, self.inbox, self.now,
                                           self.live, self.panel_for, checkpoint=self.checkpoint)
                self.problem = ""
                if not self.poll.is_running():
                    self.poll.start()
            except Exception as exc:
                if candidate and candidate is not self.archive:
                    candidate.store.close()
                if self.archive_target and not self.service:
                    self.problem = str(exc) if isinstance(exc, Hold) else archive.FAILED
                raise Hold(str(exc) if isinstance(exc, Hold) else archive.FAILED) from None

    @commands.Cog.listener()
    async def on_ready(self):
        if self.archive_target and not self.service:
            with suppress(Hold):
                await self.open_archive()
            if not self.service and self.problem != archive.EMPTY and not self.poll.is_running():
                self.retry_archive_at = self.now() + timedelta(minutes=1)
                self.poll.start()
        if self.enabled() and not self.checked_startup and self.env.get("NEWS_STARTUP_CHECK") == "true":
            self.checked_startup = True
            await self.startup_check()

    async def startup_check(self):
        """One diagnostic read per process. Neither issue content nor credentials belong in logs."""
        ledger = "ready" if self.live() else "waiting" if self.archive_target else "off"
        status = "unconfigured"
        if self.inbox:
            stage = "schema"
            try:
                fields = await self.inbox.schema()
                required = schema_report(fields, SCHEMA) == "정상"
                extras = schema_report(fields, OPTIONAL) == "정상"
                stage = "issue"
                issue = await self.inbox.read(self.now().date())
                state = "missing" if not issue else "held" if issue.hold_reason else "validated"
                status = f"connected required={required} optional={extras} issue={state}"
            except Exception as exc:
                reason = "request" if self.inbox.blocked or self.inbox.retry_at else "validation"
                if isinstance(exc, Hold) and str(exc).startswith("필수 열 누락"):
                    reason = "missing-fields"
                status = f"check-failed step={stage} http={self.inbox.last_http_status} reason={reason}"
        print(f"[NEWS] notion={status} ledger={ledger}", flush=True)

    async def cog_unload(self):
        self.problem = "뉴스 중지"
        task = self.poll.get_task()
        if task and not task.done():
            self.poll.cancel()
            with suppress(asyncio.CancelledError):
                await task
        if self.service:
            self.service.store.close()
        if self.session:
            await self.session.close()

    @tasks.loop(minutes=1)
    async def poll(self):
        if self.retry_archive_at and self.now() >= self.retry_archive_at and self.bot.is_ready():
            self.retry_archive_at = self.now() + timedelta(minutes=2)
            try:
                if not self.service:
                    await self.open_archive()
                elif self.archive and self.problem == archive.FAILED:
                    await self.archive.reconcile()
                    self.problem = ""
                self.retry_archive_at = None
            except Exception:
                self._log_status("archive-retry")
                return
        if not self.live():
            return
        try:
            await self.service.tick()
            if self.archive and self.live():
                await self.checkpoint()
            self.poll_error = ""
            if time(8, 55) <= self.now().time() < time(9, 31):
                self._log_status("poll")
        except Exception as exc:
            self.poll_error = "뉴스 처리 오류 · 발송 보류"
            with suppress(sqlite3.Error):
                self._log_status("error-" + type(exc).__name__)

    def _log_status(self, event):
        # Do not include article text, URLs, credentials or Discord identifiers.
        now = self.now()
        parts = []
        if self.service:
            store = self.service.store
            key = key_for(now.date())
            for sub in store.active(now.date()):
                record = store.delivery(sub.guild_id, key)
                row = store.observation(sub.guild_id, key)
                parts.append((record.state if record else "unsent",
                              row["summary"] if row else "unchecked"))
        status = (str(now.date()), event, self.inbox.last_http_status if self.inbox else None,
                  self.live(), tuple(parts))
        if self.last_log != status:
            print(f"[NEWS] {now:%Y-%m-%d %H:%M} KST {event} http={status[2]} "
                  f"live={self.live()} subscribers={len(parts)} status={parts}", flush=True)
            self.last_log = status

    @poll.before_loop
    async def wait_until_ready(self):
        await self.bot.wait_until_ready()

    def authorized(self, ctx):
        return (self.enabled() and ctx.guild and self.is_admin(ctx)
                and (not self.archive or self.archive.guild_id == ctx.guild.id)
                and ctx.author.guild.id == ctx.guild.id == ctx.channel.guild.id
                and self.bot.get_guild(ctx.guild.id) is ctx.guild)

    async def _command(self, ctx, action, raw=""):
        if not self.authorized(ctx):
            return
        try:
            text = await self._run(ctx, action, raw)
            if self.archive and self.live() and action in ("stop", "start", "recipient", "configure"):
                await self.checkpoint()
        except Hold as exc:
            text = str(exc)
        except sqlite3.Error:
            self.problem = "뉴스 저장소 오류 · 전체 발송 중지"
            text = self.problem
        except Exception:
            text = "뉴스 처리 오류 · 설정 확인 필요"
        if self.authorized(ctx):
            # Never fall back to a public channel, even if DMs are closed.
            with suppress(discord.HTTPException, aiohttp.ClientError, TimeoutError):
                if isinstance(text, Publication):
                    await ctx.author.send(**text.options())
                else:
                    await ctx.author.send(text, allowed_mentions=discord.AllowedMentions.none(),
                                          suppress_embeds=True)

    def _embed_allowed(self, guild_id):
        sub = self.service.store.subscription(guild_id) if self.service else None
        if not sub:
            return True  # Show the default layout before a channel is selected.
        channel = destination(self.bot, guild_id, sub.channel_id)
        return channel.permissions_for(channel.guild.me).embed_links

    async def _preview(self, guild_id):
        day = self.now().date()
        try:
            issue = await self.inbox.read(day)
        except Hold as exc:
            return f"{day} · 검증 보류 · {exc}"
        if not issue or issue.hold_reason:
            return f"{day} · {describe(issue)}"
        return compose(issue, self._embed_allowed(guild_id))

    def _schedule(self, sub):
        if not sub or not sub.starts_on:
            return "구독 중지"
        now = self.now()
        day = next_morning(now).date()
        record = self.service.store.delivery(sub.guild_id, key_for(now.date()))
        if record:
            day = now.date() + timedelta(days=1)
        when = f"구독 중 · 다음 예약 {max(day.isoformat(), sub.starts_on)} 09:00 KST"
        if not record and sub.starts_on <= now.date().isoformat() and time(9) <= now.time() < time(9, 30):
            when += " · 오늘 09:30 전까지 확인 중"
        return when

    def _status(self, ctx, sub):
        error = self.inbox.blocked or self.poll_error
        if not sub:
            return "뉴스 채널 미설정 · 구독 중지" + (" · " + error if error else "")
        last = self.service.store.latest_confirmed(sub.guild_id)
        link = visible_link(ctx, last)
        lines = [f"한 판 더 · <#{sub.channel_id}>", self.service.result(sub), self._schedule(sub)]
        if link:
            lines.append("최근 게시   " + last.issue_key.removeprefix("hanpan-") + link)
        if self.panel_for(sub.guild_id) == sub.channel_id:
            lines.append(CONFLICT)
        if error:
            lines.append(error)
        return "\n".join(lines)

    def _history(self, ctx):
        today = self.now().date()
        lines = ["한 판 더 · 최근 7일 KST"]
        for offset in range(7):
            day = today - timedelta(days=offset)
            record = self.service.store.delivery(ctx.guild.id, key_for(day))
            detail = visible_link(ctx, record)
            if not record and day < today:
                last = self.service.store.observation(ctx.guild.id, key_for(day))
                if last:
                    checked = datetime.fromisoformat(last["checked_at"]).strftime("%H:%M")
                    detail = f" · {checked} 확인 · {last['summary']}"
                else:
                    detail = " · 조회 기록 없음"
            lines.append(f"{day} · {delivery_result(record)}{detail}")
        return "\n".join(lines)

    async def _diagnose(self, guild_id):
        day = self.now().date()
        properties = issue = None
        connection = row = image = duplicate = "미확인"
        if self.inbox:
            try:
                properties = await self.inbox.schema()
                connection = "연결 확인"
            except Hold as exc:
                connection = str(exc)
            try:
                issue = await self.inbox.read(day)
                row = describe(issue)
                duplicate = "없음"
            except Hold as exc:
                row = str(exc)
                if "중복" in row:
                    duplicate = "있음"
        store = self.service.store if self.service else None
        sub = store.subscription(guild_id) if store else None
        conflict = permissions = "미확인"
        if sub:
            conflict = CONFLICT if self.panel_for(guild_id) == sub.channel_id else "없음"
            try:
                embed = self._embed_allowed(guild_id)
                permissions = "보기·쓰기·기록 읽기 가능 · " + ("Embed" if embed else "텍스트 전용")
                if issue and issue.hold_reason:
                    image = "사용 안 함"
                elif issue:
                    preview = compose(issue, embed)
                    image = ("표시 가능" if preview.embed and preview.embed.image.url
                             else "사용 안 함")
            except Hold as exc:
                permissions = str(exc)
        if self.inbox and not self.inbox.image_hosts:
            image = "허용 호스트 미설정"
        next_run = "미확인" if self.live() else "자동 실행 중지"
        if self.live() and self.poll.next_iteration:
            next_run = self.poll.next_iteration.astimezone(self.now().tzinfo).strftime("%Y-%m-%d %H:%M KST")
        storage = "단일 인스턴스 영속성 확인 설정 · DB 열림" if self.live() else self.problem
        if self.archive and self.live():
            storage = "비공개 보관함 · 읽기 확인"
        lines = [
            f"한 판 더 · {day} 점검", f"노션   {connection}",
            "필수 13개 열   " + schema_report(properties, SCHEMA),
            f"선택 {len(OPTIONAL)}개 열   " + schema_report(properties, OPTIONAL),
            f"오늘 원고   {row} · 중복 {duplicate}",
            f"채널 충돌   {conflict}", f"채널 권한   {permissions}", f"이미지   {image}",
            f"저장소   {storage}", "예약   " + (self._schedule(sub) if store else "미확인"),
            f"다음 실행   {next_run}",
        ]
        if store:
            lines.append("경고 수신자   " + ("등록" if store.recipient(guild_id) else "미설정"))
            for alert in store.alerts(guild_id, key_for(day)):
                lines.append(f"{alert['kind']} · {alert['reason']} · {alert['result']}")
        if self.poll_error:
            lines.append(self.poll_error)
        return "\n".join(lines)

    async def _run(self, ctx, action, raw):
        guild_id = ctx.guild.id
        if action == "archive":
            require(raw == "확인", "비공개 보관함에 기록 파일 하나를 만들려면 !뉴스보관함 확인")
            await self.open_archive(ctx)
            require(self.live(), self.problem)
            return "비공개 발송 기록을 확인했습니다. !뉴스점검으로 발송함도 확인하세요."
        if action == "preview" and self.inbox:
            return await self._preview(guild_id)
        if action == "diagnose":
            return await self._diagnose(guild_id)
        if self.service and action in ("status", "history"):
            sub = self.service.store.subscription(guild_id)
            report = self._status(ctx, sub) if action == "status" else self._history(ctx)
            return report if self.live() else (self.problem or "자동 실행 중지") + "\n" + report
        if not self.live():
            return (self.inbox and self.inbox.blocked) or self.problem or "뉴스 발송 중지"
        store = self.service.store
        if action == "stop":
            store.stop(guild_id)
            return "뉴스 구독을 중지했습니다. 기존 게시물은 유지됩니다."
        if action == "recipient":
            require(raw in ("등록", "해제"), "`!뉴스알림설정 등록` 또는 `!뉴스알림설정 해제`")
            store.set_recipient(guild_id, ctx.author.id if raw == "등록" else None)
            return f"이 서버의 관리자 경고 수신자 {raw} 완료"
        if action == "configure":
            match = re.fullmatch(r"(?:<#([1-9][0-9]{0,18})>|([1-9][0-9]{0,18}))", raw.strip())
            require(match, "같은 서버의 텍스트 채널 멘션 또는 숫자 ID를 입력하세요.")
            channel_id = int(match[1] or match[2])
            async with self.channel_locks[guild_id]:
                require(self.authorized(ctx) and self.live(), "설정 보류")
                require(self.panel_for(guild_id) != channel_id, CONFLICT)
                require(not self.archive or self.archive.channel_id != channel_id,
                        "보관함과 뉴스 발행 채널은 분리해 주세요.")
                destination(self.bot, guild_id, channel_id)
                store.configure(guild_id, channel_id)
            return f"뉴스 채널 <#{channel_id}> 설정 완료 · 구독 중지"
        sub = store.subscription(guild_id)
        require(action == "start" and sub, "먼저 뉴스 채널을 설정하세요.")
        self.service.channel(sub)
        require(not sub.starts_on, "이미 구독 중입니다.")
        await self.inbox.read(self.now().date())
        async with self.channel_locks[guild_id]:
            require(self.authorized(ctx) and self.live(), "뉴스 구독 보류")
            self.service.channel(sub)
            when = next_morning(self.now())
            require(store.start(sub, when.date()), "설정 변경으로 구독 보류")
        return f"뉴스 구독 시작 · {when.date()} 09:00 KST부터"

    @commands.command(name="뉴스채널설정")
    async def configure(self, ctx, *, channel: str = ""):
        await self._command(ctx, "configure", channel)

    @commands.command(name="뉴스보관함")
    async def archive_setup(self, ctx, *, option: str = ""):
        await self._command(ctx, "archive", option)

    @commands.command(name="뉴스미리보기")
    async def preview(self, ctx):
        await self._command(ctx, "preview")

    @commands.command(name="뉴스시작")
    async def start(self, ctx):
        await self._command(ctx, "start")

    @commands.command(name="뉴스중지")
    async def stop(self, ctx):
        await self._command(ctx, "stop")

    @commands.command(name="뉴스상태")
    async def status(self, ctx):
        await self._command(ctx, "status")

    @commands.command(name="뉴스기록")
    async def history(self, ctx):
        await self._command(ctx, "history")

    @commands.command(name="뉴스점검")
    async def diagnose(self, ctx):
        await self._command(ctx, "diagnose")

    @commands.command(name="뉴스알림설정")
    async def recipient(self, ctx, *, option: str = ""):
        await self._command(ctx, "recipient", option)
