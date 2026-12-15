# main.py
# ------------------------------------------------------------
# ✅ 권장 설치 (Koyeb/Windows 공통)
#   python -m pip install -U discord.py tzdata aiohttp
#
# ✅ 실행
#   python main.py
#
# ✅ 디스코드에서 사용(권장 순서)
# 1) !설치
# 2) !로그채널설정 #study-log        (채널 멘션으로 입력 권장)
# 3) (선택) !정산채널설정 #ranking   (자동 주간정산이 나갈 채널 지정)
# 4) (선택) !패널복구               (패널 메시지ID가 날아갔을 때, 현재 채널에서 찾아 재등록)
#
# ✅ 자동 기능
# - (1) 월요일 KST 00:00 자동 주간정산
#       📌 안내 메시지 → 랭킹 출력 → 초기화 완료 메시지
# - (2) 현황판 조건부 갱신: 활동(work/break) 있으면 1분, 없으면 5분
# - (3) 버튼(출근/휴식/복귀/퇴근) 누를 때마다 즉시 현황판 업데이트
#
# ✅ 안정성 패치 핵심
# - Koyeb Health 서버를 Discord 로그인/ready보다 먼저 기동 (setup_hook)
# - Deadlock 제거: 락 잡은 상태에서 재락(save_now) 호출 금지
# - Interaction 응답 표준화: 버튼 콜백 시작 즉시 defer + 예외(Unknown interaction) 방어
# - 응답 후 작업 분리: 로그 전송/현황판 수정은 create_task로 분리
#
# ✅ 출퇴근 기록
# - 로그 채널에는 [STUDYLOG] 출근/퇴근만 기록하고 휴식 상세는 데이터 파일에 보관
# - !리플레이 : 이번 주 기록 복구 / !리플레이 전체 : 이전 주까지 복구
#   (로그 채널 권한이 있어야 합니다: 읽기 메시지 기록/읽기)
# ------------------------------------------------------------

import os
import re
import sys
from contextlib import nullcontext, suppress
from copy import deepcopy
from io import BytesIO
import json
import asyncio
import hashlib
import uuid
from datetime import datetime, timedelta, date, timezone, time
from typing import Dict, Any, Optional, Tuple, List

import discord
from discord.ext import commands, tasks

import aiohttp
from aiohttp import web

from zoneinfo import ZoneInfo

from game_news.cog import NewsCog
from study_backup import BackupError, FILE_NAME, read_backup, seed_missing_file

# Redirected Windows consoles can use cp949 even when the source is UTF-8.
if sys.platform == "win32":
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="backslashreplace")


# ------------------------------------------------------------
# ✅ 토큰 입력란 (요청대로 빈칸 유지)
#    실제 운영은 환경변수 DISCORD_TOKEN 사용 권장
# ------------------------------------------------------------
TOKEN = ""

DATA_FILE = "study_data.json"
LOG_PREFIX = "[STUDYLOG]"

BOOT_ID = str(uuid.uuid4())[:8]

# ✅ KST (Windows에서 tzdata 없으면 실패할 수 있어 안전장치 포함)
try:
    KST = ZoneInfo("Asia/Seoul")
except Exception:
    KST = timezone(timedelta(hours=9), name="KST")


# ------------------------------------------------------------
# ✅ 디스코드 봇 기본 설정
# ------------------------------------------------------------
INTENTS = discord.Intents.default()
INTENTS.message_content = True  # 명령어를 쓸 거라면 필요
INTENTS.voice_states = True


def now_kst() -> datetime:
    return datetime.now(tz=KST)


def dt_to_iso(dt: datetime) -> str:
    return dt.astimezone(KST).isoformat()


def iso_to_dt(iso_str: Optional[str]) -> Optional[datetime]:
    if not iso_str:
        return None
    try:
        dt = datetime.fromisoformat(iso_str)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=KST)
        return dt.astimezone(KST)
    except Exception:
        return None


def week_start_kst(d: date) -> date:
    # 월요일 시작
    return d - timedelta(days=d.weekday())


def fmt_hhmm(seconds: int) -> str:
    seconds = max(int(seconds), 0)
    h = seconds // 3600
    m = (seconds % 3600) // 60
    return f"{h}시간 {m}분"


TIER_LABELS = {
    "unranked": "⚪ 언랭",
    "bronze": "🥉 브론즈",
    "silver": "🥈 실버",
    "gold": "🥇 골드",
    "diamond": "💎 다이아",
    "challenger": "🏆 챌린저",
}


def tier_key_from_weekly(weekly_sec: int) -> str:
    hours = weekly_sec / 3600.0
    if hours < 10:
        return "unranked"
    if hours < 20:
        return "bronze"
    if hours < 30:
        return "silver"
    if hours < 40:
        return "gold"
    if hours < 52:
        return "diamond"
    return "challenger"


def tier_from_weekly(weekly_sec: int) -> str:
    return TIER_LABELS[tier_key_from_weekly(weekly_sec)]


def status_label(status: str) -> str:
    if status == "work":
        return "공부 중"
    if status == "break":
        return "휴식 중"
    return "대기 중"


def safe_str(v: Any) -> str:
    return str(v).replace("\n", " ").replace(";", ",").strip()


# ------------------------------------------------------------
# ✅ 데이터 저장소(Deadlock-free)
# - store.lock 잡은 상태에서 save_now() 호출 금지 (재락 위험)
# - 락을 이미 잡았으면 save_now_locked()만 호출
# ------------------------------------------------------------
class DataStore:
    def __init__(self, path: str):
        self.path = path
        self.lock = asyncio.Lock()
        self.data: Dict[str, Any] = {"version": 2, "guilds": {}}

    def _ensure_file(self):
        if not os.path.exists(self.path):
            with open(self.path, "w", encoding="utf-8") as f:
                json.dump(self.data, f, ensure_ascii=False, indent=2)

    def _load_sync(self):
        self._ensure_file()
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                self.data = json.load(f)
        except Exception as e:
            backup = f"{self.path}.corrupt.{datetime.now().strftime('%Y%m%d%H%M%S')}"
            try:
                if os.path.exists(self.path):
                    os.replace(self.path, backup)
                    print(f"[DATA] Failed to load {self.path}; moved corrupt file to {backup}: {e}")
            except Exception as backup_error:
                print(f"[DATA] Failed to load {self.path} and could not back it up: {backup_error}")
            self.data = {"version": 2, "guilds": {}}

        if "guilds" not in self.data:
            self.data["guilds"] = {}

    def _atomic_save_sync(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, self.path)

    async def load_once(self):
        async with self.lock:
            self._load_sync()

    async def save_now(self):
        async with self.lock:
            self._atomic_save_sync()

    def save_now_locked(self):
        self._atomic_save_sync()


store = DataStore(DATA_FILE)

# aiohttp 세션(keepalive/ping용)
http_session: Optional[aiohttp.ClientSession] = None


# ------------------------------------------------------------
# ✅ 길드/유저 구조 보장
# ------------------------------------------------------------
def ensure_guild(data: Dict[str, Any], guild_id: int) -> Dict[str, Any]:
    gid = str(guild_id)
    g = data["guilds"].get(gid)

    if not g:
        today = now_kst().date()
        g = {
            "week_start": week_start_kst(today).isoformat(),
            "panel": {"channel_id": None, "message_id": None},
            "log_channel_id": None,
            "settlement_channel_id": None,
            "last_settlement_week_start": None,
            "users": {},
            "dashboard_hash": None,
            # 정산 시각에 해당하는 Discord ID (구버전은 weekly_reset 메시지 ID)
            "last_weekly_reset_log_id": None,
            "monitored_voice_channel_ids": [],
            "call_alert_last_at": None,
            "break_alerts": {},
            "long_session_alerts": {},
            "midnight_alerts": {},
        }
        data["guilds"][gid] = g

    # 기본 키 보정
    g.setdefault("panel", {"channel_id": None, "message_id": None})
    g.setdefault("log_channel_id", None)
    g.setdefault("settlement_channel_id", None)
    g.setdefault("last_settlement_week_start", None)
    g.setdefault("users", {})
    g.setdefault("week_start", week_start_kst(now_kst().date()).isoformat())
    g.setdefault("dashboard_hash", None)
    g.setdefault("last_weekly_reset_log_id", None)
    g.setdefault("monitored_voice_channel_ids", [])
    g.setdefault("call_alert_last_at", None)
    g.setdefault("break_alerts", {})
    g.setdefault("long_session_alerts", {})
    g.setdefault("midnight_alerts", {})

    return g


def ensure_week_current(guild_data: Dict[str, Any]) -> bool:
    """현재 주와 저장된 주가 다른지 확인한다. 초기화는 주간 정산에서만 수행한다."""
    today = now_kst().date()
    current = week_start_kst(today).isoformat()
    return guild_data.get("week_start") != current


def ensure_user(guild_data: Dict[str, Any], member: discord.Member) -> Dict[str, Any]:
    return ensure_user_by_id(guild_data, str(member.id), member.display_name)


def ensure_user_by_id(guild_data: Dict[str, Any], uid: str, name: str) -> Dict[str, Any]:
    users = guild_data["users"]
    u = users.get(uid)
    if not u:
        u = {
            "name": name,
            "status": "off",
            "start_time": None,
            "break_start": None,
            "total_break_today": 0,
            "weekly_total_sec": 0,
            "streak": 0,
            "last_work_date": None,
            "daily_sec": {},
            "daily_break_sec": {},
            "lifetime_total_sec": 0,
            "best_streak": 0,
            "tier_counts": {k: 0 for k in TIER_LABELS},
        }
        users[uid] = u
    else:
        u["name"] = name
        u.setdefault("status", "off")
        u.setdefault("start_time", None)
        u.setdefault("break_start", None)
        u.setdefault("total_break_today", 0)
        u.setdefault("weekly_total_sec", 0)
        u.setdefault("streak", 0)
        u.setdefault("last_work_date", None)
        u.setdefault("daily_sec", {})
        u.setdefault("daily_break_sec", {})
        u.setdefault("lifetime_total_sec", sum(int(v) for v in u.get("daily_sec", {}).values()))
        u.setdefault("best_streak", int(u.get("streak", 0)))
        counts = u.setdefault("tier_counts", {})
        for k in TIER_LABELS:
            counts.setdefault(k, 0)
    return u


# ------------------------------------------------------------
# ✅ 계산 로직
# ------------------------------------------------------------
def calc_effective_study_sec(user: Dict[str, Any], now: datetime) -> int:
    start = iso_to_dt(user.get("start_time"))
    if not start:
        return 0

    total_break = int(user.get("total_break_today", 0))

    if user.get("status") == "break":
        bs = iso_to_dt(user.get("break_start"))
        if bs:
            total_break += int((now - bs).total_seconds())

    total = int((now - start).total_seconds()) - total_break
    return max(total, 0)


def current_break_sec(user: Dict[str, Any], now: datetime) -> int:
    total_break = int(user.get("total_break_today", 0))
    if user.get("status") == "break":
        bs = iso_to_dt(user.get("break_start"))
        if bs:
            total_break += max(int((now - bs).total_seconds()), 0)
    return max(total_break, 0)


def add_recorded_study_sec(user: Dict[str, Any], day_s: str, seconds: int):
    seconds = max(int(seconds), 0)
    if seconds <= 0:
        return
    daily = user.setdefault("daily_sec", {})
    daily[day_s] = int(daily.get(day_s, 0)) + seconds
    user["lifetime_total_sec"] = int(user.get("lifetime_total_sec", 0)) + seconds


def add_recorded_break_sec(user: Dict[str, Any], day_s: str, seconds: int):
    seconds = max(int(seconds), 0)
    if seconds <= 0:
        return
    daily = user.setdefault("daily_break_sec", {})
    daily[day_s] = int(daily.get(day_s, 0)) + seconds


def current_session_sec_for_day(user: Dict[str, Any], now: datetime, day_s: str) -> int:
    start = iso_to_dt(user.get("start_time"))
    if not start or start.date().isoformat() != day_s:
        return 0
    return calc_effective_study_sec(user, now)


def current_break_sec_for_day(user: Dict[str, Any], now: datetime, day_s: str) -> int:
    start = iso_to_dt(user.get("start_time"))
    if not start or start.date().isoformat() != day_s:
        return 0
    return current_break_sec(user, now)


def rollover_active_sessions(guild_data: Dict[str, Any], now: datetime):
    """자정이 지난 활성 세션을 전날 기록으로 확정하고 현재 상태를 새 날짜로 이어간다."""
    today = now.date()
    for u in guild_data.get("users", {}).values():
        if u.get("status") not in ("work", "break"):
            continue
        start = iso_to_dt(u.get("start_time"))
        if not start:
            continue

        while start.date() < today:
            boundary = datetime.combine(start.date() + timedelta(days=1), time.min, tzinfo=KST)
            add_recorded_study_sec(u, start.date().isoformat(), calc_effective_study_sec(u, boundary))
            add_recorded_break_sec(u, start.date().isoformat(), current_break_sec(u, boundary))

            boundary_iso = dt_to_iso(boundary)
            u["start_time"] = boundary_iso
            u["total_break_today"] = 0
            if u.get("status") == "break":
                u["break_start"] = boundary_iso
            else:
                u["break_start"] = None
            start = boundary


def week_daily_seconds(user: Dict[str, Any], now: datetime) -> List[Tuple[str, int]]:
    daily = user.get("daily_sec", {})
    start = week_start_kst(now.date())
    out: List[Tuple[str, int]] = []
    today_s = now.date().isoformat()
    for i in range(7):
        d = start + timedelta(days=i)
        day_s = d.isoformat()
        sec = int(daily.get(day_s, 0))
        if day_s == today_s:
            sec += current_session_sec_for_day(user, now, day_s)
        out.append((day_s, sec))
    return out


def month_total_seconds(user: Dict[str, Any], now: datetime) -> int:
    prefix = now.strftime("%Y-%m")
    total = sum(int(sec) for day, sec in user.get("daily_sec", {}).items() if day.startswith(prefix))
    total += current_session_sec_for_day(user, now, now.date().isoformat())
    return total


def lifetime_total_seconds(user: Dict[str, Any], now: datetime) -> int:
    return int(user.get("lifetime_total_sec", 0)) + current_session_sec_for_day(user, now, now.date().isoformat())


WEEKDAY_LABELS = ["월", "화", "수", "목", "금", "토", "일"]


def build_today_summary_text(user: Dict[str, Any], display_name: str, now: datetime) -> str:
    today_s = now.date().isoformat()
    study_sec = int(user.get("daily_sec", {}).get(today_s, 0)) + current_session_sec_for_day(user, now, today_s)
    break_sec = int(user.get("daily_break_sec", {}).get(today_s, 0)) + current_break_sec_for_day(user, now, today_s)
    start = iso_to_dt(user.get("start_time"))
    start_text = start.strftime("%H:%M") if start and start.date() == now.date() else "-"
    current_session = current_session_sec_for_day(user, now, today_s)

    return (
        f"**이름:** {display_name}\n"
        f"**현재 상태:** {status_label(user.get('status', 'off'))}\n"
        f"**오늘 공부:** {fmt_hhmm(study_sec)}\n"
        f"**오늘 휴식:** {fmt_hhmm(break_sec)}\n"
        f"**오늘 시작:** {start_text}\n"
        f"**현재 세션:** {fmt_hhmm(current_session)}"
    )


def build_weekly_info_text(user: Dict[str, Any], display_name: str, now: datetime) -> str:
    rows = week_daily_seconds(user, now)
    total = sum(sec for _, sec in rows)
    lines = []
    for idx, (day_s, sec) in enumerate(rows):
        lines.append(f"{WEEKDAY_LABELS[idx]}: {fmt_hhmm(sec)}")

    return (
        f"**{display_name}님의 주간 정보**\n"
        f"**이번 주 총합:** {fmt_hhmm(total)}\n"
        f"**현재 티어:** {tier_from_weekly(total)}\n"
        + "\n".join(lines)
    )


def build_total_info_text(user: Dict[str, Any], display_name: str, now: datetime) -> str:
    counts = user.setdefault("tier_counts", {})
    for k in TIER_LABELS:
        counts.setdefault(k, 0)
    count_text = " / ".join(f"{TIER_LABELS[k]} {int(counts.get(k, 0))}회" for k in TIER_LABELS)

    return (
        f"**{display_name}님의 통합 정보**\n"
        f"**이번달 총 시간:** {fmt_hhmm(month_total_seconds(user, now))}\n"
        f"**전체 누적 시간:** {fmt_hhmm(lifetime_total_seconds(user, now))}\n"
        f"**현재 연속 출근:** 🔥 {int(user.get('streak', 0))}일\n"
        f"**최고 연속 출근:** 🏅 {int(user.get('best_streak', 0))}일\n"
        f"**누적 랭킹 횟수:**\n{count_text}"
    )


def parse_date_arg(raw: str) -> Optional[date]:
    try:
        return date.fromisoformat(raw.strip())
    except Exception:
        return None


def parse_hours_arg(raw: str) -> Optional[int]:
    try:
        return int(float(raw) * 3600)
    except Exception:
        return None


def recompute_lifetime_total(user: Dict[str, Any]):
    user["lifetime_total_sec"] = sum(int(v) for v in user.get("daily_sec", {}).values())


def recompute_weekly_total(user: Dict[str, Any], now: datetime):
    start = week_start_kst(now.date())
    total = 0
    for i in range(7):
        day_s = (start + timedelta(days=i)).isoformat()
        total += int(user.get("daily_sec", {}).get(day_s, 0))
    user["weekly_total_sec"] = total


def reset_user_study_data(user: Dict[str, Any]):
    user["status"] = "off"
    user["start_time"] = None
    user["break_start"] = None
    user["total_break_today"] = 0
    user["weekly_total_sec"] = 0
    user["streak"] = 0
    user["last_work_date"] = None
    user["daily_sec"] = {}
    user["daily_break_sec"] = {}
    user["lifetime_total_sec"] = 0
    user["best_streak"] = 0
    user["tier_counts"] = {k: 0 for k in TIER_LABELS}


def tier_key_from_arg(raw: str) -> Optional[str]:
    aliases = {
        "언랭": "unranked", "unranked": "unranked",
        "브론즈": "bronze", "bronze": "bronze",
        "실버": "silver", "silver": "silver",
        "골드": "gold", "gold": "gold",
        "다이아": "diamond", "diamond": "diamond",
        "챌린저": "challenger", "challenger": "challenger",
    }
    return aliases.get(raw.strip().lower())


def has_any_activity(guild_data: Dict[str, Any]) -> bool:
    for u in guild_data.get("users", {}).values():
        if u.get("status") in ("work", "break"):
            return True
    return False


# ------------------------------------------------------------
# ✅ 로그(이벤트 소싱) - 문자열 포맷
# ------------------------------------------------------------
def make_log(action: str, member: discord.Member, ts: datetime, **fields) -> str:
    base = {
        "action": action,
        "uid": str(member.id),
        "name": safe_str(member.display_name),
        "ts": dt_to_iso(ts),
    }
    for k, v in fields.items():
        base[k] = safe_str(v)
    parts = [f"{k}={base[k]}" for k in base]
    return f"{LOG_PREFIX} " + "; ".join(parts)


def parse_log_line(line: str) -> Optional[Dict[str, str]]:
    """[STUDYLOG] k=v; k=v 형태 파싱"""
    if not line.startswith(LOG_PREFIX):
        return None
    try:
        payload = line[len(LOG_PREFIX):].strip()
        parts = [p.strip() for p in payload.split(";")]
        out: Dict[str, str] = {}
        for p in parts:
            if "=" not in p:
                continue
            k, v = p.split("=", 1)
            out[k.strip()] = v.strip()
        return out if out.get("action") else None
    except Exception:
        return None


async def send_to_channel(channel: Optional[discord.TextChannel], content: str):
    if not channel:
        return
    try:
        await channel.send(content)
    except Exception:
        pass


async def send_log_text(guild: discord.Guild, guild_data: Dict[str, Any], text: str) -> Optional[int]:
    """로그 채널에 기록하고, 메시지 ID를 반환(가능하면)."""
    ch_id = guild_data.get("log_channel_id")
    if not ch_id:
        return None
    ch = guild.get_channel(int(ch_id))
    if not isinstance(ch, discord.TextChannel):
        return None
    try:
        msg = await ch.send(text)
        return msg.id
    except Exception:
        return None


async def send_alert_text(guild: discord.Guild, guild_data: Dict[str, Any], content: str):
    """사용자용 알림은 현황판에 보내고 출퇴근 로그에는 복사하지 않는다."""
    panel_id = guild_data.get("panel", {}).get("channel_id")
    channel = guild.get_channel(int(panel_id)) if panel_id else None
    if not isinstance(channel, discord.TextChannel):
        channel = get_settlement_channel(guild, guild_data)
    await send_to_channel(channel, content)


# ------------------------------------------------------------
# ✅ 대시보드(현황판) - edit 최소화(해시 비교)
# ------------------------------------------------------------
def build_dashboard_text(guild_data: Dict[str, Any]) -> str:
    now = now_kst()
    work_lines: List[str] = []
    break_lines: List[str] = []

    for u in guild_data.get("users", {}).values():
        st = u.get("status", "off")
        name = u.get("name", "알 수 없음")
        if st == "work":
            sec = calc_effective_study_sec(u, now)
            # ✅ 줄바꿈 적용
            work_lines.append(f"🟢 {name} ({fmt_hhmm(sec)}째)")
        elif st == "break":
            break_lines.append(f"🟡 {name} (휴식 중)")

    lines = work_lines + break_lines
    if not lines:
        return "지금 공부 중인 사람이 없습니다.\n\n버튼으로 출근해서 스터디를 시작해 보세요."
    return "\n".join(lines)


def dashboard_hash(description: str) -> str:
    return hashlib.sha256(description.encode("utf-8")).hexdigest()


def build_dashboard_embed(
    guild: discord.Guild,
    guild_data: Dict[str, Any],
    last_actor: Optional[discord.Member] = None
) -> discord.Embed:
    now = now_kst()
    desc = build_dashboard_text(guild_data)

    embed = discord.Embed(
        title="📅 스터디 현황판",
        description=desc,
        color=discord.Color.blurple(),
        timestamp=now
    )

    if last_actor:
        u = ensure_user(guild_data, last_actor)
        embed.set_footer(
            text=f"최근 조작: {u.get('name', last_actor.display_name)} · 내 상태: {status_label(u.get('status','off'))} · 기준시간: KST"
        )
    else:
        embed.set_footer(text="상태 확인: [📌 오늘 요약]/[📅 주간 정보]/[🏅 통합 정보] 버튼 · 기준시간: KST")

    return embed


async def fetch_panel_message(guild: discord.Guild, guild_data: Dict[str, Any]) -> Optional[discord.Message]:
    panel = guild_data.get("panel", {})
    ch_id = panel.get("channel_id")
    msg_id = panel.get("message_id")
    if not ch_id or not msg_id:
        return None

    ch = guild.get_channel(int(ch_id))
    if not isinstance(ch, discord.TextChannel):
        return None

    try:
        return await ch.fetch_message(int(msg_id))
    except Exception:
        return None


def panel_channel_id(guild_id):
    return store.data["guilds"].get(str(guild_id), {}).get("panel", {}).get("channel_id")


def news_cog():
    cog = bot.get_cog("NewsCog") if hasattr(bot, "get_cog") else None
    return cog if isinstance(cog, NewsCog) else None


def panel_lock(guild_id):
    news = news_cog()
    return news.channel_locks[guild_id] if news else nullcontext()


def news_protection(guild_id, channel_id):
    news = news_cog()
    return news.protection(guild_id, channel_id) if news else (False, set())


async def notify_panel_conflict(ctx):
    try:
        await ctx.author.send("뉴스 채널과 겹치거나 설정 확인이 불가능해 현황판 등록을 보류합니다.",
                              allowed_mentions=discord.AllowedMentions.none(), suppress_embeds=True)
    except (discord.HTTPException, aiohttp.ClientError, TimeoutError):
        pass


def looks_like_news(message):
    if "한 판 더" in (getattr(message, "content", "") or ""):
        return True
    return any("한 판 더" in str(embed.to_dict()) for embed in getattr(message, "embeds", []))


def known_study_message(message):
    """Allow only recognisable study posts, never an arbitrary bot-authored message."""
    if looks_like_news(message) or getattr(message, "attachments", None):
        return False
    embeds = getattr(message, "embeds", [])
    content = getattr(message, "content", "") or ""
    if embeds:
        return len(embeds) == 1 and not content and embeds[0].title == "📅 스터디 현황판"
    return bool(re.fullmatch(
        r"☕ <@!?\d+>님(?:이 휴식을 시작했습니다|이 \d+분째 휴식 중입니다)\."
        r"|▶ <@!?\d+>님이 \d+시간 \d+분 휴식 후 복귀했습니다\."
        r"|📌 \*\*이번 주 종료!\*\* 지금부터 주간정산을 시작합니다\."
        r"|✅ 주간 정산이 완료되어 이번 주 누적 시간이 초기화되었습니다\."
        r"|이번 주 누적 기록이 없습니다\. \(초기화 완료\)", content))


async def update_dashboard(
    guild: discord.Guild,
    guild_data: Dict[str, Any],
    last_actor: Optional[discord.Member] = None,
    force: bool = False
):
    """현황판 임베드 갱신 (해시 동일하면 edit 생략)"""
    msg = await fetch_panel_message(guild, guild_data)
    if not msg or looks_like_news(msg):
        return
    _, protected = news_protection(guild.id, guild_data["panel"]["channel_id"])
    if protected is None:
        if msg.author.id != guild.me.id or not getattr(msg, "embeds", None) or not known_study_message(msg):
            return
    elif msg.id in protected:
        return

    desc = build_dashboard_text(guild_data)
    h = dashboard_hash(desc)
    if (not force) and guild_data.get("dashboard_hash") == h:
        return

    guild_data["dashboard_hash"] = h
    embed = build_dashboard_embed(guild, guild_data, last_actor=last_actor)

    try:
        # ✅ persistent view 재부착 (재시작 후 버튼 먹통 방지)
        await msg.edit(embed=embed, view=StudyView())
    except Exception:
        pass


async def refresh_weekly_panel(guild: discord.Guild, g: Dict[str, Any], cutoff: datetime):
    """새 현황판을 확보한 뒤 자정 이전의 확인된 스터디 메시지만 정리한다."""
    panel = g["panel"].copy()
    channel_id = panel.get("channel_id")
    channel = guild.get_channel(int(channel_id)) if channel_id else None
    if not isinstance(channel, discord.TextChannel) or not panel.get("message_id"):
        return

    conflict, protected = news_protection(guild.id, channel.id)
    if conflict or protected is None or panel["message_id"] in protected:
        await update_dashboard(guild, g, force=True)
        return

    me = guild.me
    perms = channel.permissions_for(me)
    if not (perms.view_channel and perms.read_message_history and perms.send_messages and perms.embed_links):
        print(f"[PANEL {guild.id}] 주간 정리 생략: 현황판 채널 권한 부족")
        await update_dashboard(guild, g, force=True)
        return

    old = await fetch_panel_message(guild, g)
    if (not old or old.author.id != me.id or not getattr(old, "embeds", None)
            or not known_study_message(old) or old.created_at >= cutoff
            or g["panel"] != panel):
        print(f"[PANEL {guild.id}] 주간 정리 생략: 기존 현황판 확인 실패")
        return

    try:
        embed = build_dashboard_embed(guild, g)
        new = await channel.send(embed=embed, view=StudyView())
        async with store.lock:
            if g["panel"] != panel:
                return
            g["panel"]["message_id"] = new.id
            g["dashboard_hash"] = dashboard_hash(embed.description)
            store.save_now_locked()

        async with panel_lock(guild.id):
            conflict, protected = news_protection(guild.id, channel.id)
            if conflict or protected is None or g["panel"] != {"channel_id": channel_id, "message_id": new.id}:
                return

            def can_delete(message: discord.Message) -> bool:
                return (message.author.id == me.id and message.id != new.id
                        and message.created_at < cutoff and message.id not in protected
                        and known_study_message(message))

            await channel.purge(limit=None, before=cutoff, check=can_delete,
                                bulk=perms.manage_messages, reason="스터디 현황판 주간 초기화")
    except (discord.HTTPException, OSError) as exc:
        print(f"[PANEL {guild.id}] 주간 정리 실패 · {type(exc).__name__}")
        await update_dashboard(guild, g, force=True)


# ------------------------------------------------------------
# ✅ 권한 체크(관리자)
# ------------------------------------------------------------
def is_admin_member(member: discord.Member) -> bool:
    perms = member.guild_permissions
    return perms.administrator or perms.manage_guild


def is_admin_ctx(ctx: commands.Context) -> bool:
    return bool(ctx.guild and isinstance(ctx.author, discord.Member) and is_admin_member(ctx.author))


# ------------------------------------------------------------
# ✅ 채널 파서
# ------------------------------------------------------------
def resolve_text_channel(guild: discord.Guild, raw: str) -> Optional[discord.TextChannel]:
    raw = raw.strip()

    # <#id>
    if raw.startswith("<#") and raw.endswith(">"):
        cid = raw[2:-1]
        if cid.isdigit():
            ch = guild.get_channel(int(cid))
            return ch if isinstance(ch, discord.TextChannel) else None

    # 숫자 ID
    if raw.isdigit():
        ch = guild.get_channel(int(raw))
        return ch if isinstance(ch, discord.TextChannel) else None

    # 이름
    name = raw.lstrip("#")
    for ch in guild.text_channels:
        if ch.name == name:
            return ch

    return None


def resolve_voice_channel(guild: discord.Guild, raw: str) -> Optional[discord.VoiceChannel]:
    raw = raw.strip()
    if raw.startswith("<#") and raw.endswith(">"):
        cid = raw[2:-1]
        if cid.isdigit():
            ch = guild.get_channel(int(cid))
            return ch if isinstance(ch, discord.VoiceChannel) else None
    if raw.isdigit():
        ch = guild.get_channel(int(raw))
        return ch if isinstance(ch, discord.VoiceChannel) else None
    name = raw.lstrip("#")
    for ch in guild.voice_channels:
        if ch.name == name:
            return ch
    return None


def resolve_member_target(guild: discord.Guild, raw: str) -> Optional[discord.Member]:
    raw = raw.strip()
    if raw.startswith("<@") and raw.endswith(">"):
        uid = raw[2:-1].lstrip("!")
        if uid.isdigit():
            member = guild.get_member(int(uid))
            if member:
                return member
    if raw.isdigit():
        member = guild.get_member(int(raw))
        if member:
            return member

    lowered = raw.lower()
    for member in guild.members:
        if member.bot:
            continue
        names = [member.name, member.display_name, str(member)]
        if any(name.lower() == lowered for name in names):
            return member
    return None


def resolve_category_channel(guild: discord.Guild, raw: str) -> Optional[discord.CategoryChannel]:
    raw = raw.strip()
    if raw.isdigit():
        ch = guild.get_channel(int(raw))
        return ch if isinstance(ch, discord.CategoryChannel) else None
    lowered = raw.lower()
    for category in guild.categories:
        if category.name.lower() == lowered:
            return category
    return None


def get_settlement_channel(guild: discord.Guild, guild_data: Dict[str, Any]) -> Optional[discord.TextChannel]:
    # 1) 지정
    cid = guild_data.get("settlement_channel_id")
    if cid:
        ch = guild.get_channel(int(cid))
        if isinstance(ch, discord.TextChannel):
            return ch

    # 2) 패널 채널
    panel = guild_data.get("panel", {})
    if panel.get("channel_id"):
        ch = guild.get_channel(int(panel["channel_id"]))
        if isinstance(ch, discord.TextChannel):
            return ch

    # 출퇴근 전용 로그를 다른 알림의 대체 채널로 사용하지 않는다.
    if guild_data.get("log_channel_id"):
        return None

    # 설정된 채널이 없는 서버의 기존 기본값
    return guild.text_channels[0] if guild.text_channels else None


# ------------------------------------------------------------
# ✅ 주간정산 메시지 생성/실행
# ------------------------------------------------------------
def build_weekly_ranking_lines(guild_data: Dict[str, Any]) -> Tuple[str, Optional[str]]:
    users = list(guild_data.get("users", {}).values())
    users.sort(key=lambda u: int(u.get("weekly_total_sec", 0)), reverse=True)

    if not users or all(int(u.get("weekly_total_sec", 0)) == 0 for u in users):
        return ("이번 주 누적 기록이 없습니다. (초기화 완료)", None)

    top_sec = max(int(users[0].get("weekly_total_sec", 0)), 1)

    lines: List[str] = []
    rank = 1
    for u in users:
        sec = int(u.get("weekly_total_sec", 0))
        if sec <= 0:
            continue
        bar_len = max(int((sec / top_sec) * 20), 1)
        lines.append(f"{rank}등 {u.get('name','?')} {'■'*bar_len} ({sec/3600:.1f}시간)")
        rank += 1
        if rank > 20:
            break

    ranking_msg = "**📊 이번 주 스터디 랭킹**\n" + "\n".join(lines)
    reset_msg = "✅ 주간 정산이 완료되어 이번 주 누적 시간이 초기화되었습니다."
    return ranking_msg, reset_msg


def roll_active_sessions_into_weekly(guild_data: Dict[str, Any], now: datetime):
    """정산 직전에 진행 중인 세션을 이번 주 기록에 반영하고, 세션은 정산 시점부터 이어가게 한다."""
    now_iso = dt_to_iso(now)
    for u in guild_data.get("users", {}).values():
        if u.get("status") not in ("work", "break"):
            continue

        studied_sec = calc_effective_study_sec(u, now)
        break_sec = current_break_sec(u, now)
        today_s = now.date().isoformat()
        add_recorded_study_sec(u, today_s, studied_sec)
        add_recorded_break_sec(u, today_s, break_sec)
        u["weekly_total_sec"] = int(u.get("weekly_total_sec", 0)) + studied_sec
        u["start_time"] = now_iso
        u["total_break_today"] = 0

        if u.get("status") == "break":
            u["break_start"] = now_iso
        else:
            u["break_start"] = None


async def run_weekly_settlement(
    guild: discord.Guild,
    guild_data: Dict[str, Any],
    settlement_channel: Optional[discord.TextChannel]
):
    """정산 결과는 정산 채널에만 보내고 리플레이 기준점은 로컬에 저장한다."""
    now = now_kst()
    rollover_active_sessions(guild_data, now)
    roll_active_sessions_into_weekly(guild_data, now)

    # 정산 도중 들어온 새 주의 출퇴근이 이전 주에 합산되지 않도록 전송 전에 집계를 닫는다.
    ranking_msg, reset_msg = build_weekly_ranking_lines(guild_data)

    # 티어 횟수 기록 후 초기화
    for u in guild_data.get("users", {}).values():
        tier_key = tier_key_from_weekly(int(u.get("weekly_total_sec", 0)))
        counts = u.setdefault("tier_counts", {})
        for k in TIER_LABELS:
            counts.setdefault(k, 0)
        counts[tier_key] = int(counts.get(tier_key, 0)) + 1
        u["weekly_total_sec"] = 0
    guild_data["week_start"] = week_start_kst(now.date()).isoformat()

    guild_data["last_weekly_reset_log_id"] = discord.utils.time_snowflake(now)

    if settlement_channel:
        await send_to_channel(settlement_channel, "📌 **이번 주 종료!** 지금부터 주간정산을 시작합니다.")
        await send_to_channel(settlement_channel, ranking_msg)
        if reset_msg:
            await send_to_channel(settlement_channel, reset_msg)
    else:
        print(f"[STUDY {guild.id}] 정산 완료: 결과를 보낼 현황판 또는 정산 채널 없음")


# ------------------------------------------------------------
# ✅ 응답 후 작업(로그/대시보드) 분리
# ------------------------------------------------------------
def schedule_after_response(coro):
    try:
        asyncio.create_task(coro)
    except Exception:
        pass


async def safe_defer(interaction: discord.Interaction, *, ephemeral: bool = False, thinking: bool = False) -> bool:
    """
    ✅ Unknown interaction(10062) / already acknowledged(40060) 방어
    - 성공하면 True
    - 실패하면 False (이 경우 followup도 실패할 수 있어 그냥 종료하는 게 안전)
    """
    try:
        if not interaction.response.is_done():
            await interaction.response.defer(ephemeral=ephemeral, thinking=thinking)
        return True
    except discord.NotFound:
        return False
    except discord.HTTPException as e:
        # 이미 ack 된 경우(40060)는 True 취급하고 진행
        if getattr(e, "code", None) == 40060:
            return True
        return False


# ------------------------------------------------------------
# ✅ 버튼 UI(View) - persistent
# ------------------------------------------------------------
class StudyView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="▶ 출근", style=discord.ButtonStyle.success, custom_id="study:checkin")
    async def checkin(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not interaction.guild or not isinstance(interaction.user, discord.Member):
            return

        if not await safe_defer(interaction, ephemeral=True):
            return

        now = now_kst()
        log_text = None

        async with store.lock:
            g = ensure_guild(store.data, interaction.guild.id)
            ensure_week_current(g)
            u = ensure_user(g, interaction.user)

            if u.get("status") == "work":
                await interaction.followup.send("이미 출근(공부 중) 상태입니다.", ephemeral=True)
                return
            if u.get("status") == "break":
                await interaction.followup.send("현재 휴식 중입니다. 휴식/복귀로 복귀하거나 퇴근하세요.", ephemeral=True)
                return

            u["status"] = "work"
            u["start_time"] = dt_to_iso(now)
            u["break_start"] = None
            u["total_break_today"] = 0

            store.save_now_locked()

            log_text = make_log("checkin", interaction.user, now)

        await interaction.followup.send("✅ 출근 완료!", ephemeral=True)

        async def after():
            async with store.lock:
                g2 = ensure_guild(store.data, interaction.guild.id)
            if log_text:
                await send_log_text(interaction.guild, g2, log_text)
            await update_dashboard(interaction.guild, g2, last_actor=interaction.user, force=True)

        schedule_after_response(after())

    @discord.ui.button(label="⏸ 휴식/복귀", style=discord.ButtonStyle.secondary, custom_id="study:toggle_break")
    async def toggle_break(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not interaction.guild or not isinstance(interaction.user, discord.Member):
            return

        if not await safe_defer(interaction, ephemeral=True):
            return

        now = now_kst()
        alert = None

        async with store.lock:
            g = ensure_guild(store.data, interaction.guild.id)
            ensure_week_current(g)
            u = ensure_user(g, interaction.user)
            rollover_active_sessions(g, now)

            st = u.get("status", "off")
            if st == "off":
                await interaction.followup.send("출근 후에 사용할 수 있습니다. 먼저 [▶ 출근]을 눌러주세요.", ephemeral=True)
                return

            if st == "work":
                u["status"] = "break"
                u["break_start"] = dt_to_iso(now)
                g["break_alerts"].pop(str(interaction.user.id), None)
                store.save_now_locked()
                reply = "⏸ 휴식 시작!"
                alert = f"☕ {interaction.user.mention}님이 휴식을 시작했습니다."

            elif st == "break":
                bs = iso_to_dt(u.get("break_start"))
                delta = int((now - bs).total_seconds()) if bs else 0

                u["total_break_today"] = int(u.get("total_break_today", 0)) + max(delta, 0)
                u["status"] = "work"
                u["break_start"] = None
                store.save_now_locked()

                reply = f"▶ 복귀 완료! (휴식 {fmt_hhmm(delta)})"
                alert = f"▶ {interaction.user.mention}님이 {fmt_hhmm(delta)} 휴식 후 복귀했습니다."
            else:
                reply = "알 수 없는 상태입니다."

        await interaction.followup.send(reply, ephemeral=True)

        async def after():
            if alert:
                await send_alert_text(interaction.guild, g, alert)
            await update_dashboard(interaction.guild, g, last_actor=interaction.user, force=True)

        schedule_after_response(after())

    @discord.ui.button(label="⏹ 퇴근", style=discord.ButtonStyle.danger, custom_id="study:checkout")
    async def checkout(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not interaction.guild or not isinstance(interaction.user, discord.Member):
            return

        if not await safe_defer(interaction, thinking=True):
            return

        now = now_kst()
        studied_sec = 0
        tier = "⚪ 언랭"
        streak = 0
        weekly_total_after = 0
        log_text = None

        async with store.lock:
            g = ensure_guild(store.data, interaction.guild.id)
            ensure_week_current(g)
            u = ensure_user(g, interaction.user)
            rollover_active_sessions(g, now)

            st = u.get("status", "off")
            if st == "off":
                await interaction.followup.send("현재 대기 중입니다. 출근하지 않은 상태에서는 퇴근할 수 없습니다.", ephemeral=True)
                return

            # 휴식 중 퇴근: 휴식 반영
            if st == "break":
                bs = iso_to_dt(u.get("break_start"))
                if bs:
                    delta = int((now - bs).total_seconds())
                    u["total_break_today"] = int(u.get("total_break_today", 0)) + max(delta, 0)
                u["break_start"] = None

            studied_sec = calc_effective_study_sec(u, now)
            break_sec = current_break_sec(u, now)
            today_s = now.date().isoformat()
            add_recorded_study_sec(u, today_s, studied_sec)
            add_recorded_break_sec(u, today_s, break_sec)
            u["weekly_total_sec"] = int(u.get("weekly_total_sec", 0)) + studied_sec
            weekly_total_after = int(u.get("weekly_total_sec", 0))

            yday_s = (now.date() - timedelta(days=1)).isoformat()
            last = u.get("last_work_date")

            if last == yday_s:
                u["streak"] = int(u.get("streak", 0)) + 1
            elif last == today_s:
                u["streak"] = int(u.get("streak", 0))
            else:
                u["streak"] = 1

            u["last_work_date"] = today_s
            streak = int(u.get("streak", 0))
            u["best_streak"] = max(int(u.get("best_streak", 0)), streak)
            tier = tier_from_weekly(weekly_total_after)

            # 종료 처리
            u["status"] = "off"
            u["start_time"] = None
            u["break_start"] = None
            u["total_break_today"] = 0

            store.save_now_locked()

            log_text = make_log(
                "checkout",
                interaction.user,
                now,
                studied_sec=studied_sec,
                weekly_total_sec=weekly_total_after,
                streak=streak,
                tier=tier
            )

        # ✅ 이름(멘션) 포함 요청 반영
        msg = f"{interaction.user.mention} 수고하셨습니다! 오늘 {fmt_hhmm(studied_sec)} 공부함. (현재 티어: {tier} / 🔥 {streak}일 연속)"
        await interaction.followup.send(msg)

        async def after():
            async with store.lock:
                g2 = ensure_guild(store.data, interaction.guild.id)
            if log_text:
                await send_log_text(interaction.guild, g2, log_text)
            await update_dashboard(interaction.guild, g2, last_actor=interaction.user, force=True)

        schedule_after_response(after())

    @discord.ui.button(label="📌 오늘 요약", style=discord.ButtonStyle.secondary, custom_id="study:today_summary")
    async def today_summary(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not interaction.guild or not isinstance(interaction.user, discord.Member):
            return
        if not await safe_defer(interaction, ephemeral=True):
            return

        now = now_kst()
        async with store.lock:
            g = ensure_guild(store.data, interaction.guild.id)
            ensure_week_current(g)
            u = ensure_user(g, interaction.user)
            rollover_active_sessions(g, now)
            text = build_today_summary_text(u, interaction.user.display_name, now)
            store.save_now_locked()

        await interaction.followup.send(text, ephemeral=True)

    @discord.ui.button(label="📅 주간 정보", style=discord.ButtonStyle.secondary, custom_id="study:weekly_info")
    async def weekly_info(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not interaction.guild or not isinstance(interaction.user, discord.Member):
            return
        if not await safe_defer(interaction, ephemeral=True):
            return

        now = now_kst()
        async with store.lock:
            g = ensure_guild(store.data, interaction.guild.id)
            ensure_week_current(g)
            u = ensure_user(g, interaction.user)
            rollover_active_sessions(g, now)
            text = build_weekly_info_text(u, interaction.user.display_name, now)
            store.save_now_locked()

        await interaction.followup.send(text, ephemeral=True)

    @discord.ui.button(label="🏅 통합 정보", style=discord.ButtonStyle.secondary, custom_id="study:total_info")
    async def total_info(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not interaction.guild or not isinstance(interaction.user, discord.Member):
            return
        if not await safe_defer(interaction, ephemeral=True):
            return

        now = now_kst()
        async with store.lock:
            g = ensure_guild(store.data, interaction.guild.id)
            ensure_week_current(g)
            u = ensure_user(g, interaction.user)
            rollover_active_sessions(g, now)
            text = build_total_info_text(u, interaction.user.display_name, now)
            store.save_now_locked()

        await interaction.followup.send(text, ephemeral=True)


# ------------------------------------------------------------
# ✅ Koyeb Health Check 서버 (/health)
# - Discord 로그인보다 먼저 떠야 "Starting 고착"이 줄어듭니다.
# ------------------------------------------------------------
async def health_check(request: web.Request):
    return web.Response(text="OK", status=200)


async def start_web_server():
    app = web.Application()
    app.router.add_get("/health", health_check)

    runner = web.AppRunner(app)
    await runner.setup()

    port = int(os.getenv("PORT", "8000"))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    print(f"[BOOT {BOOT_ID}] ✅ Health server listening on 0.0.0.0:{port}/health")


async def ping_self():
    """
    KOYEB_URL=https://xxxx.koyeb.app/health
    - Free 수면을 100% 막아주진 못하지만, 재시작/라우팅 유지에 도움 되는 경우가 많습니다.
    """
    await bot.wait_until_ready()

    url = os.getenv("KOYEB_URL", "").strip()
    if not url:
        print(f"[BOOT {BOOT_ID}] ⚠ KOYEB_URL 미설정: self ping 비활성")
        return

    global http_session
    if http_session is None or http_session.closed:
        http_session = aiohttp.ClientSession()

    ok = 0
    fail = 0

    while not bot.is_closed():
        try:
            async with http_session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as r:
                _ = await r.text()
            ok += 1
        except Exception:
            fail += 1

        # 너무 시끄럽지 않게 20회마다만 출력
        if (ok + fail) % 20 == 0:
            print(f"[BOOT {BOOT_ID}] [PING] ok={ok} fail={fail} url={url}")

        await asyncio.sleep(180)


# ------------------------------------------------------------
# ✅ Bot 클래스(핵심: setup_hook에서 선기동)
# ------------------------------------------------------------
class MyBot(commands.Bot):
    async def setup_hook(self):
        # 1) 파일 로드(가장 먼저)
        if await seed_missing_file(self, store.path, os.getenv("STUDY_RESTORE_MESSAGE", "")):
            print("[DATA] 기존 공부 백업을 새 저장소에 복구했습니다.")
        await store.load_once()

        # 2) persistent view 등록
        self.add_view(StudyView())

        # 3) 자동 태스크 시작
        if not auto_dashboard_refresh.is_running():
            auto_dashboard_refresh.start()
        if not auto_weekly_settlement.is_running():
            auto_weekly_settlement.start()
        if not study_safety_alerts.is_running():
            study_safety_alerts.start()

        # 4) 뉴스는 별도 저장소와 세션을 사용하며 기본값은 비활성
        news = self.get_cog("NewsCog")
        if news is None:
            news = NewsCog(self, now_kst, is_admin_ctx, panel_for=panel_channel_id)
            await self.add_cog(news)
        if news.live() and not news.poll.is_running():
            news.poll.start()

        # 5) self ping
        self.loop.create_task(ping_self())

        print(f"[BOOT {BOOT_ID}] ✅ setup_hook 완료")


bot = MyBot(command_prefix="!", intents=INTENTS)


# ------------------------------------------------------------
# ✅ 명령어: !설치 (현황판)
# ------------------------------------------------------------
@bot.command(name="설치")
async def install_panel(ctx: commands.Context):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    async with panel_lock(ctx.guild.id):
        if news_protection(ctx.guild.id, ctx.channel.id)[0]:
            await notify_panel_conflict(ctx)
            return
        await install_study_panel(ctx)


async def install_study_panel(ctx):
    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        ensure_week_current(g)

        # 이미 등록된 패널이 살아있으면 그대로 사용
        old = await fetch_panel_message(ctx.guild, g)
        if old:
            try:
                await ctx.send("이미 이 서버에 현황판이 설치되어 있습니다. (기존 메시지를 사용 중)")
            except Exception:
                pass
            return

        embed = build_dashboard_embed(ctx.guild, g)

        try:
            msg = await ctx.send(embed=embed, view=StudyView())
        except discord.Forbidden:
            try:
                await ctx.send("봇에 메시지/임베드/버튼 권한이 없습니다. 채널 권한을 확인해 주세요.")
            except Exception:
                pass
            return

        g["panel"]["channel_id"] = msg.channel.id
        g["panel"]["message_id"] = msg.id
        g["dashboard_hash"] = dashboard_hash(build_dashboard_text(g))

        store.save_now_locked()

    try:
        await ctx.send("✅ 스터디 현황판을 설치했습니다!")
    except Exception:
        pass


# ------------------------------------------------------------
# ✅ 명령어: !패널복구
# - “현재 채널의 마지막 봇 메시지 중 현황판을 찾아서 panel.message_id 재등록”
# ------------------------------------------------------------
@bot.command(name="패널복구")
async def recover_panel(ctx: commands.Context):
    if not ctx.guild or not isinstance(ctx.channel, discord.TextChannel):
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    async with panel_lock(ctx.guild.id):
        conflict, protected = news_protection(ctx.guild.id, ctx.channel.id)
        if conflict or protected is None:
            await notify_panel_conflict(ctx)
            return
        await recover_study_panel(ctx, protected)


async def recover_study_panel(ctx, protected):
    target: Optional[discord.Message] = None

    # 최근 메시지에서 봇이 보낸 "📅 스터디 현황판" 임베드를 찾음
    async for msg in ctx.channel.history(limit=100):
        if msg.author.id != bot.user.id:
            continue
        if not msg.embeds or msg.id in protected or not known_study_message(msg):
            continue
        emb = msg.embeds[0]
        if (emb.title or "") == "📅 스터디 현황판":
            target = msg
            break

    if not target:
        await ctx.send("현재 채널에서 현황판 메시지를 찾지 못했습니다. `!설치`로 다시 설치하세요.")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        g["panel"]["channel_id"] = target.channel.id
        g["panel"]["message_id"] = target.id
        # 해시 갱신 및 저장
        g["dashboard_hash"] = None
        store.save_now_locked()

    await ctx.send(f"✅ 패널 복구 완료: 메시지 ID `{target.id}` 재등록")
    # 즉시 갱신
    async with store.lock:
        g2 = ensure_guild(store.data, ctx.guild.id)
    await update_dashboard(ctx.guild, g2, last_actor=None, force=True)


# ------------------------------------------------------------
# ✅ 로그/정산 채널 설정
# ------------------------------------------------------------
@bot.command(name="로그채널설정")
async def set_log_channel(ctx: commands.Context, channel_arg: str):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    ch = resolve_text_channel(ctx.guild, channel_arg)
    if not ch:
        await ctx.send("채널을 찾지 못했습니다. `!로그채널설정 #채널`처럼 채널 멘션으로 입력해 주세요.")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        g["log_channel_id"] = ch.id
        store.save_now_locked()

    await ctx.send(f"✅ 로그 채널이 설정되었습니다: {ch.mention}\n출근과 퇴근만 기록합니다.")


@bot.command(name="정산채널설정")
async def set_settlement_channel(ctx: commands.Context, channel_arg: str):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    ch = resolve_text_channel(ctx.guild, channel_arg)
    if not ch:
        await ctx.send("채널을 찾지 못했습니다. `!정산채널설정 #채널`처럼 채널 멘션으로 입력해 주세요.")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        g["settlement_channel_id"] = ch.id
        store.save_now_locked()

    await ctx.send(f"✅ 자동 주간정산 채널이 설정되었습니다: {ch.mention}\n(월요일 00:00 KST에 이 채널로 자동 출력)")


# ------------------------------------------------------------
# ✅ 음성방 텍스트 알림 설정/호출
# ------------------------------------------------------------
@bot.command(name="음성알림방설정")
async def set_voice_alert_channel(ctx: commands.Context, *, channel_arg: str):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    ch = resolve_voice_channel(ctx.guild, channel_arg)
    if not ch:
        await ctx.send("음성채널을 찾지 못했습니다. 음성채널명 또는 채널 멘션으로 입력해주세요.")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        ids = g.setdefault("monitored_voice_channel_ids", [])
        if ch.id not in ids:
            ids.append(ch.id)
        store.save_now_locked()

    await ctx.send(f"✅ 음성방 알림 대상에 추가했습니다: **{ch.name}**")


@bot.command(name="음성알림방해제")
async def unset_voice_alert_channel(ctx: commands.Context, *, channel_arg: str):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    ch = resolve_voice_channel(ctx.guild, channel_arg)
    if not ch:
        await ctx.send("음성채널을 찾지 못했습니다.")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        ids = g.setdefault("monitored_voice_channel_ids", [])
        g["monitored_voice_channel_ids"] = [cid for cid in ids if int(cid) != ch.id]
        store.save_now_locked()

    await ctx.send(f"✅ 음성방 알림 대상에서 제거했습니다: **{ch.name}**")


@bot.command(name="음성알림전체설정")
async def set_all_voice_alert_channels(ctx: commands.Context):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        g["monitored_voice_channel_ids"] = [ch.id for ch in ctx.guild.voice_channels]
        count = len(g["monitored_voice_channel_ids"])
        store.save_now_locked()

    await ctx.send(f"✅ 서버의 모든 음성채널 {count}개를 알림 대상으로 등록했습니다.")


@bot.command(name="음성알림카테고리설정")
async def set_category_voice_alert_channels(ctx: commands.Context, *, category_arg: str):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    category = resolve_category_channel(ctx.guild, category_arg)
    if not category:
        await ctx.send("카테고리를 찾지 못했습니다. 카테고리명 또는 카테고리 ID로 입력해주세요.")
        return

    channels = [ch for ch in category.channels if isinstance(ch, discord.VoiceChannel)]
    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        ids = {int(cid) for cid in g.setdefault("monitored_voice_channel_ids", [])}
        before_count = len(ids)
        ids.update(ch.id for ch in channels)
        g["monitored_voice_channel_ids"] = list(ids)
        added = len(ids) - before_count
        store.save_now_locked()

    await ctx.send(f"✅ **{category.name}** 카테고리의 음성채널 {len(channels)}개를 확인했고, 새로 {added}개를 등록했습니다.")


@bot.command(name="음성알림목록")
async def list_voice_alert_channels(ctx: commands.Context):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        ids = [int(cid) for cid in g.get("monitored_voice_channel_ids", [])]

    channels = []
    missing = 0
    for cid in ids:
        ch = ctx.guild.get_channel(cid)
        if isinstance(ch, discord.VoiceChannel):
            channels.append(f"- {ch.name} ({ch.id})")
        else:
            missing += 1

    if not channels:
        text = "등록된 음성 알림 채널이 없습니다."
    else:
        text = "**등록된 음성 알림 채널**\n" + "\n".join(channels[:50])
        if len(channels) > 50:
            text += f"\n...외 {len(channels) - 50}개"
        if missing:
            text += f"\n삭제되었거나 찾을 수 없는 채널 {missing}개가 설정에 남아 있습니다."

    await ctx.send(text)


@bot.command(name="호출")
async def call_voice_room(ctx: commands.Context, *, target_arg: str):
    if not ctx.guild or not isinstance(ctx.author, discord.Member):
        return

    member_target = resolve_member_target(ctx.guild, target_arg)
    channel_target = resolve_voice_channel(ctx.guild, target_arg) if not member_target else None
    if not member_target and not channel_target:
        await ctx.send("호출할 대상을 찾지 못했습니다. 유저 멘션, 유저명, 음성채널명 중 하나로 입력해주세요.")
        return

    now = now_kst()
    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        last = iso_to_dt(g.get("call_alert_last_at"))
        if last and (now - last).total_seconds() < 300:
            remain = 300 - int((now - last).total_seconds())
            await ctx.send(f"호출은 5분마다 사용할 수 있습니다. {remain // 60}분 {remain % 60}초 뒤에 다시 시도해주세요.")
            return
        g["call_alert_last_at"] = dt_to_iso(now)
        store.save_now_locked()

    source = ctx.author.voice.channel.name if ctx.author.voice and ctx.author.voice.channel else ctx.channel.name
    if member_target:
        target_place = member_target.voice.channel.name if member_target.voice and member_target.voice.channel else "현재 음성채널 없음"
        content = f"📣 **개인 호출**: **{source}**에서 {member_target.mention}님을 호출했습니다."
        content += f"\n대상 위치: **{target_place}**"
    else:
        mentions = " ".join(m.mention for m in channel_target.members if not m.bot)
        content = f"📣 **방 호출**: **{source}**에서 **{channel_target.name}** 방을 호출했습니다."
        if mentions:
            content += f"\n{mentions}"

    async with store.lock:
        g2 = ensure_guild(store.data, ctx.guild.id)
    await send_alert_text(ctx.guild, g2, content)
    await ctx.send("✅ 호출 알림을 보냈습니다.")


# ------------------------------------------------------------
# ✅ 관리자 명령: !시간정정 @유저 [시간]
# ------------------------------------------------------------
@bot.command(name="시간정정")
async def adjust_time(ctx: commands.Context, member: discord.Member, hours: str):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    try:
        h = float(hours)
    except ValueError:
        await ctx.send("시간은 숫자로 입력해주세요. 예) 2, -1.5")
        return

    delta_sec = int(h * 3600)

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        ensure_week_current(g)
        u = ensure_user(g, member)

        u["weekly_total_sec"] = max(int(u.get("weekly_total_sec", 0)) + delta_sec, 0)
        store.save_now_locked()
        current = fmt_hhmm(int(u.get("weekly_total_sec", 0)))

    await ctx.send(
        f"✅ 시간 정정 완료: {member.display_name} / {fmt_hhmm(abs(delta_sec))} ({'추가' if delta_sec >= 0 else '차감'})\n"
        f"현재 주간 누적: {current}"
    )

    # 대시보드 갱신
    async with store.lock:
        g2 = ensure_guild(store.data, ctx.guild.id)
    await update_dashboard(ctx.guild, g2, last_actor=ctx.author if isinstance(ctx.author, discord.Member) else None, force=True)


# ------------------------------------------------------------
# ✅ 관리자 명령: !주간정산 (수동)
# ------------------------------------------------------------
@bot.command(name="주간정산")
async def weekly_settlement_cmd(ctx: commands.Context):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        ch = get_settlement_channel(ctx.guild, g)

    if not ch:
        await ctx.send("정산 메시지를 보낼 채널을 찾지 못했습니다.")
        return

    await ctx.send("📌 수동 주간정산을 시작합니다...")

    async with store.lock:
        g_live = ensure_guild(store.data, ctx.guild.id)
    await run_weekly_settlement(ctx.guild, g_live, ch)

    async with store.lock:
        g_save = ensure_guild(store.data, ctx.guild.id)
        g_save["last_settlement_week_start"] = g_save.get("week_start")
        store.save_now_locked()

    async with store.lock:
        g2 = ensure_guild(store.data, ctx.guild.id)
    await update_dashboard(ctx.guild, g2, last_actor=ctx.author if isinstance(ctx.author, discord.Member) else None, force=True)



# ------------------------------------------------------------
# ✅ 공부 데이터 백업/초기화/세부 수정
# ------------------------------------------------------------
@bot.command(name="공부데이터백업")
async def backup_study_data(ctx: commands.Context):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return
    if not os.path.exists(DATA_FILE):
        await ctx.send("백업할 데이터 파일이 아직 없습니다.")
        return

    # Do not include other servers in the requesting guild's attachment.
    async with store.lock:
        gid = str(ctx.guild.id)
        guild = store.data["guilds"].get(gid)
        snapshot = json.dumps({"version": 2, "guilds": {gid: guild}},
                              ensure_ascii=False, indent=2).encode("utf-8") if guild else None
    if not snapshot:
        await ctx.send("이 서버에 백업할 공부 데이터가 없습니다.")
        return
    await ctx.send("📦 이 서버의 공부 데이터 백업입니다.", file=discord.File(BytesIO(snapshot), filename=FILE_NAME))


@bot.command(name="공부데이터복구")
async def restore_study_data(ctx: commands.Context, url: str = "", confirm: str = ""):
    if not ctx.guild or not is_admin_ctx(ctx):
        return
    gid = ctx.guild.id
    try:
        data = await read_backup(ctx.bot, url, only_guild=gid)
        restored = data["guilds"][str(gid)]
        if confirm != "확인":
            result = (f"백업 검증 완료 · 이 서버 {len(restored['users'])}명 · 아직 복구하지 않았어요. "
                      "빈 서버에 복구하려면 같은 명령 끝에 확인을 붙여 주세요.")
        else:
            async with panel_lock(gid):
                async with store.lock:
                    if not is_admin_ctx(ctx):
                        return
                    current = store.data["guilds"].get(str(gid))
                    empty = ensure_guild({"guilds": {}}, gid)
                    if current and any(value != empty.get(k) for k, value in current.items()
                                       if k not in ("week_start", "dashboard_hash")):
                        raise BackupError("이미 공부 기록이나 채널 설정이 있어 복구를 중지했어요.")
                    target = restored["panel"].get("channel_id")
                    if target and news_protection(gid, target)[0]:
                        raise BackupError("백업의 현황판과 뉴스 채널이 겹쳐 복구를 중지했어요.")
                    store.data["guilds"][str(gid)] = restored
                    try:
                        store.save_now_locked()
                    except Exception:
                        if current is not None:
                            store.data["guilds"][str(gid)] = current
                        else:
                            del store.data["guilds"][str(gid)]
                        raise BackupError("파일 저장 실패 · 복구를 취소했어요.") from None
            result = f"공부 데이터 복구 완료 · 이 서버 {len(restored['users'])}명"
    except BackupError as exc:
        result = str(exc)
    with suppress(discord.HTTPException):
        await ctx.author.send(result, allowed_mentions=discord.AllowedMentions.none())


@bot.command(name="공부데이터초기화")
async def reset_study_data(ctx: commands.Context, confirm: str = ""):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return
    if confirm != "확인":
        await ctx.send("정말 초기화하려면 !공부데이터초기화 확인 을 입력해주세요. 서버 설정은 유지하고 공부 기록만 초기화합니다.")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        for u in g.get("users", {}).values():
            reset_user_study_data(u)
        g["week_start"] = week_start_kst(now_kst().date()).isoformat()
        g["last_settlement_week_start"] = None
        g["dashboard_hash"] = None
        g["break_alerts"] = {}
        g["long_session_alerts"] = {}
        g["midnight_alerts"] = {}
        store.save_now_locked()

    async with store.lock:
        g2 = ensure_guild(store.data, ctx.guild.id)
    await update_dashboard(ctx.guild, g2, last_actor=ctx.author if isinstance(ctx.author, discord.Member) else None, force=True)
    await ctx.send("✅ 공부 데이터가 초기화되었습니다. 현황판/로그/정산/음성 알림 설정은 유지했습니다.")


@bot.command(name="유저기록보기")
async def show_user_record(ctx: commands.Context, member: discord.Member):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    now = now_kst()
    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        u = ensure_user(g, member)
        rollover_active_sessions(g, now)
        weekly_text = build_weekly_info_text(u, member.display_name, now)
        total_text = build_total_info_text(u, member.display_name, now)
        today_text = build_today_summary_text(u, member.display_name, now)
        store.save_now_locked()

    await ctx.send(f"{today_text}\n\n{weekly_text}\n\n{total_text}")


@bot.command(name="기록수정")
async def edit_study_record(ctx: commands.Context, member: discord.Member, day: str, hours: str):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    d = parse_date_arg(day)
    sec = parse_hours_arg(hours)
    if not d or sec is None or sec < 0:
        await ctx.send("사용법: !기록수정 @유저 YYYY-MM-DD 시간  예) !기록수정 @홍길동 2026-07-02 3.5")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        u = ensure_user(g, member)
        u.setdefault("daily_sec", {})[d.isoformat()] = sec
        recompute_lifetime_total(u)
        recompute_weekly_total(u, now_kst())
        store.save_now_locked()
        current = fmt_hhmm(sec)

    await ctx.send(f"✅ 공부 기록 수정 완료: {member.display_name} / {d.isoformat()} / {current}")


@bot.command(name="휴식수정")
async def edit_break_record(ctx: commands.Context, member: discord.Member, day: str, hours: str):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return

    d = parse_date_arg(day)
    sec = parse_hours_arg(hours)
    if not d or sec is None or sec < 0:
        await ctx.send("사용법: !휴식수정 @유저 YYYY-MM-DD 시간  예) !휴식수정 @홍길동 2026-07-02 0.5")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        u = ensure_user(g, member)
        u.setdefault("daily_break_sec", {})[d.isoformat()] = sec
        store.save_now_locked()
        current = fmt_hhmm(sec)

    await ctx.send(f"✅ 휴식 기록 수정 완료: {member.display_name} / {d.isoformat()} / {current}")


@bot.command(name="연속수정")
async def edit_streak(ctx: commands.Context, member: discord.Member, days: int):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return
    if days < 0:
        await ctx.send("일수는 0 이상이어야 합니다.")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        u = ensure_user(g, member)
        u["streak"] = days
        u["best_streak"] = max(int(u.get("best_streak", 0)), days)
        store.save_now_locked()

    await ctx.send(f"✅ 연속 출근 수정 완료: {member.display_name} / {days}일")


@bot.command(name="최고연속수정")
async def edit_best_streak(ctx: commands.Context, member: discord.Member, days: int):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return
    if days < 0:
        await ctx.send("일수는 0 이상이어야 합니다.")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        u = ensure_user(g, member)
        u["best_streak"] = days
        store.save_now_locked()

    await ctx.send(f"✅ 최고 연속 출근 수정 완료: {member.display_name} / {days}일")


@bot.command(name="티어횟수수정")
async def edit_tier_count(ctx: commands.Context, member: discord.Member, tier: str, count: int):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return
    key = tier_key_from_arg(tier)
    if not key or count < 0:
        await ctx.send("사용법: !티어횟수수정 @유저 티어 횟수  티어: 언랭/브론즈/실버/골드/다이아/챌린저")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        u = ensure_user(g, member)
        counts = u.setdefault("tier_counts", {})
        for k in TIER_LABELS:
            counts.setdefault(k, 0)
        counts[key] = count
        store.save_now_locked()

    await ctx.send(f"✅ 티어 횟수 수정 완료: {member.display_name} / {TIER_LABELS[key]} {count}회")


# ------------------------------------------------------------
# 출퇴근 로그 복구. Discord 기록을 모두 읽을 때까지 실제 공부 데이터는 변경하지 않는다.
# ------------------------------------------------------------
class StudyReplay:
    def __init__(self, now: datetime, reset_id: Optional[int]):
        self.now = now
        self.week_start = datetime.combine(week_start_kst(now.date()), time.min, tzinfo=KST)
        self.reset_id = reset_id or 0
        self.data = {"users": {}}
        self.sessions = {}
        self.scanned = self.skipped = self.checkouts = 0
        self.first_day = self.last_day = None

    def read(self, message: discord.Message, bot_id: int):
        self.scanned += 1
        if message.author.id != bot_id or message.webhook_id is not None:
            return
        evt = parse_log_line(message.content.strip())
        if not evt:
            return

        action = evt["action"]
        uid = evt.get("uid", "")
        ts = iso_to_dt(evt.get("ts"))
        if not ts or ts > self.now:
            self.skipped += 1
            return
        if action == "weekly_reset" and uid in ("SYSTEM", "0"):
            if message.id > self.reset_id:
                self.reset_id = message.id
                self.sessions.clear()
                for u in self.data["users"].values():
                    u["weekly_total_sec"] = 0
            return
        if not re.fullmatch(r"[1-9][0-9]{0,19}", uid):
            self.skipped += 1
            return

        if action == "checkin":
            self.sessions[uid] = dict(name=evt.get("name") or uid, id=message.id,
                                      status="work", start_time=dt_to_iso(ts),
                                      break_start=None, total_break_today=0)
            return

        if action in ("break_start", "break_end"):
            u = self.sessions.get(uid)
            if u and action == "break_start" and u["status"] == "work":
                u.update(status="break", break_start=dt_to_iso(ts))
            elif u and action == "break_end" and u["status"] == "break":
                u.update(total_break_today=current_break_sec(u, ts), status="work", break_start=None)
            return

        if action != "checkout":
            return
        session = self.sessions.pop(uid, None)
        raw = evt.get("studied_sec", "")
        if not re.fullmatch(r"[0-9]{1,10}(?:\.0+)?", raw):
            self.skipped += 1
            return
        seconds = int(raw.split(".")[0])
        day = ts.date().isoformat()
        u = ensure_user_by_id(self.data, uid, evt.get("name") or uid)
        add_recorded_study_sec(u, day, seconds)
        if session and iso_to_dt(session["start_time"]).date() == ts.date():
            add_recorded_break_sec(u, day, current_break_sec(session, ts))
        if ts >= self.week_start and message.id > self.reset_id:
            u["weekly_total_sec"] += seconds

        streak = evt.get("streak", "")
        if re.fullmatch(r"[0-9]{1,8}", streak):
            u["streak"] = int(streak)
        elif u["last_work_date"] != day:
            yesterday = (ts.date() - timedelta(days=1)).isoformat()
            u["streak"] = u["streak"] + 1 if u["last_work_date"] == yesterday else 1
        u["best_streak"] = max(u["best_streak"], u["streak"])
        u["last_work_date"] = day
        self.checkouts += 1
        self.first_day = min(self.first_day or day, day)
        self.last_day = max(self.last_day or day, day)

    def finish(self):
        # 오래된 퇴근 누락을 여러 날 이어진 세션으로 복원하지 않는다.
        for uid, session in self.sessions.items():
            if session["id"] > self.reset_id and iso_to_dt(session["start_time"]).date() == self.now.date():
                u = ensure_user_by_id(self.data, uid, session["name"])
                for field in ("status", "start_time", "break_start", "total_break_today"):
                    u[field] = session[field]

    def merge(self, users: dict):
        # 배포 후 새로 저장한 기록과 로그에 동시에 있는 세션을 두 번 더하지 않는다.
        target = {"users": users}
        for uid, recovered in self.data["users"].items():
            name = users.get(uid, {}).get("name") or recovered["name"]
            u = ensure_user_by_id(target, uid, name)
            for field in ("daily_sec", "daily_break_sec"):
                for day, seconds in recovered[field].items():
                    u[field][day] = max(int(u[field].get(day, 0)), seconds)

            last = recovered["last_work_date"]
            if last:
                recompute_lifetime_total(u)
                if last >= self.week_start.date().isoformat():
                    # 수동 정산 전 기록은 일별/누적에는 남기고 새 랭킹에서 제외한다.
                    if self.reset_id > discord.utils.time_snowflake(self.week_start):
                        u["weekly_total_sec"] = recovered["weekly_total_sec"]
                    else:
                        recompute_weekly_total(u, self.now)
                if last >= (u.get("last_work_date") or ""):
                    u.update(last_work_date=last, streak=recovered["streak"])
                u["best_streak"] = max(u["best_streak"], recovered["best_streak"])

            if u["status"] == "off" and recovered["status"] != "off":
                for field in ("status", "start_time", "break_start", "total_break_today"):
                    u[field] = recovered[field]


@bot.command(name="리플레이")
async def replay_from_logs(ctx: commands.Context, scope: str = ""):
    if not ctx.guild:
        return
    if not is_admin_ctx(ctx):
        await ctx.send("이 명령어는 관리자만 사용할 수 있습니다.")
        return
    if scope not in ("", "전체"):
        await ctx.send("이번 주는 `!리플레이`, 모든 기간은 `!리플레이 전체`를 사용하세요.")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        log_id = g.get("log_channel_id")
        reset_id = g.get("last_weekly_reset_log_id")
        original = deepcopy(g["users"])

    if not log_id:
        await ctx.send("먼저 `!로그채널설정 #채널`로 기존 출퇴근 로그 채널을 지정해 주세요.")
        return
    log_ch = ctx.guild.get_channel(int(log_id))
    if not isinstance(log_ch, discord.TextChannel):
        await ctx.send("로그 채널을 찾지 못했습니다. 채널 설정과 접근 권한을 확인해 주세요.")
        return

    replay = StudyReplay(now_kst(), reset_id)
    after = None if scope == "전체" else discord.Object(id=discord.utils.time_snowflake(replay.week_start))
    try:
        async for msg in log_ch.history(limit=None, oldest_first=True, after=after, before=ctx.message):
            replay.read(msg, ctx.guild.me.id)
    except (discord.HTTPException, aiohttp.ClientError, OSError):
        await ctx.send("기록을 끝까지 읽지 못해 복구하지 않았습니다. 로그 채널 보기·메시지 기록 읽기 권한과 연결 상태를 확인하세요.")
        return

    replay.finish()
    count = len(replay.data["users"])
    if not count:
        hint = "이전 주까지 읽으려면 `!리플레이 전체`를 사용하세요." if not scope else "로그 채널과 메시지 기록 읽기 권한을 확인하세요."
        await ctx.send(f"{replay.scanned}건을 읽었지만 이 봇의 복구 가능한 [STUDYLOG] 기록이 없습니다. "
                       f"기존 데이터는 유지했습니다. {hint}")
        return

    async with store.lock:
        g = ensure_guild(store.data, ctx.guild.id)
        if (g["users"] != original or g.get("log_channel_id") != log_id
                or g.get("last_weekly_reset_log_id") != reset_id or now_kst().date() != replay.now.date()):
            result = "복구 중 기록이나 설정이 변경돼 저장하지 않았습니다. 다시 실행해 주세요."
        else:
            replay.merge(original)
            previous = g["users"]
            g["users"] = original
            g["last_weekly_reset_log_id"] = replay.reset_id or None
            try:
                store.save_now_locked()
            except OSError:
                g["users"] = previous
                g["last_weekly_reset_log_id"] = reset_id
                result = "파일 저장에 실패해 복구를 취소했습니다. 기존 기록은 유지했습니다."
            else:
                result = None

    if result:
        await ctx.send(result)
        return
    await update_dashboard(ctx.guild, g, force=True)
    period = f"{replay.first_day} ~ {replay.last_day}" if replay.checkouts else "오늘 진행 중인 세션만 복구"
    await ctx.send(f"✅ 리플레이 완료 · {period}\n메시지 {replay.scanned}건 · 사용자 {count}명 · "
                   f"퇴근 {replay.checkouts}건 · 형식 오류 {replay.skipped}건\n"
                   "개인 기록은 `!유저기록보기 @유저`로 확인하세요.")


# ------------------------------------------------------------
# ✅ 음성방 입장/깜빡/휴식 과다 알림
# ------------------------------------------------------------
async def delayed_checkin_reminder(guild_id: int, member_id: int, channel_id: int):
    await asyncio.sleep(300)
    guild = bot.get_guild(guild_id)
    if not guild:
        return
    member = guild.get_member(member_id)
    if not member or member.bot:
        return
    if not member.voice or not member.voice.channel or member.voice.channel.id != channel_id:
        return

    async with store.lock:
        g = ensure_guild(store.data, guild.id)
        u = ensure_user(g, member)
        if u.get("status") in ("work", "break"):
            return

    channel_name = member.voice.channel.name
    await send_alert_text(guild, g, f"⏰ {member.mention}님, **{channel_name}**에 들어와 있지만 아직 출근하지 않았습니다. 현황판에서 [▶ 출근]을 눌러주세요.")


@bot.event
async def on_voice_state_update(member: discord.Member, before: discord.VoiceState, after: discord.VoiceState):
    if member.bot or not member.guild:
        return
    if before.channel == after.channel or not after.channel:
        return

    async with store.lock:
        g = ensure_guild(store.data, member.guild.id)
        monitored = {int(cid) for cid in g.get("monitored_voice_channel_ids", [])}

    if after.channel.id not in monitored:
        return

    await send_alert_text(member.guild, g, f"🔔 **{after.channel.name}** 방에 {member.mention}님이 들어왔습니다.")
    schedule_after_response(delayed_checkin_reminder(member.guild.id, member.id, after.channel.id))


@tasks.loop(seconds=300)
async def study_safety_alerts():
    if not bot.is_ready():
        return

    now = now_kst()
    for guild in bot.guilds:
        alerts: List[str] = []
        async with store.lock:
            g = ensure_guild(store.data, guild.id)
            rollover_active_sessions(g, now)
            break_alerts = g.setdefault("break_alerts", {})
            long_alerts = g.setdefault("long_session_alerts", {})
            midnight_alerts = g.setdefault("midnight_alerts", {})

            for uid, u in g.get("users", {}).items():
                status = u.get("status", "off")
                mention = f"<@{uid}>"

                if status == "break":
                    bs = iso_to_dt(u.get("break_start"))
                    if bs:
                        mins = int((now - bs).total_seconds() // 60)
                        level = 60 if mins >= 60 else 30 if mins >= 30 else 0
                        prev = int(break_alerts.get(uid, 0))
                        if level and level > prev:
                            break_alerts[uid] = level
                            alerts.append(f"☕ {mention}님이 {mins}분째 휴식 중입니다.")
                else:
                    break_alerts.pop(uid, None)

                if status in ("work", "break"):
                    start = iso_to_dt(u.get("start_time"))
                    if start:
                        active_hours = (now - start).total_seconds() / 3600
                        if active_hours >= 12 and long_alerts.get(uid) != u.get("start_time"):
                            long_alerts[uid] = u.get("start_time")
                            alerts.append(f"⏹ {mention}님, 세션이 12시간 이상 이어지고 있습니다. 퇴근을 깜빡한 것은 아닌지 확인해주세요.")

                    today_s = now.date().isoformat()
                    if now.hour == 23 and now.minute >= 50 and midnight_alerts.get(uid) != today_s:
                        midnight_alerts[uid] = today_s
                        alerts.append(f"🌙 {mention}님, 곧 하루가 넘어갑니다. 계속 공부 중이면 기록은 자동으로 내일 세션으로 이어집니다.")
                else:
                    long_alerts.pop(uid, None)

            store.save_now_locked()

        for content in alerts:
            async with store.lock:
                g2 = ensure_guild(store.data, guild.id)
            await send_alert_text(guild, g2, content)


# ------------------------------------------------------------
# ✅ 자동 주간정산: 월요일 00:00(KST)
# ------------------------------------------------------------
@tasks.loop(time=time(hour=0, minute=0, tzinfo=KST))
async def auto_weekly_settlement():
    if not bot.is_ready():
        return
    # 월요일 00:00에 지난주를 닫고 새 주를 시작
    now = now_kst()
    if now.weekday() != 0:
        return

    cutoff = datetime.combine(now.date(), time.min, tzinfo=KST)
    panels = []
    for guild in bot.guilds:
        async with store.lock:
            g = ensure_guild(store.data, guild.id)
            if g.get("last_settlement_week_start") == now.date().isoformat():
                continue

            ch = get_settlement_channel(guild, g)
            if not ch and not g.get("log_channel_id"):
                continue

        # 로그 채널만 있는 서버도 주간 집계는 닫되 로그에 정산 글을 남기지 않는다.
        await run_weekly_settlement(guild, g, ch)

        async with store.lock:
            g["last_settlement_week_start"] = g.get("week_start")
            store.save_now_locked()
        panels.append((guild, g))

    # 오래된 메시지 삭제가 다른 서버의 정산을 지연시키지 않게 한다.
    for guild, g in panels:
        await refresh_weekly_panel(guild, g, cutoff)


# ------------------------------------------------------------
# ✅ 현황판 조건부 갱신: 활동 있으면 1분, 없으면 5분
# ------------------------------------------------------------
@tasks.loop(seconds=60)
async def auto_dashboard_refresh():
    if not bot.is_ready():
        return

    # 1) 활동 여부 판단(락 짧게)
    async with store.lock:
        any_active = False
        for guild in bot.guilds:
            g = ensure_guild(store.data, guild.id)
            ensure_week_current(g)
            if has_any_activity(g):
                any_active = True

    # 2) 길드별 대시보드 갱신
    for guild in bot.guilds:
        async with store.lock:
            g = ensure_guild(store.data, guild.id)
        await update_dashboard(guild, g, last_actor=None, force=False)

    # 3) interval 조절
    target_seconds = 60 if any_active else 300
    try:
        auto_dashboard_refresh.change_interval(seconds=target_seconds)
    except Exception:
        pass

    # 4) 저장(해시값 갱신 등이 있을 수 있어 반영)
    async with store.lock:
        store.save_now_locked()


# ------------------------------------------------------------
# ✅ on_ready: 재시작 시 패널 1회 복구 갱신
# ------------------------------------------------------------
@bot.event
async def on_ready():
    # 재시작 시 패널이 있으면 1회 강제 갱신
    for guild in bot.guilds:
        async with store.lock:
            g = ensure_guild(store.data, guild.id)
            ensure_week_current(g)
        await update_dashboard(guild, g, last_actor=None, force=True)

    async with store.lock:
        store.save_now_locked()

    print(f"[BOOT {BOOT_ID}] ✅ 로그인 완료: {bot.user} (서버 {len(bot.guilds)}개)")


# ------------------------------------------------------------
# ✅ graceful close
# ------------------------------------------------------------
async def close_http_session():
    global http_session
    if http_session and not http_session.closed:
        await http_session.close()


# ------------------------------------------------------------
# 실행
# ------------------------------------------------------------
async def main():
    token = TOKEN.strip() or os.getenv("DISCORD_TOKEN", "").strip() or os.getenv("token", "").strip()
    if not token:
        print("⚠ TOKEN이 비어 있습니다. main.py 상단 TOKEN 또는 환경변수 DISCORD_TOKEN을 설정하세요.")
        raise SystemExit(0)

    await start_web_server()
    try:
        await bot.start(token)
    finally:
        await close_http_session()
        await bot.close()


if __name__ == "__main__":
    asyncio.run(main())
