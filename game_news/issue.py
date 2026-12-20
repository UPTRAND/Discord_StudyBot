"""Validate one outbox row and build the exact content used for delivery and recovery."""
from dataclasses import dataclass
from datetime import date
import hashlib
import re
from urllib.parse import unquote, urlsplit


TEXT_FIELDS = ("대표 소식", "소식 2", "소식 3", "커뮤니티", "주간", "월간")
EXTRAS = ("대표 요약", "커뮤니티 2", "커뮤니티 3", "모바일 차트", "PC 차트")
IMAGE_FIELDS = ("대표 이미지", "이미지 제공", "이미지 출처")
HOST = re.compile(r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}")
UNSAFE_TEXT = re.compile(r"[@<>]|://|https?:|www\.|(?:[a-z0-9-]+\.)+[a-z]{2,}\b", re.I)
PRIVATE_URL = re.compile(
    r"(?:^|[./?&#=_-])(?:admin|manage|settings|edit|editor|drafts?|private|login|"
    r"api|signed|signature|sig|token|access_token|auth|expires|policy|key-pair-id|"
    r"x-amz-.*|x-goog-.*|utm_.*|redirect|preview|편집실|발송함)(?:$|[./?&#=_-])", re.I
)


class Hold(ValueError):
    """Only fixed, public-safe reasons may be shown to an administrator."""


def require(ok, reason: str):
    if not ok:
        raise Hold(reason)


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def key_for(day: date) -> str:
    return "hanpan-" + day.isoformat()


def valid_host(host: str) -> bool:
    # DNS names only. Numeric, abbreviated and literal IP addresses are never accepted.
    return bool(len(host) <= 253 and HOST.fullmatch(host) and not host.endswith(
        (".localhost", ".local", ".localdomain", ".internal", ".lan", ".home.arpa")
    ))


def check_url(value: str, hosts: frozenset[str] | None = None) -> str:
    reason = "공개 HTTPS 상세 주소 필요"
    require(isinstance(value, str) and 0 < len(value) <= 1800, reason)
    try:
        parts = urlsplit(value)
        decoded = unquote(value, errors="strict")
        path = unquote(parts.path, errors="strict")
    except ValueError:
        raise Hold(reason) from None
    host = parts.hostname or ""
    require(parts.scheme == "https" and valid_host(host)
            and parts.netloc.lower() in (host, host + ":443")
            and decoded.isprintable() and not re.search(r"[\s<>\\%]|@(?:everyone|here)", decoded, re.I)
            and path.strip("/") and not path.startswith("//")
            and not any(s in (".", "..") for s in path.split("/"))
            and not PRIVATE_URL.search(decoded)
            and "://" not in decoded.split("://", 1)[-1], reason)
    if hosts is not None:
        require(host in hosts, "독자 호스트 불일치")
    return host


def _note(text: str, name: str, limit=80) -> str:
    require(isinstance(text, str) and len(text) <= limit and text == text.strip()
            and text.isprintable() and not UNSAFE_TEXT.search(text), name + " 형식 오류")
    return re.sub(r"([\\*_~|`\[\]])", r"\\\1", text)


@dataclass(frozen=True)
class Issue:
    day: date
    state: str
    revision: int
    shared: bool
    reader: str
    sample: bool
    headline: str
    summary: str
    news: tuple[str, ...]
    scenes: tuple[str, ...]
    origin: str | None
    mobile: str
    pc: str
    weekly: str
    monthly: str
    image: tuple[str, str, str] | None
    article: str = ""
    overview: str = ""

    @property
    def content(self):
        from .presentation import compose
        return compose(self, False).content

    @property
    def key(self) -> str:
        return key_for(self.day)

    @property
    def hold_reason(self) -> str:
        if not self.shared:
            return "공유 미확인"
        if self.sample:
            return "시범호 발송 금지"
        if self.state not in ("준비", "정정"):
            return "발행 대기 · " + self.state
        return ""


def _image(row, hosts):
    url, provider, source = (row.get(name) for name in IMAGE_FIELDS)
    if not (hosts and url and provider and source):
        return None
    try:
        check_url(url, hosts)
        check_url(source)
        provider = _note(provider, "이미지 제공", 40)
    except Hold:
        return None
    if not urlsplit(url).path.lower().endswith((".png", ".jpeg", ".jpg", ".webp", ".gif")):
        return None
    return url, provider, source


def render(row: dict, day: date, hosts: frozenset[str], image_hosts=frozenset()) -> Issue:
    missing = [name for name in ("기준일", "발행 키", "대표 소식", "독자 링크")
               if row.get(name) in ("", None)]
    # Before sharing, an editor can leave the URL blank. Keep the draft visible
    # to diagnostics and subscription setup without building a publication.
    pending_link = (missing == ["독자 링크"] and row.get("상태") == "초안"
                    and row.get("공유 확인") is False)
    require(not missing or pending_link, "필수값 누락 · " + ", ".join(missing))
    require(row.get("기준일") == day.isoformat() and row.get("발행 키") == key_for(day),
            "발행 키 또는 날짜 불일치")
    revision = row.get("개정")
    require(type(revision) is int and 1 <= revision < 2**63, "개정 오류")
    state = row.get("상태")
    require(state in ("초안", "준비", "보류", "정정"), "상태 오류")
    require(type(row.get("공유 확인")) is bool, "공유 확인 형식 오류")
    reader = "" if pending_link else row.get("독자 링크")
    domains = [] if pending_link else [check_url(reader, hosts)]
    lead, second, third, community, weekly, monthly = (
        _note(row.get(name, ""), name) for name in TEXT_FIELDS
    )
    summary, scene2, scene3, mobile, pc = (_note(row.get(name, ""), name) for name in EXTRAS)
    require(lead and (second or not third), "대표 소식 또는 기사 순서 오류")
    require((community or not scene2) and (scene2 or not scene3), "커뮤니티 순서 오류")
    require(summary != lead, "대표 요약 중복")
    origin = row.get("원글")
    require((origin is None or isinstance(origin, str)) and bool(community) == bool(origin),
            "커뮤니티와 원글은 한 쌍")
    if community:
        domains.append(check_url(origin))
    article = row.get("대표 기사") or ""
    if article:
        host = check_url(article)
        require(not any(host == d or host.endswith("." + d)
                        for d in ("notion.com", "notion.so", "notion.site")),
                "대표 기사는 외부 원문 주소 필요")
        domains.append(host)
    overview = _note(row.get("종합 요약", ""), "종합 요약", 220)
    sample = "시범호" in lead or any(
        ("." + host).endswith((".example.org", ".example.com", ".example.net",
                               ".example", ".test", ".invalid")) for host in domains
    )
    issue = Issue(day, state, revision, row["공유 확인"], reader, sample, lead, summary,
                  tuple(filter(None, (second, third))), tuple(filter(None, (community, scene2, scene3))),
                  origin, mobile, pc, weekly, monthly, _image(row, image_hosts), article, overview)
    # Even the minimum text fallback must fit before any network request.
    if not pending_link:
        require(issue.content, "메시지 길이 초과")
    return issue
