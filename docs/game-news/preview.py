"""한 판 더 | 가상 데이터로만 메시지를 조립한다. 네트워크와 저장 기능 없음."""
import ipaddress
import json
from pathlib import Path
import re
from urllib.parse import urlsplit
from datetime import date

TEXT = ("대표 소식", "소식 2", "소식 3", "커뮤니티", "주간", "월간")


def require(condition, why):
    if not condition:
        raise ValueError(why)


def check_url(value, allowed=None):
    require(isinstance(value, str) and not re.search(r'[\s<>\\\x00-\x1f]', value), "주소 형식")
    u = urlsplit(value)
    host = u.hostname or ""
    require(u.scheme == "https" and u.port in (None, 443)
            and u.username is None and u.password is None and "." in host
            and u.path.strip("/") and not host.endswith((".local", ".internal", ".localhost"))
            and not re.search(r"(?i)(signature|token|x-amz-|/admin/)", value), "공개 상세 주소 필요")
    try:
        ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        raise ValueError("IP 주소")
    if allowed is not None:
        require(host in allowed, "독자 호스트 불일치")


def render(row, allowed):
    day = date.fromisoformat(row["기준일"])
    require(row["기준일"] == day.isoformat() and row["발행 키"] == "hanpan-" + day.isoformat(), "키 오류")
    require(type(row.get("개정")) is int and row["개정"] >= 1, "개정 오류")
    require(row.get("상태") in ("초안", "준비", "보류", "정정"), "알 수 없는 상태")
    check_url(row["독자 링크"], allowed)
    notes = []
    for name in TEXT:
        s = row.get(name, "")
        require(isinstance(s, str) and len(s) <= 80 and s == s.strip()
                and not re.search(r"(?i)[@\x00-\x1f<>]|https?://|www\.", s)
                and s.isprintable(), name + " 형식")
        notes.append(re.sub(r"([\\*_~|`])", r"\\\1", s))
    lead, second, third, community, weekly, monthly = notes
    require(lead and (second or not third), "기사 순서")
    require(bool(community) == bool(row.get("원글")), "커뮤니티와 원글은 한 쌍")
    lines = [f"🗞️ 한 판 더  ·  {day.month}월 {day.day}일" + ("  ·  정정" if row["상태"] == "정정" else ""),
             "**" + lead + "**"]
    lines.extend("• " + s for s in (second, third) if s)
    if community:
        check_url(row["원글"])
        lines.extend(["", "🎬 커뮤니티  |  " + community, "<" + row["원글"] + ">"])
    if weekly:
        lines.append("📊 주간  |  " + weekly)
    if monthly:
        lines.append("📅 월간  |  " + monthly)
    lines.append("📖 오늘의 기사와 차트  <" + row["독자 링크"] + ">")
    msg = "\n".join(lines)
    require(len(msg.encode("utf-16-le")) // 2 <= 1800, "길이 초과")
    return msg


def inspect(rows, day, hosts, sent_revision=None):
    """모의 원본의 상태와 개정만 대조한다. 시각·서버·구독·실제 권한은 판정하지 않는다."""
    items = [x for x in rows if x.get("발행 키") == "hanpan-" + day or x.get("기준일") == day]
    require(len(items) == 1, "날짜별 한 행 필요")
    row = items[0]
    message = render(row, hosts)
    require(row.get("공유 확인") is True, "공유 미확인")
    if sent_revision is None:
        require(row["상태"] == "준비", "신규 조건 미충족")
        return "신규 예시", message
    require(row["상태"] == "정정" and row["개정"] > sent_revision, "추가 발송 금지")
    return "수정 예시", message


if __name__ == "__main__":
    sample = json.loads(Path(__file__).with_name("sample.json").read_text(encoding="utf-8"))
    print("[가상 원고 · 오프라인 미리보기]\n" + render(sample, {"example.org"}))
    try:
        inspect([sample], sample["기준일"], {"example.org"})
    except ValueError as err:
        print("\n발송 불가 ·", err)
