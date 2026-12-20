"""One layout for an explicit preview, publication, and subsequent edits."""
from dataclasses import dataclass
import json
import re

import discord

from .issue import Hold, Issue, digest


def units(value):
    return len(value.encode("utf-16-le")) // 2


def masked(label, url):
    safe = url.replace("(", "%28").replace(")", "%29")
    return f"[{label}]({safe})"


def chart(text):
    if not text:
        return ""
    if "전일" in text and "일간" not in text:
        text = "일간 · " + text
    elif "전주" in text and "주간" not in text:
        text = "주간 · " + text
    change = re.search(r"(\d+)위\s*→\s*(\d+)위", text)
    if change and not re.search("상승|하락|유지", text):
        old, new = map(int, change.groups())
        text += " " + ("상승" if new < old else "하락" if new > old else "유지")
    return text


def fingerprint(content, embeds, revision):
    """Only compare sent values. Discord can add proxy URLs, dimensions and flags."""
    values = []
    for embed in embeds:
        data = embed.to_dict()
        values.append((
            data.get("author", {}).get("name"), data.get("title"), data.get("description"),
            data.get("url"), data.get("color"), data.get("image", {}).get("url"),
            [(f["name"], f["value"], f.get("inline", False)) for f in data.get("fields", [])],
            data.get("footer", {}).get("text"), data.get("thumbnail", {}).get("url"),
        ))
    return "v2:" + digest(json.dumps([revision, content or "", values], ensure_ascii=False))


@dataclass(frozen=True)
class Publication:
    content: str | None
    embed: discord.Embed | None

    def hash(self, revision):
        return fingerprint(self.content, [self.embed] if self.embed else [], revision)

    def options(self, *, edit=False):
        return {"content": self.content, "embed": self.embed,
                "allowed_mentions": discord.AllowedMentions.none(),
                ("suppress" if edit else "suppress_embeds"): self.embed is None}


def compose(issue: Issue, use_embed: bool) -> Publication:
    if not issue.reader:
        raise Hold("독자 링크 미확인")
    header = f"🗞️ 한 판 더  ·  {issue.day.month}월 {issue.day.day}일"
    if issue.state == "정정":
        header += f"  ·  정정 · 개정 {issue.revision}"
    reader = masked("오늘의 뉴스 전체 보기", issue.reader)
    article = masked("대표 기사 원문 ↗", issue.article) if issue.article else ""
    # A reader URL that cannot fit in a field can still be preserved as plain text.
    if units(reader) > 1024 or units(issue.headline) > 256:
        use_embed = False
    credit = ""
    if use_embed and issue.image:
        url, provider, source = issue.image
        credit = "사진 제공 · " + masked(provider, source)
    scenes = list(issue.scenes)
    if scenes:
        if issue.origin != issue.article:
            scenes[0] = masked(scenes[0], issue.origin) if use_embed else f"{scenes[0]}  <{issue.origin}>"
    sections = [
        ("함께 볼 소식", list(issue.news)),
        ("🎬 커뮤니티", scenes),
        ("모바일 차트", [chart(issue.mobile)]),
        ("PC 차트", [chart(issue.pc)]),
        ("📊 주간", [issue.weekly]),
        ("📅 월간", [issue.monthly]),
    ]
    sections = [(name, [s for s in lines if s]) for name, lines in sections]
    summary = issue.overview or issue.summary
    if issue.overview:
        # The overview already covers the other headlines. Keep the card short.
        sections = [(name, lines) for name, lines in sections if name != "함께 볼 소식"]
    if use_embed:
        for _, lines in sections:
            while lines and units("\n".join("• " + s for s in lines)) > 1024:
                lines.pop()
    while True:
        fields = [(name, "\n".join("• " + s for s in lines)) for name, lines in sections if lines]
        if use_embed:
            links = f"{article}　·　{reader}" if article and units(article + reader) <= 1018 else reader
            fields.append(("📖 읽기", links))
            description = "\n\n".join(filter(None, (summary, credit)))
            size = units(header + issue.headline + description) + sum(units(k + v) for k, v in fields)
            if size <= 1800:
                embed = discord.Embed(title=issue.headline, url=issue.article or issue.reader,
                                      description=description or None, colour=0x227968)
                embed.set_author(name=header)
                if credit:
                    embed.set_image(url=url)
                for name, value in fields:
                    embed.add_field(name=name, value=value, inline=False)
                return Publication(None, embed)
        else:
            lines = [header, f"**{issue.headline}**"]
            if issue.article:
                lines.append(f"대표 기사 원문  <{issue.article}>")
            if summary:
                lines.append(summary)
            lines.extend(f"\n**{name}**\n{value}" for name, value in fields)
            lines.append(f"📖 오늘의 뉴스 전체 보기  <{issue.reader}>")
            text = "\n".join(lines)
            if units(text) <= 1800:
                return Publication(text, None)

        # Drop whole optional items. Never truncate a URL or split a post.
        if credit:
            credit = ""
            continue
        for _, lines in reversed(sections):
            if lines:
                lines.pop()
                break
        else:
            if not summary:
                raise Hold("메시지 길이 초과")
            summary = ""
