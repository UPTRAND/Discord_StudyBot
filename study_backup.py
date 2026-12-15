"""Import a study snapshot from a message this bot posted. No user-provided URL is fetched."""
import asyncio
import json
from pathlib import Path
import re

import discord


class BackupError(ValueError):
    pass


FILE_NAME = "study_data_backup.json"
MAX_SIZE = 10 * 1024 * 1024
MESSAGE = re.compile(r"https://(?:(?:ptb|canary)\.)?discord\.com/channels/"
                     r"([1-9]\d{0,19})/([1-9]\d{0,19})/([1-9]\d{0,19})/?", re.ASCII)


def _check(condition):
    if not condition:
        raise BackupError("이 봇의 공부 백업 메시지와 파일 형식을 확인해 주세요.")


def _unique(pairs):
    obj = dict(pairs)
    _check(len(obj) == len(pairs))
    return obj


def _validate(data, guild_id):
    _check(isinstance(data, dict) and data.get("version") == 2)
    guilds = data.get("guilds")
    _check(isinstance(guilds, dict) and str(guild_id) in guilds)
    for key, guild in guilds.items():
        _check(re.fullmatch(r"[1-9][0-9]{0,19}", key) and isinstance(guild, dict))
        _check(isinstance(guild.get("users"), dict) and isinstance(guild.get("panel"), dict))
        for channel in (guild.get("log_channel_id"), guild.get("settlement_channel_id"),
                        guild["panel"].get("channel_id"), guild["panel"].get("message_id")):
            _check(channel is None or (type(channel) is int and channel > 0))
        for uid, user in guild["users"].items():
            _check(re.fullmatch(r"[1-9][0-9]{0,19}", uid) and isinstance(user, dict))
            _check(user.get("status", "off") in ("off", "work", "break"))
            for field in ("daily_sec", "daily_break_sec", "tier_counts"):
                _check(isinstance(user.get(field, {}), dict))
    return data


async def read_backup(bot, url, *, only_guild=None):
    match = MESSAGE.fullmatch(url.strip())
    _check(match)
    guild_id, channel_id, message_id = map(int, match.groups())
    _check(only_guild is None or guild_id == only_guild)
    try:
        async with asyncio.timeout(25):
            channel = await bot.fetch_channel(channel_id)
            _check(isinstance(channel, discord.TextChannel) and channel.guild.id == guild_id
                   and channel.id == channel_id)
            msg = await channel.fetch_message(message_id)
            _check(msg.id == message_id and msg.channel.id == channel_id and msg.guild.id == guild_id
                   and msg.author.id == bot.user.id and msg.webhook_id is None
                   and len(msg.attachments) == 1)
            attachment = msg.attachments[0]
            _check(attachment.filename == FILE_NAME and 0 < attachment.size <= MAX_SIZE)
            raw = await attachment.read()
            _check(len(raw) == attachment.size)
            data = _validate(json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_unique), guild_id)
            if only_guild is not None:
                data = {"version": 2, "guilds": {str(guild_id): data["guilds"][str(guild_id)]}}
            return data
    except BackupError:
        raise
    except Exception:
        raise BackupError("백업을 읽지 못했어요. 원본 메시지와 채널 읽기 권한을 확인해 주세요.") from None


async def seed_missing_file(bot, path, url):
    """Bootstrap before Discord gateway events. A missing backup must not become an empty file."""
    target = Path(path)
    if not url or target.exists():
        return False
    data = await read_backup(bot, url)
    # Exclusive creation also protects a newer save made during the download.
    encoded = json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False).encode("utf-8")
    try:
        with target.open("xb") as f:
            f.write(encoded)
    except FileExistsError:
        return False
    return True
