"""Single-instance news ledger. No transaction spans a Discord or Notion await."""
from dataclasses import dataclass
from datetime import date, datetime, time
from pathlib import Path
import sqlite3

from .issue import Issue, digest


def protection(db, guild_id: int, channel_id: int):
    conflict = db.execute("SELECT 1 FROM subscriptions WHERE guild_id=? AND channel_id=?",
                          (guild_id, channel_id)).fetchone()
    ids = db.execute("""SELECT message_id FROM deliveries WHERE guild_id=? AND channel_id=?
                        AND message_id IS NOT NULL""", (guild_id, channel_id))
    return bool(conflict), {row[0] for row in ids}


@dataclass(frozen=True)
class Subscription:
    guild_id: int
    channel_id: int
    generation: int
    starts_on: str | None


@dataclass(frozen=True)
class Delivery:
    guild_id: int
    issue_key: str
    channel_id: int
    generation: int
    revision: int
    body_hash: str
    reader_hash: str
    updated_at: str
    state: str
    message_id: int | None
    jump_url: str | None
    review: int


class NewsStore:
    def __init__(self, path: Path | None, *, read_only=False, archive_cache=False):
        if archive_cache and path is None and not read_only:
            # Only the private archive adapter uses this disposable working copy.
            self.db = sqlite3.connect(":memory:")
        elif path is None or not path.is_absolute() or path.suffix.lower() not in (".sqlite", ".sqlite3", ".db"):
            raise ValueError("뉴스 전용 SQLite 파일 필요")
        else:
            self.db = (sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0)
                       if read_only else sqlite3.connect(path, timeout=0))
        self.db.row_factory = sqlite3.Row
        self.legacy = False
        try:
            if read_only:
                tables = {row[0] for row in self.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                if not {"subscriptions", "deliveries"} <= tables:
                    raise sqlite3.IntegrityError("뉴스 DB 확인 필요")
                self.legacy = not {"observations", "recipients", "alerts"} <= tables
                return
            self.db.executescript("""
                PRAGMA synchronous = FULL;
                CREATE TABLE IF NOT EXISTS subscriptions (
                    guild_id INTEGER PRIMARY KEY,
                    channel_id INTEGER NOT NULL,
                    generation INTEGER NOT NULL,
                    starts_on TEXT
                );
                CREATE TABLE IF NOT EXISTS deliveries (
                    guild_id INTEGER NOT NULL,
                    issue_key TEXT NOT NULL,
                    channel_id INTEGER NOT NULL,
                    generation INTEGER NOT NULL,
                    revision INTEGER NOT NULL,
                    body_hash TEXT NOT NULL,
                    reader_hash TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    state TEXT NOT NULL CHECK (state IN ('sending', 'sent', 'unknown')),
                    message_id INTEGER,
                    jump_url TEXT,
                    review INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (guild_id, issue_key)
                );
                CREATE TABLE IF NOT EXISTS observations (
                    guild_id INTEGER NOT NULL, issue_key TEXT NOT NULL,
                    summary TEXT NOT NULL, checked_at TEXT NOT NULL,
                    PRIMARY KEY (guild_id, issue_key)
                );
                CREATE TABLE IF NOT EXISTS recipients (
                    guild_id INTEGER PRIMARY KEY, member_id INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS alerts (
                    guild_id INTEGER NOT NULL, issue_key TEXT NOT NULL, kind TEXT NOT NULL,
                    reason TEXT NOT NULL, result TEXT NOT NULL, checked_at TEXT NOT NULL,
                    PRIMARY KEY (guild_id, issue_key, kind)
                );
            """)
            # CREATE IF NOT EXISTS alone cannot guarantee the constraints on an older file.
            primary_key = {row["name"]: row["pk"] for row in
                           self.db.execute("PRAGMA table_info(deliveries)") if row["pk"]}
            if primary_key != {"guild_id": 1, "issue_key": 2}:
                raise sqlite3.IntegrityError("발송 기록 유일 키 확인 필요")
            with self.db:
                self.db.execute("UPDATE deliveries SET state='unknown' WHERE state='sending'")
        except Exception:
            self.close()
            raise

    def close(self):
        self.db.close()

    def subscription(self, guild_id: int) -> Subscription | None:
        row = self.db.execute("SELECT * FROM subscriptions WHERE guild_id=?", (guild_id,)).fetchone()
        return Subscription(**row) if row else None

    def configure(self, guild_id: int, channel_id: int):
        with self.db:
            self.db.execute("""
                INSERT INTO subscriptions VALUES (?, ?, 1, NULL)
                ON CONFLICT (guild_id) DO UPDATE SET
                    channel_id=excluded.channel_id, generation=generation+1, starts_on=NULL
            """, (guild_id, channel_id))

    def start(self, sub: Subscription, day: date) -> bool:
        with self.db:
            return self.db.execute("""
                UPDATE subscriptions SET starts_on=?, generation=generation+1
                WHERE guild_id=? AND channel_id=? AND generation=? AND starts_on IS NULL
            """, (day.isoformat(), sub.guild_id, sub.channel_id, sub.generation)).rowcount == 1

    def stop(self, guild_id: int):
        with self.db:
            self.db.execute("""
                UPDATE subscriptions SET starts_on=NULL, generation=generation+1 WHERE guild_id=?
            """, (guild_id,))

    def active(self, day: date) -> list[Subscription]:
        return [Subscription(**row) for row in self.db.execute(
            "SELECT * FROM subscriptions WHERE starts_on <= ?", (day.isoformat(),)
        )]

    def delivery(self, guild_id: int, key: str) -> Delivery | None:
        row = self.db.execute("SELECT * FROM deliveries WHERE guild_id=? AND issue_key=?",
                              (guild_id, key)).fetchone()
        return Delivery(**row) if row else None

    def latest_confirmed(self, guild_id: int) -> Delivery | None:
        row = self.db.execute("""
            SELECT * FROM deliveries WHERE guild_id=? AND state='sent' ORDER BY issue_key DESC LIMIT 1
        """, (guild_id,)).fetchone()
        return Delivery(**row) if row else None

    def observe(self, guild_id, key, summary, now):
        with self.db:
            self.db.execute("""
                INSERT INTO observations VALUES (?, ?, ?, ?)
                ON CONFLICT(guild_id, issue_key) DO UPDATE
                SET summary=excluded.summary, checked_at=excluded.checked_at
            """, (guild_id, key, summary, now.isoformat()))

    def observation(self, guild_id, key):
        if self.legacy:
            return None
        return self.db.execute("SELECT * FROM observations WHERE guild_id=? AND issue_key=?",
                               (guild_id, key)).fetchone()

    def set_recipient(self, guild_id, member_id):
        with self.db:
            if member_id is None:
                self.db.execute("DELETE FROM recipients WHERE guild_id=?", (guild_id,))
            else:
                self.db.execute("INSERT OR REPLACE INTO recipients VALUES (?, ?)", (guild_id, member_id))

    def recipient(self, guild_id):
        if self.legacy:
            return None
        row = self.db.execute("SELECT member_id FROM recipients WHERE guild_id=?", (guild_id,)).fetchone()
        return row[0] if row else None

    def claim_alert(self, guild_id, key, kind, reason, now):
        with self.db:
            return self.db.execute("""
                INSERT INTO alerts VALUES (?, ?, ?, ?, '결과 미확인', ?)
                ON CONFLICT(guild_id, issue_key, kind) DO NOTHING
            """, (guild_id, key, kind, reason, now.isoformat())).rowcount == 1

    def finish_alert(self, guild_id, key, kind, result):
        with self.db:
            self.db.execute("UPDATE alerts SET result=? WHERE guild_id=? AND issue_key=? AND kind=?",
                            (result, guild_id, key, kind))

    def alerts(self, guild_id, key):
        if self.legacy:
            return []
        return self.db.execute("SELECT * FROM alerts WHERE guild_id=? AND issue_key=?",
                               (guild_id, key)).fetchall()

    def claim(self, sub: Subscription, issue: Issue, previous: Delivery | None, now: datetime,
              *, publication_hash: str | None = None) -> bool:
        """Compare the subscription and the observed revision under one write lock."""
        if (issue.hold_reason or issue.day != now.date() or now.time() < time(9)
                or not sub.starts_on or sub.starts_on > now.date().isoformat()):
            return False
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if self.subscription(sub.guild_id) != sub:
                return False
            body_hash = publication_hash or digest(issue.content)
            reader_hash = digest(issue.reader)
            if previous is None:
                if issue.state != "준비" or now.time() >= time(9, 30):
                    return False
                return self.db.execute("""
                    INSERT INTO deliveries
                        (guild_id, issue_key, channel_id, generation, revision, body_hash,
                         reader_hash, updated_at, state)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'sending')
                    ON CONFLICT (guild_id, issue_key) DO NOTHING
                """, (sub.guild_id, issue.key, sub.channel_id, sub.generation, issue.revision,
                      body_hash, reader_hash, now.isoformat())).rowcount == 1

            if issue.state != "정정" or issue.revision <= previous.revision:
                return False
            return self.db.execute("""
                UPDATE deliveries SET revision=?, body_hash=?, updated_at=?, state='sending'
                WHERE guild_id=? AND issue_key=? AND channel_id=? AND generation=?
                  AND state='sent' AND revision=? AND message_id=? AND reader_hash=?
            """, (issue.revision, body_hash, now.isoformat(), sub.guild_id, issue.key,
                  sub.channel_id, sub.generation, previous.revision, previous.message_id,
                  reader_hash)).rowcount == 1

    def confirm(self, guild_id: int, key: str, revision: int, message_id: int,
                jump_url: str, now: datetime, *, recover=False):
        with self.db:
            changed = self.db.execute("""
                UPDATE deliveries SET state='sent', message_id=?, jump_url=?, updated_at=?
                WHERE guild_id=? AND issue_key=? AND revision=? AND state=?
                  AND review=0 AND (message_id IS NULL OR message_id=?)
            """, (message_id, jump_url, now.isoformat(), guild_id, key, revision,
                  "unknown" if recover else "sending", message_id)).rowcount
            if changed != 1:
                raise sqlite3.IntegrityError("발송 결과 저장 불가")

    def unknown(self, guild_id: int, issue: Issue, now: datetime):
        with self.db:
            self.db.execute("""
                UPDATE deliveries SET state='unknown', updated_at=?
                WHERE guild_id=? AND issue_key=? AND revision=? AND state='sending'
            """, (now.isoformat(), guild_id, issue.key, issue.revision))

    def require_review(self, record: Delivery):
        with self.db:
            self.db.execute("""
                UPDATE deliveries SET review=1 WHERE guild_id=? AND issue_key=?
                  AND revision=? AND state='unknown'
            """, (record.guild_id, record.issue_key, record.revision))
