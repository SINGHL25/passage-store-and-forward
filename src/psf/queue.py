"""Store-and-forward for roadside passage records.

The problem
-----------
A roadside station sits on a pole with a 5G modem. It produces passage records
continuously and must deliver every one of them, exactly once, to a central
system that is not always reachable. The link drops. The power fails. The
central system goes down for maintenance. None of that is allowed to lose a
record, and none of it is allowed to produce a duplicate — because a duplicate
passage record is a second bill for the same journey.

This is store-and-forward, and it is one of those problems that looks trivial
until you write down what "exactly once" actually costs.

The honest version of exactly-once
----------------------------------
There is no such thing as exactly-once *delivery* over an unreliable network.
The FLP result and two-generals both say so, and no amount of engineering
repeals them. What you can build is:

    at-least-once delivery + idempotent receipt = exactly-once processing

So this queue delivers at-least-once and every record carries a stable,
content-derived ID. If the ack is lost, the record is re-sent and the receiver
recognises it. Duplicates happen on the wire; they do not happen in the
database. That distinction is the whole design.

Ordering
--------
FIFO, and it is not negotiable. Passage records feed a charging engine that may
apply time-window rules; delivering yesterday's passage after today's can change
the charge. The queue delivers in the order records were created, and a failed
delivery blocks the head rather than being skipped.

That is a deliberate choice of availability over throughput. A head-of-line
block on a roadside queue is visible and diagnosable. A silently reordered
stream is neither.
"""

from __future__ import annotations

import enum
import hashlib
import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Optional


class Mode(enum.StrEnum):
    """Station operating mode. Controls what the queue will do.

    Modelled on how roadside stations actually behave, because the modes exist
    to make maintenance safe: a technician working on a station must be able to
    stop it talking upstream without losing the records it captures meanwhile.
    """

    OPERATIONAL = "operational"
    """Capture, persist, and forward upstream."""

    MAINTENANCE = "maintenance"
    """Capture and persist locally. Do not forward. Records accumulate."""

    SUSPEND = "suspend"
    """Do not capture. Do not forward. Existing records are preserved."""


class DeliveryOutcome(enum.StrEnum):
    ACKED = "acked"
    RETRY = "retry"
    EXPIRED = "expired"


@dataclass(frozen=True, slots=True)
class Record:
    """A passage record awaiting delivery."""

    record_id: str
    station_id: str
    created_at: datetime
    payload: dict[str, Any]

    @staticmethod
    def make(station_id: str, created_at: datetime, payload: dict[str, Any]) -> Record:
        """Build a record with a content-derived, stable ID.

        The ID is a hash of the content, not a random UUID and not an
        autoincrement. That means a record regenerated after a crash gets the
        same ID as the one that may already have been delivered — which is what
        makes the receiver's idempotency check work across a restart.
        """
        if created_at.tzinfo is None:
            raise ValueError("created_at must be timezone-aware")
        canonical = json.dumps(
            {"s": station_id, "t": created_at.isoformat(), "p": payload},
            sort_keys=True,
            separators=(",", ":"),
        )
        digest = hashlib.sha256(canonical.encode()).hexdigest()[:32]
        return Record(digest, station_id, created_at, payload)


@dataclass(frozen=True, slots=True)
class QueueStats:
    pending: int
    inflight: int
    oldest_pending: Optional[datetime]
    expired_total: int
    delivered_total: int

    @property
    def backlog_age(self) -> Optional[timedelta]:
        if self.oldest_pending is None:
            return None
        return datetime.now(self.oldest_pending.tzinfo) - self.oldest_pending


class StoreAndForwardQueue:
    """Disk-backed FIFO queue with at-least-once delivery and retention expiry.

    SQLite, not a file of JSON lines and not an in-memory deque. The reason is
    the one that matters at 3am on a pole: a power cut mid-write must not
    corrupt the queue. SQLite gives durable, atomic commits for free, survives
    a hard kill, and is already on every Linux box. A hand-rolled append log
    would need fsync discipline, a crash-recovery path and a compaction story —
    three chances to be subtly wrong for no gain.
    """

    def __init__(
        self,
        path: Path | str,
        *,
        retention: timedelta = timedelta(hours=72),
        mode: Mode = Mode.OPERATIONAL,
    ) -> None:
        self.path = Path(path)
        self.retention = retention
        self.mode = mode
        self._db = sqlite3.connect(str(self.path), isolation_level=None)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._init_schema()

    def _init_schema(self) -> None:
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS records (
                record_id  TEXT PRIMARY KEY,
                station_id TEXT NOT NULL,
                created_at TEXT NOT NULL,
                payload    TEXT NOT NULL,
                seq        INTEGER,
                attempts   INTEGER NOT NULL DEFAULT 0,
                delivered  INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS counters (
                name TEXT PRIMARY KEY, value INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_pending ON records(delivered, seq);
            INSERT OR IGNORE INTO counters(name, value) VALUES ('seq', 0);
            INSERT OR IGNORE INTO counters(name, value) VALUES ('expired', 0);
            INSERT OR IGNORE INTO counters(name, value) VALUES ('delivered', 0);
            """
        )

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Cursor]:
        cur = self._db.cursor()
        cur.execute("BEGIN IMMEDIATE")
        try:
            yield cur
            cur.execute("COMMIT")
        except Exception:
            cur.execute("ROLLBACK")
            raise

    def _bump(self, cur: sqlite3.Cursor, name: str, by: int = 1) -> int:
        cur.execute("UPDATE counters SET value = value + ? WHERE name = ?", (by, name))
        cur.execute("SELECT value FROM counters WHERE name = ?", (name,))
        return int(cur.fetchone()[0])

    # ---------------------------------------------------------------- writes

    def enqueue(self, record: Record) -> bool:
        """Persist a record. Returns False if it was already known.

        Re-enqueuing a record the station already has is a no-op, not an error
        and not a duplicate. That is what makes crash recovery safe: replay the
        last few captures on restart and let the content hash sort it out.
        """
        if self.mode is Mode.SUSPEND:
            raise RuntimeError("station is suspended; capture is disabled")
        with self._tx() as cur:
            cur.execute("SELECT 1 FROM records WHERE record_id = ?", (record.record_id,))
            if cur.fetchone():
                return False
            seq = self._bump(cur, "seq")
            cur.execute(
                "INSERT INTO records(record_id, station_id, created_at, payload, seq) "
                "VALUES (?,?,?,?,?)",
                (
                    record.record_id,
                    record.station_id,
                    record.created_at.isoformat(),
                    json.dumps(record.payload, sort_keys=True),
                    seq,
                ),
            )
            return True

    # ---------------------------------------------------------------- reads

    def peek(self, limit: int = 1) -> list[Record]:
        """Look at the head of the queue without removing anything.

        Peek-then-ack, never pop-then-send. If the process dies between taking
        a record off the queue and getting it onto the wire, a pop-based queue
        has silently lost a passage. Nothing leaves this queue until the far
        end has confirmed it.
        """
        if self.mode is not Mode.OPERATIONAL:
            return []
        cur = self._db.execute(
            "SELECT record_id, station_id, created_at, payload FROM records "
            "WHERE delivered = 0 ORDER BY seq LIMIT ?",
            (limit,),
        )
        return [
            Record(rid, sid, datetime.fromisoformat(ts), json.loads(pl))
            for rid, sid, ts, pl in cur.fetchall()
        ]

    def ack(self, record_id: str) -> None:
        """Confirm the far end has durably received this record."""
        with self._tx() as cur:
            cur.execute(
                "UPDATE records SET delivered = 1 WHERE record_id = ? AND delivered = 0",
                (record_id,),
            )
            if cur.rowcount:
                self._bump(cur, "delivered")

    def nack(self, record_id: str) -> int:
        """Record a failed delivery attempt. The record stays at the head."""
        with self._tx() as cur:
            cur.execute(
                "UPDATE records SET attempts = attempts + 1 WHERE record_id = ?",
                (record_id,),
            )
            cur.execute(
                "SELECT attempts FROM records WHERE record_id = ?", (record_id,)
            )
            row = cur.fetchone()
            return int(row[0]) if row else 0

    # ------------------------------------------------------------ retention

    def expire(self, now: datetime) -> int:
        """Drop undelivered records older than the retention window.

        This is the ugly, necessary part. A station with 72 hours of storage
        and a 4-day outage will lose data — there is no design that avoids it,
        only designs that hide it. Expiry is explicit, counted, and reported,
        so "we lost 1,412 passages during the outage" is a number someone can
        see rather than a silence someone discovers in reconciliation.
        """
        cutoff = (now - self.retention).isoformat()
        with self._tx() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM records WHERE delivered = 0 AND created_at < ?",
                (cutoff,),
            )
            n = int(cur.fetchone()[0])
            if n:
                cur.execute(
                    "DELETE FROM records WHERE delivered = 0 AND created_at < ?",
                    (cutoff,),
                )
                self._bump(cur, "expired", n)
            return n

    def purge_delivered(self) -> int:
        """Reclaim space from acknowledged records."""
        with self._tx() as cur:
            cur.execute("DELETE FROM records WHERE delivered = 1")
            return cur.rowcount

    # ---------------------------------------------------------------- stats

    def stats(self) -> QueueStats:
        cur = self._db.execute(
            "SELECT COUNT(*), MIN(created_at) FROM records WHERE delivered = 0"
        )
        pending, oldest = cur.fetchone()
        cur = self._db.execute(
            "SELECT COUNT(*) FROM records WHERE delivered = 0 AND attempts > 0"
        )
        inflight = int(cur.fetchone()[0])
        counters = dict(self._db.execute("SELECT name, value FROM counters").fetchall())
        return QueueStats(
            pending=int(pending),
            inflight=inflight,
            oldest_pending=datetime.fromisoformat(oldest) if oldest else None,
            expired_total=int(counters.get("expired", 0)),
            delivered_total=int(counters.get("delivered", 0)),
        )

    def close(self) -> None:
        self._db.close()
