"""Consumer: event-time windows, late events and revert tracking, stored in SQLite.

Each batch commits its results and its consumer offset in one transaction, so after a
crash the batch is either fully applied or read again. Watermarks are kept per partition,
so the result does not depend on how partitions are interleaved or on the batch size.
"""

import sqlite3
import time
from pathlib import Path

from radar.detect import WINDOW, classify
from radar.log import PartitionedLog

WINDOW_SECONDS = 60
ALLOWED_LATENESS = 30

SCHEMA = """
CREATE TABLE IF NOT EXISTS offsets (partition INTEGER PRIMARY KEY, next_offset INTEGER);
CREATE TABLE IF NOT EXISTS watermarks (partition INTEGER PRIMARY KEY, max_ts REAL);
CREATE TABLE IF NOT EXISTS seen (event_id TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS windows (
    partition INTEGER, window_start INTEGER, wiki TEXT, actor TEXT,
    edits INTEGER, reverts INTEGER,
    PRIMARY KEY (partition, window_start, wiki, actor));
CREATE TABLE IF NOT EXISTS revisions (
    wiki TEXT, rev_id INTEGER, user TEXT, PRIMARY KEY (wiki, rev_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS reverts (
    wiki TEXT, page_id INTEGER, rev_id INTEGER, ts REAL, user TEXT, reverted_user TEXT,
    actor TEXT, method TEXT, PRIMARY KEY (wiki, rev_id));
CREATE INDEX IF NOT EXISTS reverts_page ON reverts (wiki, page_id, ts);
CREATE TABLE IF NOT EXISTS flagged (
    wiki TEXT, page_id INTEGER, domain TEXT, title TEXT, ns INTEGER, kind TEXT,
    reverts INTEGER, users INTEGER, first_ts REAL, last_ts REAL,
    PRIMARY KEY (wiki, page_id));
CREATE TABLE IF NOT EXISTS late (event_id TEXT PRIMARY KEY, ts REAL, seconds_behind REAL);
"""


def connect(path: Path) -> sqlite3.Connection:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")  # the dashboard reads while we write
    db.executescript(SCHEMA)
    return db


def apply(db: sqlite3.Connection, partition: int, event: dict, max_ts: float) -> float:
    """Apply one event and return the partition's new maximum event time."""
    if not db.execute("INSERT OR IGNORE INTO seen VALUES (?)", (event["id"],)).rowcount:
        return max_ts  # duplicate delivery

    ts = event["ts"]
    watermark = max_ts - ALLOWED_LATENESS
    start = int(ts // WINDOW_SECONDS) * WINDOW_SECONDS
    revert = event["revert"]
    if start + WINDOW_SECONDS <= watermark:  # its window is already final
        db.execute("INSERT INTO late VALUES (?, ?, ?)", (event["id"], ts, max_ts - ts))
    else:
        db.execute(
            "INSERT INTO windows VALUES (?, ?, ?, ?, 1, ?) ON CONFLICT DO UPDATE SET "
            "edits = edits + 1, reverts = reverts + excluded.reverts",
            (partition, start, event["wiki"], event["actor"], int(bool(revert))),
        )

    db.execute(
        "INSERT OR IGNORE INTO revisions VALUES (?, ?, ?)",
        (event["wiki"], event["rev_id"], event["user"]),
    )
    # Late reverts still count here: page detection does not depend on arrival order.
    if revert:
        track_revert(db, event)
    return max(max_ts, ts)


def track_revert(db: sqlite3.Connection, event: dict) -> None:
    wiki, page_id, ts = event["wiki"], event["page_id"], event["ts"]
    reverted = db.execute(
        "SELECT user FROM revisions WHERE wiki = ? AND rev_id = ?",
        (wiki, event["revert"]["newest"]),
    ).fetchone()  # unknown if that edit was made before we started listening
    db.execute(
        "INSERT OR IGNORE INTO reverts VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (
            wiki,
            page_id,
            event["rev_id"],
            ts,
            event["user"],
            reverted and reverted["user"],
            event["actor"],
            event["revert"]["method"],
        ),
    )
    nearby = db.execute(
        "SELECT * FROM reverts WHERE wiki = ? AND page_id = ? AND ts BETWEEN ? AND ?",
        (wiki, page_id, ts - WINDOW, ts + WINDOW),
    ).fetchall()
    found = classify([dict(row) for row in nearby])
    if not found:
        return
    # Keep the strongest episode per page: a war beats a burst, then more reverts wins.
    db.execute(
        "INSERT INTO flagged VALUES (:wiki, :page_id, :domain, :title, :ns, :kind, :reverts, "
        ":users, :first_ts, :last_ts) ON CONFLICT DO UPDATE SET kind = excluded.kind, "
        "title = excluded.title, reverts = excluded.reverts, users = excluded.users, "
        "first_ts = excluded.first_ts, last_ts = excluded.last_ts "
        "WHERE (excluded.kind = 'edit_war', excluded.reverts) >= (kind = 'edit_war', reverts)",
        {**{k: event[k] for k in ("wiki", "page_id", "domain", "title", "ns")}, **found},
    )


def process_batch(db: sqlite3.Connection, log: PartitionedLog, partition: int, size: int) -> int:
    with db:  # one transaction: results, watermark and offset commit together
        row = db.execute(
            "SELECT next_offset FROM offsets WHERE partition = ?", (partition,)
        ).fetchone()
        records, next_offset = log.read(partition, row[0] if row else 0, size)
        if not records:
            return 0
        row = db.execute(
            "SELECT max_ts FROM watermarks WHERE partition = ?", (partition,)
        ).fetchone()
        max_ts = row[0] if row else 0.0
        for event in records:
            max_ts = apply(db, partition, event, max_ts)
        db.execute("INSERT OR REPLACE INTO watermarks VALUES (?, ?)", (partition, max_ts))
        db.execute("INSERT OR REPLACE INTO offsets VALUES (?, ?)", (partition, next_offset))
    return len(records)


def process(db_path: Path, log: PartitionedLog, follow: bool = False, batch: int = 1000) -> int:
    """Consume everything available; with `follow`, keep waiting for more."""
    db = connect(db_path)
    total = 0
    try:
        while True:
            read = sum(process_batch(db, log, p, batch) for p in range(log.partitions))
            total += read
            if not read:
                if not follow:
                    return total
                time.sleep(1)
    finally:
        db.close()
