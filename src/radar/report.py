"""Summaries shared by the command line and the dashboard. No usernames are shown."""

import sqlite3
from datetime import UTC, datetime
from urllib.parse import quote

from radar.log import PartitionedLog


def rows(db: sqlite3.Connection, sql: str, *args) -> list[dict]:
    return [dict(r) for r in db.execute(sql, args)]


def actor_totals(db):
    return rows(
        db,
        "SELECT actor, SUM(edits) AS edits, SUM(reverts) AS reverts FROM windows "
        "GROUP BY actor ORDER BY edits DESC",
    )


def top_wikis(db, limit=10):
    return rows(
        db,
        "SELECT wiki, SUM(edits) AS edits, "
        "ROUND(100.0 * SUM(CASE WHEN actor = 'bot' THEN edits ELSE 0 END) / SUM(edits), 1) "
        "AS bot_pct, SUM(reverts) AS reverts FROM windows "
        "GROUP BY wiki ORDER BY edits DESC LIMIT ?",
        limit,
    )


def per_minute(db, limit=120):
    return rows(
        db,
        "SELECT window_start, actor, SUM(edits) AS edits FROM windows "
        "WHERE window_start >= (SELECT MAX(window_start) FROM windows) - ? * 60 "
        "GROUP BY window_start, actor ORDER BY window_start",
        limit,
    )


def flagged_pages(db, kind, limit=20):
    found = rows(
        db,
        "SELECT * FROM flagged WHERE kind = ? ORDER BY reverts DESC, last_ts DESC LIMIT ?",
        kind,
        limit,
    )
    for page in found:
        page["url"] = (
            f"https://{page['domain']}/w/index.php?curid={quote(str(page['page_id']))}"
            "&action=history"
        )
    return found


def percentile(values: list[float], q: float) -> float:
    return values[min(len(values) - 1, int(q * len(values)))] if values else 0.0


def clock(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


def summary(db: sqlite3.Connection, log: PartitionedLog) -> str:
    records, lags, first, last = 0, [], float("inf"), 0.0
    for partition in range(log.partitions):
        offset = 0
        while True:
            batch, offset = log.read(partition, offset, 5000)
            if not batch:
                break
            records += len(batch)
            for e in batch:
                lags.append(e["published"] - e["ts"])
                first, last = min(first, e["published"]), max(last, e["published"])
    lags.sort()

    def one(sql: str) -> int:
        return db.execute(sql).fetchone()[0]

    lines = [
        f"records in log: {records:,}",
        f"unique events processed: {one('SELECT COUNT(*) FROM seen'):,}",
        f"stream time: {clock(first)} to {clock(last)}" if records else "stream time: none",
        f"publish lag seconds: p50={percentile(lags, 0.5):.1f} p99={percentile(lags, 0.99):.1f} "
        f"max={lags[-1] if lags else 0:.0f}",
        f"events over an hour old when published: {sum(lag > 3600 for lag in lags):,}",
        f"late events (excluded from windows): {one('SELECT COUNT(*) FROM late'):,}",
        f"reverts: {one('SELECT COUNT(*) FROM reverts'):,} "
        f"(reverted editor known for {one('SELECT COUNT(reverted_user) FROM reverts'):,})",
    ]
    for row in actor_totals(db):
        share = 100 * row["reverts"] / row["edits"]
        lines.append(
            f"actor {row['actor']}: {row['edits']:,} edits, {row['reverts']:,} reverts "
            f"({share:.1f}% of its edits)"
        )
    lines.append("top wikis:")
    lines += [
        f"  {r['wiki']}: {r['edits']:,} edits, {r['bot_pct']}% bot, {r['reverts']} reverts"
        for r in top_wikis(db)
    ]
    for kind in ("edit_war", "revert_burst"):
        total = db.execute("SELECT COUNT(*) FROM flagged WHERE kind = ?", (kind,)).fetchone()[0]
        lines.append(f"{kind} pages: {total}")
        lines += [
            f"  {p['wiki']} ns={p['ns']} {p['title']}: {p['reverts']} reverts by {p['users']} "
            f"editors, {clock(p['first_ts'])} to {clock(p['last_ts'])}  {p['url']}"
            for p in flagged_pages(db, kind, 8)
        ]
    return "\n".join(lines)
