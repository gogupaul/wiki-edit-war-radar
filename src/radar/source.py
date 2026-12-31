"""Producer: Wikimedia EventStreams (server-sent events) into the partitioned log."""

import json
import os
import time
from collections.abc import Iterable, Iterator
from datetime import datetime

import httpx

from radar.log import PartitionedLog

STREAM_URL = "https://stream.wikimedia.org/v2/stream/mediawiki.page_change.v1"
# Wikimedia's User-Agent policy asks for contact details: set WIKI_RADAR_CONTACT.
CONTACT = os.environ.get("WIKI_RADAR_CONTACT", "personal portfolio project")
USER_AGENT = f"wiki-edit-war-radar/0.1 ({CONTACT})"


def epoch(iso: str) -> float:
    return datetime.fromisoformat(iso).timestamp()


def parse_sse(lines: Iterable[str]) -> Iterator[tuple[str | None, str]]:
    """Yield (event id, data) for each complete server-sent event."""
    event_id, data = None, []
    for line in lines:
        if line.startswith("id:"):
            event_id = line[3:].strip()
        elif line.startswith("data:"):
            data.append(line[5:].removeprefix(" "))
        elif not line and data:
            yield event_id, "\n".join(data)
            data = []


def to_record(event: dict) -> dict | None:
    """Keep only page edits and creations, and only the fields the processor needs."""
    if event.get("meta", {}).get("domain") == "canary":  # synthetic health-check events
        return None
    if event.get("page_change_kind") not in ("edit", "create"):
        return None
    revision, page = event["revision"], event["page"]
    editor = revision.get("editor") or {}  # absent when the username was suppressed
    revert = revision.get("revert")
    return {
        "id": event["meta"]["id"],
        "ts": epoch(revision["rev_dt"]),  # event time: when the edit was saved
        "published": epoch(event["meta"]["dt"]),  # when it entered the stream
        "wiki": event["wiki_id"],
        "domain": event["meta"]["domain"],
        "page_id": page["page_id"],
        "title": page["page_title"],
        "ns": page["namespace_id"],
        "rev_id": revision["rev_id"],
        "user": editor.get("user_text"),
        "actor": "bot" if editor.get("is_bot") else "temp" if editor.get("is_temp") else "user",
        "revert": revert
        and {"method": revert["method"], "newest": revert.get("rev_reverted_newest_id")},
    }


def stream_lines(since: str | None, last_id: str | None) -> Iterator[str]:
    headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
    if last_id:
        headers["Last-Event-ID"] = last_id
    params = {"since": since} if since and not last_id else None
    timeout = httpx.Timeout(30.0)
    with httpx.stream("GET", STREAM_URL, params=params, headers=headers, timeout=timeout) as r:
        r.raise_for_status()
        yield from r.iter_lines()


def collect(
    log: PartitionedLog,
    since: str | None = None,
    until: float | None = None,
    seconds: float | None = None,
    batch_size: int = 500,
    open_stream=stream_lines,
) -> int:
    """Copy the stream into the log until `until` (stream time) or after `seconds`.

    The resume position is saved only after the records before it are on disk, so a crash
    can repeat events (the processor drops repeats) but cannot skip them.
    """
    log.recover()
    checkpoint = log.root / "last_event_id"
    # An explicit `since` overrides the saved position.
    last_id = checkpoint.read_text() if checkpoint.exists() and not since else None
    batch: list[tuple[str, dict]] = []
    written, failures = 0, 0
    started = flushed = time.monotonic()

    def flush() -> None:
        nonlocal batch, written, flushed
        log.append(batch)
        written += len(batch)
        batch, flushed = [], time.monotonic()
        if last_id:
            tmp = checkpoint.with_suffix(".tmp")
            tmp.write_text(last_id)
            os.replace(tmp, checkpoint)

    while True:
        try:
            for event_id, data in parse_sse(open_stream(since, last_id)):
                event = json.loads(data)
                record = to_record(event)
                if record:
                    batch.append((f"{record['wiki']}:{record['page_id']}", record))
                last_id, failures = event_id, 0
                if len(batch) >= batch_size or time.monotonic() - flushed >= 2:
                    flush()
                    print(f"\r{written:,} records, at {event['meta']['dt']}", end="", flush=True)
                done = until is not None and epoch(event["meta"]["dt"]) >= until
                if done or (seconds is not None and time.monotonic() - started >= seconds):
                    flush()
                    return written
        except (httpx.HTTPError, OSError) as error:
            # WMF closes connections after 15 minutes; resume from the last event id.
            failures += 1
            if failures > 5:
                raise
            print(f"\nstream error ({error!r}), reconnecting", flush=True)
            time.sleep(2**failures)
        else:
            time.sleep(1)  # the server closed the stream; do not reconnect in a tight loop
        flush()
        if seconds is not None and time.monotonic() - started >= seconds:
            return written
