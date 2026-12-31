import pytest
from conftest import FIXTURE, LAST, fixture_stream

from radar import processor, report
from radar.cli import main
from radar.log import PartitionedLog
from radar.source import collect, parse_sse


def snapshot(db_path):
    db = processor.connect(db_path)
    tables = ("windows", "flagged", "reverts", "late", "offsets", "watermarks")
    result = {t: sorted(tuple(r) for r in db.execute(f"SELECT * FROM {t}")) for t in tables}
    db.close()
    return result


def read_all(log):
    return [r for p in range(log.partitions) for r in log.read(p)[0]]


def test_producer_drops_canaries_and_non_edits(log):
    records = read_all(log)
    assert len(records) == 16  # 18 in the fixture, minus one delete and one canary
    assert (log.root / "last_event_id").read_text() == "pos-17"


def test_parse_sse_joins_data_lines():
    assert list(parse_sse(["id: 1", "data: a", "data: b", "", ":comment", ""])) == [("1", "a\nb")]


def test_producer_reconnects_from_last_event_id(tmp_path, monkeypatch):
    monkeypatch.setattr("time.sleep", lambda s: None)
    lines = FIXTURE.read_text().splitlines()
    seen_ids = []

    def flaky(since, last_id):
        seen_ids.append(last_id)
        if last_id is None:
            yield from lines[:10]
            raise OSError("connection reset")
        yield from lines

    log = PartitionedLog(tmp_path / "log")
    collect(log, until=LAST, open_stream=flaky)
    assert seen_ids == [None, "pos-1"]
    db_path = tmp_path / "radar.db"
    processor.process(db_path, log)  # the repeated events are dropped by id
    assert len(snapshot(db_path)["reverts"]) == 6


def test_edit_war_and_revert_burst(tmp_path, log):
    processor.process(tmp_path / "radar.db", log)
    db = processor.connect(tmp_path / "radar.db")
    war = report.flagged_pages(db, "edit_war")
    burst = report.flagged_pages(db, "revert_burst")
    assert [(p["title"], p["reverts"], p["users"]) for p in war] == [("Disputed_page", 3, 2)]
    assert [(p["title"], p["reverts"], p["users"]) for p in burst] == [("Vandalised_page", 3, 2)]


def test_duplicates_late_events_and_actor_counts(tmp_path, log):
    # One partition makes the watermark, and so the late event, easy to reason about.
    single = PartitionedLog(tmp_path / "single", partitions=1)
    collect(single, until=LAST, open_stream=fixture_stream)
    processor.process(tmp_path / "radar.db", single)
    db = processor.connect(tmp_path / "radar.db")
    assert db.execute("SELECT COUNT(*) FROM seen").fetchone()[0] == 15  # one duplicate
    assert [tuple(r) for r in db.execute("SELECT event_id, seconds_behind FROM late")] == [
        ("e15", 290.0)
    ]
    totals = {a["actor"]: a["edits"] for a in report.actor_totals(db)}
    assert totals == {"user": 9, "temp": 3, "bot": 2}


@pytest.mark.parametrize("batch", [1, 3, 1000])
def test_result_does_not_depend_on_batch_size(tmp_path, log, batch):
    processor.process(tmp_path / "whole.db", log)
    processor.process(tmp_path / "batched.db", log, batch=batch)
    assert snapshot(tmp_path / "batched.db") == snapshot(tmp_path / "whole.db")


def test_crash_mid_batch_rolls_back_and_resumes(tmp_path, log, monkeypatch):
    processor.process(tmp_path / "clean.db", log)
    real, calls = processor.apply, []

    def crashing(*args):
        calls.append(1)
        if len(calls) == 9:
            raise RuntimeError("killed")
        return real(*args)

    monkeypatch.setattr(processor, "apply", crashing)
    with pytest.raises(RuntimeError):
        processor.process(tmp_path / "crash.db", log, batch=3)
    monkeypatch.setattr(processor, "apply", real)
    processor.process(tmp_path / "crash.db", log, batch=3)
    assert snapshot(tmp_path / "crash.db") == snapshot(tmp_path / "clean.db")


def test_cli_replay_rebuilds_the_same_state(tmp_path, log, capsys):
    data = ["--data", str(log.root.parent)]
    main([*data, "process"])
    before = snapshot(tmp_path / "radar.db")
    main([*data, "replay"])
    main([*data, "report"])
    assert snapshot(tmp_path / "radar.db") == before
    out = capsys.readouterr().out
    assert "edit_war pages: 1" in out
    assert "Alice" not in out  # reports never name editors
