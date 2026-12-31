import argparse
import time
from pathlib import Path

from radar import processor, report
from radar.log import PartitionedLog
from radar.source import collect


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="radar", description="Wikipedia edit war radar")
    parser.add_argument("--data", type=Path, default=Path("data"), help="data directory")
    commands = parser.add_subparsers(dest="command", required=True)

    c = commands.add_parser("collect", help="stream events into the log")
    c.add_argument("--backfill-minutes", type=float, help="start this far in the past and")
    c.add_argument("--seconds", type=float, help="stop after this many seconds")
    p = commands.add_parser("process", help="consume the log from the committed offsets")
    p.add_argument("--follow", action="store_true", help="keep waiting for new records")
    commands.add_parser("replay", help="drop all derived state and reprocess the whole log")
    commands.add_parser("report", help="print a summary")
    args = parser.parse_args(argv)

    log = PartitionedLog(args.data / "log")
    db_path = args.data / "radar.db"

    try:
        if args.command == "collect":
            since = until = None
            if args.backfill_minutes:
                until = time.time()
                since = str(int((until - args.backfill_minutes * 60) * 1000))
                since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(since) / 1000))
            written = collect(log, since=since, until=until, seconds=args.seconds)
            print(f"\nwrote {written:,} records")
        elif args.command in ("process", "replay"):
            if args.command == "replay":
                for suffix in ("", "-wal", "-shm"):
                    Path(f"{db_path}{suffix}").unlink(missing_ok=True)
            started = time.monotonic()
            total = processor.process(db_path, log, follow=getattr(args, "follow", False))
            print(f"processed {total:,} records in {time.monotonic() - started:.1f}s")
        else:
            db = processor.connect(db_path)
            print(report.summary(db, log))
            db.close()
    except KeyboardInterrupt:
        print()
