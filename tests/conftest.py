from pathlib import Path

import pytest

from radar.log import PartitionedLog
from radar.source import collect

FIXTURE = Path(__file__).parent / "fixtures" / "sample.sse"
LAST = 1767261920.0  # stream time of the last event in the fixture


def fixture_stream(since, last_id):
    return iter(FIXTURE.read_text().splitlines())


@pytest.fixture
def log(tmp_path):
    log = PartitionedLog(tmp_path / "log", partitions=4)
    collect(log, until=LAST, open_stream=fixture_stream)
    return log
