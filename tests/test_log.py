from radar.log import PartitionedLog


def test_same_key_stays_in_one_partition_and_in_order(tmp_path):
    log = PartitionedLog(tmp_path, partitions=4)
    log.append([("enwiki:1", {"n": n}) for n in range(5)])
    records, _ = log.read(log.partition_for("enwiki:1"))
    assert [r["n"] for r in records] == [0, 1, 2, 3, 4]


def test_reader_resumes_from_offset(tmp_path):
    log = PartitionedLog(tmp_path, partitions=1)
    log.append([("k", {"n": n}) for n in range(5)])
    first, offset = log.read(0, 0, limit=2)
    rest, end = log.read(0, offset)
    assert [r["n"] for r in first + rest] == [0, 1, 2, 3, 4]
    assert log.read(0, end) == ([], end)


def test_torn_write_is_hidden_from_readers_and_cut_on_recovery(tmp_path):
    log = PartitionedLog(tmp_path, partitions=1)
    log.append([("k", {"n": 1})])
    with log.path(0).open("ab") as f:
        f.write(b'{"n": 2')
    assert log.read(0)[0] == [{"n": 1}]
    log.recover()
    log.append([("k", {"n": 3})])
    assert log.read(0)[0] == [{"n": 1}, {"n": 3}]


def test_partition_count_is_fixed_at_creation(tmp_path):
    PartitionedLog(tmp_path, partitions=2)
    assert PartitionedLog(tmp_path, partitions=8).partitions == 2
