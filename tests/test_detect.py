from radar.detect import classify


def revert(ts, user, reverted, actor="user"):
    return {"ts": ts, "user": user, "reverted_user": reverted, "actor": actor}


def test_below_threshold():
    assert classify([revert(0, "a", "b"), revert(1, "b", "a")]) is None


def test_reverts_spread_over_more_than_an_hour_do_not_count():
    assert classify([revert(0, "a", "b"), revert(1800, "b", "a"), revert(3601, "a", "b")]) is None


def test_bots_and_self_reverts_are_ignored():
    reverts = [revert(0, "a", "b"), revert(1, "a", "a"), revert(2, "bot", "b", actor="bot")]
    assert classify([*reverts, revert(3, "b", "a")]) is None


def test_unknown_reverted_editor_can_only_be_a_burst():
    assert classify([revert(n, "a", None) for n in range(3)])["kind"] == "revert_burst"
