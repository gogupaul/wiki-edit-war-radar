"""Decide whether the reverts on one page look like an edit war or a one-sided clean-up."""

WINDOW = 3600  # seconds
MIN_REVERTS = 3


def classify(reverts: list[dict]) -> dict | None:
    """`reverts`: dicts with ts, user, reverted_user, actor, for a single page.

    Looks at every WINDOW-long span. Bot reverts and self-reverts are ignored.
    - edit_war:     at least MIN_REVERTS reverts and two editors who reverted each other
    - revert_burst: at least MIN_REVERTS reverts, all one-way (typically vandalism clean-up)
    """
    human = sorted(
        (
            r
            for r in reverts
            if r["actor"] != "bot" and r["user"] and r["user"] != r["reverted_user"]
        ),
        key=lambda r: r["ts"],
    )
    best = None
    for i, first in enumerate(human):
        span = [r for r in human[i:] if r["ts"] - first["ts"] <= WINDOW]
        if len(span) < MIN_REVERTS:
            continue
        pairs = {(r["user"], r["reverted_user"]) for r in span}
        mutual = any((b, a) in pairs for a, b in pairs)
        found = {
            "kind": "edit_war" if mutual else "revert_burst",
            "reverts": len(span),
            "users": len({r["user"] for r in span}),
            "first_ts": span[0]["ts"],
            "last_ts": span[-1]["ts"],
        }
        rank = (mutual, len(span))
        if best is None or rank > best[0]:
            best = (rank, found)
    return best and best[1]
