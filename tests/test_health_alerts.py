from datetime import datetime, timedelta, timezone

from schedule_controller.health_alerts import behind, due

NOW = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)


def row(first, bad=0, alerted=None):
    ago = lambda m: None if m is None else (NOW - timedelta(minutes=m)).replace(tzinfo=None)
    return {"FirstSeenUtc": ago(first), "LastBadUtc": ago(bad), "AlertedUtc": ago(alerted)}


def test_behind_needs_both_share_and_gap():
    assert behind(50, 100, .7, 5) and not behind(75, 100, .7, 5) and not behind(1, 4, .7, 5) and not behind(0, 0, .7, 5)


def test_problem_is_reported_after_its_hold_and_repeated_every_three_hours():
    bad = {"ring": "low", "lobby": "stale"}
    assert due({"ring": row(40), "lobby": row(0)}, bad, NOW) == (["lobby"], [], [])
    assert due({"ring": row(45)}, bad, NOW)[0] == ["ring"]
    assert due({"ring": row(300, alerted=100)}, bad, NOW)[0] == []
    assert due({"ring": row(300, alerted=180)}, bad, NOW)[0] == ["ring"]


def test_recovery_waits_and_is_only_sent_for_reported_problems():
    ok = {"ring": None}
    assert due({"ring": row(90, bad=5, alerted=40)}, ok, NOW) == ([], [], [])
    assert due({"ring": row(90, bad=10, alerted=40)}, ok, NOW) == ([], ["ring"], [])
    assert due({"ring": row(20, bad=10)}, ok, NOW) == ([], [], ["ring"])
    # A finished tournament no longer has a check: closed without claiming a recovery.
    assert due({"mtt:T1": row(90, bad=10, alerted=40)}, ok, NOW) == ([], [], ["mtt:T1"])
