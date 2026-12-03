from contextlib import contextmanager

from schedule_controller import cleanup


class Scheduler:
    def __init__(self, counts): self.counts, self.executed = counts, []

    @contextmanager
    def transaction(self): yield self

    def one(self, sql): return {"n": self.counts.pop(0)}
    def execute(self, sql): self.executed.append(sql)


def test_repeats_full_batches_then_rotates_the_large_tables():
    s = Scheduler([cleanup.HAND_BATCH, 3, 5])
    assert cleanup.tick(s) == cleanup.HAND_BATCH + 3
    assert s.counts == [5] and s.executed == ["EXEC scheduler.RotateLogTables"]


def test_a_backlog_stops_at_the_time_limit(monkeypatch):
    monkeypatch.setattr(cleanup, "BUDGET_SECONDS", 0)
    s = Scheduler([cleanup.HAND_BATCH])
    assert cleanup.tick(s) == 0 and s.executed
