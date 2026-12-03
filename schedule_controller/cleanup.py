"""Deletes old rows every hour, so the database does not fill up (timer in function_app.py).

On 2026-12-03 pokerdb reached its size limit: every write failed, the PC workers restarted and all seats were lost.
Hand histories are kept 14 days; sql/049_cleanup.sql does the two largest tables.
"""
from __future__ import annotations

import time

from .cloud_scheduler import CloudScheduler

HAND_DAYS = 14
HAND_BATCH = 400       # few enough row locks that SQL Server does not lock the whole table
BUDGET_SECONDS = 45

# Ids grow with the upload time, so the oldest hands are the first ones.
HANDS = f"""SET NOCOUNT ON; DECLARE @old TABLE(Id bigint PRIMARY KEY);
    INSERT @old SELECT Id FROM (SELECT TOP({HAND_BATCH}) Id,UploadedUtc FROM dbo.CustomerHandHistory ORDER BY Id) h
        WHERE h.UploadedUtc<DATEADD(day,-{HAND_DAYS},SYSUTCDATETIME());
    DELETE r FROM reporting.HandPlayerResult r JOIN @old o ON o.Id=r.HandHistoryId;
    DELETE p FROM reporting.HandProcessing p JOIN @old o ON o.Id=p.HandHistoryId;
    DELETE h FROM dbo.CustomerHandHistory h JOIN @old o ON o.Id=h.Id; SELECT @@ROWCOUNT AS n"""


def tick(scheduler=None) -> int:
    """Returns the number of hands deleted; a backlog is finished by the next runs."""
    scheduler = scheduler or CloudScheduler()
    deadline, hands = time.monotonic() + BUDGET_SECONDS, 0
    while time.monotonic() < deadline:
        with scheduler.transaction() as db:
            n = db.one(HANDS)["n"]
        hands += n
        if n < HAND_BATCH:
            break
    with scheduler.transaction() as db:
        db.execute("EXEC scheduler.RotateLogTables")
    return hands
