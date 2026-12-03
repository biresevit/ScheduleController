"""Checks every site's health and reports problems by Telegram (timer in function_app.py, every 5 minutes).

Thresholds come from the two weeks before 2026-12-03: ring entries normally reach 93-100% of the schedule, MTTs about
99% of their plan, and an hour has up to ~50 missed turns. A site with joins paused is only checked for missed turns.
"""
from __future__ import annotations

import json
import logging
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from .cloud_scheduler import CloudScheduler, aware, mtt_progress
from .mtt_plans import desired, parse_info, plan_from_row, registration_window, series_name
from .rules import Window, target_at

log = logging.getLogger(__name__)

LOBBY_STALE_MINUTES = 10
OFFLINE_MINUTES = 5
TIMEOUTS_PER_HOUR = 100
DATABASE_FULL_PERCENT = 80
OPERATOR_SITE = 1   # the database is shared: only the operator of the system is told about it
# How long a problem must last before it is reported (the other checks have the time in their condition).
HOLD = {"ring": timedelta(minutes=45), "mtt": timedelta(minutes=15)}
CLEAR_AFTER = timedelta(minutes=10)   # healthy this long: the problem is over
REMIND_EVERY = timedelta(hours=3)


def behind(actual: int, target: int, share: float, gap: int) -> bool:
    return target - actual >= gap and actual < target * share


def check_site(db, site, now) -> dict:
    """{check key: problem text, or None when healthy}. A check that does not apply now is left out."""
    sid = site["SiteId"]
    n = db.one("SELECT COUNT(*) AS n FROM scheduler.ActionTimeout WHERE SiteId=? AND OccurredUtc>=DATEADD(hour,-1,SYSUTCDATETIME())", sid)["n"]
    result = {"timeouts": f"{n} missed turns in the last hour" if n >= TIMEOUTS_PER_HOUR else None}
    if sid == OPERATOR_SITE:
        size = db.one("""SELECT SUM(CAST(FILEPROPERTY(name,'SpaceUsed') AS bigint))/128 AS used,
            CAST(DATABASEPROPERTYEX(DB_NAME(),'MaxSizeInBytes') AS bigint)/1048576 AS size FROM sys.database_files WHERE type=0""")
        percent = 100 * size["used"] // size["size"]
        result["database"] = f"Database {percent}% full ({size['used']} of {size['size']} MB)" if percent >= DATABASE_FULL_PERCENT else None
    machines = db.rows("""SELECT MachineId,LastHeartbeatUtc,LobbyErrorCode,LobbyErrorSinceUtc FROM scheduler.MachineAssignment
        WHERE SiteId=? AND IsEnabled=1 AND MaintenanceTaskId IS NULL""", sid)
    if not site["SchedulingEnabled"] or site["JoinsPaused"] or not machines:
        return result
    for m in machines:
        seen = aware(m["LastHeartbeatUtc"])
        online = seen is not None and now - seen < timedelta(minutes=OFFLINE_MINUTES)
        result[f"pc:{m['MachineId']}"] = None if online else f"PC {m['MachineId']} is offline"

    limit = timedelta(minutes=LOBBY_STALE_MINUTES)
    newest = aware(db.one("SELECT MAX(ObservedUtc) AS t FROM scheduler.LobbyTable WHERE SiteId=? AND TableType='RING'", sid)["t"])
    errors = [f"PC {m['MachineId']}: {m['LobbyErrorCode']}" for m in machines
              if m["LobbyErrorCode"] and now - aware(m["LobbyErrorSinceUtc"]) >= limit]
    if newest is None or now - newest >= limit:
        result["lobby"] = "Lobby not updated for %s (%s)" % (
            "a long time" if newest is None else f"{int((now - newest).total_seconds() // 60)} min",
            ", ".join(errors) or "no scan error: the casino may list no tables, e.g. in maintenance")
    else:
        result["lobby"] = "Lobby scan failing on " + ", ".join(errors) if errors else None

    windows = [Window(r["Weekday"], r["StartMinute"], r["EndMinute"], r["TargetEntries"]) for r in
               db.rows("SELECT * FROM scheduler.ScheduleWindow WHERE SiteId=? AND COALESCE(Format,'RING')='RING'", sid)]
    target = target_at(windows, now, site["TimeZone"])
    seated = db.one("""SELECT COUNT(*) AS n FROM scheduler.Entry e JOIN scheduler.LobbyTable t ON t.SiteId=e.SiteId AND t.TableId=e.TableId
        WHERE e.SiteId=? AND e.IsOpen=1 AND t.TableType='RING' AND e.Status IN ('seated','sitting_out','draining')
          AND e.LastConfirmedUtc>=DATEADD(minute,-5,SYSUTCDATETIME())""", sid)["n"]
    result["ring"] = f"Ring entries {seated} of {target} scheduled" if behind(seated, target, .7, 5) else None

    plans = {r["SeriesName"]: plan_from_row(r) for r in db.rows("SELECT * FROM scheduler.MttPlan WHERE SiteId=?", sid)}
    progress = mtt_progress(db, sid) if plans else {}
    for t in db.rows("""SELECT TableId,TableName,StartUtc,TournamentInfo FROM scheduler.LobbyTable WHERE SiteId=? AND TableType='MTT'
            AND TournamentState<>'completed' AND StartUtc BETWEEN DATEADD(day,-1,SYSUTCDATETIME()) AND DATEADD(day,2,SYSUTCDATETIME())""", sid):
        plan, info, start = plans.get(series_name(t["TableName"])), parse_info(t["TournamentInfo"]), aware(t["StartUtc"])
        if plan is None or not plan.total:
            continue
        first, last = registration_window(plan, start, info)
        if not first <= now <= last + HOLD["mtt"] * 2:
            continue  # nothing is due yet, or nobody can register any more
        done, due = progress[t["TableId"]].registered if t["TableId"] in progress else 0, desired(plan, start, now, info)
        result[f"mtt:{t['TableId']}"] = (f"MTT {t['TableName']}: {done} registered, {due} due by now (plan {plan.total})"
                                         if behind(done, due, .8, 3) else None)
    return result


def due(open_alerts: dict, results: dict, now) -> tuple[list, list, list]:
    """(keys to report, keys that recovered, keys to close silently) from the open HealthAlert rows by key."""
    report, recovered, dropped = [], [], []
    for key, row in open_alerts.items():
        if results.get(key):
            alerted = aware(row["AlertedUtc"])
            if (now - alerted >= REMIND_EVERY if alerted else now - aware(row["FirstSeenUtc"]) >= HOLD.get(key.split(":")[0], timedelta(0))):
                report.append(key)
        elif now - aware(row["LastBadUtc"]) >= CLEAR_AFTER:
            (recovered if key in results and row["AlertedUtc"] else dropped).append(key)
    return report, recovered, dropped


def send(token: str, chat_id: int, text: str) -> bool:
    request = urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage",
        data=json.dumps({"chat_id": chat_id, "text": text}).encode(), headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status == 200
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        # Never log the request: its URL holds the bot token.
        log.warning("Telegram message to chat %s failed: %s %s", chat_id, type(exc).__name__, getattr(exc, "code", ""))
        return False


def open_rows(db, site_id) -> dict:
    return {r["CheckKey"]: r for r in db.rows("SELECT * FROM scheduler.HealthAlert WHERE SiteId=? AND ClosedUtc IS NULL", site_id)}


def tick_site(scheduler, site, token, send=send) -> dict:
    sid = site["SiteId"]
    with scheduler.transaction() as db:
        now = aware(db.one("SELECT SYSUTCDATETIME() AS now")["now"])
        results = check_site(db, site, now)
        rows = open_rows(db, sid)
        for key, problem in results.items():
            if problem and key in rows:
                db.execute("UPDATE scheduler.HealthAlert SET Detail=?,LastBadUtc=SYSUTCDATETIME() WHERE AlertId=?", problem[:500], rows[key]["AlertId"])
            elif problem:
                db.execute("""INSERT scheduler.HealthAlert(SiteId,CheckKey,Detail,FirstSeenUtc,LastBadUtc)
                    VALUES(?,?,?,SYSUTCDATETIME(),SYSUTCDATETIME())""", sid, key[:120], problem[:500])
        rows = open_rows(db, sid)
        report, recovered, dropped = due(rows, results, now)
        for key in recovered + dropped:
            db.execute("UPDATE scheduler.HealthAlert SET ClosedUtc=SYSUTCDATETIME() WHERE AlertId=?", rows[key]["AlertId"])
        chats = [r["ChatId"] for r in db.rows("SELECT ChatId FROM scheduler.AlertRecipient WHERE IsEnabled=1 AND (CustomerId IS NULL OR CustomerId=?)", site["CustomerId"])]
    # Sent after the commit: a slow Telegram must not hold locks.
    zone, name = ZoneInfo(site["TimeZone"]), f"{site['Casino']} (site {sid})"
    since = lambda key: aware(rows[key]["FirstSeenUtc"]).astimezone(zone).strftime("%d %b %H:%M")
    lines = [f"⚠️ {rows[k]['Detail']}\n   since {since(k)}" for k in report] + [f"✅ Solved (was: {rows[k]['Detail']})" for k in recovered]
    if lines:
        text = "\n".join([name, *lines])[:4000]
        log.warning("Health alert for %s recipient(s): %s", len(chats), text)
        if token and any([send(token, chat, text) for chat in chats]) and report:
            with scheduler.transaction() as db:
                for key in report:
                    db.execute("UPDATE scheduler.HealthAlert SET AlertedUtc=SYSUTCDATETIME() WHERE AlertId=?", rows[key]["AlertId"])
    return {"site_id": sid, "open": len(rows) - len(recovered) - len(dropped), "reported": len(report), "recovered": len(recovered)}


def tick(scheduler=None, token=None) -> list:
    scheduler = scheduler or CloudScheduler()
    token = token or os.getenv("TELEGRAM_BOT_TOKEN")
    with scheduler.transaction() as db:
        sites = db.rows("SELECT * FROM scheduler.Site WHERE SchedulingEnabled=1")
    results = []
    for site in sites:
        try:
            results.append(tick_site(scheduler, site, token))
        except Exception:
            log.exception("Health check of site %s failed", site["SiteId"])
    return results
