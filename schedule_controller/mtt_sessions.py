"""Future MTT registrations stay offline; paced returns start real playing sessions."""
from datetime import timedelta
import json
import uuid

LOGIN_LEAD = timedelta(minutes=30)


def release_stale_idle_leases(db, site_id):
    """A reconciled replacement worker proves an account with only parked entries is offline.

    Parked registrations are commitments, not active poker connections. They must
    not keep an earlier worker's reconciliation lease and block their own return.
    Active entries and workers still reconciling retain their ownership fences.
    """
    return db.execute("""DELETE l FROM scheduler.AccountLease l
        JOIN scheduler.MachineAssignment a ON a.SiteId=l.SiteId AND a.MachineId=l.MachineId
        WHERE l.SiteId=? AND l.RequiresReconciliation=1 AND a.IsReady=1 AND a.WorkerEpoch<>l.WorkerEpoch
          AND a.LastHeartbeatUtc>=DATEADD(second,-180,SYSUTCDATETIME())
          AND NOT EXISTS(SELECT 1 FROM scheduler.Entry e
              WHERE e.BotAccountId=l.BotAccountId AND e.IsOpen=1 AND e.IsParked=0)""",site_id).rowcount


def waits_for_mtt(table, stamp):
    start = table.get('start')
    return (table.get('table_type') == 'MTT' and table.get('tournament_state') == 'registering'
            and start is not None and start > stamp + LOGIN_LEAD)


def unregister_ended_sngs(db, site):
    """An SNG registration must not keep a session open past its planned end. Until the SNG starts the bot only
    waits, so at the session's end the registration is cancelled (the operator's Unregister task) and the session
    can end. A 6-max that bots alone filled to 5/6 kept four accounts in sessions three days past their end and out
    of ring play (site 1, 2026-11-09..12). A started SNG is played to the end; MTTs park instead (wake_registrations).
    Returns the number of unregister tasks created."""
    sid = site['SiteId']
    rows = db.rows("""SELECT e.EntryId,e.MachineId,e.TableId,a.WorkerEpoch FROM scheduler.Entry e
        JOIN scheduler.LobbyTable l ON l.SiteId=e.SiteId AND l.TableId=e.TableId
        JOIN scheduler.AccountSession s ON s.BotAccountId=e.BotAccountId AND s.IsOpen=1
        JOIN scheduler.MachineAssignment a ON a.SiteId=e.SiteId AND a.MachineId=e.MachineId
        WHERE e.SiteId=? AND e.IsOpen=1 AND e.IsParked=0 AND e.Status='joining' AND e.PlayTableId IS NULL
          AND l.TableType='SNG' AND l.TournamentState='registering' AND s.PlannedEndUtc<=SYSUTCDATETIME()
          AND a.WorkerEpoch IS NOT NULL
          AND NOT EXISTS(SELECT 1 FROM scheduler.Command c WHERE c.EntryId=e.EntryId AND c.IsOpen=1)
          AND NOT EXISTS(SELECT 1 FROM scheduler.Command c WHERE c.EntryId=e.EntryId AND c.Kind='leave'
              AND c.Status='failed' AND c.UpdatedUtc>=DATEADD(minute,-5,SYSUTCDATETIME()))""", sid)
    for row in rows:
        cid = str(uuid.uuid4())
        payload = json.dumps({'unregister': True, 'format': 'SNG', 'reason': 'session_end',
                              'tournament_id': int(str(row['TableId']).lstrip('T'))})
        db.execute("""INSERT scheduler.Command(CommandId,SiteId,EntryId,MachineId,WorkerEpoch,Kind,Status,IsOpen,
            ConfigVersion,PayloadJson,NotBeforeUtc,ExpiresUtc) VALUES(?,?,?,?,?,'leave','pending',1,?,?,
            SYSUTCDATETIME(),DATEADD(minute,10,SYSUTCDATETIME()))""",
            cid, sid, row['EntryId'], row['MachineId'], row['WorkerEpoch'], site['ConfigVersion'], payload)
        db.execute('INSERT scheduler.Outbox(CommandId,AvailableUtc) VALUES(?,SYSUTCDATETIME())', cid)
    return len(rows)


def wake_registrations(db, site, stamp, rng, session_factory):
    """Under the site lock: return to an existing commitment, without another registration.

    Account table/session/playtime limits and machine entry caps govern new
    commitments. Already registered MTTs must be played even above those limits;
    ownership, machine readiness and maintenance checks still apply.
    """
    sid = site['SiteId']
    db.execute("""UPDATE e SET IsOpen=0,Status='closed',ClosedUtc=SYSUTCDATETIME()
        FROM scheduler.Entry e JOIN scheduler.LobbyTable l ON l.SiteId=e.SiteId AND l.TableId=e.TableId
        WHERE e.SiteId=? AND e.IsOpen=1 AND l.TournamentState='completed' AND l.TableType='MTT'
          AND (e.IsParked=1 OR (e.SeatedUtc IS NULL AND e.Status IN ('reserved','joining')))""", sid)
    next_due = site.get('NextMttLoginUtc')
    now = stamp.replace(tzinfo=None)
    if next_due is not None and next_due > now + timedelta(seconds=30):
        return 0
    rows = db.rows("""SELECT e.*,l.StartUtc,l.TournamentState,p.MaxTables,p.SessionMinMinutes,p.SessionMaxMinutes,
            s.SessionId AS OpenSessionId,s.MachineId AS SessionMachine
        FROM scheduler.Entry e WITH(UPDLOCK,HOLDLOCK)
        JOIN scheduler.LobbyTable l ON l.SiteId=e.SiteId AND l.TableId=e.TableId
        JOIN scheduler.AccountPolicy p ON p.BotAccountId=e.BotAccountId AND p.SiteId=e.SiteId
        JOIN dbo.BotAccount b ON b.BotAccountId=e.BotAccountId
        LEFT JOIN scheduler.AccountSession s ON s.BotAccountId=e.BotAccountId AND s.IsOpen=1
        WHERE e.SiteId=? AND e.IsOpen=1 AND e.IsParked=1 AND p.IsEnabled=1 AND b.IsActive=1
          AND (l.TournamentState='running' OR l.StartUtc<=DATEADD(minute,30,?))
          AND NOT EXISTS(SELECT 1 FROM scheduler.Command c WHERE c.EntryId=e.EntryId AND c.IsOpen=1)
          AND NOT EXISTS(SELECT 1 FROM scheduler.Command c WHERE c.EntryId=e.EntryId AND c.Status='failed'
              AND c.UpdatedUtc>=DATEADD(minute,-5,SYSUTCDATETIME())
              AND JSON_VALUE(c.PayloadJson,'$.resume_registration')='true')
        ORDER BY l.StartUtc,e.CreatedUtc,e.EntryId""", sid, now)
    for row in rows:
        aid = row['BotAccountId']
        lease = db.one('SELECT * FROM scheduler.AccountLease WITH(UPDLOCK,HOLDLOCK) WHERE BotAccountId=?', aid)
        owner = row['SessionMachine'] or (lease and lease['MachineId'])
        machines = db.rows("""SELECT a.*,COALESCE(c.MaxEntries,a.MaxEntries) AS Capacity,
                (SELECT COUNT(*) FROM scheduler.Entry x WHERE x.MachineId=a.MachineId AND x.IsOpen=1 AND x.IsParked=0) AS Used
            FROM scheduler.MachineAssignment a LEFT JOIN scheduler.MachineCapacity c ON c.MachineId=a.MachineId
            WHERE a.SiteId=? AND a.IsEnabled=1 AND a.IsReady=1 AND a.MaintenanceTaskId IS NULL
              AND COALESCE(c.IsEnabled,1)=1 AND a.LastHeartbeatUtc>=DATEADD(second,-180,SYSUTCDATETIME())
            ORDER BY a.MachineId""", sid)
        machines = [m for m in machines if m['Capacity'] > 0 and (owner is None or m['MachineId'] == owner)
                    and (not lease or not lease['RequiresReconciliation']
                         and str(lease['WorkerEpoch']).lower() == str(m['WorkerEpoch']).lower())]
        if not machines:
            continue
        machine = min(machines, key=lambda m: (m['Used'] / max(1, m['Capacity']), m['MachineId']))
        mid, epoch = machine['MachineId'], machine['WorkerEpoch']
        due = max(now, next_due) if next_due else now
        if not lease:
            db.execute("""INSERT scheduler.AccountLease(BotAccountId,SiteId,MachineId,WorkerEpoch,LeaseToken,
                LeaseUntilUtc,LastConfirmedUtc) VALUES(?,?,?,?,?,DATEADD(second,90,?),SYSUTCDATETIME())""",
                aid, sid, mid, epoch, str(uuid.uuid4()), due)
        session = session_factory(db, sid, aid, mid, epoch, row, due.replace(tzinfo=stamp.tzinfo), rng)
        db.execute("""UPDATE scheduler.Entry SET MachineId=?,WorkerEpoch=?,SessionId=?,IsParked=0,
            Status='reserved' WHERE EntryId=? AND IsParked=1""", mid, epoch, session, row['EntryId'])
        cid = str(uuid.uuid4())
        plan = {k: bool(row[c]) for k, c in (('rebuy', 'TournamentRebuy'), ('addon', 'TournamentAddon'))
                if row.get(c) is not None}
        payload = json.dumps({'account_id': aid, 'table_id': row['TableId'], 'format': 'MTT',
                              'resume_registration': True,'new_session':row['OpenSessionId'] is None, **plan})
        db.execute("""INSERT scheduler.Command(CommandId,SiteId,EntryId,MachineId,WorkerEpoch,Kind,Status,IsOpen,
            ConfigVersion,PayloadJson,NotBeforeUtc,ExpiresUtc) VALUES(?,?,?,?,?,'join','pending',1,?,?,?,?)""",
            cid, sid, row['EntryId'], mid, epoch, site['ConfigVersion'], payload, due, due + timedelta(minutes=30))
        db.execute('INSERT scheduler.Outbox(CommandId,AvailableUtc) VALUES(?,?)', cid, due)
        # Existing logins need no new login gap, but still take a separate scheduler tick.
        gap = rng.uniform(site['MinJoinGapSeconds'], max(site['MinJoinGapSeconds'], site['MaxJoinGapSeconds']))
        db.execute('UPDATE scheduler.Site SET NextMttLoginUtc=? WHERE SiteId=?', due + timedelta(seconds=max(1, gap)), sid)
        return 1
    return 0
