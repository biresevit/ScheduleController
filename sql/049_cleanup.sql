-- Keeps the database from filling up; run hourly by the scheduler function (schedule_controller/cleanup.py).
-- AccountInterval and TableActionClaim only stop a retry from counting or playing something twice, and nothing reads
-- their old rows (the daily totals are in AccountDay). Deleting millions of rows takes hours of disk I/O on S1, so
-- once a week the table is swapped for an empty one and the previous one is dropped: rows live 7 to 14 days.
CREATE OR ALTER PROCEDURE scheduler.RotateLogTables WITH EXECUTE AS OWNER AS
BEGIN
    SET NOCOUNT ON; SET XACT_ABORT ON;
    SET LOCK_TIMEOUT 3000;  -- never make the PC workers wait long: the next run tries again
    IF EXISTS(SELECT 1 FROM sys.tables WHERE object_id=OBJECT_ID(N'scheduler.AccountInterval') AND create_date<DATEADD(day,-7,SYSUTCDATETIME()))
    BEGIN
        BEGIN TRAN;
        DROP TABLE IF EXISTS scheduler.AccountIntervalOld;
        EXEC sp_rename N'scheduler.AccountInterval',N'AccountIntervalOld';
        CREATE TABLE scheduler.AccountInterval (
            IntervalId uniqueidentifier NOT NULL PRIMARY KEY,
            SiteId int NOT NULL,
            BotAccountId int NOT NULL,
            MachineId int NOT NULL,
            WorkerEpoch uniqueidentifier NOT NULL,
            SequenceNumber bigint NOT NULL,
            StartUtc datetime2(3) NOT NULL,
            EndUtc datetime2(3) NOT NULL,
            EntryCount int NOT NULL CHECK(EntryCount > 0),
            CHECK(EndUtc > StartUtc)
        );
        COMMIT;
    END
    IF EXISTS(SELECT 1 FROM sys.tables WHERE object_id=OBJECT_ID(N'scheduler.TableActionClaim') AND create_date<DATEADD(day,-7,SYSUTCDATETIME()))
    BEGIN
        BEGIN TRAN;
        DROP TABLE IF EXISTS scheduler.TableActionClaimOld;
        EXEC sp_rename N'scheduler.TableActionClaim',N'TableActionClaimOld';
        CREATE TABLE scheduler.TableActionClaim (
            SiteId int NOT NULL,BotAccountId int NOT NULL,TableId nvarchar(80) NOT NULL,
            TurnKey char(64) NOT NULL,Source varchar(10) NOT NULL,
            CreatedUtc datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
            PRIMARY KEY(SiteId,BotAccountId,TableId,TurnKey)
        );
        IF DATABASE_PRINCIPAL_ID('poker_backoffice_app') IS NOT NULL
            GRANT SELECT ON scheduler.TableActionClaim TO poker_backoffice_app;
        COMMIT;
    END
END
GO
IF DATABASE_PRINCIPAL_ID('poker_scheduler_app') IS NOT NULL
BEGIN
    GRANT EXECUTE ON scheduler.RotateLogTables TO poker_scheduler_app;
    GRANT DELETE ON reporting.HandProcessing TO poker_scheduler_app;
    GRANT DELETE ON dbo.CustomerHandHistory TO poker_scheduler_app;
END
