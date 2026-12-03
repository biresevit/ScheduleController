-- Health alerts sent by Telegram (schedule_controller/health_alerts.py).
--   * HealthAlert: one row per problem of a site while it lasts; AlertedUtc is the last message about it.
--   * AlertRecipient: Telegram chats that get them. CustomerId NULL: all customers.
IF OBJECT_ID(N'scheduler.HealthAlert') IS NULL
CREATE TABLE scheduler.HealthAlert (
    AlertId bigint IDENTITY(1,1) NOT NULL CONSTRAINT PK_HealthAlert PRIMARY KEY,
    SiteId int NOT NULL REFERENCES scheduler.Site(SiteId),
    CheckKey nvarchar(120) NOT NULL,
    Detail nvarchar(500) NOT NULL,
    FirstSeenUtc datetime2(3) NOT NULL,
    LastBadUtc datetime2(3) NOT NULL,
    AlertedUtc datetime2(3) NULL,
    ClosedUtc datetime2(3) NULL
);
GO
IF NOT EXISTS(SELECT 1 FROM sys.indexes WHERE name='UX_HealthAlert_Open')
    CREATE UNIQUE INDEX UX_HealthAlert_Open ON scheduler.HealthAlert(SiteId,CheckKey) WHERE ClosedUtc IS NULL;
GO
IF OBJECT_ID(N'scheduler.AlertRecipient') IS NULL
CREATE TABLE scheduler.AlertRecipient (
    ChatId bigint NOT NULL CONSTRAINT PK_AlertRecipient PRIMARY KEY,
    Name nvarchar(100) NOT NULL,
    CustomerId int NULL REFERENCES dbo.Customer(CustomerId),
    IsEnabled bit NOT NULL DEFAULT 1
);
GO
IF DATABASE_PRINCIPAL_ID('poker_scheduler_app') IS NOT NULL
BEGIN
    GRANT SELECT,INSERT,UPDATE ON scheduler.HealthAlert TO poker_scheduler_app;
    GRANT SELECT ON scheduler.AlertRecipient TO poker_scheduler_app;
    GRANT SELECT ON scheduler.ActionTimeout TO poker_scheduler_app;
END
