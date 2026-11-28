-- Why a PC's lobby scan fails (site error code such as API_KEY_EXPIRED, or SCAN_TIMEOUT), so the backoffice and AI
-- diagnosis can name the cause instead of only showing a stale lobby (site 1006, 2026-11-28: expired client API key).
-- Written by the worker on change and once a minute while failing; NULL after a successful scan.
IF COL_LENGTH(N'scheduler.MachineAssignment',N'LobbyErrorCode') IS NULL
 ALTER TABLE scheduler.MachineAssignment ADD LobbyErrorCode varchar(64) NULL,
  LobbyErrorSinceUtc datetime2(3) NULL, LobbyErrorUtc datetime2(3) NULL;
GO
