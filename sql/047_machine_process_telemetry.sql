-- Per-process CPU and event-loop health of a PC, so an overloaded or blocked worker can be told apart from a busy
-- machine. The worker runs every bot in one Python process whose code uses one core at a time: on 28 Nov 2026 PC 1030
-- showed 11-15 % machine CPU with ~170 entries, which can mean a saturated worker on an 8-core PC.
-- WorkerCpuPercent/DecisionCpuPercent: 100 = one full core. LoopLag*: how late the worker's event loop woke up since
-- the previous sample. LoopStallSeconds: the longest time the loop did not run at all.
IF COL_LENGTH(N'scheduler.MachineTelemetry',N'LogicalCpus') IS NULL
 ALTER TABLE scheduler.MachineTelemetry ADD LogicalCpus smallint NULL, MaxCoreCpuPercent decimal(5,2) NULL,
  WorkerCpuPercent decimal(7,2) NULL, WorkerMemoryMb int NULL, WorkerThreads smallint NULL,
  DecisionCpuPercent decimal(7,2) NULL, DecisionMemoryMb int NULL,
  LoopLagMaxMs int NULL, LoopLagAvgMs int NULL, LoopStallSeconds int NULL;
GO
