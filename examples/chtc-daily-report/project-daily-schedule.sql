-- The CHTC daily per-project report, kept current by the daemon.
--
-- One row per (UTC day, project). The schedule recomputes the last two days every hour,
-- so jobs whose history arrives late still land in the right day; older days keep the
-- values their last run wrote. Ratios and percentages are computed when reading
-- (project-daily-report.sql), from the stored sums and counts.
--
-- Needs: the ClassAd Script functions in chtc-report.cas, configured by 50-chtc-report.conf,
-- and the target table:  CREATE TABLE project_daily PRIMARY KEY (Day, Project)
-- On a federation hub `history` holds every AP; the ScheddName test keeps CHTC's.

CREATE SCHEDULE chtc_project_daily EVERY '1h' AS
INSERT INTO project_daily
SELECT
  time_bucket(recordTime(CompletionDate, EnteredCurrentStatus), '1d') AS Day,
  ProjectName ?: "UNKNOWN" AS Project,

  -- jobs and users
  COUNT(*) AS NumJobs,
  COUNT(DISTINCT User) AS NumUsers,

  -- CPU time, in core-seconds
  SUM(RemoteWallClockTime * cpus(RequestCpus, CpusProvisioned)) AS TotalCpuSec,
  SUM(CommittedTime * cpus(RequestCpus, CpusProvisioned)) AS GoodCpuSec,
  SUM(badWall(NumJobStarts, RemoteWallClockTime, CommittedTime, LastRemoteWallClockTime) * cpus(RequestCpus, CpusProvisioned)) AS BadCpuSec,
  SUM(badStarts(NumJobStarts, RemoteWallClockTime, CommittedTime)) AS BadStarts,

  -- job units
  SUM(jobUnits(RemoteWallClockTime, cpus(RequestCpus, CpusProvisioned), floored(RequestMemory, MemoryProvisioned), floored(RequestDisk, DiskProvisioned)) * RemoteWallClockTime) AS JobUnitSec,
  MAX(jobUnits(RemoteWallClockTime, cpus(RequestCpus, CpusProvisioned), floored(RequestMemory, MemoryProvisioned), floored(RequestDisk, DiskProvisioned))) AS MaxJobUnits,
  MEDIAN(jobUnits(RemoteWallClockTime, cpus(RequestCpus, CpusProvisioned), floored(RequestMemory, MemoryProvisioned), floored(RequestDisk, DiskProvisioned))) AS MedJobUnits,

  -- job counts by property
  COUNT(*) FILTER (WHERE isCkpt(WhenToTransferOutput, Is_resumable, SuccessCheckpointExitBySignal, SuccessCheckpointExitCode)) AS NumCkpt,
  COUNT(*) FILTER (WHERE JobStatus == 3) AS NumRmd,
  SUM(NumHolds) AS NumHolds,
  COUNT(*) FILTER (WHERE NumHolds > 0) AS NumWithHolds,
  COUNT(*) FILTER (WHERE NumJobStarts > 1) AS NumMultiStart,
  COUNT(*) FILTER (WHERE isShort(CommittedTime, recordTime(CompletionDate, EnteredCurrentStatus), JobCurrentStartDate)) AS NumShort,
  COUNT(*) FILTER (WHERE (DiskUsage ?: 0) > (RequestDisk ?: 1)) AS NumOverDisk,
  COUNT(*) FILTER (WHERE DAGNodeName isnt undefined) AS NumDag,
  COUNT(SingularityImage) AS NumSty,
  SUM(NumJobStarts) AS ExecAtts,
  SUM(NumShadowStarts) AS ShadowStarts,

  -- resources
  MAX(floored(RequestMemory, MemoryProvisioned)) AS MaxReqMem,
  MAX(MemoryUsage) AS MaxMem,
  MEDIAN(MemoryUsage) AS MedMem,
  MAX(floored(RequestDisk, DiskProvisioned)) AS MaxReqDisk,
  MAX(DiskUsage) AS MaxDisk,
  MAX(floored(RequestCpus, CpusProvisioned)) AS MaxReqCpus,

  -- file transfer
  SUM(xferFiles(TransferInputStats)) AS InFiles,
  SUM(xferBytes(TransferInputStats, BytesRecvd)) AS InBytes,
  SUM(NumJobStarts) FILTER (WHERE TransferInputStats isnt undefined) AS InStarts,
  SUM(xferFiles(TransferOutputStats)) AS OutFiles,
  SUM(xferBytes(TransferOutputStats, BytesSent)) AS OutBytes,
  COUNT(*) FILTER (WHERE TransferOutputStats isnt undefined) AS OutJobs,
  SUM(osdfFiles(TransferInputStats) + osdfFiles(TransferOutputStats)) AS OsdfFiles,
  SUM(osdfBytes(TransferInputStats) + osdfBytes(TransferOutputStats)) AS OsdfBytes,

  -- activation
  AVG(ActivationDuration) FILTER (WHERE actOk(JobStartDate, JobCurrentStartDate, ActivationDuration, ActivationSetupDuration)) AS MeanAct,
  AVG(ActivationSetupDuration) FILTER (WHERE actOk(JobStartDate, JobCurrentStartDate, ActivationDuration, ActivationSetupDuration)) AS MeanSetup,

  -- run-time distribution of non-short, non-removed jobs, in seconds
  COUNT(longTime(CommittedTime, isShort(CommittedTime, recordTime(CompletionDate, EnteredCurrentStatus), JobCurrentStartDate), JobStatus)) AS NLong,
  MIN(longTime(CommittedTime, isShort(CommittedTime, recordTime(CompletionDate, EnteredCurrentStatus), JobCurrentStartDate), JobStatus)) AS MinLong,
  PERCENTILE(longTime(CommittedTime, isShort(CommittedTime, recordTime(CompletionDate, EnteredCurrentStatus), JobCurrentStartDate), JobStatus), 0.25) AS P25Long,
  MEDIAN(longTime(CommittedTime, isShort(CommittedTime, recordTime(CompletionDate, EnteredCurrentStatus), JobCurrentStartDate), JobStatus)) AS MedLong,
  PERCENTILE(longTime(CommittedTime, isShort(CommittedTime, recordTime(CompletionDate, EnteredCurrentStatus), JobCurrentStartDate), JobStatus), 0.75) AS P75Long,
  PERCENTILE(longTime(CommittedTime, isShort(CommittedTime, recordTime(CompletionDate, EnteredCurrentStatus), JobCurrentStartDate), JobStatus), 0.95) AS P95Long,
  MAX(longTime(CommittedTime, isShort(CommittedTime, recordTime(CompletionDate, EnteredCurrentStatus), JobCurrentStartDate), JobStatus)) AS MaxLong,
  AVG(longTime(CommittedTime, isShort(CommittedTime, recordTime(CompletionDate, EnteredCurrentStatus), JobCurrentStartDate), JobStatus)) AS MeanLong,
  STDDEV(longTime(CommittedTime, isShort(CommittedTime, recordTime(CompletionDate, EnteredCurrentStatus), JobCurrentStartDate), JobStatus)) AS StdLong
FROM history
WHERE EnteredHistoryTime >= time() - 3 * 86400
  && recordTime(CompletionDate, EnteredCurrentStatus) >= (time() / 86400 - 1) * 86400
  && !member(JobUniverse, {7, 12})
  && regexp("[.]chtc[.]wisc[.]edu$", ScheddName)
GROUP BY Day, Project
