-- A whole-VM restore (see 41-whole-vm-restore.md for the docker steps between the parts and the results).
-- Part 1, before the snapshot (T0): the database and phase 0.
SET NOCOUNT ON;
IF DB_ID(N'lm_vm_probe') IS NOT NULL BEGIN ALTER DATABASE lm_vm_probe SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE lm_vm_probe; END;
CREATE DATABASE lm_vm_probe; ALTER DATABASE lm_vm_probe SET RECOVERY FULL;
GO
USE lm_vm_probe;
CREATE DATABASE ENCRYPTION KEY WITH ALGORITHM = AES_256 ENCRYPTION BY SERVER CERTIFICATE LogMinerTdeCert;
CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v varchar(40) NOT NULL);
EXEC sys.sp_cdc_enable_db; EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N't', @role_name = NULL;
IF EXISTS (SELECT 1 FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID() AND job_type = N'capture') EXEC sys.sp_cdc_drop_job @job_type = N'capture';
IF EXISTS (SELECT 1 FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID() AND job_type = N'cleanup') EXEC sys.sp_cdc_drop_job @job_type = N'cleanup';
ALTER DATABASE lm_vm_probe SET ENCRYPTION ON;
BACKUP DATABASE lm_vm_probe TO DISK = 'NUL';
GO
USE lm_vm_probe;
DECLARE @i int = 1; WHILE @i <= 5 BEGIN INSERT dbo.t VALUES (@i, 'phase0-' + CONVERT(varchar(10), @i)); SET @i += 1; END
GO
-- after each part: identity, log range and the replicated commits
SELECT CONVERT(char(32), CONVERT(binary(16), r.recovery_fork_guid), 2) AS fork, d.create_date, s.log_min_lsn, s.log_end_lsn
FROM sys.databases d JOIN sys.database_recovery_status r ON r.database_id = d.database_id CROSS APPLY sys.dm_db_log_stats(d.database_id) s WHERE d.name = DB_NAME();
SELECT [Current LSN], [Transaction ID], [Transaction Begin], [End Time] FROM sys.fn_dblog(NULL, NULL) WHERE Operation = 'LOP_COMMIT_XACT' AND CONVERT(int, [Flag Bits]) & 4 = 4;
GO

-- Part 2, after the snapshot (docker stop, commit, start): phase 1.
--   DECLARE @i int = 6; WHILE @i <= 10 BEGIN INSERT dbo.t VALUES (@i, 'phase1-' + CONVERT(varchar(10), @i)); SET @i += 1; END
-- Part 3, after the restore (docker run from the T0 image): the table, then phase 2.
--   SELECT id, v FROM dbo.t ORDER BY id;
--   DECLARE @i int = 11; WHILE @i <= 15 BEGIN INSERT dbo.t VALUES (@i, 'phase2-' + CONVERT(varchar(10), @i)); SET @i += 1; END
-- Each followed by the two SELECTs above.
