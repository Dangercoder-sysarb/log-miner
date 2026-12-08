-- The log is full (9002) because of REPLICATION: nothing was released (the miner, or NATS, is down) and the log cannot grow. What does SQL Server
-- still allow - above all, can sp_repldone release anything on a log that is 100 % full - and what frees it? Results: 42-log-full.out.txt.
SET NOCOUNT ON; USE master;
GO
CREATE OR ALTER PROCEDURE #fill @db sysname, @simple bit = 0 AS
BEGIN
    -- a database with a 4 MB log that cannot grow, CDC on dbo.t, the set-up released as a miner that read it would have
    DECLARE @path nvarchar(400) = CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultDataPath')), @sql nvarchar(max);
    IF DB_ID(@db) IS NOT NULL BEGIN SET @sql = N'ALTER DATABASE ' + QUOTENAME(@db) + N' SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE ' + QUOTENAME(@db) + N';'; EXEC (@sql); END;
    SET @sql = N'CREATE DATABASE ' + QUOTENAME(@db) + N' ON (NAME = ' + QUOTENAME(@db) + N', FILENAME = N''' + @path + @db + N'.mdf'', SIZE = 16MB) LOG ON (NAME = ' + QUOTENAME(@db + N'_log') +
               N', FILENAME = N''' + @path + @db + N'.ldf'', SIZE = 4MB, MAXSIZE = 4MB, FILEGROWTH = 0); ALTER DATABASE ' + QUOTENAME(@db) + N' SET RECOVERY ' + CASE WHEN @simple = 1 THEN N'SIMPLE' ELSE N'FULL' END + N';';
    EXEC (@sql);
    SET @sql = N'USE ' + QUOTENAME(@db) + N'; CREATE DATABASE ENCRYPTION KEY WITH ALGORITHM = AES_256 ENCRYPTION BY SERVER CERTIFICATE LogMinerTdeCert;
        CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, pad char(400) NOT NULL);
        EXEC sys.sp_cdc_enable_db; EXEC sys.sp_cdc_enable_table @source_schema = N''dbo'', @source_name = N''t'', @role_name = NULL;
        IF EXISTS (SELECT 1 FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID() AND job_type = N''capture'') EXEC sys.sp_cdc_drop_job @job_type = N''capture'';
        IF EXISTS (SELECT 1 FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID() AND job_type = N''cleanup'') EXEC sys.sp_cdc_drop_job @job_type = N''cleanup'';';
    EXEC (@sql);
    SET @sql = N'BACKUP DATABASE ' + QUOTENAME(@db) + N' TO DISK = ''NUL''; EXEC ' + QUOTENAME(@db) + N'.sys.sp_repldone @xactid = NULL, @xact_seqno = NULL, @numtrans = 0, @time = 0, @reset = 1;
        EXEC ' + QUOTENAME(@db) + N'.sys.sp_replflush; ' + CASE WHEN @simple = 1 THEN N'EXEC ' + QUOTENAME(@db) + N'.sys.sp_executesql N''CHECKPOINT'';' ELSE N'BACKUP LOG ' + QUOTENAME(@db) + N' TO DISK = ''NUL'';' END;
    EXEC (@sql);
    -- one insert per transaction and a log backup (in SIMPLE: a checkpoint) every 25, so that what holds the log is REPLICATION, until 9002
    DECLARE @i int = 1, @err int = 0, @msg nvarchar(400);
    WHILE @err = 0 AND @i < 100000
    BEGIN
        BEGIN TRY
            SET @sql = N'INSERT ' + QUOTENAME(@db) + N'.dbo.t VALUES (' + CONVERT(nvarchar(10), @i) + N', REPLICATE(''x'', 400));'; EXEC (@sql);
            IF @i % 25 = 0 BEGIN SET @sql = CASE WHEN @simple = 1 THEN N'EXEC ' + QUOTENAME(@db) + N'.sys.sp_executesql N''CHECKPOINT'';' ELSE N'BACKUP LOG ' + QUOTENAME(@db) + N' TO DISK = ''NUL'';' END; EXEC (@sql); END
        END TRY
        BEGIN CATCH SELECT @err = ERROR_NUMBER(), @msg = ERROR_MESSAGE(); END CATCH
        SET @i += 1;
    END
    IF @simple = 0 BEGIN SET @sql = N'BACKUP LOG ' + QUOTENAME(@db) + N' TO DISK = ''NUL'';'; EXEC (@sql); END
    SELECT @db AS db, @i - 2 AS rows_inserted, @err AS error, @msg AS message;
END
GO
CREATE OR ALTER PROCEDURE #state @db sysname, @what nvarchar(100) AS
    SELECT @what AS what, d.log_reuse_wait_desc AS wait, CONVERT(decimal(9, 2), s.active_log_size_mb) AS active_mb, CONVERT(decimal(9, 2), s.total_log_size_mb) AS total_mb, s.log_min_lsn, s.log_end_lsn
    FROM sys.databases d CROSS APPLY sys.dm_db_log_stats(d.database_id) s WHERE d.name = @db;
GO
CREATE OR ALTER PROCEDURE #try @what nvarchar(200), @sql nvarchar(max) AS
BEGIN
    BEGIN TRY EXEC (@sql); SELECT @what AS tried, 0 AS error, N'ok' AS message; END TRY
    BEGIN CATCH SELECT @what AS tried, ERROR_NUMBER() AS error, LEFT(ERROR_MESSAGE(), 300) AS message; END CATCH
END
GO
-- The miner's release: sp_repldone up to the transaction of its previous checkpoint, here the second newest replicated one (the newest is the bookmark)
CREATE OR ALTER PROCEDURE #release @db sysname AS
BEGIN
    DECLARE @id int = DB_ID(@db), @s nvarchar(46), @b binary(10), @c binary(10), @sql nvarchar(max);
    SELECT @s = log_min_lsn FROM sys.dm_db_log_stats(@id);
    SELECT @c = CONVERT(binary(10), REPLACE(c, ':', ''), 2), @b = CONVERT(binary(10), REPLACE(b, ':', ''), 2)
    FROM (SELECT [Current LSN] c, [Transaction Begin] b, ROW_NUMBER() OVER (ORDER BY [Current LSN] DESC) n
          FROM sys.fn_full_dblog('0x' + @s, NULL, @id, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL) WHERE Operation = N'LOP_COMMIT_XACT' AND CONVERT(int, [Flag Bits]) & 4 = 4) x WHERE n = 2;
    SET @sql = N'EXEC ' + QUOTENAME(@db) + N'.sys.sp_repldone @xactid = ' + CONVERT(nvarchar(30), @b, 1) + N', @xact_seqno = ' + CONVERT(nvarchar(30), @c, 1) + N', @numtrans = 0, @time = 0, @reset = 0; EXEC ' + QUOTENAME(@db) + N'.sys.sp_replflush;';
    EXEC #try N'sp_repldone up to the second newest transaction', @sql;
END
GO
-- A. full; the miner comes back: it can read, and release?
EXEC #fill N'lm_full_a';
EXEC #state N'lm_full_a', N'A: full';
EXEC #try N'read the log (fn_full_dblog)', N'DECLARE @id int = DB_ID(N''lm_full_a''), @s nvarchar(46) = (SELECT log_min_lsn FROM sys.dm_db_log_stats(DB_ID(N''lm_full_a''))), @n int; SELECT @n = COUNT(*) FROM sys.fn_full_dblog(''0x'' + @s, NULL, @id, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);';
EXEC #try N'an insert', N'INSERT lm_full_a.dbo.t VALUES (-1, ''x'');';
EXEC #try N'CHECKPOINT', N'USE lm_full_a; CHECKPOINT;';
EXEC #release N'lm_full_a';
EXEC #state N'lm_full_a', N'A: released, before a log backup';
EXEC #try N'an insert after the release (no log backup yet)', N'INSERT lm_full_a.dbo.t VALUES (-2, ''x'');';
EXEC #try N'BACKUP LOG TO NUL', N'BACKUP LOG lm_full_a TO DISK = ''NUL'';';
EXEC #state N'lm_full_a', N'A: released and backed up';
EXEC #try N'an insert after the release and a log backup', N'INSERT lm_full_a.dbo.t VALUES (-3, ''x'');';
EXEC #try N'CHECKPOINT after that', N'USE lm_full_a; CHECKPOINT;';
GO
-- B. full, and the operator adds room before the miner is back: which way works on a log that is 100 % full?
EXEC #fill N'lm_full_b';
EXEC #state N'lm_full_b', N'B: full';
EXEC #try N'MODIFY FILE (MAXSIZE, FILEGROWTH)', N'ALTER DATABASE lm_full_b MODIFY FILE (NAME = lm_full_b_log, MAXSIZE = 64MB, FILEGROWTH = 8MB);';
EXEC #try N'MODIFY FILE (SIZE)', N'ALTER DATABASE lm_full_b MODIFY FILE (NAME = lm_full_b_log, SIZE = 8MB);';
DECLARE @p nvarchar(400) = CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultDataPath'));
DECLARE @add nvarchar(max) = N'ALTER DATABASE lm_full_b ADD LOG FILE (NAME = lm_full_b_log2, FILENAME = N''' + @p + N'lm_full_b_log2.ldf'', SIZE = 8MB, MAXSIZE = 64MB, FILEGROWTH = 8MB);';
EXEC #try N'ADD LOG FILE', @add;
EXEC #state N'lm_full_b', N'B: after adding room';
EXEC #try N'an insert after adding room', N'INSERT lm_full_b.dbo.t VALUES (-1, ''x'');';
EXEC #release N'lm_full_b';
EXEC #try N'BACKUP LOG TO NUL', N'BACKUP LOG lm_full_b TO DISK = ''NUL'';';
EXEC #state N'lm_full_b', N'B: released and backed up';
GO
-- C. what the operator must not do: sp_repldone @reset = 1 frees it at once, and takes what the miner has not read with it
EXEC #fill N'lm_full_c';
EXEC #try N'sp_repldone @reset = 1', N'EXEC lm_full_c.sys.sp_repldone @xactid = NULL, @xact_seqno = NULL, @numtrans = 0, @time = 0, @reset = 1; EXEC lm_full_c.sys.sp_replflush;';
EXEC #try N'BACKUP LOG TO NUL', N'BACKUP LOG lm_full_c TO DISK = ''NUL'';';
EXEC #state N'lm_full_c', N'C: after sp_repldone @reset = 1 and a log backup';
GO
-- D. SIMPLE recovery: truncation comes with a checkpoint, and a checkpoint needs room for its own record
EXEC #fill N'lm_full_d', 1;
EXEC #state N'lm_full_d', N'D (SIMPLE): full';
EXEC #release N'lm_full_d';
EXEC #try N'CHECKPOINT after the release', N'USE lm_full_d; CHECKPOINT;';
EXEC #state N'lm_full_d', N'D (SIMPLE): released, checkpoint tried';
EXEC #try N'an insert after the release', N'INSERT lm_full_d.dbo.t VALUES (-1, ''x'');';
EXEC #try N'MODIFY FILE (SIZE)', N'ALTER DATABASE lm_full_d MODIFY FILE (NAME = lm_full_d_log, SIZE = 8MB);';
EXEC #try N'CHECKPOINT after adding room', N'USE lm_full_d; CHECKPOINT;';
EXEC #state N'lm_full_d', N'D (SIMPLE): room added, checkpoint';
EXEC #try N'an insert after adding room', N'INSERT lm_full_d.dbo.t VALUES (-2, ''x'');';
GO
USE master;
DROP DATABASE lm_full_a; DROP DATABASE lm_full_b; DROP DATABASE lm_full_c; DROP DATABASE lm_full_d;
GO
