-- How does SQL Server log a change of a primary key that is not the clustered index (a heap with a nonclustered primary key), next to one
-- that is (a clustered table), for one row and for two rows that exchange their keys in one statement; and an update of a heap's unique column
-- that is not the key? And what does SQL Server's own CDC make of each? Results: 43-heap-key-change.out.txt.
-- Run on a throwaway SQL Server 2022 CU28 container on Linux, TDE off, CDC's capture job running (SQL Server Agent on). Part 1 makes the tables,
-- runs one transaction per case and shows the log records (fn_dblog) and CDC's change tables; part 2 shows the same records' page, slot, offset
-- and images. The same cases with TDE on, through the miner: tests/LogMiner.IntegrationTests/KeyChangeTests.cs.

-- ==== part 1 ====
SET NOCOUNT ON;
CREATE DATABASE lmexp_heapkey;
GO
ALTER DATABASE lmexp_heapkey SET RECOVERY FULL;
GO
USE lmexp_heapkey;
EXEC sys.sp_cdc_enable_db;
CREATE TABLE dbo.h (id int NOT NULL, v varchar(10) NOT NULL, CONSTRAINT pk_h PRIMARY KEY NONCLUSTERED (id));
CREATE TABLE dbo.c (id int NOT NULL, v varchar(10) NOT NULL, CONSTRAINT pk_c PRIMARY KEY CLUSTERED (id));
CREATE TABLE dbo.hu (id int NOT NULL, k int NOT NULL, v varchar(10) NOT NULL, CONSTRAINT pk_hu PRIMARY KEY NONCLUSTERED (id), CONSTRAINT uq_hu UNIQUE NONCLUSTERED (k));
INSERT dbo.h VALUES (1,'a'),(2,'b');
INSERT dbo.c VALUES (1,'a'),(2,'b');
INSERT dbo.hu VALUES (1,10,'a'),(2,20,'b');
EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='h', @role_name=NULL, @supports_net_changes=0;
EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='c', @role_name=NULL, @supports_net_changes=0;
EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='hu', @role_name=NULL, @supports_net_changes=0;
GO
BACKUP DATABASE lmexp_heapkey TO DISK='/var/opt/mssql/data/lmexp.bak' WITH INIT, FORMAT;
GO
USE lmexp_heapkey;
-- what CDC has before the experiment (nothing is expected; the capture job is not run on its own here)
EXEC sys.sp_cdc_scan @maxtrans = 500, @maxscans = 1, @continuous = 0;
CHECKPOINT;
SELECT 'start' AS marker, MAX([Current LSN]) AS lsn FROM fn_dblog(NULL, NULL);
GO
USE lmexp_heapkey;
BEGIN TRAN t1_heap_swap;    UPDATE dbo.h SET id = 3 - id;                 COMMIT;
BEGIN TRAN t2_heap_single;  UPDATE dbo.h SET id = 5 WHERE id = 1;         COMMIT;
BEGIN TRAN t3_clus_swap;    UPDATE dbo.c SET id = 3 - id;                 COMMIT;
BEGIN TRAN t4_clus_single;  UPDATE dbo.c SET id = 5 WHERE id = 1;         COMMIT;
BEGIN TRAN t5_heap_nonkey;  UPDATE dbo.h SET v = 'z' WHERE id = 2;        COMMIT;
BEGIN TRAN t6_heap_pk_and_v; UPDATE dbo.h SET id = 7, v = 'y' WHERE id = 5; COMMIT;
BEGIN TRAN t7_heap_uq_only; UPDATE dbo.hu SET k = 30 WHERE id = 1;        COMMIT;
GO
USE lmexp_heapkey;
DECLARE @start nvarchar(25) = (SELECT MIN([Current LSN]) FROM fn_dblog(NULL, NULL) WHERE Operation = 'LOP_BEGIN_XACT' AND [Transaction Name] = 't1_heap_swap');
SELECT [Current LSN], [Transaction ID], Operation, Context, AllocUnitName, [Transaction Name]
FROM fn_dblog(NULL, NULL)
WHERE [Current LSN] >= @start
  AND (AllocUnitName LIKE 'dbo.h%' OR AllocUnitName LIKE 'dbo.c%' OR Operation IN ('LOP_BEGIN_XACT', 'LOP_COMMIT_XACT'))
ORDER BY [Current LSN];
GO
USE lmexp_heapkey;
EXEC sys.sp_cdc_scan @maxtrans = 500, @maxscans = 10, @continuous = 0;
SELECT 'h' AS t, __$start_lsn, __$seqval, __$operation, id, v FROM cdc.dbo_h_CT ORDER BY __$start_lsn, __$seqval, __$operation;
SELECT 'c' AS t, __$start_lsn, __$seqval, __$operation, id, v FROM cdc.dbo_c_CT ORDER BY __$start_lsn, __$seqval, __$operation;
SELECT 'hu' AS t, __$start_lsn, __$seqval, __$operation, id, k, v FROM cdc.dbo_hu_CT ORDER BY __$start_lsn, __$seqval, __$operation;
GO

-- ==== part 2: page, slot, offset and images of the row records above ====
SET NOCOUNT ON;
USE lmexp_heapkey;
DECLARE @start nvarchar(25) = (SELECT MIN([Current LSN]) FROM fn_dblog(NULL, NULL) WHERE Operation = 'LOP_BEGIN_XACT' AND [Transaction Name] = 't1_heap_swap');
SELECT [Current LSN], Operation, Context, AllocUnitName, [Page ID], [Slot ID], [Offset in Row], [Modify Size],
       DATALENGTH([RowLog Contents 0]) AS rl0, DATALENGTH([RowLog Contents 1]) AS rl1,
       CONVERT(varchar(80), [RowLog Contents 0], 2) AS rl0hex, CONVERT(varchar(80), [RowLog Contents 1], 2) AS rl1hex
FROM fn_dblog(NULL, NULL)
WHERE [Current LSN] >= @start AND Operation IN ('LOP_MODIFY_ROW', 'LOP_DELETE_ROWS', 'LOP_INSERT_ROWS') AND AllocUnitName LIKE 'dbo.%'
ORDER BY [Current LSN];
