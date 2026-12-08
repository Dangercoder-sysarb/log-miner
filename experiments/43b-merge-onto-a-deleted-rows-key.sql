-- A MERGE on a heap with a nonclustered primary key that moves a row onto a key, or inserts one there, and deletes the row that had it: in which
-- order are the heap's records logged? Results: 43b-merge-onto-a-deleted-rows-key.out.txt. Run on lmexp (SQL Server 2022 CU28 on Linux), TDE off,
-- SQL Server Agent off (no capture job), CDC enabled on the table. Part 1: the default plans (an insert and a delete; an update and a delete); part 2:
-- the insert and the delete with a merge join and with a hash join. The same statements through logminer with TDE on: KeyChangeTests ("merge:" cases).

-- ==== part 1 ====
SET NOCOUNT ON;
IF DB_ID('lmexp_merge') IS NOT NULL BEGIN ALTER DATABASE lmexp_merge SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE lmexp_merge; END;
CREATE DATABASE lmexp_merge;
GO
ALTER DATABASE lmexp_merge SET RECOVERY FULL;
GO
USE lmexp_merge;
EXEC sys.sp_cdc_enable_db;
CREATE TABLE dbo.h (id int NOT NULL, v varchar(10) NOT NULL, CONSTRAINT pk_h PRIMARY KEY NONCLUSTERED (id));
INSERT dbo.h VALUES (1, 'a'), (2, 'b'), (11, 'a'), (12, 'b');
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'h', @role_name = NULL;
GO
USE lmexp_merge;
CHECKPOINT;
-- a new row takes key 2 while the row that has it is deleted, in one statement
BEGIN TRAN m1_insert_delete;
MERGE dbo.h AS t USING (VALUES (2, 'n')) AS s (id, v) ON t.v = s.v
WHEN NOT MATCHED BY TARGET THEN INSERT (id, v) VALUES (s.id, s.v)
WHEN NOT MATCHED BY SOURCE AND t.id = 2 THEN DELETE;
COMMIT;
GO
USE lmexp_merge;
-- a row moves onto key 12 while the row that has it is deleted, in one statement
BEGIN TRAN m2_update_delete;
MERGE dbo.h AS t USING (VALUES (11, 12), (12, NULL)) AS s (id, newid) ON t.id = s.id
WHEN MATCHED AND s.newid IS NOT NULL THEN UPDATE SET id = s.newid
WHEN MATCHED THEN DELETE;
COMMIT;
GO
USE lmexp_merge;
DECLARE @start nvarchar(25) = (SELECT MIN([Current LSN]) FROM fn_dblog(NULL, NULL) WHERE Operation = 'LOP_BEGIN_XACT' AND [Transaction Name] = 'm1_insert_delete');
SELECT [Current LSN], Operation, Context, AllocUnitName, [Slot ID], [Offset in Row], CONVERT(varchar(60), [RowLog Contents 0], 2) AS rl0, CONVERT(varchar(60), [RowLog Contents 1], 2) AS rl1, [Transaction Name]
FROM fn_dblog(NULL, NULL)
WHERE [Current LSN] >= @start AND (AllocUnitName LIKE 'dbo.h%' OR Operation IN ('LOP_BEGIN_XACT', 'LOP_COMMIT_XACT'))
ORDER BY [Current LSN];
SELECT id, v FROM dbo.h ORDER BY id;
GO
USE master;
ALTER DATABASE lmexp_merge SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE lmexp_merge;

-- ==== part 2 ====
SET NOCOUNT ON;
IF DB_ID('lmexp_merge') IS NOT NULL BEGIN ALTER DATABASE lmexp_merge SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE lmexp_merge; END;
CREATE DATABASE lmexp_merge;
GO
ALTER DATABASE lmexp_merge SET RECOVERY FULL;
GO
USE lmexp_merge;
EXEC sys.sp_cdc_enable_db;
CREATE TABLE dbo.h (id int NOT NULL, v varchar(10) NOT NULL, CONSTRAINT pk_h PRIMARY KEY NONCLUSTERED (id));
INSERT dbo.h VALUES (1, 'a'), (2, 'b'), (11, 'a'), (12, 'b');
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'h', @role_name = NULL;
GO
USE lmexp_merge;
CHECKPOINT;
-- a new row takes key 2 while the row that has it is deleted, in one statement: the source sorts before the target row
BEGIN TRAN m1_insert_delete;
MERGE dbo.h AS t USING (VALUES (2, 'aa')) AS s (id, v) ON t.v = s.v
WHEN NOT MATCHED BY TARGET THEN INSERT (id, v) VALUES (s.id, s.v)
WHEN NOT MATCHED BY SOURCE AND t.id = 2 THEN DELETE
OPTION (MERGE JOIN);
COMMIT;
GO
USE lmexp_merge;
BEGIN TRAN m3_insert_delete_loop;
MERGE dbo.h AS t USING (VALUES (12, 'c')) AS s (id, v) ON t.v = s.v
WHEN NOT MATCHED BY TARGET THEN INSERT (id, v) VALUES (s.id, s.v)
WHEN NOT MATCHED BY SOURCE AND t.id = 12 THEN DELETE
OPTION (HASH JOIN);
COMMIT;
GO
USE lmexp_merge;
DECLARE @start nvarchar(25) = (SELECT MIN([Current LSN]) FROM fn_dblog(NULL, NULL) WHERE Operation = 'LOP_BEGIN_XACT' AND [Transaction Name] = 'm1_insert_delete');
SELECT [Current LSN], Operation, Context, AllocUnitName, [Slot ID], [Offset in Row], CONVERT(varchar(60), [RowLog Contents 0], 2) AS rl0, CONVERT(varchar(60), [RowLog Contents 1], 2) AS rl1, [Transaction Name]
FROM fn_dblog(NULL, NULL)
WHERE [Current LSN] >= @start AND (AllocUnitName LIKE 'dbo.h%' OR Operation IN ('LOP_BEGIN_XACT', 'LOP_COMMIT_XACT'))
ORDER BY [Current LSN];
SELECT id, v FROM dbo.h ORDER BY id;
GO
USE master;
ALTER DATABASE lmexp_merge SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE lmexp_merge;
