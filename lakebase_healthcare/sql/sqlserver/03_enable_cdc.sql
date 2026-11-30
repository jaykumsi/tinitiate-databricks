/* =====================================================================
   Enable Change Data Capture (CDC) for the streaming pipeline.
   ---------------------------------------------------------------------
   * SQL Server (on-prem / VM): requires SQL Server Agent to be running.
   * Azure SQL Database: CDC is supported on S3+ / vCore tiers; the
     capture job is managed by Azure (no Agent needed).
   * Azure SQL Managed Instance: Agent-based, same as on-prem.
   Capture instances are named <schema>_<table> (e.g. hc_patients);
   the Databricks CDC poller relies on that default naming.
   ===================================================================== */
USE HealthcareOLTP;
GO

IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()) = 0
    EXEC sys.sp_cdc_enable_db;
GO

DECLARE @t SYSNAME;
DECLARE c CURSOR LOCAL FAST_FORWARD FOR
    SELECT name FROM sys.tables
    WHERE schema_id = SCHEMA_ID('hc')
      AND name IN ('payers','facilities','providers','patients','encounters',
                   'diagnoses','procedures','prescriptions','lab_results','claims')
      AND is_tracked_by_cdc = 0;
OPEN c;
FETCH NEXT FROM c INTO @t;
WHILE @@FETCH_STATUS = 0
BEGIN
    EXEC sys.sp_cdc_enable_table
         @source_schema        = N'hc',
         @source_name          = @t,
         @role_name            = NULL,      -- use a gating role in production
         @supports_net_changes = 0;
    PRINT CONCAT('CDC enabled for hc.', @t);
    FETCH NEXT FROM c INTO @t;
END
CLOSE c; DEALLOCATE c;
GO

-- Keep 3 days of change data (default retention is 3 days = 4320 minutes)
EXEC sys.sp_cdc_change_job @job_type = N'cleanup', @retention = 4320;
GO

-- Read-only login used by Databricks (adjust password / use Entra ID in production)
IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = 'databricks_reader')
    CREATE LOGIN databricks_reader WITH PASSWORD = 'ChangeMe!2026_Strong';
GO
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = 'databricks_reader')
    CREATE USER databricks_reader FOR LOGIN databricks_reader;
ALTER ROLE db_datareader ADD MEMBER databricks_reader;   -- includes the cdc.* change tables
GRANT EXECUTE ON SCHEMA::cdc TO databricks_reader;        -- cdc.fn_cdc_get_all_changes_*
GRANT SELECT  ON SCHEMA::cdc TO databricks_reader;
GO

-- Quick check
SELECT s.name AS schema_name, t.name AS table_name, t.is_tracked_by_cdc
FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE s.name = 'hc';
GO
