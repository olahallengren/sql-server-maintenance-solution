IF OBJECT_ID('[dbo].[DatabaseBackup]') IS NOT NULL
BEGIN
  DROP PROCEDURE [dbo].[DatabaseBackup]
END

IF OBJECT_ID('[dbo].[DatabaseIntegrityCheck]') IS NOT NULL
BEGIN
  DROP PROCEDURE [dbo].[DatabaseIntegrityCheck]
END

IF OBJECT_ID('[dbo].[IndexOptimize]') IS NOT NULL
BEGIN
  DROP PROCEDURE [dbo].[IndexOptimize]
END

IF OBJECT_ID('[dbo].[CommandExecute]') IS NOT NULL
BEGIN
  DROP PROCEDURE [dbo].[CommandExecute]
END

IF OBJECT_ID('[dbo].[CommandLog]') IS NOT NULL
BEGIN
  DROP TABLE [dbo].[CommandLog]
END

IF EXISTS (SELECT * FROM msdb.dbo.sysjobs WHERE [name] = 'CommandLog Cleanup')
BEGIN
  EXECUTE msdb.dbo.sp_delete_job @job_name = 'CommandLog Cleanup'
END

IF EXISTS (SELECT * FROM msdb.dbo.sysjobs WHERE [name] = 'DatabaseBackup - SYSTEM_DATABASES - FULL')
BEGIN
  EXECUTE msdb.dbo.sp_delete_job @job_name = 'DatabaseBackup - SYSTEM_DATABASES - FULL'
END

IF EXISTS (SELECT * FROM msdb.dbo.sysjobs WHERE [name] = 'DatabaseBackup - USER_DATABASES - DIFF')
BEGIN
  EXECUTE msdb.dbo.sp_delete_job @job_name = 'DatabaseBackup - USER_DATABASES - DIFF'
END

IF EXISTS (SELECT * FROM msdb.dbo.sysjobs WHERE [name] = 'DatabaseBackup - USER_DATABASES - FULL')
BEGIN
  EXECUTE msdb.dbo.sp_delete_job @job_name = 'DatabaseBackup - USER_DATABASES - FULL'
END

IF EXISTS (SELECT * FROM msdb.dbo.sysjobs WHERE [name] = 'DatabaseBackup - USER_DATABASES - LOG')
BEGIN
  EXECUTE msdb.dbo.sp_delete_job @job_name = 'DatabaseBackup - USER_DATABASES - LOG'
END

IF EXISTS (SELECT * FROM msdb.dbo.sysjobs WHERE [name] = 'DatabaseIntegrityCheck - SYSTEM_DATABASES')
BEGIN
  EXECUTE msdb.dbo.sp_delete_job @job_name = 'DatabaseIntegrityCheck - SYSTEM_DATABASES'
END

IF EXISTS (SELECT * FROM msdb.dbo.sysjobs WHERE [name] = 'DatabaseIntegrityCheck - USER_DATABASES')
BEGIN
  EXECUTE msdb.dbo.sp_delete_job @job_name = 'DatabaseIntegrityCheck - USER_DATABASES'
END

IF EXISTS (SELECT * FROM msdb.dbo.sysjobs WHERE [name] = 'IndexOptimize - USER_DATABASES')
BEGIN
  EXECUTE msdb.dbo.sp_delete_job @job_name = 'IndexOptimize - USER_DATABASES'
END

IF EXISTS (SELECT * FROM msdb.dbo.sysjobs WHERE [name] = 'Output File Cleanup')
BEGIN
  EXECUTE msdb.dbo.sp_delete_job @job_name = 'Output File Cleanup'
END

IF EXISTS (SELECT * FROM msdb.dbo.sysjobs WHERE [name] = 'sp_delete_backuphistory')
BEGIN
  EXECUTE msdb.dbo.sp_delete_job @job_name = 'sp_delete_backuphistory'
END

IF EXISTS (SELECT * FROM msdb.dbo.sysjobs WHERE [name] = 'sp_purge_jobhistory')
BEGIN
  EXECUTE msdb.dbo.sp_delete_job @job_name = 'sp_purge_jobhistory'
END
