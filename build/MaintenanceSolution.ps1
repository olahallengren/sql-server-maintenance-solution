#Requires -Version 7.0

param
(
  [Parameter(Mandatory)][string]$ServerName,
  [Parameter(Mandatory)][string]$DatabaseName,
  [pscredential]$Credential
)

$ErrorActionPreference = "Stop"
$Error.Clear()

# Write lines to a file as UTF-16 with CRLF line terminators
# Set-Content uses the line terminator of the platform, which is a bare line feed on Linux and macOS in PowerShell 7.
# The line terminator is therefore set explicitly, so the scripts are the same byte for byte on all platforms.
function Set-ContentCrLf
{
  param
  (
    [string]$Path,
    [string[]]$Lines
  )

  [System.IO.File]::WriteAllText($Path, (($Lines -join "`r`n") + "`r`n"), [System.Text.Encoding]::Unicode)
}

try
{

# Set variables
$ScriptDirectory = $PSScriptRoot
$ScriptDirectoryHeaderFooter = Join-Path $ScriptDirectory "header-and-footer"
$ScriptDirectoryWorkspace = Join-Path $ScriptDirectory "Workspace"
$TimeStamp = Get-Date
$ScriptDirectoryCurrentBuild = Join-Path $ScriptDirectory "Builds" $TimeStamp.ToString("yyyyMMdd_HHmmss")

# Drop workspace directory
if(Test-Path -Path "$ScriptDirectoryWorkspace") {Remove-Item $ScriptDirectoryWorkspace -Recurse -Force}

# Create workspace directory
New-Item "$ScriptDirectoryWorkspace" -Type directory | Out-Null

# Connect to the server
Import-Module SqlServer
$Server = New-Object Microsoft.SqlServer.Management.Smo.Server($ServerName);

# Use SQL Server authentication if a credential has been specified
# Windows authentication is used if no credential has been specified.
If ($null -ne $Credential)
{
  $Server.ConnectionContext.LoginSecure = $false
  $Server.ConnectionContext.Login = $Credential.UserName
  $Server.ConnectionContext.SecurePassword = $Credential.Password
}

# Check that the server and the database exist
# The Server object does not connect until it is used, so the connection has to be opened to verify that the server can be reached.
try
{
  $Server.ConnectionContext.Connect()
}
catch
{
  throw "The server $ServerName could not be reached. $($_.Exception.Message)"
}

If ($null -eq $Server.Databases[$DatabaseName])
{
  throw "The database $DatabaseName does not exist on the server $ServerName."
}

# Script objects
$Scripter = new-object Microsoft.SqlServer.Management.Smo.Scripter($Server);
$Scripter.Options.ToFileOnly = $true
$Scripter.Options.Encoding = [System.Text.Encoding]::Unicode
$Scripter.Options.IncludeIfNotExists = $true
$Scripter.Options.NoCollation = $true
$Scripter.Options.NoFileGroup = $true
$Scripter.Options.DriPrimaryKey = $true
$Scripter.Options.DriForeignKeys = $true

$ObjectName = "CommandLog"
$Scripter.Options.FileName = Join-Path $ScriptDirectoryWorkspace "$ObjectName.sql"
$Scripter.Script([Microsoft.SqlServer.Management.Smo.SqlSmoObject[]]$Server.Databases[$DatabaseName].Tables["$ObjectName"])

$ObjectName = "Queue"
$Scripter.Options.FileName = Join-Path $ScriptDirectoryWorkspace "$ObjectName.sql"
$Scripter.Script([Microsoft.SqlServer.Management.Smo.SqlSmoObject[]]$Server.Databases[$DatabaseName].Tables["$ObjectName"])

$ObjectName = "QueueDatabase"
$Scripter.Options.FileName = Join-Path $ScriptDirectoryWorkspace "$ObjectName.sql"
$Scripter.Script([Microsoft.SqlServer.Management.Smo.SqlSmoObject[]]$Server.Databases[$DatabaseName].Tables["$ObjectName"])

$ObjectName = "CommandExecute"
$Scripter.Options.FileName = Join-Path $ScriptDirectoryWorkspace "$ObjectName.sql"
$Scripter.Script([Microsoft.SqlServer.Management.Smo.SqlSmoObject[]]$Server.Databases[$DatabaseName].StoredProcedures["$ObjectName"])

$ObjectName = "DatabaseBackup"
$Scripter.Options.FileName = Join-Path $ScriptDirectoryWorkspace "$ObjectName.sql"
$Scripter.Script([Microsoft.SqlServer.Management.Smo.SqlSmoObject[]]$Server.Databases[$DatabaseName].StoredProcedures["$ObjectName"])

$ObjectName = "DatabaseIntegrityCheck"
$Scripter.Options.FileName = Join-Path $ScriptDirectoryWorkspace "$ObjectName.sql"
$Scripter.Script([Microsoft.SqlServer.Management.Smo.SqlSmoObject[]]$Server.Databases[$DatabaseName].StoredProcedures["$ObjectName"])

$ObjectName = "IndexOptimize"
$Scripter.Options.FileName = Join-Path $ScriptDirectoryWorkspace "$ObjectName.sql"
$Scripter.Script([Microsoft.SqlServer.Management.Smo.SqlSmoObject[]]$Server.Databases[$DatabaseName].StoredProcedures["$ObjectName"])

# Add alter table commands to the table scripts
# The table scripts only create a table if it does not exist, so a table that was created with an earlier version of the script keeps its old definition.
# The commands below alter the columns that have changed data type. The stored procedures check for this when @DatabasesInParallel = 'Y', and refer to these scripts.
# The commands are added before the line terminators are normalized, so they go through the same steps as the code that has been scripted.
$ObjectName = "Queue"
$AlterTableCommands = "IF EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID(N'[dbo].[Queue]') AND name = N'QueueStartTime' AND system_type_id <> TYPE_ID(N'datetime2'))",
                      "BEGIN",
                      "ALTER TABLE [dbo].[Queue] ALTER COLUMN [QueueStartTime] [datetime2](7) NULL",
                      "END",
                      "GO"
$FileName = Join-Path $ScriptDirectoryWorkspace "$ObjectName.sql"
Set-ContentCrLf -Path $FileName -Lines (@(Get-Content $FileName) + $AlterTableCommands)

$ObjectName = "QueueDatabase"
$AlterTableCommands = "IF EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID(N'[dbo].[QueueDatabase]') AND name = N'DatabaseStartTime' AND system_type_id <> TYPE_ID(N'datetime2'))",
                      "BEGIN",
                      "ALTER TABLE [dbo].[QueueDatabase] ALTER COLUMN [DatabaseStartTime] [datetime2](7) NULL",
                      "END",
                      "GO",
                      "IF EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID(N'[dbo].[QueueDatabase]') AND name = N'DatabaseEndTime' AND system_type_id <> TYPE_ID(N'datetime2'))",
                      "BEGIN",
                      "ALTER TABLE [dbo].[QueueDatabase] ALTER COLUMN [DatabaseEndTime] [datetime2](7) NULL",
                      "END",
                      "GO"
$FileName = Join-Path $ScriptDirectoryWorkspace "$ObjectName.sql"
Set-ContentCrLf -Path $FileName -Lines (@(Get-Content $FileName) + $AlterTableCommands)

# Copy header and footer
Copy-Item (Join-Path $ScriptDirectoryHeaderFooter "Header.sql") -Destination $ScriptDirectoryWorkspace
Copy-Item (Join-Path $ScriptDirectoryHeaderFooter "HeaderAzureSQLDatabase.sql") -Destination $ScriptDirectoryWorkspace
Copy-Item (Join-Path $ScriptDirectoryHeaderFooter "Footer.sql") -Destination $ScriptDirectoryWorkspace

# Normalize line terminators
# The line terminators can vary within a file, for example if code has been pasted into a procedure from a browser.
# The installation scripts are built with the same commands below, so the scripts and the installation scripts are guaranteed to agree byte for byte.
# Only the line terminators are changed, so this is safe to run before the version timestamp is updated, and the trailing-space removal below then also covers a space in front of a bare line feed.
Get-ChildItem $ScriptDirectoryWorkspace | Where-Object {-not $_.PSIsContainer} | ForEach-Object {
  Set-ContentCrLf -Path $_.FullName -Lines @(Get-Content $_.FullName)
}

# Update version timestamp
$VersionKeyword = "Version: "
$VersionTimestamp = $TimeStamp.ToString("yyyy-MM-dd HH:mm:ss")

Get-ChildItem $ScriptDirectoryWorkspace | Where-Object {-not $_.PSIsContainer} | ForEach-Object {
  $Content = Get-Content $_.FullName -Raw
  If ($Content | Select-String -Pattern $VersionKeyword)
  {
    $Index = $Content.IndexOf($VersionKeyword)
    If ($Index -lt 0) {throw "The version keyword was not found in $($_.Name)."}
    $Content.Remove($Index + $VersionKeyword.Length,$VersionTimestamp.Length).Insert($Index + $VersionKeyword.Length,$VersionTimestamp) | Out-File $_.FullName -NoNewline -Encoding Unicode
  }
}

# Verify that the version timestamp was substituted
Get-ChildItem $ScriptDirectoryWorkspace | Where-Object {-not $_.PSIsContainer} | ForEach-Object {
  $Content = Get-Content $_.FullName -Raw
  $Index = $Content.IndexOf("Version:")
  If (($Index -ge 0) -and (-not $Content.Substring($Index).StartsWith($VersionKeyword + $VersionTimestamp)))
  {
    throw "The version timestamp was not substituted in $($_.Name). Check that the Version: placeholder in the template still ends with 19 spaces."
  }
}

# Remove characters
# This must run after the version timestamp has been updated. The Version: placeholder in the templates is trailing whitespace, which the trailing-space removal below would otherwise strip.
Get-ChildItem $ScriptDirectoryWorkspace | Where-Object {-not $_.PSIsContainer} | ForEach-Object {
  If (Get-Content $_.FullName -Raw | Select-String -Pattern "`t")
  {
    (Get-Content $_.FullName -Raw) -replace ("`t","  ") | Out-File $_.FullName -NoNewline -Encoding Unicode
  }
  
  While (Get-Content $_.FullName -Raw | Select-String -Pattern " `r")
  {
    (Get-Content $_.FullName -Raw) -replace (" `r","`r") | Out-File $_.FullName -NoNewline -Encoding Unicode
  }

  While (Get-Content $_.FullName -Raw | Select-String -Pattern ", OPTIMIZE_FOR_SEQUENTIAL_KEY = OFF")
  {
    (Get-Content $_.FullName -Raw) -replace (", OPTIMIZE_FOR_SEQUENTIAL_KEY = OFF","") | Out-File $_.FullName -NoNewline -Encoding Unicode
  }
}

# Create MaintenanceSolution.sql
$FileNames = "Header.sql",
             "CommandLog.sql",
             "CommandExecute.sql",
             "DatabaseBackup.sql",
             "DatabaseIntegrityCheck.sql",
             "IndexOptimize.sql",
             "Footer.sql" | ForEach-Object {Join-Path $ScriptDirectoryWorkspace $_}
Set-ContentCrLf -Path (Join-Path $ScriptDirectoryWorkspace "MaintenanceSolution.sql") -Lines @(Get-Content $FileNames)

# Create MaintenanceSolutionAzureSQLDatabase.sql
$FileNames = "HeaderAzureSQLDatabase.sql",
             "CommandLog.sql",
             "CommandExecute.sql",
             "DatabaseIntegrityCheck.sql",
             "IndexOptimize.sql" | ForEach-Object {Join-Path $ScriptDirectoryWorkspace $_}
Set-ContentCrLf -Path (Join-Path $ScriptDirectoryWorkspace "MaintenanceSolutionAzureSQLDatabase.sql") -Lines @(Get-Content $FileNames)

# Remove header and footer
Remove-Item (Join-Path $ScriptDirectoryWorkspace "Header.sql")
Remove-Item (Join-Path $ScriptDirectoryWorkspace "HeaderAzureSQLDatabase.sql")
Remove-Item (Join-Path $ScriptDirectoryWorkspace "Footer.sql")

# Convert files to UTF-8
Get-ChildItem $ScriptDirectoryWorkspace | Where-Object {-not $_.PSIsContainer} | ForEach-Object {
  $FileName = $_.FullName;
  [System.IO.File]::WriteAllText($FileName, [System.IO.File]::ReadAllText($FileName, [System.Text.Encoding]::Unicode) + "`r`n", (New-Object System.Text.UTF8Encoding -ArgumentList $true));
}

# Create SHA256SUMS.txt
$ChecksumFile = Join-Path $ScriptDirectoryWorkspace "SHA256SUMS.txt"

$ChecksumLines = Get-ChildItem $ScriptDirectoryWorkspace -Filter *.sql | Sort-Object Name | ForEach-Object {
    (Get-FileHash -Path $_.FullName -Algorithm SHA256).Hash.ToLower() + "  " + $_.Name
}

[System.IO.File]::WriteAllText($ChecksumFile, (($ChecksumLines -join "`n") + "`n"), (New-Object System.Text.UTF8Encoding -ArgumentList $false))

# Create current build directory
New-Item "$ScriptDirectoryCurrentBuild" -Type directory | Out-Null

# Copy files from workspace to current build
Copy-Item (Join-Path $ScriptDirectoryWorkspace "*") -Destination $ScriptDirectoryCurrentBuild

# Update the stored procedures in the database
# The version timestamp is only updated in the scripts above, so without this step the stored procedures in the database keep the version timestamp of an earlier build.
# The stored procedure scripts of the current build are executed in the database, so that the database has the same code and the same version timestamp as the build.
# The table scripts have no version timestamp, so they are not executed.
# This is the last step, so the database is not changed if any of the steps above fails.
$ObjectNames = "CommandExecute",
               "DatabaseBackup",
               "DatabaseIntegrityCheck",
               "IndexOptimize"

ForEach ($ObjectName in $ObjectNames)
{
  $FileName = Join-Path $ScriptDirectoryCurrentBuild "$ObjectName.sql"
  try
  {
    $Server.Databases[$DatabaseName].ExecuteNonQuery([System.IO.File]::ReadAllText($FileName))
  }
  catch
  {
    throw "The build is complete, but the stored procedure $ObjectName could not be updated in the database $DatabaseName on the server $ServerName. $($_.Exception.GetBaseException().Message)"
  }
}

# Verify that the stored procedures in the database have the version timestamp of the current build
ForEach ($ObjectName in $ObjectNames)
{
  $Query = "SELECT OBJECT_DEFINITION(OBJECT_ID(N'[dbo].[$ObjectName]')) AS ObjectDefinition"
  $Definition = [string]$Server.Databases[$DatabaseName].ExecuteWithResults($Query).Tables[0].Rows[0]["ObjectDefinition"]
  $Index = $Definition.IndexOf("Version:")
  If (($Index -lt 0) -or (-not $Definition.Substring($Index).StartsWith($VersionKeyword + $VersionTimestamp)))
  {
    throw "The stored procedure $ObjectName in the database $DatabaseName on the server $ServerName does not have the version timestamp $VersionTimestamp."
  }
}

}
catch
{

  throw

}
