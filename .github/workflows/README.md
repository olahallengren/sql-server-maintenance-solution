# Workflows

This folder has the GitHub Actions workflows of the SQL Server Maintenance Solution. This page describes what each workflow does and when it runs.

None of the workflows runs on a schedule. Every workflow except "Create tag from version header" can also be started manually, with the "Run workflow" button on the Actions tab.

## Check workflows

The check workflows read the text of the files. SQL Server is not used.

The Required column shows whether the workflow is a required check, that has to pass before a pull request can be merged. See "Required checks" at the end of this page.

| Workflow | File | Runs | What it does | Required |
|---|---|---|---|---|
| Check scripts | `check-scripts.yml` | Every pull request to main, and every merge to main | Four jobs. `checksums`: every script is listed in SHA256SUMS.txt and the checksums are current. `versions`: every script has the same version timestamp. `timestamp`: the version timestamp moves forward (this is only checked for a pull request). `installers`: the installation scripts are the header, the separate scripts and the footer. | Yes |
| Check coding standards in scripts | `check-coding-standards-in-scripts.yml` | Pull requests to main that change MaintenanceSolution.sql or the workflow file | Checks the coding standards of the scripts. | No |
| Check files | `check-files.yml` | Every pull request to main, and every merge to main | One job, `files`. Checks that every file is in a folder where it is allowed. The workflow has a list of the folders in the repository, with the file names that are allowed in each folder. A file in the wrong folder, or in a folder that is not in the list, fails the check. | Yes |
| Check documentation | `check-documentation.yml` | Every pull request to main, and every merge to main | One job, `documentation`. Checks that the files in docs are the same as the pages in the website folder, and that each page has the same parameters as its stored procedure, in the same order. | Yes |

When a new kind of file or a new folder is added on purpose, the list in `check-files.yml` has to be updated in the same pull request.

## Test workflows

The test workflows install and run real software on the runner. The three script tests run for a pull request and do not run again after the merge. Test website runs again on main after every merge.

| Workflow | File | Runs | What it does | Required |
|---|---|---|---|---|
| Test scripts on Linux | `test-scripts-on-linux.yml` | Pull requests to main that change MaintenanceSolution.sql or the workflow file | Installs MaintenanceSolution.sql on SQL Server in the container images that Microsoft publishes, and checks that the objects and the jobs were created. Then it installs the script a second time, and checks that the objects and the jobs are the same as before. 18 jobs. | No |
| Test scripts on Windows | `test-scripts-on-windows.yml` | Pull requests to main that change MaintenanceSolution.sql or the workflow file | The same test on Windows Server 2025. Each job checks the disk sector sizes, downloads the setup media and the latest update, installs SQL Server, and then installs and checks the scripts, also a second time. 18 jobs. | No |
| Test scripts on Azure SQL Database | `test-scripts-on-azure-sql-database.yml` | Pull requests to main that change MaintenanceSolutionAzureSQLDatabase.sql or the workflow file | Installs MaintenanceSolutionAzureSQLDatabase.sql in a database in the Azure SQL Database container image that Microsoft publishes, and checks that the objects were created. Then it installs the script a second time, and checks that the objects are the same as before. 3 jobs. | No |
| Test website | `test-website.yml` | Every pull request to main, and every merge to main | One job, `website`. Checks that the files can be deployed, builds the website on an Apache web server on the runner, tests it, and checks the pages and the style sheet for valid HTML and CSS. Nothing is uploaded and the live site is not contacted. | Yes |

The 18 jobs in the script tests on Linux and on Windows are 9 versions and editions, each with the server collations SQL_Latin1_General_CP1_CI_AS and SQL_Latin1_General_CP1_CS_AS:

| Version | Editions |
|---|---|
| SQL Server 2017 | Developer, Express |
| SQL Server 2019 | Developer, Express |
| SQL Server 2022 | Developer, Express |
| SQL Server 2025 | Enterprise Developer, Standard Developer, Express |

The 3 jobs in the script test on Azure SQL Database are 3 databases. The server has its default collation, because the server collation cannot be set in Azure SQL Database. The container image is in preview, and it is not the Azure SQL Database service.

| Database collation | Catalog collation |
|---|---|
| SQL_Latin1_General_CP1_CI_AS | SQL_Latin1_General_CP1_CI_AS |
| SQL_Latin1_General_CP1_CS_AS | SQL_Latin1_General_CP1_CI_AS |
| SQL_Latin1_General_CP1_CS_AS | DATABASE_DEFAULT |

The catalog collation is the collation of the names of the objects in the database. SQL_Latin1_General_CP1_CI_AS is the default. With DATABASE_DEFAULT the names of the objects have the database collation, so they are case-sensitive in the third database.

The script tests on Linux and on Windows check each object and each job by name. When a job is added, renamed or removed in `build/header-and-footer/Footer.sql`, the list of jobs in `test-scripts-on-linux.yml` and `test-scripts-on-windows.yml` has to be updated as well. Output File Cleanup is only in the Windows list, because that job is only created on Windows. The script test on Azure SQL Database checks each object by name. There are no jobs in Azure SQL Database.

## Workflows that run after a merge

| Workflow | File | Runs | What it does |
|---|---|---|---|
| Create tag from version header | `create-tag.yml` | A merge to main that changes MaintenanceSolution.sql. It cannot be started manually. | Reads the version timestamp in the script header and creates a tag with that name on the merged commit. A tag that exists already is left as it is. |
| Deploy scripts to website | `deploy-scripts-to-website.yml` | A merge to main that changes MaintenanceSolution.sql | Uploads the released scripts to the scripts folder on the website. The list of files in the workflow must have the same scripts as SHA256SUMS.txt; otherwise nothing is uploaded. Test website has the same check, so that it is found on the pull request. |
| Deploy pages to website | `deploy-pages-to-website.yml` | A merge to main that changes the website folder | Uploads the files in the website folder that the merge added or changed. A manual run uploads every file. |
| Deploy misc scripts to website | `deploy-misc-scripts-to-website.yml` | A merge to main that changes the misc folder | Uploads the misc scripts to the misc folder in the scripts folder on the website. |
| Deploy scripts for older SQL Server versions to website | `deploy-scripts-for-older-sql-server-versions-to-website.yml` | Manually only | Uploads the scripts in the tags `sql-server-2005` and `sql-server-2008-2016` to the folders with the same names on the website. One job for each version, one at a time. |

The four deploy workflows work in the same way:

- The files are uploaded over FTPS.
- Each file is uploaded under a temporary name, downloaded again and compared, byte for byte, with the file in the repository. It is renamed into place only when it is the same.
- Nothing is deleted on the website. A file that is removed from the repository has to be removed on the website by hand.
- A manual run from another branch than main is skipped.
- Only one run of a deploy workflow runs at a time. The other runs wait and run one after the other, in the order that they were started.
- In the three workflows that run after a merge, a run for an older commit does not upload anything when main has newer files. An older version never replaces a newer one on the website.

## What runs for a change

| Change | On the pull request | After the merge |
|---|---|---|
| DatabaseBackup.sql, DatabaseIntegrityCheck.sql, IndexOptimize.sql, CommandExecute.sql or another of the separate scripts, together with MaintenanceSolution.sql (a change to a script, or a release) | Check scripts, Check files, Check coding standards in scripts, Check documentation, Test scripts on Linux, Test scripts on Windows, Test scripts on Azure SQL Database, Test website | Check scripts, Check files, Check documentation, Test website, Create tag from version header, Deploy scripts to website |
| The website folder only | Check scripts, Check files, Check documentation, Test website | Check scripts, Check files, Check documentation, Test website, Deploy pages to website |
| The misc folder only | Check scripts, Check files, Check documentation, Test website | Check scripts, Check files, Check documentation, Test website, Deploy misc scripts to website |
| The docs folder only | Check scripts, Check files, Check documentation, Test website | Check scripts, Check files, Check documentation, Test website |
| A workflow file only | Check scripts, Check files, Check documentation, Test website, and the workflow itself when it is a check or a test workflow | Check scripts, Check files, Check documentation, Test website |
| Any other file | Check scripts, Check files, Check documentation, Test website | Check scripts, Check files, Check documentation, Test website |

A change to one of the separate scripts always changes MaintenanceSolution.sql as well, because the `installers` job in Check scripts requires MaintenanceSolution.sql to be the header, the separate scripts and the footer. That is why the workflows only look for a change to MaintenanceSolution.sql. Test scripts on Azure SQL Database looks for a change to MaintenanceSolutionAzureSQLDatabase.sql, the script that it installs. That script changes together with MaintenanceSolution.sql, because the `versions` job in Check scripts requires every script to have the same version timestamp.

Check scripts, Check files, Check documentation and Test website run for every pull request, because they are required checks. They also run on main after every merge.

## Required checks

The ruleset for the main branch has seven required status checks:

| Check | Workflow | File |
|---|---|---|
| `checksums` | Check scripts | `check-scripts.yml` |
| `versions` | Check scripts | `check-scripts.yml` |
| `installers` | Check scripts | `check-scripts.yml` |
| `timestamp` | Check scripts | `check-scripts.yml` |
| `files` | Check files | `check-files.yml` |
| `documentation` | Check documentation | `check-documentation.yml` |
| `website` | Test website | `test-website.yml` |

A pull request cannot be merged until these seven have passed. All the other checks and tests are shown on the pull request, but they do not stop a merge.

The names in the ruleset are the job names in the workflow files. When one of these jobs is renamed, the ruleset has to be updated with the new name. Otherwise the check with the old name waits forever and no pull request can be merged.

A workflow with a required check must start for every pull request to main, so the four workflows above have no `paths` filter. With a filter, the workflow would not start for a pull request that changes other files, and that pull request would wait for the check forever.

Test website downloads Apache and the HTML checker in every run. When a download fails, the check fails for a reason that has nothing to do with the pull request. Then the run has to be started again, with "Re-run jobs", before the pull request can be merged.

"Require branches to be up to date before merging" is off. A pull request can be merged when main has changed after its checks ran. Two pull requests that each pass can therefore give a main that does not pass. That is why the four workflows with required checks run again on main after every merge: such a problem is found on the merge that caused it, and not on the next pull request, which it would block. The run after a merge does not stop anything. The merge is done, and the deploy workflows start at the same time.
