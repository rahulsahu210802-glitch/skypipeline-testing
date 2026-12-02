# One-time setup

## 1. Git

This folder is a local Git repository on the `main` branch. Before the first commit, configure your Git name and email if they are not already configured.

Create an empty repository in GitHub, then connect this folder to it:

```bash
git remote add origin <your-github-repository-url>
git add README.md docs sql databricks.yml .gitignore
git commit -m "chore: initialize SkyPoints pipeline"
git push -u origin main
```

The provided assessment files remain excluded from Git.

## 2. Databricks database home

Create the target schema and landing Volume once. For an isolated test run:

```sql
CREATE SCHEMA IF NOT EXISTS workspace.skypoints_testing;
CREATE VOLUME IF NOT EXISTS workspace.skypoints_testing.landing;
```

The workflow runs `sql/01_create_tables.sql` as its first task. That
parameterized SQL notebook creates missing tables in the configured `catalog`
and `schema`, then merges the country publication configuration. The DDL is
idempotent, so retries do not recreate existing tables.

## 3. Generate and upload sample inputs

The committed fixtures can be regenerated deterministically:

```bash
python tools/generate_sample_data.py
```

Upload the baseline files:

- `samples/members_20240115.psv` to
  `/Volumes/workspace/skypoints_testing/landing/members/members_20240115.psv`
- `samples/redemptions_20240115.json` to
  `/Volumes/workspace/skypoints_testing/landing/redemptions/redemptions_20240115.json`

For the rejection demonstration, also upload:

- `samples/members_20240116.psv` to
  `/Volumes/workspace/skypoints_testing/landing/members/members_20240116.psv`
- `samples/redemptions_20240116.json` to
  `/Volumes/workspace/skypoints_testing/landing/redemptions/redemptions_20240116.json`

For the latest-record-wins and stale-member demonstration, upload:

- `samples/members_20240117.psv` to
  `/Volumes/workspace/skypoints_testing/landing/members/members_20240117.psv`
- `samples/redemptions_20240117.json` to
  `/Volumes/workspace/skypoints_testing/landing/redemptions/redemptions_20240117.json`

The exact defaults are configured by `profile_file_path`,
`redemption_file_path`, and the shared logical `batch_id` in `databricks.yml`.
They currently select the `20240117` movement demonstration and its fixed
`2024-01-17` business date.

The production landing contract uses a new immutable, date-specific path for
each delivery. Do not replace a file after it has been processed.

## 4. Databricks project deployment

Install and authenticate the Databricks CLI, then validate and deploy the serverless bundle from this folder:

```bash
databricks bundle validate --target dev
databricks bundle deploy --target dev
```

The bundle creates the `skypoints-daily-pipeline-testing` job on serverless
compute. Its first task creates the configured tables, then the job ingests one
global member feed and one redemption feed, processes Silver and Gold, persists
quality results, and runs the sample assertions. Its daily 02:00 UTC schedule is
deployed as `PAUSED`.

For the first global-feed demonstration, use a clean assessment schema so data
from the earlier workbook experiment cannot affect expected counts. Deploy the
bundle with that schema and start one complete job run; `setup_tables` handles
the table creation automatically.

For each real daily delivery, update the two bundle input paths and `batch_id`
at run time; no redeployment is required:

```bash
databricks bundle run --target dev skypoints_daily \
  --params "batch_id=20240117,as_of_date=2024-01-17,profile_file_path=/Volumes/workspace/skypoints_testing/landing/members/members_20240117.psv,redemption_file_path=/Volumes/workspace/skypoints_testing/landing/redemptions/redemptions_20240117.json"
```

Reuse the same values when retrying that delivery; Bronze prevents duplicate
appends while downstream tasks safely reprocess the same logical batch.
