# SkyPoints member data pipeline

Databricks implementation for the Incubyte Data Engineer assessment.

## Pipeline

- **Bronze:** retain the global member flat-file records and complete redemption JSON documents with batch and file metadata.
- **Silver:** normalize and validate member/transaction records; upsert the current record by member ID or transaction ID; quarantine rejected input.
- **Gold:** incrementally publish changed members to configured country tables and expose a member-redemption view.
- **Quality:** report duplicate, missing-key, unsupported-country, orphan-transaction, and Gold consistency checks.
- **Sample validation:** assert the synthetic assignment fixtures produce the expected Bronze, Silver, rejection, redemption, and Gold counts.

The assessment fixtures include a valid baseline, a negative-data delivery,
and a country-movement delivery with recent flyers. Together they contain 150
valid members across `USA`, `IND`, `PHIL`, `CAN`, and `AU`; the negative
delivery contains six invalid records that exercise single- and multi-error
quarantine rules. They follow the upstream Source System
contract in the PDF. The separate country workbooks are retained
only as an optional schema-harmonization reference; they are not tasks in the
primary workflow. Redemption JSON uses Spark's binary-file reader so each
formatted file is retained as one Bronze document on serverless compute.

See [docs/architecture.md](docs/architecture.md) for the production-scale ingestion, incremental processing, storage-layout, and quality-control design.
See [docs/excel-adapter.md](docs/excel-adapter.md) for the optional workbook compatibility path.

## Setup and execution

1. Create the target schema and landing Volume. The workflow's parameterized
   `setup_tables` task creates any missing Delta tables and merges the country
   target configuration before ingestion starts.
2. Upload the dated files under `samples/` to their matching member and
   redemption landing folders. The bundle defaults point to the third-day
   country-movement and stale-member fixtures.
3. Validate and deploy the bundle. The workflow uses Free Edition-compatible serverless compute and installs its Python dependencies from `pyproject.toml`:

   ```bash
   databricks bundle validate --target dev
   databricks bundle deploy --target dev
   ```

4. Run the `skypoints-daily-pipeline-testing` job. It creates missing tables,
   ingests the global member feed and redemption JSON, processes Silver and
   Gold, runs quality checks, and fails if the assessment outputs differ from
   the expected results. A 02:00 UTC daily schedule is included in a paused
   state so deployment cannot trigger unexpected runs.

After deployment, override delivery-specific values without redeploying:

```bash
databricks bundle run --target dev skypoints_daily \
  --params "batch_id=20240117,as_of_date=2024-01-17,profile_file_path=/Volumes/workspace/skypoints_testing/landing/members/members_20240117.psv,redemption_file_path=/Volumes/workspace/skypoints_testing/landing/redemptions/redemptions_20240117.json"
```

Omitted parameters use the deployed defaults. The same job parameters are
available from **Run now with different parameters** in the Databricks UI.

For manual execution, run member ingestion once for the global file and
redemption ingestion once, then run `02_silver_members.py` and
`04_silver_redemptions.py` before `03_gold_country_targets.py` and
`05_data_quality.py`. Pass one batch ID through every task. Daily landing files
must have immutable, date-specific paths; rerunning the same path is idempotent.

## Important assumptions

- Production member IDs and transaction IDs are globally unique. Global
  pipe-feed members therefore use `source_member_id` as the business key so a
  country change replaces the current record and removes it from the old Gold
  table.
- A redemption feed can join automatically only to globally keyed production members. The country-scoped workbook samples need a global member identifier, or country in the redemption feed, before that relationship is unambiguous.
- The improved sample feed includes `Source_Updated_At`, which Silver uses
  before ingestion time when resolving late-arriving records. Legacy records
  without that field continue to use ingestion time as the fallback.
- `as_of_date` is required for deterministic age, validation, and stale-member
  calculations. `stale_days` controls the threshold and defaults to 90.
- Silver supports the two legacy pipe layouts, with or without `Post_Code`,
  plus the 13-field layout containing `Source_Updated_At`.
  Country publication is controlled by `country_target_config`; the initial
  entries cover all five PDF countries.
- The notebooks use Spark's `try_to_timestamp`. The serverless project
  environment is pinned in `pyproject.toml`. The bundled daily schedule remains
  paused until delivery timing and production landing paths are approved.
