# CDEBite Data Engineering Platform

CoreDataEngineers Cohort 3 capstone project.

A food delivery data engineering capstone built with Python, Amazon S3, Snowflake, dbt and Terraform. The project brings together operational records, app events, courier GPS readings and business spreadsheets for financial and operational analysis.

## Architecture

1. Python extracts six PostgreSQL tables, two S3 telemetry datasets and four Google Sheets datasets. Each committed batch has a Parquet file and a manifest in S3.
2. The Snowflake runner checks the manifests against CONTROL.LOAD_AUDIT. For pending nonempty batches it downloads verified files locally, uploads them to an internal stage and loads RAW tables. The audit supports recovery after interruption.
3. DEV and TEST read restricted NONPROD_SOURCE views. The two environments share a warehouse, with separate roles, staging schemas, intermediate schemas and dbt failure tables. Production execution remains pending.
4. Intermediate models aggregate item lines and payment attempts separately before joining orders. See [the join comparison](docs/join_fanout.md) for the effect on monetary totals.

## Repository map

| Path | Purpose |
|---|---|
| terraform/ | State bootstrap, AWS storage and Snowflake infrastructure |
| ingestion/ | Extractors, batch publication, state management and Snowflake loading |
| sql/snowflake/ | Initial table definitions for a new warehouse environment |
| sql/reconciliation/ | Read-only checks for the recorded baseline |
| dbt/ | Source definitions, transformations and tests |
| scripts/verification/ | Offline and live checks. Review individual prerequisites before use |
| scripts/pilot/ | Historical courier pilot. Exclude from routine ingestion |
| tests/ | Python regression tests |

## Local checks

Use Python 3.12 and uv. Run commands from the repository root. Start in a fresh checkout with the committed dependency lock.

```bash
uv sync --frozen
uv run --no-sync python -m pytest -q
uv run --no-sync python -m scripts.verification.check_postgres_runner
uv run --no-sync python -m scripts.verification.check_s3_runner
```

The two runner checks use synthetic data. The S3 simulation deliberately reports an absent source object. Other verification scripts may contact live services or depend on a particular historical batch.

## Warehouse setup

AWS and Snowflake access, source permissions and external credentials are prerequisites for live execution. Review the backend and provider configuration for your own environment before planning infrastructure. Keep credentials, private keys, live profiles, state and raw data out of Git.

For a new deployment, provision the database, roles and schemas before creating RAW tables. The secure views require those tables to exist. Review the two numbered worksheets in sql/snowflake in order, following the preflight checks in each. The source spelling RESTUARANT_COMMISSION_CONTRACTS is intentional. Skip initial creation on an existing deployment. Provision the dependent views and grants before running dbt. A clean deployment from scratch has not yet been verified.

To inspect the Snowflake loader options without loading data, run the following command.

```bash
uv run --no-sync python -m ingestion.run_snowflake --help
```

The loader defaults to a live read-only reconciliation when run without flags. Use --load only for an intentional load with one writer.

## dbt development and testing

Copy the profile example once in a new checkout. The helper uses the shared non-production service identity. Set CDEBITE_DBT_ACCOUNT or supply the account when prompted. Keep the encrypted key at ~/.config/cdebite/snowflake/dbt_nonprod_key.p8 and enter its passphrase at the prompt.

```bash
cp -n dbt/profiles.example.yml dbt/profiles.yml
bash scripts/dbt_nonprod.sh dev debug
bash scripts/dbt_nonprod.sh test debug
```

After confirming the active role and source access, these commands build views and execute tests in the selected environment.

```bash
bash scripts/dbt_nonprod.sh dev build
bash scripts/dbt_nonprod.sh test build
```

## Validation snapshot

| Scope | Recorded result |
|---|---|
| Initial Snowflake load | 78 batches, 274,697 RAW rows, zero pending after recovery |
| Staging in DEV and TEST | 12 views and 102 tests passed per environment |
| DEV intermediate | Two targeted builds, two views and 18 tests passed |
| Order reconciliation | 15,500 orders with zero difference in item subtotals and successful payment totals against their respective baselines |

These results describe the original capstone dataset. Reconciliation worksheets contain baseline expectations that may change after new loads. The TEST intermediate build, commission and cost calculations, marts, production deployment, Airflow orchestration, containerisation and CI/CD remain open.
