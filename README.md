# Retail Sales ELT Pipeline

A reproducible portfolio project demonstrating daily retail ingestion, dimensional modeling, incremental processing, reconciliation, and reporting. **All data are synthetic**; no real customers, employers, or client systems are represented.

## Architecture

```mermaid
flowchart LR
    G[Deterministic synthetic generator] --> R[Partitioned sales / returns / inventory JSONL]
    R --> L[Local SQLite raw events]
    R --> D[Local DuckDB raw tables]
    R -. optional .-> S[AWS S3 immutable partitions]
    S -. Storage integration and COPY .-> W[Snowflake RAW]
    D --> B[dbt staging / tests]
    W -.-> B
    B --> M[Star schema marts]
    L --> N[SQLite star schema]
    M --> K[Daily retail KPIs]
    N --> K
    A[Airflow daily DAG] -. orchestrates cloud load + dbt build .-> S
```

The two local paths make this project demonstrable without a paid account. The cloud deployment is an optional implementation, **not a claim of live deployment**.

## Quick start: no dependencies

Python 3.10+ (tested with 3.12):

```bash
python -m retail_elt --start 2026-01-01 --days 3
python -m retail_elt --start 2026-01-01 --days 3  # identical replay, no duplicate load
python -m unittest discover -s tests -v
```

Outputs under `work/`: local warehouse (`warehouse.sqlite`), raw partition files, quality JSON, daily KPI CSV. The immutable manifest identifies each source batch by SHA-256; a changed re-upload is rejected. A failed validation rolls back the entire date. SQLite enforces primary keys and foreign keys. It is a demonstration of the data contract, not a Snowflake performance test.

## Local dbt target

Run the exact same dbt models against a DuckDB warehouse; a small adapter macro handles JSON extraction and NULL-aware timestamp comparison:

```bash
python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
source .venv/bin/activate
pip install -r requirements-dbt-local.txt
python -m retail_elt.dbt_seed --start 2026-01-01 --days 3
dbt build --project-dir dbt --profiles-dir dbt --target local
python -m retail_elt.dbt_seed --start 2026-01-04 --days 1
dbt build --project-dir dbt --profiles-dir dbt --target local  # incremental merges
python -m retail_elt.dbt_seed --start 2026-01-04 --days 1
dbt build --project-dir dbt --profiles-dir dbt --target local  # replay no duplicate rows
python -m retail_elt.verify_dbt --days 4
```

Use `RETAIL_DUCKDB_PATH` if changing the default `work/retail.duckdb` path. DuckDB uses file-level SHA manifest tracking; dbt staging views deduplicate by event ID and keep the latest ingestion version, with deterministic tie-breakers. Models use the `merge` incremental strategy; facts screen on `loaded_at >= MAX(loaded_at)` to handle timestamp ties. Dimensions rebuild from all available raw data.

## Data model

| Table | Grain / role | Key |
|---|---|---|
| Raw sources | One JSON object per generated event or daily stock snapshot | Source path + row |
| dim_date | Calendar date | date_key |
| dim_product | Product (type 1 descriptive attributes) | product_id |
| dim_store | Store (type 1 descriptive attributes) | store_id |
| fact_sales | One line in a simulated sale | sale_id |
| fact_returns | One return referencing an original line | return_id |
| fact_inventory | Day-end inventory per store and product | snapshot_id; unique date/store/product |
| daily_kpis | One row per calendar date | date_key |

Amounts are integer **USD cents**, not floating point. Gross revenue = quantity × unit price; refunds = returned quantity × original price; net revenue = gross − refunds. Inventory snapshots are summed only **within a date**, not across dates. Sales and returns are separately aggregated before joining to avoid fact fanout. This simulator generates only same-day returns; the model permits a later return date when its sale already exists.

## Verified local sample

The three synthetic dates January 1–3, 2026 generated and loaded:

- 360 sales lines, 39 returns, 45 inventory snapshots.
- All three local checks passed: raw/fact row counts, foreign key integrity, and nonnegative daily net sales for this same-day-return sample.
- Seven local unit tests passed, including identical replay, invalid inventory, duplicate sale, orphan return and source/KPI reconciliation.

| Date | Sales lines | Return lines | Gross revenue | Refunds | Net revenue | Day-end stock units |
|---|---:|---:|---:|---:|---:|---:|
| 2026-01-01 | 120 | 15 | $6,056.89 | $385.74 | $5,671.15 | 1,346 |
| 2026-01-02 | 120 | 11 | $4,791.02 | $234.82 | $4,556.20 | 1,384 |
| 2026-01-03 | 120 | 13 | $5,423.07 | $381.81 | $5,041.26 | 1,345 |

**dbt verification:** dbt-core 1.10.23 / dbt-duckdb 1.10.1 / DuckDB 1.5.6 executed the initial build, a fourth-date incremental merge, and the identical fourth-date replay. Each run passed **10 model builds + 51 dbt tests** with zero errors. The initial dbt daily KPI output matched SQLite's CSV exactly. After the fourth date and replay, the warehouse still contained exactly 480 sales, 50 returns and 60 stock snapshots; all 4 KPI rows reconciled to the generator. The Snowflake target also successfully parsed using the Snowflake adapter 1.10.8 and placeholder settings (no database connection). The tested dbt 1.10 line has emitted a deprecation warning; upgrade to a supported compatible version and rerun tests before deploying to production.

Machine generated outputs in `reports/` include the load run, identical replay results, QA JSON, and daily KPI CSV.

## Optional deployment: AWS S3 + Snowflake + Airflow

**Cloud environment has not been provisioned or integration-tested.** Do not run these steps in a real account without cost and access approval.

1. Create a private S3 bucket with encryption, public access blocked, scoped IAM read/write permissions for the Airflow worker and separate read-only permissions for the Snowflake integration. Use worker identity or temporary credentials rather than secrets in code.
2. Edit `snowflake/bootstrap.sql` with your own role ARN and bucket. Create the warehouse, raw/analytics schemas, storage integration, file format, stage, and raw tables. Use `DESC INTEGRATION RETAIL_S3_INT` to complete the AWS trust policy with Snowflake's generated external ID. Ensure the stage can read exactly the `retail/` prefix.
3. Create a Snowflake service user/key pair and dedicated least-privilege role with warehouse/database/schema usage, RAW stage usage and RAW table SELECT/INSERT; allow creation/read/write in the target ANALYTICS schema for dbt. Store authentication in Airflow's secret manager. Set `RETAIL_S3_BUCKET`, `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_PRIVATE_KEY_FILE`, optional `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE`, and absolute `RETAIL_DBT_PROJECT_DIR`. Don't commit real values.
4. Install Airflow and provider/dependency versions in `requirements-cloud.txt` using Airflow's official Python-specific constraints. Place this repo on the worker's Python path (or install as a package), deploy `airflow/dags/retail_daily.py` to the Airflow DAGs folder, and set up its metadata database and scheduler per your deployment environment.
5. Trigger a daily interval/run after confirming credentials; the task generates immutable JSONL, checks S3 conditional write conflicts, COPY loads each raw entity, and the second task runs `dbt build` (transform + quality tests). The DAG uses a UTC daily interval, two retries, and one active run; it does not automatically replay missed historic dates.
6. Check Snowflake COPY results, dbt test statuses, and `RETAIL.ANALYTICS.DAILY_KPIS`. Verify replay and incremental behavior in a development environment. For correction/backfill use an explicit versioned policy; this immutable demo intentionally rejects modified files and does not automate correction of historical financial events.

The warehouse configuration uses X-SMALL, resumes automatically, and auto-suspends at 60 seconds of inactivity to limit idle compute. **No Snowflake compute reduction has been measured.** Cloud services may incur charges, including storage, transfer, and execution, even for small demos.

### Data quality and monitoring

dbt model-level tests: primary key uniqueness and not-null checks, referential integrity across dimensions and return sales. Singular SQL tests check positive sales/returns quantity, consistent refunds, and unique daily stock grains. Airflow marks dbt build exceptions as failed runs; configure alerts in the real scheduler. Use COPY errors, dbt run artifacts, raw-versus-mart row-count reconciliations and batch IDs for triage. 

### Known scope and limitations

- Local tests use generated data only. No actual business data or credentials.
- Cloud integrations and Airflow runtime need live end-to-end validation. Cloud COPY steps are separate operations, so repeated failures can leave partially loaded raw files; rerun the interval after remediation and inspect every entity. SQLite and local DuckDB manifest processing are atomic by date.
- Snowflake's finite load history does not guarantee perpetual deduplication; dbt staging uses event ID deduplication to mitigate reloaded raw rows. For production, add permanent Snowflake manifest/audit tracking, monitoring, alert routing and disaster recovery.
- Pure SQLite tests use nonnegative same-day net sales as a sample-specific invariant, not a universal accounting rule.
- CI configuration is supplied for future GitHub pushes; current execution evidence is local, not a claimed successful hosted action.

## Repository layout

`retail_elt/source.py` generator; `retail_elt/local.py` local warehouse and QA; `retail_elt/dbt_seed.py` DuckDB ingestion; `retail_elt/cloud.py` cloud tasks; `airflow/dags/retail_daily.py` orchestration; `snowflake/bootstrap.sql` infrastructure bootstrap; `dbt/` model definitions and tests; `reports/` reproducible evidence.
