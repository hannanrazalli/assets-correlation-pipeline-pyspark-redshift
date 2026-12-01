# Multi-Asset Correlation Pipeline — PySpark & Redshift

This project processes prices for the S&P 500, KLCI, Bitcoin and GLD to explore how their returns move together. Python loaders write source data to Amazon S3. PySpark on AWS Glue cleans and deduplicates the files, then Airflow loads the processed Parquet data into Amazon Redshift. dbt builds MYR prices, daily returns and rolling pairwise correlations in the warehouse.

This is the PySpark implementation of the same analytical project built with [Athena](https://github.com/hannanrazalli/assets-correlation-pipeline) and [Redshift](https://github.com/hannanrazalli/assets-correlation-pipeline-redshift). The main change is moving staging and intermediate transformations into PySpark, while keeping analytical marts in dbt. Airflow runs through Astro and Docker, with an EC2 deployment workflow included.

![PySpark](https://img.shields.io/badge/Processing-PySpark-E25A1C)
![Glue](https://img.shields.io/badge/Spark_runtime-AWS_Glue-FF9900)
![Redshift](https://img.shields.io/badge/Warehouse-Amazon_Redshift-8C4FFF)
![dbt](https://img.shields.io/badge/Marts-dbt_Core-orange)
![Airflow](https://img.shields.io/badge/Orchestration-Apache_Airflow-blue)
![Configured tests](https://img.shields.io/badge/dbt_tests-29_configured-lightgrey)

## Project question

How have the daily returns of selected asset proxies moved together over time, and what might that tell us when considering diversification?

The analytical models calculate six pairwise correlations over 30 dates on which all four assets have returns. Values near 1 indicate movement in the same direction, values near -1 indicate opposite movement, and values near 0 indicate little linear relationship. The `_30d` column suffix refers to 30 shared observations, which can span more than 30 calendar days. Correlation alone does not measure portfolio risk or predict future returns.

The current implementation uses `GSPC`, `KLSE`, `BTC_USD` and `GLD` consistently across processed data, asset metadata and analytical models. All four asset series and forex have daily ingestion tasks. The screenshots below show a successful workflow and populated correlation results. Read [Limitations](#limitations) for the treatment of missing FX, observation alignment and data gaps.

## Data sources

| Series | Source | Role | Raw format | Daily DAG |
| --- | --- | --- | --- | --- |
| S&P 500 (`^GSPC`) | Yahoo Finance through `yfinance` | US equity index proxy | Parquet | Scheduled with KLCI |
| KLCI (`^KLSE`) | Yahoo Finance through `yfinance` | Malaysian equity index proxy | Parquet | Scheduled with S&P 500 |
| Bitcoin (`BTC-USD`) | Yahoo Finance through `yfinance` | Crypto price series | Parquet | Scheduled |
| SPDR Gold Shares (`GLD`) | Yahoo Finance through `yfinance` | Gold ETF proxy | Parquet | Scheduled |
| USD/MYR | Frankfurter `/v2/rates` | Currency conversion | NDJSON | Scheduled |

GLD is an ETF proxy for gold. The indices are market proxies rather than portfolio holdings. Equity and ETF observations follow their market calendars; Bitcoin trades every day.

## Architecture

```mermaid
flowchart TD
    Y[Yahoo Finance: stocks, Bitcoin and gold] --> P[Python ingestion]
    F[Frankfurter: USD/MYR] --> P
    P --> B[S3 bronze: raw files]
    B --> G[AWS Glue: PySpark staging and deduplication]
    G --> S[S3 silver: processed Parquet]
    S --> CH[Check run-date prefixes]
    CH --> CP[Redshift COPY: UPSERT]
    CP --> INT[Redshift intermediate source tables]
    INT --> A[dbt fct_assets: incremental MERGE]
    SE[dim_assets seed] --> A
    A --> R[fct_daily_returns]
    R --> C[fct_asset_correlation: 30 shared observations]
    R --> RP[fct_assets_rpt]
    C --> RP
    D[dim_dates] --> RP
    AF[Airflow on Astro / Docker] --> P
    AF --> G
    AF --> CH
    AF --> CP
    AF --> CO[Cosmos dbt task group]
    CO --> A
    AF --> SL[Slack task-failure callback]
```

Glue runs the Spark job over S3 files. Redshift receives the processed data and runs the dbt SQL. The bronze/silver labels describe the raw and processed S3 layers; the analytical marts form the gold layer in Redshift. This implementation does not use Glue crawlers or Athena.

| Aspect | Athena project | Redshift project | This project |
| --- | --- | --- | --- |
| Raw storage | S3 | S3 | S3 bronze |
| Staging and intermediate processing | dbt SQL in Athena | dbt SQL in Redshift | PySpark on AWS Glue |
| Input to analytical models | Glue Catalog sources | Raw Redshift tables | Processed Redshift source tables |
| Warehouse loading | Query S3 through the catalog | COPY raw files | COPY silver Parquet |
| Analytical marts | dbt in Athena, including an Iceberg fact table | dbt in Redshift | dbt in Redshift |

## Repository layout

```text
dags/daily_pipeline.py                  Daily ingestion, Glue, COPY and dbt tasks
include/ingestions/                     API loaders and manual ingestion helpers
include/pyspark/
  medallion.py                         Run-date bronze-to-silver Glue job
  medallion_backfill.py                 Historical bronze-to-silver Glue job
include/utilities/                     S3 prefix checks, Cosmos and Slack callback
include/dbt/asset_correlation_redshift/
  models/marts/                        Source definitions and analytical models
  seeds/dim_assets.csv                  Asset metadata
  macros/audit_columns.sql              dbt execution metadata
.github/workflows/                     CI checks and EC2 deployment
sql/bootstrap_sources.sql               Redshift input schema and table definitions
docs/images/                           Airflow and Redshift result screenshots
Dockerfile                             Astro runtime and separate dbt environment
```

## Pipeline behaviour

The `Assets_correlation_pipeline` DAG runs daily with `catchup=False` and one active run at a time. Tasks have three retries with a one-minute delay and a Slack failure callback. Airflow passes the logical run date (`ds`) to the loaders and Glue job; the schedule is not aligned to individual market closing times.

1. Stocks, Bitcoin, gold and forex loaders run in parallel and write date-based raw files to S3.
2. After all four ingestion tasks succeed, Airflow starts the configured Glue job (`GLUE_JOB_NAME`, default `Glue`), passes the run date, and waits for completion.
3. PySpark reads that date's raw files, standardizes columns, casts prices/rates to `decimal(18,6)`, filters required null fields, combines asset series and deduplicates natural keys. It generates MD5 keys and a `processed_at` timestamp. The Yahoo loaders explicitly name the date column `Date`; Spark also accepts legacy `date` or `index` date columns and rejects numeric index columns.
4. Non-empty outputs overwrite the run-date silver prefixes under `pyspark/forex/` and `pyspark/assets/`.
5. Airflow checks each silver prefix and loads its Parquet files with the S3-to-Redshift operator in `UPSERT` mode, using `assets_key` or `forex_key`. A missing prefix skips its load branch. The dbt operators use `none_failed_min_one_success` as their trigger rule.
6. Cosmos executes the dbt project to populate the seed and marts with associated tests.

| Object | Materialization | Purpose |
| --- | --- | --- |
| `int_assets` | Source table populated by COPY | Asset key, date, ticker, close price and processing time |
| `int_forex` | Source table populated by COPY | FX key, date, currency pair, rate and processing time |
| `dim_assets` | dbt seed | Asset name, class and base currency |
| `dim_dates` | dbt table | Calendar from 2020 through 2030 |
| `fct_assets` | dbt incremental table, MERGE by `assets_key` | Latest processed source rows, metadata and MYR prices |
| `fct_daily_returns` | dbt table | Percentage change from each asset's previous available price |
| `fct_asset_correlation` | dbt table | Six correlations over 30 complete-case return observations |
| `fct_assets_rpt` | dbt table | Calendar, prices, returns and correlation columns |

The incremental fact reads source dates from its latest stored `price_date` minus three days onward. It deduplicates source rows by natural key, ordering by `processed_at` descending. Corrections older than that cutoff require a separate rebuild. The daily loaders do not automatically refetch this lookback window.

PySpark deduplicates within its input. The daily warehouse load uses key-based UPSERT to replace matching source rows on reruns. Historical manual APPEND loads can still introduce duplicate source keys; the source uniqueness tests detect them, and `fct_assets` selects the latest processing timestamp per natural key. Spark staging timestamps are processing times, so conflicting duplicates within one Spark run do not have a reliable revision order. The marts audit macro records dbt execution time and invocation ID, rather than a full source revision history.

## How to run

### Prerequisites and AWS resources

You need Docker, Astro CLI, an S3 bucket, an AWS Glue Spark job and a reachable Redshift database. AWS resources and Redshift source tables must be created separately; this repository does not provision them.

- Configure the existing Glue job named `Glue` to use [medallion.py](include/pyspark/medallion.py). The DAG passes `--ds`; Glue supplies `JOB_NAME`. Deploy script updates to the job's configured script location separately from Airflow deployment.
- Match the daily script's hardcoded `BUCKET` to Airflow's `BUCKET_NAME`. The DAG also passes `--bucket_name`, but the current daily script does not read that argument. The backfill script does require `--bucket_name`; set it to the same bucket when running historical processing.
- Give Airflow AWS access to S3 and permission to run and monitor the Glue job. Give the Glue execution role access to the input/output prefixes. Configure Redshift COPY authorization to read silver files, plus any required KMS permissions.
- Run [bootstrap_sources.sql](sql/bootstrap_sources.sql) in database `dev` to create the input schema and tables, or create equivalent tables with matching Parquet types and column order. `IF NOT EXISTS` preserves existing tables; it does not migrate an incompatible schema. The dbt source database/schema remain hardcoded to `dev.int_assets_correlation` in [the source configuration](include/dbt/asset_correlation_redshift/models/marts/_sources.yml). If overriding the DAG's `REDSHIFT_SOURCE_SCHEMA`, update dbt sources and bootstrap SQL together.

| Source table | Silver S3 prefix | Columns in output order |
| --- | --- | --- |
| `int_assets` | `pyspark/assets/year=YYYY/month=MM/day=DD/` | `assets_key`, `price_date`, `ticker_symbol`, `close_price`, `processed_at` |
| `int_forex` | `pyspark/forex/year=YYYY/month=MM/day=DD/` | `forex_key`, `forex_date`, `base_currency`, `target_currency`, `exchange_rate`, `processed_at` |

Keys are 32-character MD5 strings; dates are Spark dates, prices/rates are `decimal(18,6)`, and processing times are timestamps. Match these types in Redshift. The database user also needs permission to load sources and create dbt schemas and relations. Changing `DBT_TARGET_SCHEMA` changes the dbt output schema prefix, not the source schema.

### Configure and start Airflow

```bash
git clone https://github.com/hannanrazalli/assets-correlation-pipeline-pyspark-redshift.git
cd assets-correlation-pipeline-pyspark-redshift
```

Copy `.env.example` to a local `.env` and replace the placeholders. On PowerShell, use `Copy-Item .env.example .env`. The `.env` file is ignored by Git. Airflow settings include:

```dotenv
BUCKET_NAME=your-bucket
AWS_DEFAULT_REGION=ap-southeast-1
GLUE_JOB_NAME=Glue
REDSHIFT_SOURCE_SCHEMA=int_assets_correlation
DBT_TARGET=dev
DBT_TARGET_SCHEMA=analytics_pyspark_redshift
DBT_EXECUTABLE_PATH=/usr/local/airflow/dbt_venv/bin/dbt
```

The Dockerfile uses Astro Runtime `3.3-8` and creates a Python 3.12 environment with dbt Core and dbt-redshift `~=1.9.0`. Set `DBT_EXECUTABLE_PATH` to select it explicitly. Root requirements also install dbt with different version ranges and are not fully pinned.

```bash
astro dev start
```

Open [Airflow](http://localhost:8080) and configure these connections:

| Connection | Configuration |
| --- | --- |
| `aws_default` | AWS credentials or role configuration for S3, Glue and loading; set the region to match your resources |
| `redshift_default` | Redshift host, database `dev`, user, password and port; used by COPY and the Cosmos profile mapping |
| `slack_alert_conn` | Webhook prefix in `host` and secret suffix in `password`; the callback concatenates them |

`airflow_settings.yaml` is a blank template. Keep credentials and webhooks out of tracked files. Confirm the Glue script, bucket constants, source tables and ticker mappings before triggering `Assets_correlation_pipeline`.

### Database and schema selection

The database comes from the Redshift connection/profile. The source definitions expect database `dev`; `DBT_TARGET=dev` is a target label, not a database setting. Both models and the `dim_assets` seed now have `+schema: marts` in `dbt_project.yml`.

| Execution path | Base schema | Seed and model destination |
| --- | --- | --- |
| Airflow/Cosmos default | `analytics_pyspark_redshift` | `dev.analytics_pyspark_redshift_marts` |
| Manual profile with `schema: analytics` | `analytics` | `dev.analytics_marts` |
| Manual profile matching the Airflow default | `analytics_pyspark_redshift` | `dev.analytics_pyspark_redshift_marts` |

The default dbt naming rule appends `_marts` to the base schema. Manual execution reads its own profile and does not inherit the Cosmos configuration. To inspect the same output after both execution paths, use the same endpoint, database and base schema in both. Existing tables in another schema remain separate until explicitly rebuilt there.

Create the input tables before COPY. dbt creates its output schemas and relations when the database user has the necessary permissions. Marts use a `price_date` sort/distribution key, while `dim_dates` uses distribution style ALL.

### Run dbt manually

Use a Python environment with dbt-redshift installed. Create or use a profile outside the repository, for example `C:/Users/HP/.dbt/profiles.yml` on Windows or `~/.dbt/profiles.yml`:

```yaml
asset_correlation_redshift:
  target: dev
  outputs:
    dev:
      type: redshift
      host: "{{ env_var('REDSHIFT_HOST') }}"
      user: "{{ env_var('REDSHIFT_USER') }}"
      password: "{{ env_var('REDSHIFT_PASSWORD') }}"
      port: 5439
      dbname: dev
      schema: analytics_pyspark_redshift
      threads: 4
```

This is an example profile. Set `REDSHIFT_HOST`, `REDSHIFT_USER` and `REDSHIFT_PASSWORD` in the terminal if using it. Manual dbt does not automatically load the root `.env` or reuse Airflow connections. Keep a working existing profile if you already have one, and check its `schema` before choosing the output table to query.

```bash
cd include/dbt/asset_correlation_redshift
dbt debug
dbt deps
dbt seed
dbt run
dbt test
```

`dbt debug` checks configuration and connectivity; the following commands install dependencies and write/test warehouse relations. Running commands from VS Code still executes the SQL in Redshift. Use a separate target schema for isolated validation.

### Historical loading and backfills

A fresh setup needs historical data before producing correlations. The backfill sequence is:

1. Load the required historical prices and FX into S3 raw prefixes. At least 30 dates with all four returns are needed, plus preceding prices to calculate the returns.
2. Run [medallion_backfill.py](include/pyspark/medallion_backfill.py) as a Glue Spark job with `--bucket_name` set to the input bucket. It reads full raw prefixes and writes date-partitioned silver history using overwrite mode; review the output scope before running it against an existing dataset.
3. Load the required silver partitions into the existing Redshift input tables. The daily DAG only loads its run-date partition; it is not a historical COPY workflow. Avoid duplicating keys when performing manual loads.
4. Rebuild dbt from the complete source history using the intended profile:

```bash
cd include/dbt/asset_correlation_redshift
dbt seed --full-refresh
dbt run --full-refresh
dbt test
```

A normal incremental run only revisits source dates from the latest fact date minus three days onward. `--full-refresh` bypasses that filter and rebuilds the fact and downstream marts. It does not fetch APIs, run Spark, copy S3 files or remove duplicate source rows. Coordinate a rebuild with any consumers of the existing tables.

[backfill.py](include/ingestions/backfill.py) is a gold-only ingestion helper with a fixed date range and runs immediately when executed or imported. Review it before use; it is not a complete historical bootstrap. `catchup=False` means adding a daily task does not automatically fill earlier missed dates.

## Validation and deployment

There are **29 configured generic dbt tests**: 11 source checks, 16 mart checks and 2 seed checks. They cover required fields, source/seed uniqueness, relationships and correlation columns. This count describes configuration, not a verified passing run. Non-null correlation tests can pass on an empty table, and non-null MYR price checks do not validate FX conversion.

[CI](.github/workflows/ci-test.yml) runs on pull requests to `main` and manual dispatch. It runs Ruff, a DAG import check and `dbt deps`/`dbt parse` with a dummy Redshift profile. It does not run Glue or execute SQL/tests in Redshift. The example pytest file is separate from these CI commands. CI currently specifies Python 3.10 while loaders use `datetime.UTC`, which requires Python 3.11 or newer; the workflow runtime needs alignment before treating its DAG import check as reliable.

[CD](.github/workflows/cd-airflow.yml) runs on pushes to `main` or manual dispatch. It temporarily permits the runner's IP to access EC2 over SSH, resets the dedicated checkout to `origin/main`, restarts Astro when Docker/dependency inputs change, checks Airflow health and attempts to revoke the temporary rule. It is not explicitly gated on CI completion and does not upload Glue scripts or provision AWS resources.

Required GitHub secrets are `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_SG_ID`, `EC2_HOST`, `EC2_USER` and `EC2_SSH_KEY`. The remote checkout is expected at `~/assets-correlation-pipeline-pyspark-redshift`, with Astro/Docker and runtime connections already configured.

The screenshot below shows a successful run with stocks, Bitcoin, forex and gold ingestion, Glue processing, both warehouse loads and the Cosmos dbt task groups. It records workflow completion for the pictured run; data freshness and completeness still need to be checked separately.

![Airflow DAG showing ingestion, Glue, COPY and dbt task groups](docs/images/airflow-dag-success.png)

Slack sends task-failure details and a log link. The callback does not set a request timeout or check the HTTP response, so notification delivery is not verified.

## Inspecting results

Use the schema written by the dbt run you want to inspect. The examples below use the default Airflow output, `analytics_pyspark_redshift_marts`. A manual profile with `schema: analytics` writes to `analytics_marts` instead; replace the schema in each query accordingly. Manual dbt does not inherit the Cosmos schema setting.

The following query returns the **10 latest dates with a non-null S&P 500–KLCI correlation**, together with the other five correlation columns. These dates can be historical; this is not a check that the latest 10 calendar days have complete data. Filtering one column also does not guarantee that all six values are non-null.

```sql
SELECT
    price_date,
    corr_sp500_klse_30d,
    corr_sp500_btc_30d,
    corr_sp500_gold_30d,
    corr_klse_btc_30d,
    corr_klse_gold_30d,
    corr_btc_gold_30d
FROM analytics_pyspark_redshift_marts.fct_assets_rpt
WHERE corr_sp500_klse_30d IS NOT NULL
ORDER BY price_date DESC
LIMIT 10;
```

![Six rolling correlation columns in Redshift](docs/images/redshift-correlation-results.png)

The result screenshot shows ten populated dates through **30 November 2026**, including all six correlation columns. It is a snapshot of available output, not a live freshness check or a guarantee that every calendar date has a result.

The current model requires non-null returns for all four assets on the same date before including that date in any of the six correlation windows. It produces results after 30 shared observations. If one asset has no return on a date, that date has no correlation row, even for pairs that do not include the missing asset. A pair with zero return variance can also have a null correlation.

To inspect the **10 latest calendar dates**, including missing results, use:

```sql
SELECT *
FROM analytics_pyspark_redshift_marts.fct_assets_rpt
ORDER BY price_date DESC
LIMIT 10;
```

The report starts from a calendar and left-joins the analytical data. Dates before source history, market closures and ingestion gaps can therefore appear with null values. An empty result from the filtered query means no row meets that filter in the selected table; it does not distinguish a stale schema, missing inputs or insufficient shared return history.

Check the latest price date for each asset and the latest date with a non-null correlation to distinguish historical results from current coverage:

```sql
SELECT ticker_symbol, MAX(price_date) AS last_price_date
FROM analytics_pyspark_redshift_marts.fct_assets
GROUP BY ticker_symbol
ORDER BY ticker_symbol;

SELECT MAX(price_date) AS last_correlation_date
FROM analytics_pyspark_redshift_marts.fct_asset_correlation
WHERE corr_sp500_klse_30d IS NOT NULL;
```

Check source coverage and all six values before drawing conclusions; an Airflow success state or a report row alone does not establish analytical completeness.

## Limitations

- **Missing FX:** `fct_assets` keeps `KLSE` prices unchanged and multiplies other prices by `coalesce(exchange_rate, 1.0)`. Missing FX therefore leaves USD values unconverted while labelling them MYR. A consistent ticker and missing-FX policy is needed before interpreting results.
- **Return alignment:** `LAG()` uses each asset's previous available price. Equity and Bitcoin returns with the same date can cover different intervals. Exchange closing times are not aligned.
- **Complete-case selection:** One missing series removes that date from every correlation pair. Returns and correlations are rounded to two decimal places; 30 observations do not guarantee a stable estimate. Constant returns can produce null correlations.
- **Reruns and revisions:** Daily source loads use UPSERT, but manual APPEND backfills can introduce duplicates. Conflicting rows with equal processing timestamps have no deterministic revision order. Older corrections fall outside the incremental cutoff and require a rebuild from loaded history.
- **Input and output checks:** Empty stocks/gold responses log a warning and return without writing. Empty Bitcoin/forex responses raise an error. Stock/gold warnings do not distinguish market closures from provider failures. Prefix checks do not validate contents or freshness, and skipped writes can leave previous raw or silver files available. Older files with an `index` column must actually contain valid dates; the fallback only checks the field type.
- **Configuration and operations:** Daily Spark still has a hardcoded bucket; the backfill job takes a bucket argument. Manual profiles and Airflow can write to different schemas. AWS provisioning, Glue script deployment, full historical loading, warehouse integration tests, a BI dashboard and correlation-threshold alerts are not automated here. Cost and performance have not been benchmarked; Glue, Redshift, S3 and EC2 contribute to the total.
