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

**Current integration gaps:** PySpark emits `GSPC` and `KLSE`, while the asset seed and reporting/correlation pivots expect `^GSPC` and `^KLSE`. The daily Spark script also reads a `BTC-USD` column, while the Bitcoin loader writes `BTC_USD`. Align these names before expecting all four series and populated correlations from a fresh setup. See [Limitations](#limitations).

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
    CH --> CP[Redshift COPY: APPEND]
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
docs/images/airflow-dag-success.png      Airflow workflow screenshot
Dockerfile                             Astro runtime and separate dbt environment
```

## Pipeline behaviour

The `Assets_correlation_pipeline` DAG runs daily with `catchup=False` and one active run at a time. Tasks have three retries with a one-minute delay and a Slack failure callback. Airflow passes the logical run date (`ds`) to the loaders and Glue job; the schedule is not aligned to individual market closing times.

1. Stocks, Bitcoin, gold and forex loaders run in parallel and write date-based raw files to S3.
2. After all four ingestion tasks succeed, Airflow starts the Glue job named `Glue`, passes `--ds`, and waits for completion.
3. PySpark reads that date's raw files, renames columns, casts prices/rates to `decimal(18,6)`, filters required null fields, combines asset series and deduplicates natural keys. It generates MD5 keys and a `processed_at` timestamp.
4. Non-empty outputs overwrite the run-date silver prefixes under `pyspark/forex/` and `pyspark/assets/`.
5. Airflow checks each silver prefix and appends its Parquet files to Redshift with `COPY`. A missing prefix skips its load branch. The dbt operators use `none_failed_min_one_success` as their trigger rule.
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

PySpark deduplicates within its input, but repeated COPY operations can still duplicate Redshift source keys. The configured source uniqueness tests can detect these duplicates. Spark staging timestamps are processing times, so conflicting duplicates within one Spark run do not have a reliable revision order. The marts audit macro records dbt execution time and invocation ID, rather than a full source revision history.

## How to run

### Prerequisites and AWS resources

You need Docker, Astro CLI, an S3 bucket, an AWS Glue Spark job and a reachable Redshift database. AWS resources and Redshift source tables must be created separately; this repository does not provision them.

- Configure the existing Glue job named `Glue` to use [medallion.py](include/pyspark/medallion.py). The DAG passes `--ds`; Glue supplies `JOB_NAME`. Deploy script updates to the job's configured script location separately from Airflow deployment.
- Update the hardcoded `BUCKET` in both Spark scripts to match `BUCKET_NAME`. The environment variable controls ingestion and COPY, but does not override the Spark constants.
- Give Airflow AWS access to S3 and permission to run and monitor the Glue job. Give the Glue execution role access to the input/output prefixes. Configure Redshift COPY authorization to read silver files, plus any required KMS permissions.
- Create `dev.int_assets_correlation.int_assets` and `dev.int_assets_correlation.int_forex` with columns matching the Parquet output, including their order. The source database and schema are hardcoded in [the dbt source configuration](include/dbt/asset_correlation_redshift/models/marts/_sources.yml).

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

Create a local `.env` file with your values; it is ignored by Git:

```dotenv
BUCKET_NAME=your-bucket
AWS_DEFAULT_REGION=ap-southeast-1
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

With default dbt schema generation, the example target writes marts to `analytics_pyspark_redshift_marts` and the seed to `analytics_pyspark_redshift`. Marts use a `price_date` sort/distribution key, while `dim_dates` uses distribution style ALL.

### Historical loading and manual dbt runs

A fresh setup does not automatically load enough history for correlations. Load prices for all four assets and matching FX, process them to silver, then load the source tables before building the marts. At least 30 shared return observations are needed, plus preceding prices to calculate those returns.

[medallion_backfill.py](include/pyspark/medallion_backfill.py) reads the full raw prefixes and writes partitioned silver history using overwrite mode. Review the output scope before running it against an existing dataset. It expects `BTC_USD`, unlike the daily Spark script. [backfill.py](include/ingestions/backfill.py) currently loads only gold for a fixed date range and executes immediately when run or imported; it is not a complete historical bootstrap. There is no automated historical COPY workflow.

For manual dbt execution, create a profile outside the repository, for example at `~/.dbt/profiles.yml`:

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

Set those environment variables in the shell running dbt. Manual dbt does not automatically load the root `.env` or reuse Airflow connections. With dbt-redshift installed and source tables populated:

```bash
cd include/dbt/asset_correlation_redshift
dbt deps
dbt seed
dbt run
dbt test
```

These commands write to Redshift. Use a separate target schema for isolated validation. A full refresh rebuilds the fact from loaded source history; it does not fetch APIs, run Spark or remove duplicate source rows.

## Validation and deployment

There are **29 configured generic dbt tests**: 11 source checks, 16 mart checks and 2 seed checks. They cover required fields, source/seed uniqueness, relationships and correlation columns. This count describes configuration, not a verified passing run. Non-null correlation tests can pass on an empty table, and non-null MYR price checks do not validate FX conversion.

[CI](.github/workflows/ci-test.yml) runs on pull requests to `main` and manual dispatch. It runs Ruff, a DAG import check and `dbt deps`/`dbt parse` with a dummy Redshift profile. It does not run Glue or execute SQL/tests in Redshift. The example pytest file is separate from these CI commands and includes a tag requirement that the current DAG does not satisfy.

[CD](.github/workflows/cd-airflow.yml) runs on pushes to `main` or manual dispatch. It temporarily permits the runner's IP to access EC2 over SSH, resets the dedicated checkout to `origin/main`, restarts Astro when Docker/dependency inputs change, checks Airflow health and attempts to revoke the temporary rule. It is not explicitly gated on CI completion and does not upload Glue scripts or provision AWS resources.

Required GitHub secrets are `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_SG_ID`, `EC2_HOST`, `EC2_USER` and `EC2_SSH_KEY`. The remote checkout is expected at `~/assets-correlation-pipeline-pyspark-redshift`, with Astro/Docker and runtime connections already configured.

The repository includes this Airflow screenshot from an earlier DAG version showing successful task states. The current DAG also includes Bitcoin and gold ingestion tasks, which are not shown in this image. The screenshot does not establish that the analytical output is complete or that the current code has passed warehouse validation.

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

- **Ticker consistency:** Spark's `GSPC`/`KLSE` values do not match the seed and pivots. This can leave asset metadata null, fail relationship tests and exclude all dates from correlations. The daily Bitcoin column mismatch also needs to be resolved.
- **Missing FX:** `fct_assets` keeps `KLSE` prices unchanged and multiplies other prices by `coalesce(exchange_rate, 1.0)`. Missing FX therefore leaves USD values unconverted while labelling them MYR. A consistent ticker and missing-FX policy is needed before interpreting results.
- **Return alignment:** `LAG()` uses each asset's previous available price. Equity and Bitcoin returns with the same date can cover different intervals. Exchange closing times are not aligned.
- **Complete-case selection:** One missing series removes that date from every correlation pair. Returns and correlations are rounded to two decimal places; 30 observations do not guarantee a stable estimate. Constant returns can produce null correlations.
- **Reruns and revisions:** COPY uses APPEND and can duplicate source keys. The fact deduplicates loaded rows, but source uniqueness tests still fail. Conflicting rows with equal processing timestamps have no deterministic revision order; older corrections fall outside the incremental cutoff.
- **Input and output checks:** Yahoo loaders check for `None`, not empty DataFrames, and forex can write an empty response. Prefix checks do not validate file contents or freshness. Spark skips writes for empty results, so a previous silver partition can remain available for a later COPY.
- **Operations and scope:** AWS provisioning, Glue script deployment, full historical loading, warehouse integration tests, a BI dashboard and correlation-threshold alerts are not automated here. Cost and performance have not been benchmarked; Glue, Redshift, S3 and EC2 contribute to the total.
