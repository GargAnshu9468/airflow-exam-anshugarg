# Orders pipeline (Airflow 3)

Daily pipeline that picks up the order CSVs for a date, validates them, loads the good rows into Postgres,
writes a daily summary and then triggers a small report DAG.

## Project layout

```
dags/orders_pipeline.py    main daily DAG
dags/orders_report.py      report DAG, runs when the summary asset is updated
include/order_rules.py     validation / cleaning rules (plain python, unit tested)
include/common.py          default_args, failure callback, shared asset
sql/create_tables.sql      orders + daily_order_summary tables
tests/                     DAG import test and unit tests for the rules
setup_exam.py              creates the sample files under include/data/landing/
```

## How it works

`orders_pipeline` (daily, start 2026-11-01, catchup off)

1. `wait_for_files` - deferrable FileSensor waits for `include/data/landing/{{ ds }}` (6h timeout). While it
   waits, the check runs in the triggerer, so no worker slot is used.
2. `list_files` - lists the CSV files in that folder.
3. `check_file` - dynamically mapped, one task per file. Rejects rows where `order_id` is missing or not a
   whole number, `customer_id` is empty or `amount` is not a number > 0. `status` is trimmed and upper-cased.
   Rejected rows go to `include/data/rejected/<ds>/<file>.csv` with a `reason` column.
4. `load_orders` - drops duplicate `order_id`s across the day's files (duplicates are not counted as rejected),
   then in one transaction deletes that day's orders and upserts the new ones. Running the same date again
   gives exactly the same data.
5. `write_summary` - upserts one row into `daily_order_summary` and updates the `daily_order_summary` asset.

`orders_report` is scheduled on that asset and logs the top 3 customers by total DELIVERED amount.

Every task has 2 retries, a retry delay, an `execution_timeout`, and a failure callback that logs the DAG,
task and run date. The folder is always picked from the run's `ds`, never from the system clock.

## Running it

Needs Docker Desktop and Python 3.

```bash
cp .env.example .env          # then set your own passwords / secrets
python setup_exam.py          # creates the sample CSVs
docker compose up -d --build
```

- Airflow UI: http://localhost:8081
- Orders Postgres from your machine: `localhost:5434`, database `orders` (user/password from `.env`)

The `orders_db` and `fs_default` connections are created from environment variables in
`docker-compose.yaml`, the credentials themselves only live in `.env` (git ignored).
The tables are created automatically the first time the `orders-db` container starts.

### Backfill 1 to 3 November 2026

```bash
docker compose exec airflow-scheduler airflow dags unpause orders_pipeline
docker compose exec airflow-scheduler airflow dags unpause orders_report
docker compose exec airflow-scheduler airflow backfill create --dag-id orders_pipeline \
    --from-date 2026-11-01 --to-date 2026-11-03
```

Since catchup is off, unpausing also creates one run for the latest date. That run just waits in the
sensor until a folder for that date shows up (or times out).

Expected result after the backfill:

| summary_date | order_count | delivered_amount | rejected_rows |
|--------------|-------------|------------------|---------------|
| 2026-11-01   | 3           | 770.50           | 3             |
| 2026-11-02   | 2           | 90.00            | 1             |
| 2026-11-03   | 3           | 295.00           | 1             |

Report: C01 650.00, C05 220.00, C02 210.50

To check a rerun, clear a date and compare the tables before and after:

```bash
docker compose exec airflow-scheduler airflow tasks clear orders_pipeline -s 2026-11-01 -e 2026-11-01 -y
```

### Tests

```bash
docker compose exec airflow-scheduler pytest tests -q
```

### Stop

```bash
docker compose down        # add -v to also drop the database volumes
```

## Screenshots

Both DAGs after the 1-3 November backfill:

![DAG list](docs/screenshots/dags_list.png)

`orders_pipeline` - the three backfill runs are green, the fourth is today's scheduled run waiting in the sensor:

![orders_pipeline](docs/screenshots/orders_pipeline.png)

`orders_report` - triggered by the `daily_order_summary` asset:

![orders_report](docs/screenshots/orders_report.png)
