from include.order_rules import COLUMNS, delivered_total, drop_duplicates, split_rows
from include.common import DAILY_SUMMARY, ORDERS_CONN_ID, default_args
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task
from pathlib import Path
import pendulum
import logging
import csv

log = logging.getLogger(__name__)

DATA_DIR = Path("/opt/airflow/include/data")
LANDING_DIR = DATA_DIR / "landing"
REJECTED_DIR = DATA_DIR / "rejected"

UPSERT_ORDER = """
    INSERT INTO orders (order_id, customer_id, order_date, amount, status)
    VALUES (%(order_id)s, %(customer_id)s, %(order_date)s, %(amount)s, %(status)s)
    ON CONFLICT (order_id) DO UPDATE SET
        customer_id = EXCLUDED.customer_id,
        order_date = EXCLUDED.order_date,
        amount = EXCLUDED.amount,
        status = EXCLUDED.status
"""

UPSERT_SUMMARY = """
    INSERT INTO daily_order_summary (summary_date, order_count, delivered_amount, rejected_rows)
    VALUES (%s, %s, %s, %s)
    ON CONFLICT (summary_date) DO UPDATE SET
        order_count = EXCLUDED.order_count,
        delivered_amount = EXCLUDED.delivered_amount,
        rejected_rows = EXCLUDED.rejected_rows
"""


@dag(
    dag_id="orders_pipeline",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["orders"],
)
def orders_pipeline():
    wait_for_files = FileSensor(
        task_id="wait_for_files",
        fs_conn_id="fs_default",
        filepath=str(LANDING_DIR) + "/{{ ds }}",
        mode="reschedule",
        poke_interval=60,
        timeout=60 * 60 * 6,
    )

    @task
    def list_files(ds=None):
        files = sorted(str(p) for p in (LANDING_DIR / ds).glob("*.csv"))

        if not files:
            raise FileNotFoundError(f"no csv files in {LANDING_DIR / ds}")

        log.info("found %s files for %s", len(files), ds)

        return files

    @task
    def check_file(path, ds=None):
        path = Path(path)

        with path.open(newline="") as f:
            good, bad = split_rows(csv.DictReader(f))

        rejected_file = REJECTED_DIR / ds / path.name

        if bad:
            rejected_file.parent.mkdir(parents=True, exist_ok=True)

            with rejected_file.open("w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=COLUMNS + ["reason"], extrasaction="ignore")

                writer.writeheader()
                writer.writerows(bad)

        else:
            rejected_file.unlink(missing_ok=True)

        log.info("%s: %s valid, %s rejected", path.name, len(good), len(bad))

        return {
            "file": path.name,
            "rows": good,
            "rejected": len(bad)
        }

    @task
    def load_orders(results, ds=None):
        results = list(results)
        rows = drop_duplicates([row for r in results for row in r["rows"]])

        rejected = sum(r["rejected"] for r in results)
        conn = PostgresHook(postgres_conn_id=ORDERS_CONN_ID).get_conn()

        try:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM orders WHERE order_date = %s", (ds,))

                if rows:
                    cur.executemany(UPSERT_ORDER, rows)

            conn.commit()

        except Exception:
            conn.rollback()
            raise

        finally:
            conn.close()

        log.info("loaded %s orders for %s", len(rows), ds)

        return {
            "order_count": len(rows),
            "delivered_amount": str(delivered_total(rows)),
            "rejected_rows": rejected,
        }

    @task(outlets=[DAILY_SUMMARY])
    def write_summary(stats, ds=None):
        hook = PostgresHook(postgres_conn_id=ORDERS_CONN_ID)

        hook.run(
            UPSERT_SUMMARY,
            parameters=(
                ds,
                stats["order_count"],
                stats["delivered_amount"],
                stats["rejected_rows"]
            ),
        )

        log.info("summary for %s: %s", ds, stats)

    files = list_files()
    checked = check_file.expand(path=files)

    wait_for_files >> files
    write_summary(load_orders(checked))


orders_pipeline()
