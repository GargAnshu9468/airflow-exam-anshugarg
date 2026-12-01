from include.common import DAILY_SUMMARY, ORDERS_CONN_ID, default_args
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task
import pendulum
import logging

log = logging.getLogger(__name__)

TOP_CUSTOMERS = """
    SELECT customer_id, SUM(amount) AS total
    FROM orders
    WHERE status = 'DELIVERED'
    GROUP BY customer_id
    ORDER BY total DESC, customer_id
    LIMIT 3
"""


@dag(
    dag_id="orders_report",
    schedule=[DAILY_SUMMARY],
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    default_args=default_args,
    tags=["orders"],
)
def orders_report():
    @task
    def top_customers():
        rows = PostgresHook(postgres_conn_id=ORDERS_CONN_ID).get_records(TOP_CUSTOMERS)

        if not rows:
            log.info("no delivered orders loaded yet")
            return []

        log.info("Top 3 customers by delivered amount:")

        for rank, (customer, total) in enumerate(rows, start=1):
            log.info("%s. %s - %s", rank, customer, total)

        return [[customer, str(total)] for customer, total in rows]

    top_customers()


orders_report()
