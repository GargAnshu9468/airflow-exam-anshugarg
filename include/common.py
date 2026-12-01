from datetime import timedelta
from airflow.sdk import Asset
import logging

log = logging.getLogger(__name__)

ORDERS_CONN_ID = "orders_db"
DAILY_SUMMARY = Asset("daily_order_summary")


def task_failed_alert(context):
    ti = context["ti"]
    run_date = context.get("ds") or context["dag_run"].run_id

    log.error(
        "Task failed - dag: %s, task: %s, run date: %s, error: %s",
        ti.dag_id,
        ti.task_id,
        run_date,
        context.get("exception"),
    )


default_args = {
    "owner": "anshugarg",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": task_failed_alert,
}
