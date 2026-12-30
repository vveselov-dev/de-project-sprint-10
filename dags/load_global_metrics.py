
import logging
import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.providers.vertica.hooks.vertica import VerticaHook


logger = logging.getLogger(__name__)


# ============================================================
# CONFIGURATION
# ============================================================

VERTICA_CONNECTION_ID = "vertica_dwh"

GLOBAL_METRICS_TABLE = (
    "VT261029615224__DWH.global_metrics"
)

SQL_FILE_PATH = (
    "/lessons/dags/sql/datamarts/"
    "02_load_global_metrics_by_date.sql"
)


# ============================================================
# SQL
# ============================================================

def read_sql_file():
    with open(SQL_FILE_PATH, "r", encoding="utf-8") as sql_file:
        return sql_file.read()


# ============================================================
# LOAD SINGLE DATE
# ============================================================

def load_global_metrics_by_date(
    cursor,
    connection,
    process_date,
    sql_template,
):
    date_started = time.monotonic()

    logger.info("=" * 80)
    logger.info("[GLOBAL METRICS] Processing date: %s", process_date)
    logger.info("=" * 80)

    cursor.execute(
        f"""
        SELECT COUNT(*)
        FROM {GLOBAL_METRICS_TABLE}
        WHERE date_update = DATE '{process_date}'
        """
    )

    rows_before = cursor.fetchone()[0]

    logger.info(
        "[GLOBAL METRICS] Rows before loading: %s",
        rows_before,
    )

    sql = sql_template.replace(
        "{process_date}",
        process_date,
    )

    try:
        cursor.execute(sql)

        cursor.execute(
            f"""
            SELECT COUNT(*)
            FROM {GLOBAL_METRICS_TABLE}
            WHERE date_update = DATE '{process_date}'
            """
        )

        rows_after = cursor.fetchone()[0]

        connection.commit()

        duration = time.monotonic() - date_started

        logger.info(
            "[GLOBAL METRICS] Date loaded successfully: %s",
            process_date,
        )
        logger.info(
            "[GLOBAL METRICS] Rows after loading: %s",
            rows_after,
        )
        logger.info(
            "[GLOBAL METRICS] Duration: %.2f sec",
            duration,
        )

        return rows_after

    except Exception:
        connection.rollback()

        logger.exception(
            "[GLOBAL METRICS] Failed to load date: %s",
            process_date,
        )

        raise


# ============================================================
# LOAD DATE RANGE
# ============================================================

def load_global_metrics_date_range(**context):
    start_date = context["params"]["start_date"]
    end_date = context["params"]["end_date"]

    start = datetime.strptime(
        start_date,
        "%Y-%m-%d",
    ).date()

    end = datetime.strptime(
        end_date,
        "%Y-%m-%d",
    ).date()

    if start > end:
        raise ValueError(
            "start_date must be less than or equal to end_date"
        )

    logger.info("=" * 80)
    logger.info("[GLOBAL METRICS] DATE RANGE LOAD STARTED")
    logger.info("[GLOBAL METRICS] Start date: %s", start)
    logger.info("[GLOBAL METRICS] End date: %s", end)
    logger.info("=" * 80)

    sql_template = read_sql_file()

    hook = VerticaHook(
        vertica_conn_id=VERTICA_CONNECTION_ID
    )

    connection = hook.get_conn()
    cursor = connection.cursor()

    total_started = time.monotonic()
    processed_days = 0
    total_rows = 0

    try:
        process_date = start

        while process_date <= end:
            rows_loaded = load_global_metrics_by_date(
                cursor=cursor,
                connection=connection,
                process_date=process_date.strftime("%Y-%m-%d"),
                sql_template=sql_template,
            )

            total_rows += rows_loaded
            processed_days += 1

            logger.info(
                "[GLOBAL METRICS] Progress: %s days processed",
                processed_days,
            )

            process_date += timedelta(days=1)

        total_duration = time.monotonic() - total_started

        logger.info("=" * 80)
        logger.info("[GLOBAL METRICS] LOAD COMPLETED SUCCESSFULLY")
        logger.info("[GLOBAL METRICS] Processed days: %s", processed_days)
        logger.info("[GLOBAL METRICS] Total rows: %s", total_rows)
        logger.info(
            "[GLOBAL METRICS] Total duration: %.2f sec",
            total_duration,
        )
        logger.info("=" * 80)

    except Exception:
        logger.exception(
            "[GLOBAL METRICS] DATE RANGE LOAD FAILED"
        )
        raise

    finally:
        cursor.close()
        connection.close()


# ============================================================
# DAG
# ============================================================

with DAG(
    dag_id="load_global_metrics",
    description="Build daily global metrics mart in Vertica",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 0,
    },
    params={
        "start_date": Param(
            "2022-10-01",
            type="string",
            format="date",
        ),
        "end_date": Param(
            "2022-10-31",
            type="string",
            format="date",
        ),
    },
    tags=[
        "fintech",
        "vertica",
        "datamart",
        "global_metrics",
    ],
) as dag:

    load_global_metrics = PythonOperator(
        task_id="load_global_metrics",
        python_callable=load_global_metrics_date_range,
    )
