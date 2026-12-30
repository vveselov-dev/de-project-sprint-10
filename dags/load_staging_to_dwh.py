
import logging
import time

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.providers.vertica.hooks.vertica import VerticaHook


logger = logging.getLogger(__name__)

VERTICA_CONN_ID = "vertica_dwh"

STAGING_SCHEMA = "VT261029615224__STAGING"
DWH_SCHEMA = "VT261029615224__DWH"

SQL_DIR = Path(__file__).parent / "sql"

TRANSACTIONS_SQL_FILE = SQL_DIR / "load_transactions_by_date.sql"
CURRENCIES_SQL_FILE = SQL_DIR / "load_currency_rates_by_date.sql"


def get_row_count(cursor, table_name, date_column, process_date):
    """
    Возвращает количество записей в таблице за указанную дату.
    """
    query = f"""
        SELECT COUNT(*)
        FROM {table_name}
        WHERE {date_column}::DATE = %s
    """

    cursor.execute(query, (process_date,))
    return cursor.fetchone()[0]


def execute_sql_file(cursor, sql_file, process_date):
    """
    Читает SQL-файл и выполняет содержащиеся в нём запросы.
    """
    with open(sql_file, "r", encoding="utf-8") as file:
        sql_text = file.read()

    sql_text = sql_text.replace(
        "{process_date}",
        process_date.strftime("%Y-%m-%d")
    )

    statements = [
        statement.strip()
        for statement in sql_text.split(";")
        if statement.strip()
    ]

    for statement in statements:
        cursor.execute(statement)


def load_table_by_date(
    cursor,
    process_date,
    staging_table,
    dwh_table,
    date_column,
    sql_file,
    table_label
):
    """
    Загружает данные за дату из Staging в DWH
    и логирует результаты.
    """
    start_time = time.time()

    logger.info("-" * 70)
    logger.info("Таблица: %s", table_label)
    logger.info("Дата загрузки: %s", process_date)
    logger.info("Источник: %s", staging_table)
    logger.info("Целевая таблица: %s", dwh_table)

    staging_count = get_row_count(
        cursor,
        staging_table,
        date_column,
        process_date
    )

    dwh_count_before = get_row_count(
        cursor,
        dwh_table,
        date_column,
        process_date
    )

    logger.info(
        "[%s][%s] Staging: %s строк",
        process_date,
        table_label,
        staging_count
    )

    logger.info(
        "[%s][%s] DWH до загрузки: %s строк",
        process_date,
        table_label,
        dwh_count_before
    )

    execute_sql_file(
        cursor,
        sql_file,
        process_date
    )

    dwh_count_after = get_row_count(
        cursor,
        dwh_table,
        date_column,
        process_date
    )

    duration = time.time() - start_time

    logger.info(
        "[%s][%s] DWH после загрузки: %s строк",
        process_date,
        table_label,
        dwh_count_after
    )

    logger.info(
        "[%s][%s] Удалено старых строк: %s",
        process_date,
        table_label,
        dwh_count_before
    )

    logger.info(
        "[%s][%s] Загружено строк: %s",
        process_date,
        table_label,
        dwh_count_after
    )

    logger.info(
        "[%s][%s] Время загрузки: %.2f сек.",
        process_date,
        table_label,
        duration
    )

    if staging_count != dwh_count_after:
        raise ValueError(
            f"[{process_date}][{table_label}] "
            f"Контроль количества строк не пройден: "
            f"Staging={staging_count}, DWH={dwh_count_after}"
        )

    logger.info(
        "[%s][%s] Загрузка завершена успешно",
        process_date,
        table_label
    )


def load_date(cursor, connection, process_date):
    """
    Загружает транзакции и курсы за один день.
    Обе таблицы обрабатываются в одной транзакции.
    """
    date_start_time = time.time()

    logger.info("=" * 70)
    logger.info("Начало загрузки даты: %s", process_date)

    try:
        load_table_by_date(
            cursor=cursor,
            process_date=process_date,
            staging_table=f"{STAGING_SCHEMA}.stg_transactions_raw",
            dwh_table=f"{DWH_SCHEMA}.transactions",
            date_column="transaction_dt",
            sql_file=TRANSACTIONS_SQL_FILE,
            table_label="transactions"
        )

        load_table_by_date(
            cursor=cursor,
            process_date=process_date,
            staging_table=f"{STAGING_SCHEMA}.stg_currency_rates_raw",
            dwh_table=f"{DWH_SCHEMA}.currencies",
            date_column="date_update",
            sql_file=CURRENCIES_SQL_FILE,
            table_label="currencies"
        )

        connection.commit()

        duration = time.time() - date_start_time

        logger.info(
            "[%s] Дата успешно загружена. Время: %.2f сек.",
            process_date,
            duration
        )

    except Exception:
        connection.rollback()

        logger.exception(
            "[%s] Ошибка загрузки. Выполнен rollback.",
            process_date
        )

        raise


def load_staging_to_dwh(**context):
    """
    Последовательно загружает диапазон дат из Staging в DWH.
    """
    params = context["params"]

    start_date = datetime.strptime(
        params["start_date"],
        "%Y-%m-%d"
    ).date()

    end_date = datetime.strptime(
        params["end_date"],
        "%Y-%m-%d"
    ).date()

    if start_date > end_date:
        raise ValueError(
            "start_date не может быть позже end_date"
        )

    total_days = (end_date - start_date).days + 1

    logger.info("#" * 70)
    logger.info("Массовая загрузка Staging → DWH")
    logger.info("Начальная дата: %s", start_date)
    logger.info("Конечная дата: %s", end_date)
    logger.info("Всего дней: %s", total_days)
    logger.info("#" * 70)

    hook = VerticaHook(vertica_conn_id=VERTICA_CONN_ID)
    connection = hook.get_conn()

    try:
        connection.autocommit = False
        cursor = connection.cursor()

        current_date = start_date
        day_number = 1

        total_start_time = time.time()

        while current_date <= end_date:

            logger.info(
                "Обработка дня %s из %s: %s",
                day_number,
                total_days,
                current_date
            )

            load_date(
                cursor=cursor,
                connection=connection,
                process_date=current_date
            )

            current_date += timedelta(days=1)
            day_number += 1

        total_duration = time.time() - total_start_time

        logger.info("#" * 70)
        logger.info("Массовая загрузка завершена успешно")
        logger.info("Обработано дней: %s", total_days)
        logger.info("Общее время: %.2f сек.", total_duration)
        logger.info("#" * 70)

    finally:
        connection.close()


with DAG(
    dag_id="load_staging_to_dwh",
    description="Загрузка данных из Vertica Staging в DWH за заданный диапазон дат",
    start_date=datetime(2022, 10, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "start_date": Param(
            "2022-10-01",
            type="string",
            format="date",
            title="Начальная дата"
        ),
        "end_date": Param(
            "2022-10-31",
            type="string",
            format="date",
            title="Конечная дата"
        )
    },
    default_args={
        "owner": "data_engineer",
        "retries": 0
    },
    tags=["etl", "staging", "dwh", "vertica"] 
) as dag:

    load_range = PythonOperator(
        task_id="load_date_range",
        python_callable=load_staging_to_dwh
    )
