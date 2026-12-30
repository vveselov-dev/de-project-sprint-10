
import csv
import io
import logging
import re
import time
from datetime import datetime, timedelta
from decimal import Decimal

import boto3

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator
from airflow.providers.vertica.hooks.vertica import VerticaHook


logger = logging.getLogger(__name__)


# ============================================================
# CONFIGURATION
# ============================================================

S3_CONNECTION_ID = "conn_s3"
VERTICA_CONNECTION_ID = "vertica_dwh"

S3_BUCKET = "final-project"
S3_ENDPOINT_URL = "https://storage.yandexcloud.net"
S3_REGION = "ru-central1"

TRANSACTIONS_TABLE = (
    "VT261029615224__STAGING.stg_transactions_raw"
)

CURRENCY_RATES_TABLE = (
    "VT261029615224__STAGING.stg_currency_rates_raw"
)

ETL_LOG_TABLE = (
    "VT261029615224__STAGING.etl_file_log"
)

BATCH_SIZE = 5000

CURRENCY_FILE_PATTERN = re.compile(
    r"currencies_history(?:_([1-9]\d*))?\.csv"
)

TRANSACTIONS_FILE_PATTERN = re.compile(
    r"transactions_batch_([1-9]\d*)\.csv"
)


# ============================================================
# CONNECTIONS
# ============================================================

def get_s3_client():
    """
    Создаёт S3-клиент на основе Airflow Connection conn_s3.
    Секреты не выводятся в логи.
    """

    logger.info("[S3] Creating S3 client")

    connection = BaseHook.get_connection(
        S3_CONNECTION_ID
    )

    extra = connection.extra_dejson

    access_key = extra.get("aws_access_key_id")
    secret_key = extra.get("aws_secret_access_key")

    if not access_key or not secret_key:
        raise ValueError(
            "Airflow connection conn_s3 must contain "
            "aws_access_key_id and aws_secret_access_key"
        )

    client = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        region_name=S3_REGION,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )

    logger.info(
        "[S3] Client created successfully. Bucket: %s",
        S3_BUCKET,
    )

    return client


def get_vertica_connection():
    """
    Создаёт соединение с Vertica через Airflow Connection.
    """

    logger.info(
        "[VERTICA] Connecting using Airflow connection: %s",
        VERTICA_CONNECTION_ID,
    )

    hook = VerticaHook(
        vertica_conn_id=VERTICA_CONNECTION_ID
    )

    connection = hook.get_conn()

    logger.info(
        "[VERTICA] Connection established successfully"
    )

    return connection


# ============================================================
# S3 FILE DISCOVERY
# ============================================================

def get_source_files(s3_client):
    """
    Получает список поддерживаемых файлов из S3.

    Валютные файлы сортируются по номеру.
    Транзакционные файлы сортируются по номеру batch.
    """

    logger.info("=" * 80)
    logger.info("[DISCOVERY] Starting S3 file discovery")
    logger.info("[DISCOVERY] Bucket: %s", S3_BUCKET)
    logger.info("=" * 80)

    currency_files = []
    transaction_files = []

    total_objects = 0

    paginator = s3_client.get_paginator(
        "list_objects_v2"
    )

    for page_number, page in enumerate(
        paginator.paginate(Bucket=S3_BUCKET),
        start=1,
    ):
        contents = page.get("Contents", [])

        logger.info(
            "[DISCOVERY] Processing page %s. Objects found: %s",
            page_number,
            len(contents),
        )

        for obj in contents:
            key = obj["Key"]
            file_name = key.split("/")[-1]

            total_objects += 1

            currency_match = (
                CURRENCY_FILE_PATTERN.fullmatch(file_name)
            )

            transaction_match = (
                TRANSACTIONS_FILE_PATTERN.fullmatch(file_name)
            )

            if currency_match:
                currency_files.append(key)

                logger.info(
                    "[DISCOVERY] Currency file found: %s, size: %s bytes",
                    key,
                    obj["Size"],
                )

            elif transaction_match:
                transaction_files.append(key)

                logger.info(
                    "[DISCOVERY] Transaction file found: %s, size: %s bytes",
                    key,
                    obj["Size"],
                )

            else:
                logger.debug(
                    "[DISCOVERY] Ignoring unsupported object: %s",
                    key,
                )

    if not currency_files and not transaction_files:
        raise ValueError(
            "No supported source files found in S3 bucket"
        )

    currency_files.sort(
        key=lambda key: int(
            CURRENCY_FILE_PATTERN.fullmatch(
                key.split("/")[-1]
            ).group(1) or 0
        )
    )

    transaction_files.sort(
        key=lambda key: int(
            TRANSACTIONS_FILE_PATTERN.fullmatch(
                key.split("/")[-1]
            ).group(1)
        )
    )

    logger.info("-" * 80)
    logger.info("[DISCOVERY] Discovery completed")
    logger.info("[DISCOVERY] Total S3 objects scanned: %s", total_objects)
    logger.info("[DISCOVERY] Currency files: %s", len(currency_files))
    logger.info("[DISCOVERY] Transaction files: %s", len(transaction_files))
    logger.info("[DISCOVERY] Total supported files: %s",
                len(currency_files) + len(transaction_files))

    logger.info(
        "[DISCOVERY] Currency file list: %s",
        currency_files,
    )

    logger.info(
        "[DISCOVERY] Transaction file list: %s",
        transaction_files,
    )

    logger.info("-" * 80)

    return currency_files, transaction_files


# ============================================================
# ETL LOG CHECK
# ============================================================

def is_file_loaded(cursor, file_name):
    """
    Проверяет, был ли файл успешно загружен ранее.
    """

    logger.info(
        "[ETL LOG] Checking file status: %s",
        file_name,
    )

    cursor.execute(
        f"""
        SELECT 1
        FROM {ETL_LOG_TABLE}
        WHERE source_file = %s
          AND load_status = 'loaded'
        LIMIT 1
        """,
        (file_name,),
    )

    loaded = cursor.fetchone() is not None

    if loaded:
        logger.info(
            "[ETL LOG] File already loaded. Skipping: %s",
            file_name,
        )
    else:
        logger.info(
            "[ETL LOG] File is not loaded yet: %s",
            file_name,
        )

    return loaded


# ============================================================
# CURRENCY FILE LOADING
# ============================================================

def load_currency_file(
    cursor,
    s3_client,
    file_name,
):
    """
    Загружает один CSV с историей валютных курсов.
    """

    logger.info("=" * 80)
    logger.info("[CURRENCY] Starting file load: %s", file_name)

    file_started = time.monotonic()

    logger.info(
        "[CURRENCY] Downloading file from S3: %s",
        file_name,
    )

    response = s3_client.get_object(
        Bucket=S3_BUCKET,
        Key=file_name,
    )

    logger.info(
        "[CURRENCY] S3 download started. Content length: %s bytes",
        response.get("ContentLength"),
    )

    text_stream = io.TextIOWrapper(
        response["Body"],
        encoding="utf-8",
    )

    reader = csv.DictReader(text_stream)

    logger.info(
        "[CURRENCY] CSV headers: %s",
        reader.fieldnames,
    )

    rows_loaded = 0
    batch = []

    insert_sql = f"""
        INSERT INTO {CURRENCY_RATES_TABLE}
        (
            date_update,
            currency_code,
            currency_code_with,
            currency_with_div,
            source_file
        )
        VALUES (%s, %s, %s, %s, %s)
    """

    for row_number, row in enumerate(
        reader,
        start=1,
    ):
        date_update = datetime.strptime(
            row["date_update"],
            "%Y-%m-%d",
        )

        currency_code = int(
            row["currency_code"]
        )

        currency_code_with = int(
            row["currency_code_with"]
        )

        currency_with_div = Decimal(
            row["currency_with_div"]
        )

        batch.append(
            (
                date_update,
                currency_code,
                currency_code_with,
                currency_with_div,
                file_name,
            )
        )

        if len(batch) >= BATCH_SIZE:
            cursor.executemany(
                insert_sql,
                batch,
            )

            rows_loaded += len(batch)

            logger.info(
                "[CURRENCY] File: %s | Batch inserted | "
                "Rows loaded: %s | CSV row: %s",
                file_name,
                rows_loaded,
                row_number,
            )

            batch.clear()

    if batch:
        cursor.executemany(
            insert_sql,
            batch,
        )

        rows_loaded += len(batch)

        logger.info(
            "[CURRENCY] File: %s | Final batch inserted | "
            "Rows loaded: %s",
            file_name,
            rows_loaded,
        )

    duration = time.monotonic() - file_started

    logger.info(
        "[CURRENCY] File successfully processed: %s",
        file_name,
    )

    logger.info(
        "[CURRENCY] Total rows loaded: %s",
        rows_loaded,
    )

    logger.info(
        "[CURRENCY] Processing duration: %.2f seconds",
        duration,
    )

    logger.info("=" * 80)

    return rows_loaded


# ============================================================
# TRANSACTION FILE LOADING
# ============================================================

def load_transactions_file(
    cursor,
    s3_client,
    file_name,
):
    """
    Загружает один CSV с транзакциями.
    """

    logger.info("=" * 80)
    logger.info("[TRANSACTIONS] Starting file load: %s", file_name)

    file_started = time.monotonic()

    logger.info(
        "[TRANSACTIONS] Downloading file from S3: %s",
        file_name,
    )

    response = s3_client.get_object(
        Bucket=S3_BUCKET,
        Key=file_name,
    )

    logger.info(
        "[TRANSACTIONS] S3 download started. Content length: %s bytes",
        response.get("ContentLength"),
    )

    text_stream = io.TextIOWrapper(
        response["Body"],
        encoding="utf-8",
    )

    reader = csv.DictReader(text_stream)

    logger.info(
        "[TRANSACTIONS] CSV headers: %s",
        reader.fieldnames,
    )

    rows_loaded = 0
    batch = []

    insert_sql = f"""
        INSERT INTO {TRANSACTIONS_TABLE}
        (
            operation_id,
            account_number_from,
            account_number_to,
            currency_code,
            country,
            status,
            transaction_type,
            amount,
            transaction_dt,
            source_file
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """

    for row_number, row in enumerate(
        reader,
        start=1,
    ):
        transaction_dt = datetime.strptime(
            row["transaction_dt"],
            "%Y-%m-%d %H:%M:%S",
        )

        batch.append(
            (
                row["operation_id"],
                int(row["account_number_from"]),
                int(row["account_number_to"]),
                int(row["currency_code"]),
                row["country"],
                row["status"],
                row["transaction_type"],
                int(row["amount"]),
                transaction_dt,
                file_name,
            )
        )

        if len(batch) >= BATCH_SIZE:
            cursor.executemany(
                insert_sql,
                batch,
            )

            rows_loaded += len(batch)

            logger.info(
                "[TRANSACTIONS] File: %s | Batch inserted | "
                "Rows loaded: %s | CSV row: %s",
                file_name,
                rows_loaded,
                row_number,
            )

            batch.clear()

    if batch:
        cursor.executemany(
            insert_sql,
            batch,
        )

        rows_loaded += len(batch)

        logger.info(
            "[TRANSACTIONS] File: %s | Final batch inserted | "
            "Rows loaded: %s",
            file_name,
            rows_loaded,
        )

    duration = time.monotonic() - file_started

    logger.info(
        "[TRANSACTIONS] File successfully processed: %s",
        file_name,
    )

    logger.info(
        "[TRANSACTIONS] Total rows loaded: %s",
        rows_loaded,
    )

    logger.info(
        "[TRANSACTIONS] Processing duration: %.2f seconds",
        duration,
    )

    logger.info("=" * 80)

    return rows_loaded


# ============================================================
# LOAD SINGLE FILE
# ============================================================

def load_file(
    file_name,
    file_type,
    s3_client,
    connection,
):
    """
    Загружает один файл в Vertica Staging.

    Проверка ETL log, загрузка данных и запись успешного статуса
    выполняются в одной транзакции.
    """

    logger.info("=" * 100)
    logger.info("[FILE LOAD] Starting file processing")
    logger.info("[FILE LOAD] File: %s", file_name)
    logger.info("[FILE LOAD] Type: %s", file_type)
    logger.info("[FILE LOAD] Start time: %s", datetime.now())
    logger.info("=" * 100)

    load_started = datetime.now()
    file_started = time.monotonic()

    cursor = None

    try:
        cursor = connection.cursor()

        if is_file_loaded(
            cursor,
            file_name,
        ):
            connection.rollback()

            logger.info(
                "[FILE LOAD] Skipped previously loaded file: %s",
                file_name,
            )

            return {
                "file": file_name,
                "status": "skipped",
                "rows": 0,
                "duration": 0,
            }

        logger.info(
            "[FILE LOAD] Beginning database transaction"
        )

        if file_type == "currency":
            rows_loaded = load_currency_file(
                cursor,
                s3_client,
                file_name,
            )

        elif file_type == "transaction":
            rows_loaded = load_transactions_file(
                cursor,
                s3_client,
                file_name,
            )

        else:
            raise ValueError(
                f"Unsupported file type: {file_type}"
            )

        load_finished = datetime.now()

        logger.info(
            "[FILE LOAD] Writing success record to ETL log"
        )

        cursor.execute(
            f"""
            INSERT INTO {ETL_LOG_TABLE}
            (
                source_file,
                load_status,
                rows_loaded,
                load_started_dttm,
                load_finished_dttm,
                error_message
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                file_name,
                "loaded",
                rows_loaded,
                load_started,
                load_finished,
                None,
            ),
        )

        logger.info(
            "[FILE LOAD] Committing transaction"
        )

        connection.commit()

        duration = time.monotonic() - file_started

        logger.info("=" * 100)
        logger.info("[FILE LOAD] SUCCESS")
        logger.info("[FILE LOAD] File: %s", file_name)
        logger.info("[FILE LOAD] Rows loaded: %s", rows_loaded)
        logger.info("[FILE LOAD] Duration: %.2f seconds", duration)
        logger.info("[FILE LOAD] Finish time: %s", datetime.now())
        logger.info("=" * 100)

        return {
            "file": file_name,
            "status": "loaded",
            "rows": rows_loaded,
            "duration": duration,
        }

    except Exception:
        logger.exception(
            "[FILE LOAD] FAILED: %s",
            file_name,
        )

        try:
            connection.rollback()
            logger.info(
                "[FILE LOAD] Transaction rolled back: %s",
                file_name,
            )
        except Exception:
            logger.exception(
                "[FILE LOAD] Rollback failed. Connection may have been lost."
            )

        raise

    finally:
        if cursor:
            cursor.close()


# ============================================================
# MAIN ETL PROCESS
# ============================================================

def load_s3_to_vertica_staging():
    """
    Основной ETL-процесс.

    1. Создание S3-клиента.
    2. Подключение к Vertica.
    3. Поиск исходных файлов.
    4. Загрузка файлов валют.
    5. Загрузка файлов транзакций.
    6. Итоговый отчёт.
    """

    dag_started = time.monotonic()
    dag_start_time = datetime.now()

    logger.info("#" * 100)
    logger.info("[ETL] S3 TO VERTICA STAGING LOAD STARTED")
    logger.info("[ETL] Start time: %s", dag_start_time)
    logger.info("[ETL] S3 bucket: %s", S3_BUCKET)
    logger.info("[ETL] Batch size: %s", BATCH_SIZE)
    logger.info("#" * 100)

    s3_client = get_s3_client()
    connection = get_vertica_connection()

    # Disable autocommit: each source file must be committed as one transaction.
    connection.autocommit = False

    currency_results = []
    transaction_results = []

    try:
        # ----------------------------------------------------
        # STEP 1. DISCOVERY
        # ----------------------------------------------------

        logger.info("[ETL] STEP 1/4: Discovering source files")

        currency_files, transaction_files = get_source_files(
            s3_client
        )

        total_files = (
            len(currency_files)
            + len(transaction_files)
        )

        logger.info(
            "[ETL] Discovery completed. Total files: %s",
            total_files,
        )

        # ----------------------------------------------------
        # STEP 2. CURRENCY FILES
        # ----------------------------------------------------

        logger.info("#" * 100)
        logger.info(
            "[ETL] STEP 2/4: Loading currency files"
        )
        logger.info(
            "[ETL] Currency files to process: %s",
            len(currency_files),
        )
        logger.info("#" * 100)

        for file_number, file_name in enumerate(
            currency_files,
            start=1,
        ):
            logger.info(
                "[ETL] CURRENCY FILE %s/%s: %s",
                file_number,
                len(currency_files),
                file_name,
            )

            result = load_file(
                file_name=file_name,
                file_type="currency",
                s3_client=s3_client,
                connection=connection,
            )

            currency_results.append(result)

            logger.info(
                "[ETL] Currency file progress: %s/%s completed",
                file_number,
                len(currency_files),
            )

        logger.info(
            "[ETL] Currency loading stage completed"
        )

        # ----------------------------------------------------
        # STEP 3. TRANSACTION FILES
        # ----------------------------------------------------

        logger.info("#" * 100)
        logger.info(
            "[ETL] STEP 3/4: Loading transaction files"
        )
        logger.info(
            "[ETL] Transaction files to process: %s",
            len(transaction_files),
        )
        logger.info("#" * 100)

        for file_number, file_name in enumerate(
            transaction_files,
            start=1,
        ):
            logger.info(
                "[ETL] TRANSACTION FILE %s/%s: %s",
                file_number,
                len(transaction_files),
                file_name,
            )

            result = load_file(
                file_name=file_name,
                file_type="transaction",
                s3_client=s3_client,
                connection=connection,
            )

            transaction_results.append(result)

            logger.info(
                "[ETL] Transaction file progress: %s/%s completed",
                file_number,
                len(transaction_files),
            )

        logger.info(
            "[ETL] Transaction loading stage completed"
        )

        # ----------------------------------------------------
        # STEP 4. SUMMARY
        # ----------------------------------------------------

        logger.info("#" * 100)
        logger.info("[ETL] STEP 4/4: Final summary")
        logger.info("#" * 100)

        all_results = (
            currency_results
            + transaction_results
        )

        loaded_files = [
            result
            for result in all_results
            if result["status"] == "loaded"
        ]

        skipped_files = [
            result
            for result in all_results
            if result["status"] == "skipped"
        ]

        total_rows_loaded = sum(
            result["rows"]
            for result in loaded_files
        )

        total_duration = time.monotonic() - dag_started

        logger.info("[ETL SUMMARY] Start time: %s", dag_start_time)
        logger.info("[ETL SUMMARY] Finish time: %s", datetime.now())
        logger.info("[ETL SUMMARY] Total source files: %s", total_files)
        logger.info("[ETL SUMMARY] Successfully loaded files: %s", len(loaded_files))
        logger.info("[ETL SUMMARY] Skipped files: %s", len(skipped_files))
        logger.info("[ETL SUMMARY] Total rows loaded: %s", total_rows_loaded)
        logger.info("[ETL SUMMARY] Total duration: %.2f seconds", total_duration)

        logger.info("[ETL SUMMARY] Loaded files:")

        for result in loaded_files:
            logger.info(
                "[ETL SUMMARY] %s | rows=%s | duration=%.2f sec",
                result["file"],
                result["rows"],
                result["duration"],
            )

        logger.info("[ETL SUMMARY] Skipped files:")

        for result in skipped_files:
            logger.info(
                "[ETL SUMMARY] %s",
                result["file"],
            )

        logger.info("#" * 100)
        logger.info("[ETL] S3 TO VERTICA STAGING LOAD COMPLETED SUCCESSFULLY")
        logger.info("#" * 100)

    except Exception:
        logger.exception(
            "[ETL] S3 TO VERTICA STAGING LOAD FAILED"
        )

        raise

    finally:
        connection.close()

        logger.info(
            "[ETL] Vertica connection closed"
        )


# ============================================================
# DAG
# ============================================================

with DAG(
    dag_id="load_s3_to_vertica_staging",
    description="Load currency rates and transactions from S3 to Vertica Staging",
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=[
        "fintech",
        "s3",
        "vertica",
        "staging",
    ],
) as dag:

    load_s3_to_vertica = PythonOperator(
        task_id="load_s3_to_vertica",
        python_callable=load_s3_to_vertica_staging,
    )
