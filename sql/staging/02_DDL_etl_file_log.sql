CREATE TABLE IF NOT EXISTS VT261029615224__STAGING.etl_file_log
(
    source_file         VARCHAR(255),
    load_status         VARCHAR(30),
    rows_loaded         BIGINT,
    load_started_dttm   TIMESTAMP,
    load_finished_dttm  TIMESTAMP,
    error_message       VARCHAR(2000)
);

SELECT MARK_DESIGN_KSAFE(1);