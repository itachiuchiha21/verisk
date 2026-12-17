"""
verisk-12-16-2026-edit.py  -  Ajay's verisk.py (12/16) with review fixes  (DO-1286)

Changes from Ajay's 12/16 version (marked  # 12/16-edit  below):
  1. Dates: config.get() instead of config[...] (no KeyError when a date is missing),
     and the fallback end date is the day BEFORE data_interval_end (the SQL's end date
     is inclusive, so this avoids reporting the boundary day twice).
  2. Length check: every line must be exactly 1,145 ASCII bytes, the first line EFHR and
     the last EFTR, and the trailer count must equal the body lines - otherwise the task
     fails and nothing is uploaded.
  3. File ends with a newline.
  4. Slack: webhook read from the slack_group_url Variable again; if it is missing or not
     an https:// URL, no failure callback is attached (the placeholder "www.gg.com"
     crashed every failure alert).
  5. Unused cursor removed; the raw connection is closed at the end.
  6. Query key: reads reports -> verisk -> query from the yaml (unchanged); a clear error
     if the key is missing.
  7. (12/16 pm) Validation also fails on control characters (TAB, CR, LF...) inside a record;
     verisk-5-1.sql removes them at the source.  xyz.yaml now carries verisk-5-1.sql.
Unchanged: schedule, DAG id, S3 config Variable, output location, SQL via .format().
"""
from datetime import datetime, timedelta
from functools import partial
import io
import logging

import boto3
import pandas as pd
import yaml
from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import get_current_context
from sqlalchemy import text

from core_connect_etl.utils.alert_util import task_failure_slack_alert
from core_connect_etl.utils.db_util import DBConnectionManager

logger = logging.getLogger(__name__)

RECORD_LENGTH = 1145   # every Verisk CV record is 1,145 bytes (CV Contribution Guide, March 2025)

# 12/16-edit (4): real webhook from the Variable; no callback if it is not an https URL
SLACK_WEBHOOK_URL = Variable.get("slack_group_url", default_var="")
FAILURE_CALLBACK = (partial(task_failure_slack_alert, slack_url=SLACK_WEBHOOK_URL)
                    if SLACK_WEBHOOK_URL.startswith("https://") else None)


def _get_config(config_name):
    global_config = {
        "env": Variable.get("AIRFLOW_ENVIRONMENT", default_var="local"),
        "aws_region": Variable.get("AWS_REGION", default_var="us-east-2"),
    }
    dag_config = Variable.get(config_name, deserialize_json=True)
    return {**global_config, **dag_config}


def load_config(config):
    s3 = boto3.client("s3")
    obj = s3.get_object(Bucket=config["query_bucket_name"], Key=config["query_key"])
    content = obj["Body"].read().decode("utf-8")
    return yaml.safe_load(content)


def _read_sql_to_df(engine, sql, params=None):
    """Run the SQL with a SQLAlchemy engine and return a DataFrame."""
    params = params or {}
    logger.info("Executing SQL query with params=%s", params)
    with engine.begin() as conn:
        df = pd.read_sql(text(sql), con=conn, params=params)
    logger.info("SQL query completed. row_count=%s column_count=%s", len(df), len(df.columns))
    return df


def _validate_lines(lines):
    """12/16-edit (2): fail before upload if the file is not in Verisk's format."""
    if len(lines) < 2:
        raise ValueError("Verisk file has no header/trailer lines.")
    bad = [i for i, line in enumerate(lines, 1)
           if len(line.encode("ascii", "replace")) != RECORD_LENGTH]
    if bad:
        raise ValueError(f"{len(bad)} line(s) are not {RECORD_LENGTH} bytes; first at line {bad[0]}.")
    ctrl = [i for i, line in enumerate(lines, 1) if any(ord(ch) < 32 for ch in line)]
    if ctrl:
        raise ValueError(f"{len(ctrl)} line(s) contain control characters (TAB/CR/LF); first at line {ctrl[0]}.")
    if lines[0][9:13] != "EFHR" or lines[-1][9:13] != "EFTR":
        raise ValueError("First line must be EFHR and last line EFTR.")
    body = len(lines) - 2
    if lines[-1][13:22] != f"{body:09d}":
        raise ValueError(f"Trailer count {lines[-1][13:22]} does not match {body} body records.")
    return body


cfg = _get_config("verisk_test")

with DAG(
    dag_id="verisk_test",
    start_date=datetime(2025, 1, 1),
    schedule="30 12 1 * *",
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    max_active_tasks=3,
    tags=["ACG", "Monthly"],
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
    },
) as dag:

    start = EmptyOperator(task_id="start")

    @task(on_failure_callback=FAILURE_CALLBACK)
    def execute_query(config):
        conn = None
        try:
            db_manager = DBConnectionManager(env=config["env"])
            engine, conn = db_manager.get_mysql_connection()      # 12/16-edit (5): no unused cursor
            read_file = load_config(config)
            context = get_current_context()
            logger.info(f"config={config}")

            # 12/16-edit (1): .get() and an inclusive end date
            if config.get("start_date") and config.get("end_date"):
                start_date = config["start_date"]
                end_date = config["end_date"]
            else:
                start_date = context["data_interval_start"].strftime("%Y-%m-%d")
                end_date = (context["data_interval_end"] - timedelta(days=1)).strftime("%Y-%m-%d")
            logger.info("Reporting period (inclusive): %s to %s", start_date, end_date)

            # 12/16-edit (6): clear error if the yaml key is wrong
            try:
                sql_template = read_file["reports"]["verisk"]["query"]
            except (KeyError, TypeError):
                raise ValueError("xyz.yaml must contain  reports: -> verisk: -> query: |  with verisk-5-1.sql")

            query = sql_template.format(start_date=start_date, end_date=end_date)

            logger.info("Executing Verisk SQL")
            df = _read_sql_to_df(engine=engine, sql=query)
            logger.info("Verisk query returned %s rows", len(df))
            logger.info("Columns returned: %s", df.columns.tolist())

            lines = df["verisk_line"].astype(str).tolist()
            body_count = _validate_lines(lines)                    # 12/16-edit (2)
            logger.info("File validated: %s body records + header + trailer", body_count)

            file_date = start_date.replace("-", "")[:6]
            date_folder = datetime.now().strftime("%Y-%m-%d")
            dest_bucket_name = config["output_bucket_name"]
            dest_s3_key = config["output_s3_key"].format(date_folder=date_folder, file_date=file_date)

            logger.info("Preparing TXT file. total_lines=%s", len(lines))
            txt_buffer = io.StringIO()
            txt_buffer.write("\n".join(lines) + "\n")             # 12/16-edit (3): trailing newline

            boto3.client("s3").put_object(
                Bucket=dest_bucket_name,
                Key=dest_s3_key,
                Body=txt_buffer.getvalue(),
                ContentType="text/plain",
            )
            logger.info("Uploaded s3://%s/%s", dest_bucket_name, dest_s3_key)

        except Exception as e:
            logger.exception("Verisk report execution failed. Error: %s", str(e))
            raise
        finally:
            if conn is not None:                                   # 12/16-edit (5)
                try:
                    conn.close()
                except Exception:
                    pass

    end = EmptyOperator(task_id="end", trigger_rule="none_failed")

    upload_to_s3 = execute_query(cfg)

    start >> upload_to_s3 >> end
