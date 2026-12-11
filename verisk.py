from datetime import datetime, timedelta
import csv

import logging
import pandas as pd
from sqlalchemy import text

import io
import yaml
from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.exceptions import AirflowSkipException
from core_connect_etl.utils.alert_util import task_failure_slack_alert
from core_connect_etl.utils.db_util import DBConnectionManager
from functools import partial
import boto3
from airflow.operators.python import get_current_context

SLACK_WEBHOOK_URL = Variable.get("slack_group_url")

def _get_config(config_name):
    global_config = {
        "env": Variable.get("AIRFLOW_ENVIRONMENT", default_var="local"),
        "aws_region": Variable.get("AWS_REGION", default_var="us-east-2")
    }

    dag_config = Variable.get(config_name, deserialize_json=True)

    return {**global_config, **dag_config}

logger = logging.getLogger(__name__)



def load_config(config):
    s3 = boto3.client("s3")
    Bucket=config['query_bucket_name']
    Key=config['query_key']

    obj = s3.get_object(
        Bucket=Bucket,
        Key=Key
        
    )

    content = obj["Body"].read().decode("utf-8")

    return yaml.safe_load(content)
    
def _read_sql_to_df(engine, sql, params=None):
    """
    Execute SQL using SQLAlchemy engine and return results as a Pandas DataFrame.

    engine.begin() provides a managed DB connection and transaction scope.
    The connection is automatically closed when the block exits.
    """
    params = params or {}

    logger.info("Executing SQL query with params=%s", params)

    with engine.begin() as conn:
        df = pd.read_sql(
            text(sql),
            con=conn,
            params=params
        )

    logger.info("SQL query completed. row_count=%s column_count=%s", len(df), len(df.columns))

    return df

def build_header(start_date, end_date):

    report_dt = datetime.now()

    return (
        "000000001"
        + "EFHR"
        + "CF01"
        + "F"
        + "F"
        + "   "
        + report_dt.strftime("%Y%m%d")
        + report_dt.strftime("%H%M%S")
        + "VERI"
        + start_date.replace("-", "")
        + end_date.replace("-", "")
    )

def build_trailer(detail_count):

    return (
        "999999999"
        + "EFTR"
        + str(detail_count).zfill(9)
    )



cfg = _get_config('verisk_test')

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
        "retry_delay": timedelta(minutes=2)
    }
) as dag:

    start = EmptyOperator(task_id="start")
    

    @task(on_failure_callback=partial(task_failure_slack_alert,slack_url=SLACK_WEBHOOK_URL))
    def execute_query(config):
        try:
           
            db_manager = DBConnectionManager(
                env=config["env"]
            )
            engine, conn = db_manager.get_mysql_connection()
            cursor = conn.cursor()
            read_file = load_config(config)
            context = get_current_context()
            logger.info(f"config={config}")
            if config["start_date"] and config["end_date"]:
                        start_date = config["start_date"]
                        end_date = config["end_date"]
                        print(f"start date{start_date} and end date is {end_date}")
            else:
                    start_date = context["data_interval_start"].strftime("%Y-%m-%d")
                    end_date = context["data_interval_end"].strftime("%Y-%m-%d")
                    print(f"start date{start_date} and end date is {end_date}")
                            
            reports = ["polr", "prop", "prp1", "subj"]

            all_lines = []
            all_lines.append(
            build_header(
                start_date,
                end_date
                    )       
                 )

            detail_count = 0

            for report_name in reports:

                query = read_file["reports"][report_name]["query"].format(
                    start_date=start_date,
                    end_date=end_date
                )

                logger.info(f"Executing report: {report_name}")

                df = _read_sql_to_df(
                    engine=engine,
                    sql=query
                )

                logger.info(
                    "Report %s returned %s rows",
                    report_name,
                    len(df)
                )
                for row in df.itertuples(index=False):
                
                                all_lines.append(
                                    "|".join(
                                        [str(value) if value is not None else "" for value in row]
                                    )
                                )
                
                                detail_count += 1

                # We'll add the records later
            logger.info(f"Executing report: {report_name}")

            all_lines.append(build_trailer(detail_count))


            file_date = start_date.replace("-", "")[:6]
            date_folder = datetime.now().strftime("%Y-%m-%d")
            dest_bucket_name = config["output_bucket_name"]
            dest_s3_key = config["output_s3_key"].format(
            date_folder=date_folder,
            file_date=file_date
            )

            
            logger.info( "Preparing TXT file. total_records=%s",detail_count)
            

            txt_buffer = io.StringIO()

            txt_buffer.write(
                "\n".join(all_lines)
            )
            

            s3_client = boto3.client("s3")
            
            s3_client.put_object(
                Bucket=dest_bucket_name,
                Key=dest_s3_key,
                Body=txt_buffer.getvalue(),
                ContentType="text/plain"
            )
            

            logger.info(
                "DataFrame uploaded successfully to s3://%s/%s",
                dest_bucket_name,
                dest_s3_key
            )
        except Exception as e:
            logger.exception(
            "LakeHouse report execution failed. Error: %s",
            str(e)
            )
            raise

    end = EmptyOperator(
        task_id="end",
        trigger_rule="none_failed"
    )
    

    upload_to_s3 = execute_query(cfg)


    (
        start
        >> upload_to_s3
        >> end
    )