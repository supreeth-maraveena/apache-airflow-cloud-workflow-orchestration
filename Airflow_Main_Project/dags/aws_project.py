from airflow.sdk import dag, task
import os
import sys
from datetime import timedelta
import pendulum

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

from utils.bronze_layer import BronzeLayer
from utils.silver_layer import SilverLayer
from utils.gold_layer import GoldLayer


@dag(
    schedule='@daily',
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=False
)
def aws_project():

    #########################################

    @task.python(retries=3, retry_delay=timedelta(seconds=5))
    def extract_load_s3(**context):
        urls_list = [
            "https://raw.githubusercontent.com/supreeth-maraveena/apache-airflow-project-data/refs/heads/main/bookings.csv",
            "https://raw.githubusercontent.com/supreeth-maraveena/apache-airflow-project-data/refs/heads/main/passengers.csv",
            "https://raw.githubusercontent.com/supreeth-maraveena/apache-airflow-project-data/refs/heads/main/airports.csv"
        ]

        obj = BronzeLayer()
        folder_name = context["data_interval_start"].strftime("%Y-%m-%d")
        bucket_name = os.getenv("S3_BUCKET_NAME")

        if not bucket_name:
            raise ValueError("S3_BUCKET_NAME must be configured")

        for url in urls_list:
            fetched_data = obj.ingest_data_api(url)

            # Extract the file name from the url.
            file_name = url.split("/")[-1]
            obj.upload_to_s3(bucket_name, f"bronze/{folder_name}/{file_name}", fetched_data)

        return folder_name

    #########################################

    @task.python(retries=3, retry_delay=timedelta(seconds=5))
    def transform_load_s3(ti):
        last_load_date = ti.xcom_pull(task_ids='extract_load_s3', key='return_value')

        obj = SilverLayer()

        job_run_id = obj.trigger_spark_job("silver_layer", last_load_date)
        print(f"Glue Job completed with JobRunId: {job_run_id}")

    #########################################

    @task.python(retries=3, retry_delay=timedelta(seconds=5))
    def transform_load_s3_parquet(ti):
        # Fetching the last load date from previous task using XCom
        last_load_date = ti.xcom_pull(task_ids='extract_load_s3', key='return_value')

        obj = SilverLayer()

        job_run_id = obj.trigger_spark_job("silver_layer_athena", last_load_date)
        print(f"Glue Job completed with JobRunId: {job_run_id}")

    #########################################

    @task.python(retries=3, retry_delay=timedelta(seconds=5))
    def trigger_crawler():
        obj = SilverLayer()
        crawler_response = obj.trigger_crawler("crawler_silver")
        print(crawler_response)

    #########################################

    @task.python(retries=3, retry_delay=timedelta(seconds=5))
    def trigger_databricks_job():
        obj = GoldLayer()
        job_id = os.getenv("DATABRICKS_JOB_ID")

        if not job_id:
            raise ValueError("DATABRICKS_JOB_ID must be configured")

        response = obj.trigger_databricks_job(job_id=int(job_id))
        print(response)

    #########################################

    ext_load = extract_load_s3()
    trig_load_s3 = transform_load_s3()
    trig_load_s3_parquet = transform_load_s3_parquet()
    trig_crawler = trigger_crawler()
    trig_DB_job = trigger_databricks_job()

    ext_load >> [trig_load_s3, trig_load_s3_parquet] >> trig_crawler >> trig_DB_job

aws_project_dag = aws_project()