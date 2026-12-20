import boto3
import os
from dotenv import load_dotenv
import time
from botocore.exceptions import ClientError

load_dotenv()

class SilverLayer:
    def __init__(self):
        self.region = os.getenv("AWS_REGION")

    def trigger_spark_job(self, job_name, job_parameter):
        glue_client = boto3.client(
            'glue',
            region_name=self.region
        )

        response = glue_client.start_job_run(
            JobName=job_name,
            Arguments={
                '--load_date': job_parameter
            }
        )

        job_run_id = response['JobRunId']
        end_time = time.monotonic() + 7200
        failed_states = ['FAILED', 'STOPPED', 'TIMEOUT', 'ERROR', 'EXPIRED']

        while time.monotonic() < end_time:
            status = glue_client.get_job_run(
                JobName=job_name,
                RunId=job_run_id
            )['JobRun']['JobRunState']

            print(f"Current status: {status}")

            if status == 'SUCCEEDED':
                return job_run_id
            elif status in failed_states:
                raise Exception(f"Glue job failed with status: {status}")

            time.sleep(30)

        raise TimeoutError(f"Glue job timed out. JobRunId: {job_run_id}")

    def trigger_crawler(self, crawler_name):
        glue_client = boto3.client(
            'glue',
            region_name=self.region
        )

        already_running = False

        try:
            response = glue_client.start_crawler(Name=crawler_name)
        except ClientError as error:
            if error.response['Error']['Code'] == 'CrawlerRunningException':
                already_running = True
                response = {"Name": crawler_name}
            else:
                raise

        started = already_running
        end_time = time.monotonic() + 1800

        while time.monotonic() < end_time:
            crawler = glue_client.get_crawler(Name=crawler_name)['Crawler']
            status = crawler['State']

            print(f"Current status: {status}")

            if status == 'RUNNING':
                started = True
            elif status == 'READY' and started:
                crawl_status = crawler.get('LastCrawl', {}).get('Status')
                if crawl_status != 'SUCCEEDED':
                    raise Exception(f"Glue crawler did not succeed. Last crawl status: {crawl_status}")
                return response

            time.sleep(10)

        raise TimeoutError(f"Glue crawler timed out: {crawler_name}")

if __name__ == "__main__":
    obj = SilverLayer()
    crawler_response = obj.trigger_crawler("crawler_silver")
    print(crawler_response)