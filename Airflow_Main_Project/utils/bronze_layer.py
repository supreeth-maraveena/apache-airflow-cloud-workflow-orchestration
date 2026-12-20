# All data url:
# https://github.com/supreeth-maraveena/apache-airflow-project-data

import os
from dotenv import load_dotenv
import boto3
import pandas as pd
import requests
from io import StringIO

load_dotenv()

class BronzeLayer:
    def __init__(self):
        self.region = os.getenv("AWS_REGION")

    def ingest_data_api(self, url):
        response = requests.get(url, timeout=30)
        response.raise_for_status()

        data = response.text
        df = pd.read_csv(StringIO(data))
        csv_buffer = StringIO()
        df.to_csv(csv_buffer, index=False)

        return csv_buffer.getvalue()

    # Method to upload data to S3 using boto3
    def upload_to_s3(self, bucket_name, object_key, data):
        s3_client = boto3.client(
            's3',
            region_name=self.region
        )

        s3_client.put_object(
            Bucket=bucket_name,
            Key=object_key,
            Body=data
        )

        return f"Data uploaded to S3 bucket '{bucket_name}' with object key '{object_key}'"

if __name__ == "__main__":
    obj = BronzeLayer()
    data = obj.ingest_data_api("https://raw.githubusercontent.com/supreeth-maraveena/apache-airflow-project-data/refs/heads/main/bookings.csv")
    obj.upload_to_s3("supreeth-airflow-s3-practice", "bronze/bookings.csv", data)