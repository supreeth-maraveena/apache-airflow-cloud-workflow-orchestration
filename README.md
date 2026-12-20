# Apache Airflow Cloud Workflow Orchestration

An end-to-end cloud data workflow orchestrated using **Apache Airflow**, integrating AWS S3, AWS Glue, and Databricks to automate data extraction, transformation, and processing through a Medallion Architecture (Bronze, Silver, and Gold).

## Overview

This project demonstrates the orchestration of an end-to-end data engineering workflow using Apache Airflow. It coordinates data processing tasks across AWS and Databricks, automating the movement and transformation of data through three layers of the Medallion Architecture.

The workflow uses Apache Airflow to manage task dependencies, execution order, and monitoring, while AWS services and Databricks handle the underlying data processing operations.

## Architecture & Workflow

The pipeline follows the Medallion Architecture:

### 1. Bronze Layer
- Extracts data from the source API.
- Loads the extracted data into an AWS S3 bucket.
- Organises the raw data in the Bronze layer.

### 2. Silver Layer
- Triggers AWS Glue jobs to process and transform the Bronze data.
- Executes the configured Glue crawler to discover the processed data and update the AWS Glue Data Catalog.

### 3. Gold Layer
- Triggers a Databricks job to perform the final data processing.
- Monitors the job execution until completion.

Apache Airflow orchestrates these operations by managing task dependencies and ensuring that subsequent tasks execute only after their required upstream tasks have completed successfully.

## Repository Structure

```text
airflow-cloud-workflow-orchestration/
│
├── Airflow_Main_Project/
│   ├── config/
│   ├── dags/
│   │
│   ├── data/
│   ├── logs/
│   ├── plugins/
│   │
│   ├── utils/
│   │   ├── __init__.py
│   │   ├── bronze_layer.py
│   │   ├── silver_layer.py
│   │   └── gold_layer.py
│   │
│   ├── .env
│   ├── docker-compose.yaml
│   ├── Dockerfile
│   └── requirements.txt
│
└── Other_Important_Files/
    ├── AWS_Glue_Code.txt
    └── Databricks_Gold_Layer_Code.txt
```

## Prerequisites

Before running the project, ensure that you have:

- Python installed.
- Docker Desktop installed and running.
- Docker Compose available.
- An AWS account with the required S3 and Glue resources.
- An AWS IAM user or role with the necessary permissions.
- A Databricks workspace with a configured job.
- Appropriate AWS and Databricks credentials.

```

### 2. Configure Environment Variables

Open the `.env` file and replace the placeholder values with your actual configuration.

```env
AIRFLOW_UID=50000

AWS_ACCESS_KEY_ID=your_aws_access_key_id
AWS_SECRET_ACCESS_KEY=your_aws_secret_access_key
AWS_REGION=your_aws_region

S3_BUCKET_NAME=your_bucket_name

DATABRICKS_PAT_TOKEN=your_databricks_token
DATABRICKS_HOST=your_databricks_host
DATABRICKS_JOB_ID=your_databricks_job_id
```

**Important:** 
- Replace all placeholder values with valid credentials and resource identifiers.
- `AWS_REGION` should match the region of your AWS resources.
- `S3_BUCKET_NAME` should be an existing S3 bucket.
- `DATABRICKS_PAT_TOKEN` should be a valid Databricks Personal Access Token (PAT).
- `DATABRICKS_HOST` should be your Databricks workspace URL.
- `DATABRICKS_JOB_ID` should correspond to an existing Databricks job.

Ensure that the AWS IAM credentials have the permissions required to access S3 and execute the configured Glue operations.

## Notes
- AWS S3 buckets, Glue jobs, Glue crawlers, and Databricks jobs must be configured before executing the pipeline.
- Replace all placeholder values in the `.env` file before running the project.
- The project uses Docker to maintain a consistent Airflow execution environment.
- The AWS Glue and Databricks processing scripts are provided separately in `Other_Important_Files`.
- Do not commit actual credentials or access tokens to version control.
