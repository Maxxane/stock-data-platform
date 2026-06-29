from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
import requests
import json
import boto3

def fetch_and_upload():
    api_key = Variable.get("ALPHA_VANTAGE_KEY")
    bucket = Variable.get("S3_BUCKET")
    symbol = "IBM"

    url = "https://www.alphavantage.co/query"
    params = {
        "function": "TIME_SERIES_DAILY",
        "symbol": symbol,
        "apikey": api_key,
        "outputsize": "compact",
    }
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()

    if "Time Series (Daily)" not in data:
        raise ValueError(f"Unexpected API response: {data}")

    s3 = boto3.client("s3")
    timestamp = datetime.utcnow().strftime("%Y-%m-%dT%H-%M-%S")
    key = f"raw/stocks/symbol={symbol}/{timestamp}.json"
    s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(data))
    print(f"Uploaded to s3://{bucket}/{key}")

default_args = {
    "owner": "you",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="stock_ingestion_dag",
    default_args=default_args,
    description="Daily ingestion of stock prices into S3 raw layer",
    schedule="@daily",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["portfolio", "ingestion"],
) as dag:

    fetch_task = PythonOperator(
        task_id="fetch_and_upload_stock_data",
        python_callable=fetch_and_upload,
    )