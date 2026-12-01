from datetime import datetime, timedelta
from airflow.sdk import dag, task
from src.misc.airflow_utils import alert_via_webhook

import os

## Private bucket the API service mirrors; never the public CloudFront bucket (the writer refuses it).
DATASETS_ROOT = f"s3://{os.getenv('S3_API_DATA_BUCKET', 'gtp-api-data')}/datasets"

@dag(
    default_args={
        'owner' : 'mseidl',
        'retries' : 2,
        'email_on_failure': False,
        'retry_delay' : timedelta(minutes=5),
        'on_failure_callback': alert_via_webhook
    },
    dag_id='api_datasets',
    description='Write the parquet datasets (plus manifests) that the paid API service reads.',
    tags=['api', 'daily'],
    ## first run on 2026-12-02; catchup is off, so deploying runs it once for the latest interval (safe: it only rewrites the datasets)
    start_date=datetime(2026,12,1),
    catchup=False,
    schedule='30 06 * * *'  ## daily, one hour after api_json_creation (05:30), when fact_kpis for the previous day is complete
)

def etl():
    ## Tasks run one after another: each run() merges its datasets into the shared index.json.
    ## trigger_rule all_done: one failing dataset does not block the others.

    @task()
    def run_fundamentals_and_metrics():
        ## together, so the metrics dataset describes every key in fundamentals_daily
        from src.db_connector import DbConnector
        from src.api.api_datasets import ApiDatasets, DatasetWriter
        ApiDatasets(DbConnector(), DatasetWriter(DATASETS_ROOT)).run(['fundamentals_daily', 'metrics'])

    @task(trigger_rule='all_done')
    def run_chains_and_apps():
        from src.db_connector import DbConnector
        from src.api.api_datasets import ApiDatasets, DatasetWriter
        ApiDatasets(DbConnector(), DatasetWriter(DATASETS_ROOT)).run(['chains', 'apps'])

    @task(trigger_rule='all_done')
    def run_contracts():
        from src.db_connector import DbConnector
        from src.api.api_datasets import ApiDatasets, DatasetWriter
        ApiDatasets(DbConnector(), DatasetWriter(DATASETS_ROOT)).run(['contracts'])

    run_fundamentals_and_metrics() >> run_chains_and_apps() >> run_contracts()

etl()
