from datetime import datetime,timedelta
from airflow.sdk import dag, task
from src.misc.airflow_utils import alert_via_webhook

@dag(
    default_args={
        'owner' : 'mseidl',
        'retries' : 2,
        'email_on_failure': False,
        'retry_delay' : timedelta(minutes=5),
        'on_failure_callback': alert_via_webhook
    },
    dag_id='utility_sql_materialize',
    description='Aggregate materialized views on database',
    tags=['utility', 'daily'],
    start_date=datetime(2023,4,24),
    schedule='30 02 * * *' 
    ## needs to run after Airtable DAG (which included new labels -> relevant for app level metrics) and blockspace DAG
    ## needs to run after other_bq_to_postgres_aads DAG (which includes raw polygon aa data)
)

def etl():
    @task()
    def run_unique_senders():
        from src.db_connector import DbConnector
        from src.adapters.adapter_sql import AdapterSQL
        adapter_params = {}
        load_params = {
            'load_type' : 'active_addresses_agg',
            'days' : 3, ## days as int or 'auto
        }

       # initialize adapter
        db_connector = DbConnector()
        ad = AdapterSQL(adapter_params, db_connector)
        # extract
        ad.extract(load_params)

    @task()
    def run_da_queries():
        from src.db_connector import DbConnector
        from src.adapters.adapter_sql import AdapterSQL
        adapter_params = {}
        load_params = {
            'load_type' : 'jinja', ## usd_to_eth or metrics or blockspace
            'queries' : ['da_metrics/upsert_fact_da_consumers_celestia_blob_size.sql.j2', 
                         'da_metrics/upsert_fact_da_consumers_celestia_blob_fees.sql.j2', 
                         'da_metrics/upsert_fact_da_consumers_celestia_blob_count.sql.j2',
                         'da_metrics/upsert_fact_kpis_celestia_chain_metrics.sql.j2'
                         ],
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterSQL(adapter_params, db_connector)

        # extract
        ad.extract(load_params)

    @task()
    def run_economics_mapping():
        ## sys_economics_mapping is the source of truth now (src/economics_mapping.py); gtp-dna's YAML is no longer read.
        ## Safety net: re-push to dune.growthepie.l2economics_mapping if it differs from the last push or is >7 days old.
        from src.db_connector import DbConnector
        from src.economics_mapping import sync_to_dune

        db_connector = DbConnector()
        sync_to_dune(db_connector, source='sync', skip_if_unchanged_days=7)

    @task()
    def run_refresh_materialized_app_view():
        from src.db_connector import DbConnector

        # refresh the materialized view for APP level fact table
        db_connector = DbConnector()
        db_connector.refresh_materialized_view('vw_apps_contract_level_materialized')

    run_unique_senders()
    run_da_queries()
    run_economics_mapping()
    run_refresh_materialized_app_view()
etl()




