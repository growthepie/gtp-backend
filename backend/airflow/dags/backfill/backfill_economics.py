from datetime import datetime, timedelta
from airflow.sdk import dag, task
from src.misc.airflow_utils import alert_via_webhook

@dag(
    default_args={
        'owner': 'mseidl',
        'retries': 2,
        'email_on_failure': False,
        'retry_delay': timedelta(minutes=5),
        'on_failure_callback': alert_via_webhook
    },
    dag_id='backfill_economics',
    description='Backfill economics and da values for new entries or changes in sys_economics_mapping',
    tags=['backfill', 'daily'],
    start_date=datetime(2023, 9, 1),
    schedule='30 09 * * *'
)

def main():

    @task()
    def check_and_backfill():
        from datetime import datetime, timedelta, timezone
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune
        from src.economics_mapping import changes_since

        # mapping rows added/updated/deleted in the last 24h (sys_economics_mapping_log; the initial migration is excluded)
        d = 1 # number of days to look back for changes
        db_connector = DbConnector()
        df = changes_since(db_connector, datetime.now(timezone.utc) - timedelta(days=d))

        if df.empty:
            print(f"No economics mapping changes in the last {24*d} hours.")
            return

        print("There are new, changed or deleted rows in the economics mapping.")

        df = df.rename(columns={'settlement_layer': 'da_layer'})
        df = df.groupby(['name', 'origin_key', 'da_layer']).size().reset_index(name='count')
        print(df)

        adapter_params = {
            'api_key': os.getenv("DUNE_API")
        }
        print("Initializing AdapterDune...")
        ad = AdapterDune(adapter_params, db_connector)
        print("AdapterDune initialized.")

        for _, row in df.iterrows():

            if row['da_layer'] == 'l1':
                print(f"Backfilling {row['name']} for Ethereum L1")
                load_params = {
                    'queries': [
                        {
                            'name': 'l1-values-per-chain-chain-filter',
                            'query_id': 4561949, # BACKFILLS ONLY FROM 2024-01-01 ONWARDS, CHANGE DUNE HERE LINE 15: https://dune.com/queries/4561893
                            'params': {
                                'chain': row['origin_key'],
                            }
                        }
                    ],
                    'prepare_df': 'prepare_df_metric_daily',
                    'load_type': 'fact_kpis'
                }
                df_dune = ad.extract(load_params)
                ad.load(df_dune)
                # ... TODO recalculating metrics in fact_kpis

            elif row['da_layer'] == 'beacon':
                print(f"Backfilling {row['name']} for Ethereum Beacon Chain")
                load_params = {
                    'queries': [
                        {
                            'name': 'beacon-values-per-chain-chain-filter',
                            'query_id': 4561837,
                            'params': {
                                'chain': row['origin_key'],
                            }
                        }
                    ],
                    'prepare_df': 'prepare_df_metric_daily',
                    'load_type': 'fact_kpis'
                }
                df_dune = ad.extract(load_params)
                ad.load(df_dune)
                # ... TODO recalculating metrics in fact_kpis

            elif row['da_layer'] == 'celestia':
                print(f"Backfilling {row['name']} for Celestia")
                # ... TODO recalculating raw metric in fact_kpis for celestia
                # ... TODO recalculating metrics in fact_kpis

            print(f"Completed backfilling: {row['name']}.")

    check_and_backfill()

main()
