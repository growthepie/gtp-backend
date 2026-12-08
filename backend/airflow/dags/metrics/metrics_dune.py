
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
    dag_id='metrics_dune',
    description='Load aggregates metrics such as txcount, daa, fees paid, stablecoin mcap where applicable.',
    tags=['metrics', 'daily'],
    start_date=datetime(2023,6,5),
    schedule='10 01 * * *', ## needs to run before sql_materialize and before metrics_sql_blockspace
    params={'overlap_days': 0}, ## v2 queries load complete days from the last loaded day + 1; trigger with {"overlap_days": N} to reload the last N days
)

def etl():
    def get_overlap_days() -> int:
        from airflow.sdk import get_current_context
        return int(get_current_context()['params'].get('overlap_days') or 0)

    @task()
    def run_fact_kpis():
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'economics_da', # blobs & calldata totals, blobs rent per chain, l1 rent per chain
                    'query_id': 4046209,
                    'params': {'days': 3}
                },
                {
                    'name': 'combined_kpis', # combined different queries
                    'query_id': 5338492,
                    'params': {'days': 3}
                },
                {
                    'name': 'shopify_base_commerce',
                    'query_id': 9121925, # v2 of 5302614 (cumulative running totals instead of a full-history self-join), SQL in src/queries/dune/
                    'params': {'days': 3}
                },
                {
                    'name': 'mega_fundamentals',
                    'query_id': 6357340,
                    'params': {'days': 3}
                },
                # polygon_pos_fundamentals (6371012): replaced by our own raw data (sql_queries.py) since 2026-11-17
                # {
                #     'name': 'polygon_pos_fundamentals',
                #     'query_id': 6371012,
                #     'params': {'days': 3}
                # },
                {
                    'name': 'ronin_fundamentals',
                    'query_id': 6776075,
                    'params': {'days': 3}
                },
                # robinhood_fundamentals (7922010): replaced by our own raw data (sql_queries.py) since 2026-11-18
                # {
                #     'name': 'robinhood_fundamentals',
                #     'query_id': 7922010,
                #     'params': {'days': 3}
                # },
                {
                    'name': 'arbitrum_timeboost_qb',
                    'query_id': 5200169,
                    'params': {'days': 3}
                },
            ],
            'prepare_df': 'prepare_df_metric_daily',
            'load_type': 'fact_kpis'
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)
        # extract
        df = ad.extract(load_params)
        # load
        ad.load(df)
    
    #######################
    ### MegaETH tasks
    ########################
    
    @task()
    def run_mega_aa():
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'megaeth_aa',
                    'query_id': 6369584,
                    'params': {'days': 2}
                }
            ],
            'prepare_df': 'prepare_df_contract_level_aa_daily',
            'load_type': 'CUSTOM'
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)
        # extract
        df = ad.extract(load_params)

        print(f"Loaded {df.shape[0]} rows for megaeth active addresses on contract level.")

        # prepare for fact_active_addresses_contract
        df_contract_aa = df.copy()
        df_contract_aa = df_contract_aa[df_contract_aa.address != '<nil>']

        df_contract_aa['origin_key'] = 'megaeth'
        df_contract_aa.set_index(['address', 'date', 'origin_key', 'from_address'], inplace=True)
        db_connector.upsert_table('fact_active_addresses_contract', df_contract_aa)

        # prepare for fact_active_addresses
        df_aa = df.copy()
        df_aa = df_aa.drop(columns=['address'])
        df_aa = df_aa.drop_duplicates(subset=['date', 'from_address'])
        df_aa = df_aa.rename(columns={'from_address': 'address'})

        # additional prep steps
        df_aa['origin_key'] = 'megaeth'
        df_aa.set_index(['address', 'date', 'origin_key'], inplace=True)
        db_connector.upsert_table('fact_active_addresses', df_aa)

        
    @task()
    def run_mega_contract_level():
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'megaeth_contract_level_daily',
                    'query_id': 9134315, # v2 of 6360383 (incremental, complete days only), SQL in src/queries/dune/daily/
                    'params': {} # start_date set below
                }
            ],
            'prepare_df': 'prepare_df_contract_level_daily',
            'load_type': 'blockspace_fact_contract_level'
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)
        start_date = ad.get_daily_start_date('blockspace_fact_contract_level', 'megaeth', overlap_days=get_overlap_days())
        load_params['queries'][0]['params'] = {'start_date': start_date}
        # extract
        df = ad.extract(load_params)
        if df.empty:
            print(f"No new complete days since {start_date}.")
            return

        print(f"Loaded {df.shape[0]} rows for contract level.")
        
        # additional prep steps
        df['origin_key'] = 'megaeth'
        df.set_index(['address', 'date', 'origin_key'], inplace=True)

        # load
        ad.load(df)
        
    @task()
    def run_mega_category_level():
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'megaeth_category_level_daily',
                    'query_id': 6364531,
                    'params': {'days': 2}
                }
            ],
            'prepare_df': 'prepare_df_category_level_daily',
            'load_type': 'blockspace_fact_category_level'
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)
        # extract
        df = ad.extract(load_params)

        print(f"Loaded {df.shape[0]} rows for category level.")
        
        # additional prep steps
        df['origin_key'] = 'megaeth'
        df.set_index(['category_id', 'date', 'origin_key'], inplace=True)

        # load
        ad.load(df)
        
    #######################
    ### Polygon POS tasks
    ########################

    @task()
    def run_polygon_contract_level():
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'polygon_pos_contract_level_daily',
                    'query_id': 9134313, # v2 of 6474479 (incremental, complete days only), SQL in src/queries/dune/daily/
                    'params': {} # start_date set below
                }
            ],
            'prepare_df': 'prepare_df_contract_level_daily',
            'load_type': 'blockspace_fact_contract_level'
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)
        start_date = ad.get_daily_start_date('blockspace_fact_contract_level', 'polygon_pos', overlap_days=get_overlap_days())
        load_params['queries'][0]['params'] = {'start_date': start_date}
        # extract
        df = ad.extract(load_params)
        if df.empty:
            print(f"No new complete days since {start_date}.")
            return

        print(f"Loaded {df.shape[0]} rows for contract level.")
        
        # additional prep steps
        df['origin_key'] = 'polygon_pos'
        df.set_index(['address', 'date', 'origin_key'], inplace=True)

        # load
        ad.load(df)

    #######################
    ### Robinhood tasks
    ########################

    @task()
    def run_robinhood_aa():
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'robinhood_aa',
                    'query_id': 7922219,
                    'params': {'days': 2}
                }
            ],
            'prepare_df': 'prepare_df_contract_level_aa_daily',
            'load_type': 'CUSTOM'
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)
        # extract
        df = ad.extract(load_params)

        print(f"Loaded {df.shape[0]} rows for robinhood active addresses on contract level.")

        # prepare for fact_active_addresses_contract
        df_contract_aa = df.copy()
        df_contract_aa = df_contract_aa[df_contract_aa.address != '<nil>']

        df_contract_aa['origin_key'] = 'robinhood'
        df_contract_aa.set_index(['address', 'date', 'origin_key', 'from_address'], inplace=True)
        db_connector.upsert_table('fact_active_addresses_contract', df_contract_aa)

        # prepare for fact_active_addresses
        df_aa = df.copy()
        df_aa = df_aa.drop(columns=['address'])
        df_aa = df_aa.drop_duplicates(subset=['date', 'from_address'])
        df_aa = df_aa.rename(columns={'from_address': 'address'})

        # additional prep steps
        df_aa['origin_key'] = 'robinhood'
        df_aa.set_index(['address', 'date', 'origin_key'], inplace=True)
        db_connector.upsert_table('fact_active_addresses', df_aa)

    @task()
    def run_native_transfer_aa():
        ## native transfer senders for the 'eth' app, mapped to placeholder address 0x000000000000000000000000000000000000EeEe
        ## only loaded into fact_active_addresses_contract (senders are already part of fact_active_addresses via the *_aa tasks); the contract hll aggregation picks them up from there
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)

        for origin_key, query_id in [('megaeth', 8940601), ('robinhood', 8940600)]:
            load_params = {
                'queries': [
                    {
                        'name': f'{origin_key}_native_transfer_aa',
                        'query_id': query_id,
                        'params': {'days': 2}
                    }
                ],
                'prepare_df': 'prepare_df_contract_level_aa_daily',
                'load_type': 'CUSTOM'
            }
            df = ad.extract(load_params)
            print(f"Loaded {df.shape[0]} rows for {origin_key} native transfer senders.")

            df['origin_key'] = origin_key
            df.set_index(['address', 'date', 'origin_key', 'from_address'], inplace=True)
            db_connector.upsert_table('fact_active_addresses_contract', df)

    @task()
    def run_robinhood_contract_level():
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'robinhood_contract_level_daily',
                    'query_id': 9134312, # v2 of 7922138 (incremental, complete days only), SQL in src/queries/dune/daily/
                    'params': {} # start_date set below
                }
            ],
            'prepare_df': 'prepare_df_contract_level_daily',
            'load_type': 'blockspace_fact_contract_level'
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)
        start_date = ad.get_daily_start_date('blockspace_fact_contract_level', 'robinhood', overlap_days=get_overlap_days())
        load_params['queries'][0]['params'] = {'start_date': start_date}
        # extract
        df = ad.extract(load_params)
        if df.empty:
            print(f"No new complete days since {start_date}.")
            return

        print(f"Loaded {df.shape[0]} rows for contract level.")

        # additional prep steps
        df['origin_key'] = 'robinhood'
        df.set_index(['address', 'date', 'origin_key'], inplace=True)

        # load
        ad.load(df)

    @task()
    def run_robinhood_category_level():
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'robinhood_category_level_daily',
                    'query_id': 7922174,
                    'params': {'days': 2}
                }
            ],
            'prepare_df': 'prepare_df_category_level_daily',
            'load_type': 'blockspace_fact_category_level'
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)
        # extract
        df = ad.extract(load_params)

        print(f"Loaded {df.shape[0]} rows for category level.")

        # additional prep steps
        df['origin_key'] = 'robinhood'
        df.set_index(['category_id', 'date', 'origin_key'], inplace=True)

        # load
        ad.load(df)


    @task()
    def run_polygon_category_level():
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'polygon_pos_category_level_daily',
                    'query_id': 6474511,
                    'params': {'days': 2}
                }
            ],
            'prepare_df': 'prepare_df_category_level_daily',
            'load_type': 'blockspace_fact_category_level'
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)
        # extract
        df = ad.extract(load_params)

        print(f"Loaded {df.shape[0]} rows for category level.")
        
        # additional prep steps
        df['origin_key'] = 'polygon_pos'
        df.set_index(['category_id', 'date', 'origin_key'], inplace=True)

        # load
        ad.load(df)
        
    ###################
    ## Starknet
    ###################
        
    @task()
    def run_starknet_contract_level():
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'starknet_contract_level_daily',
                    'query_id': 9134314, # v2 of 6587405 (incremental, complete days only), SQL in src/queries/dune/daily/
                    'params': {} # start_date set below
                }
            ],
            'prepare_df': 'prepare_df_contract_level_daily',
            'load_type': 'blockspace_fact_contract_level'
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)
        start_date = ad.get_daily_start_date('blockspace_fact_contract_level', 'starknet', overlap_days=get_overlap_days())
        load_params['queries'][0]['params'] = {'start_date': start_date}
        # extract
        df = ad.extract(load_params)
        if df.empty:
            print(f"No new complete days since {start_date}.")
            return

        print(f"Loaded {df.shape[0]} rows for contract level.")
        
        # additional prep steps
        df['origin_key'] = 'starknet'
        df.set_index(['address', 'date', 'origin_key'], inplace=True)

        # load
        ad.load(df)
        
    @task()
    def run_starknet_aa():
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'starknet_aa',
                    'query_id': 6598109,
                    'params': {'days': 2}
                }
            ],
            'prepare_df': 'prepare_df_contract_level_aa_daily',
            'load_type': 'CUSTOM'
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)
        # extract
        df = ad.extract(load_params)

        print(f"Loaded {df.shape[0]} rows for starknet active addresses on contract level.")

        # prepare for fact_active_addresses_contract
        df_contract_aa = df.copy()
        df_contract_aa = df_contract_aa[df_contract_aa.address != '<nil>']

        df_contract_aa['origin_key'] = 'starknet'
        df_contract_aa.set_index(['address', 'date', 'origin_key', 'from_address'], inplace=True)
        db_connector.upsert_table('fact_active_addresses_contract', df_contract_aa)

        ## Not necessary for Starknet (already covered by raw tx data)
        # # prepare for fact_active_addresses
        # df_aa = df.copy()
        # df_aa = df_aa.drop(columns=['address'])
        # df_aa = df_aa.drop_duplicates(subset=['date', 'from_address'])
        # df_aa = df_aa.rename(columns={'from_address': 'address'})

        # # additional prep steps
        # df_aa['origin_key'] = 'starknet'
        # df_aa.set_index(['address', 'date', 'origin_key'], inplace=True)
        # db_connector.upsert_table('fact_active_addresses', df_aa)
        
        
    ###################
    ## Ronin tasks (Basic)
    ###################
    
    @task()
    def run_ronin_aa():
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'ronin_aa',
                    'query_id': 9134316, # v2 of 6776362 (incremental, complete days only), SQL in src/queries/dune/daily/
                    'params': {} # start_date set below
                }
            ],
            'prepare_df': 'prepare_df_contract_level_aa_daily',
            'load_type': 'CUSTOM'
        }

        # initialize adapter
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)
        start_date = ad.get_daily_start_date('fact_active_addresses_contract', 'ronin', overlap_days=get_overlap_days())
        load_params['queries'][0]['params'] = {'start_date': start_date}
        # extract
        df = ad.extract(load_params)
        if df.empty:
            print(f"No new complete days since {start_date}.")
            return

        print(f"Loaded {df.shape[0]} rows for ronin active addresses on contract level.")

        # prepare for fact_active_addresses_contract
        df_contract_aa = df.copy()
        df_contract_aa = df_contract_aa[df_contract_aa.address != '<nil>']

        df_contract_aa['origin_key'] = 'ronin'
        df_contract_aa.set_index(['address', 'date', 'origin_key', 'from_address'], inplace=True)
        db_connector.upsert_table('fact_active_addresses_contract', df_contract_aa)

        # prepare for fact_active_addresses
        df_aa = df.copy()
        df_aa = df_aa.drop(columns=['address'])
        df_aa = df_aa.drop_duplicates(subset=['date', 'from_address'])
        df_aa = df_aa.rename(columns={'from_address': 'address'})

        # additional prep steps
        df_aa['origin_key'] = 'ronin'
        df_aa.set_index(['address', 'date', 'origin_key'], inplace=True)
        db_connector.upsert_table('fact_active_addresses', df_aa)
        
    ###################
    ## Other tasks
    ###################
    
    @task()
    def check_for_depreciated_L2_trx():
        ## Detects economics mapping entries that stopped matching (last tx = 2 days ago) and lets Claude fix them:
        ## investigate -> deterministic gate -> write sys_economics_mapping -> one Discord line
        ## (Dune table is synced by utility_sql_materialize at 02:30, not here: run_fact_kpis reads it in parallel).
        ## Falls back to a Discord ping when the gate fails or no Anthropic credentials are configured.
        import os
        from src.db_connector import DbConnector
        from src.adapters.adapter_dune import AdapterDune
        from src.economics_mapping_agent import handle_alerts, recheck_outages

        adapter_params = {
            'api_key' : os.getenv("DUNE_API")
        }
        load_params = {
            'queries': [
                {
                    'name': 'check-for-depreciated-L2-trx',
                    'query_id': 4544157
                }
            ]
        }
        db_connector = DbConnector()
        ad = AdapterDune(adapter_params, db_connector)

        # follow up on earlier 'outage' verdicts (alert query fires only once per stop): resolved -> note, stale -> ping
        try:
            recheck_outages(db_connector, ad)
        except Exception as e:
            print(f"outage recheck failed: {e}")

        df = ad.extract(load_params)

        if df.empty:
            return

        # remove rows which are known false positives e.g. withdrawBond for taiko
        df = df[~((df.l2 == 'taiko') & (df.method == '0xc3daab96'))]

        # only alert for chains with api_deployment_flag PROD/DEV; archived/unlisted chains stay in the mapping but aren't monitored
        from sqlalchemy import text
        with db_connector.engine.connect() as conn:
            alert_chains = {r[0] for r in conn.execute(text(
                "SELECT origin_key FROM sys_main_conf WHERE api_deployment_flag IN ('PROD', 'DEV')"))}
        skipped = sorted(set(df.l2) - alert_chains)
        if skipped:
            print(f"Skipping alerts for chains not in PROD/DEV: {skipped}")
        df = df[df.l2.isin(alert_chains)]

        if df.empty:
            return

        results = handle_alerts(df, db_connector, ad)
        for r in results:
            print(f"{r['origin_key']}: {r.get('outcome')} {r.get('gate_reasons') or ''}")


    run_fact_kpis()
    #run_inscriptions() # paused as of Jan 2025, no one uses inscriptions. Backfilling easily possible if needed.
    check_for_depreciated_L2_trx()
    
    ## Daily sender lists (fact_active_addresses_contract, fact_active_addresses) for MegaETH, Robinhood, Starknet and the native transfer
    ## senders are now filled by metrics_dune_hourly from the hourly AA queries (AdapterDune.load_daily_aa_from_hourly, same definition),
    ## which saves exporting the same addresses twice. The daily tasks are kept for manual reloads/backfills.
    ## Ronin has no hourly AA query and keeps its daily task.

    ## MegaETH tasks
    #run_mega_aa() # replaced by metrics_dune_hourly (see above)
    run_mega_contract_level()
    run_mega_category_level()

    ## Polygon POS tasks: replaced by our own raw data (raw_polygon_pos -> polygon_pos_tx) since 2026-11-17, kept for manual reloads
    #run_polygon_contract_level()
    #run_polygon_category_level()

    ## Robinhood tasks: replaced by our own raw data (raw_robinhood -> robinhood_tx) since 2026-11-18, kept for manual reloads
    #run_robinhood_aa() # replaced by metrics_dune_hourly (see above)
    #run_robinhood_contract_level()
    #run_robinhood_category_level()

    ## ETH app (native transfer senders on MegaETH & Robinhood)
    #run_native_transfer_aa() # replaced by metrics_dune_hourly (see above)

    ## Starknet tasks
    run_starknet_contract_level()
    #run_starknet_aa() # replaced by metrics_dune_hourly (see above)
    
    ## Ronin tasks
    run_ronin_aa()
    
etl()
