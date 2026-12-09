from datetime import datetime, timedelta
from pangres import upsert
from sqlalchemy import text
import sqlalchemy
import pandas as pd
import sys
import getpass
sys_user = getpass.getuser()
sys.path.append(f"/home/{sys_user}/gtp/backend/")

from dotenv import load_dotenv
load_dotenv() 
import os
import json
import time

db_user = os.getenv("DB_USERNAME")
db_passwd = os.getenv("DB_PASSWORD")
db_host = os.getenv("DB_HOST")
db_name = os.getenv("DB_DATABASE")

from jinja2 import Environment, FileSystemLoader, StrictUndefined
if sys_user == 'ubuntu':
        jinja_env = Environment(loader=FileSystemLoader(f'/home/{sys_user}/gtp/backend/src/queries/postgres'), undefined=StrictUndefined)
else:
        jinja_env = Environment(loader=FileSystemLoader('src/queries/postgres'), undefined=StrictUndefined)

class DbConnector:
        @staticmethod
        def _coerce_text(statement):
                return text(statement) if isinstance(statement, str) else statement

        def __init__(self, db_user=db_user, db_passwd=db_passwd, db_host=db_host, db_name=db_name):
            self.url = f"postgresql+psycopg2://{db_user}:{db_passwd}@{db_host}/{db_name}"
            self.uri = f"postgresql://{db_user}:{db_passwd}@{db_host}/{db_name}"
            self.engine = sqlalchemy.create_engine(
                self.url,
                connect_args={
                        "keepalives": 1,
                        "keepalives_idle": 30,
                        "keepalives_interval": 10,
                        "keepalives_count": 5,
                },
                pool_size=20, max_overflow=20
                )
            ## test connection
            try:
                with self.engine.connect() as connection:
                    connection.execute(text("SELECT 1"))
                    print("Database connection successful.")
            except Exception as e:
                print(f"Database connection failed: {e}")
                raise e

        def upsert_table(self, table_name:str, df:pd.DataFrame, if_exists='update'):
                batch_size = 100000
                if df.shape[0] > 0:
                        if df.shape[0] > batch_size:
                                print(f"Batch upload necessary. Total size: {df.shape[0]}")
                                total_length = df.shape[0]
                                batch_start = 0
                                while batch_start < total_length:
                                        batch_end = batch_start + batch_size
                                        upsert(con=self.engine, df=df.iloc[batch_start:batch_end], table_name=table_name, if_row_exists=if_exists, create_table=False)
                                        print("Batch " + str(batch_end))
                                        batch_start = batch_end
                        else:
                                upsert(con=self.engine, df=df, table_name=table_name, if_row_exists=if_exists, create_table=False)
                        return df.shape[0]
                
        def execute_jinja(self, query_name, query_params={}, load_into_df=False):
                query = jinja_env.get_template(query_name).render(query_params)
                #print(f"Executing query {query_name} with params {query_params}. Query: {query}")
                if 'trusted_entities' in query_params.keys():
                        query_params['trusted_entities'] = '... see gtp-dna/oli/trusted_entities.yml'
                if load_into_df:
                        #print(f"Executing query {query_name} with params {query_params} and loading into DataFrame.")
                        return pd.read_sql(text(query), self.engine)
                else:
                        #print(f"Executing query {query_name} with params {query_params}")
                        with self.engine.begin() as connection:
                                connection.execute(text(query))
                return None                
        
        def get_data_from_table(self, table_name: str, filters: dict = None, days: int = None):
                """
                Get data from a specific table with optional filtering by columns and date range.
                
                Args:
                        table_name (str): Name of the table to query
                        filters (dict, optional): Dictionary of column name and value pairs to filter by
                        days (int, optional): Number of days to look back from today
                        
                Returns:
                        pd.DataFrame: DataFrame containing the requested data
                """
                try:
                        # Start building the query
                        query = f"SELECT * FROM {table_name}"
                        
                        # Add WHERE clauses for filters
                        where_clauses = []
                        
                        # Add date range filter if days is specified
                        if days is not None:
                                current_date = datetime.now().date()
                                start_date = current_date - timedelta(days=days)
                                where_clauses.append(f"date >= '{start_date}'")
                        
                        # Add column filters
                        if filters is not None:
                                for column, value in filters.items():
                                        if isinstance(value, list):
                                                # If value is a list, use IN clause
                                                values_str = ', '.join([f"'{v}'" for v in value])
                                                where_clauses.append(f"{column} IN ({values_str})")
                                        else:
                                                # Otherwise use equals
                                                where_clauses.append(f"{column} = '{value}'")
                        
                        # Add WHERE clause to query if we have conditions
                        if where_clauses:
                                query += " WHERE " + " AND ".join(where_clauses)

                        df = pd.read_sql(query, self.engine)
                        
                        # Convert date column to datetime if it exists
                        if 'date' in df.columns:
                                df['date'] = pd.to_datetime(df['date'])
                        
                        return df
                        
                except Exception as e:
                        print(f"Error getting data from {table_name}: {e}")
                        # Return empty DataFrame with proper structure
                        return pd.DataFrame()
                
# ------------------------- additional db functions --------------------------------
        def execute_query(self, query:str, load_df=False):     
                if load_df:
                        #print(f"Executing query and loading into DataFrame: {query}")
                        df = pd.read_sql(self._coerce_text(query), self.engine)
                        return df
                else:   
                        with self.engine.begin() as connection:
                                connection.execute(self._coerce_text(query))
                        return None
                
        def refresh_materialized_view(self, view_name:str):
                exec_string = f"REFRESH MATERIALIZED VIEW {view_name};"
                with self.engine.begin() as connection:
                        connection.execute(text(exec_string))
                print(f"Materialized view {view_name} refreshed.")

        def get_table(self, table_name:str, limit:int=10000):
                exec_string = f"SELECT * FROM {table_name} LIMIT {limit};"
                df = pd.read_sql(text(exec_string), self.engine)
                return df
        
        def delete_all_rows(self, table_name:str): # dangerous function, use with caution!
                exec_string = f"DELETE FROM {table_name};"
                with self.engine.begin() as connection:
                        connection.execute(text(exec_string))
                print(f"All rows deleted from {table_name}.")
        
        def get_last_price_eth(self, origin_key:str, granularity:str='daily'):
                if granularity == 'daily':
                        table_name = 'fact_kpis'
                        granularity_filter = ''
                        order_by_col = 'date'
                elif granularity == 'hourly':
                        table_name = 'fact_kpis_granular'
                        granularity_filter = "AND granularity = 'hourly'"
                        order_by_col = 'timestamp'

                try:
                        query = f"SELECT value FROM {table_name} WHERE origin_key = '{origin_key}' AND metric_key = 'price_eth' {granularity_filter} ORDER BY {order_by_col} DESC LIMIT 1"
                        with self.engine.connect() as connection:
                                result = connection.execute(text(query))
                                latest_price = result.scalar()
                                return latest_price
                except Exception as e:
                        print(f"Error retrieving the latest price in ETH for {origin_key}.")
                        print(e)
                        return None
                
        def get_last_price_usd(self, origin_key:str, granularity:str='daily'):
                if granularity == 'daily':
                        table_name = 'fact_kpis'
                        granularity_filter = ''
                        order_by_col = 'date'
                elif granularity == 'hourly':
                        table_name = 'fact_kpis_granular'
                        granularity_filter = "AND granularity = 'hourly'"
                        order_by_col = 'timestamp'

                try:
                        query = f"SELECT value FROM {table_name} WHERE origin_key = '{origin_key}' AND metric_key = 'price_usd' {granularity_filter} ORDER BY {order_by_col} DESC LIMIT 1"
                        with self.engine.connect() as connection:
                                result = connection.execute(text(query))
                                latest_price = result.scalar()
                                return latest_price
                except Exception as e:
                        print(f"Error retrieving the latest price in USD for {origin_key}.")
                        print(e)
                        return None
                
        def get_stage(self, origin_key:str):
                try:
                        query = f"SELECT l2beat_stage FROM sys_main_conf WHERE origin_key = '{origin_key}' LIMIT 1"
                        with self.engine.connect() as connection:
                                result = connection.execute(text(query))
                                stage = result.scalar()
                                return stage
                except Exception as e:
                        print(f"Error retrieving the stage for {origin_key}.")
                        print(e)
                        return None
                
        def get_stages_dict(self):
                exec_string = "SELECT origin_key, l2beat_stage FROM sys_main_conf WHERE l2beat_stage IS NOT NULL"
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                stages_dict = df.set_index("origin_key").to_dict()["l2beat_stage"]
                return stages_dict
        
        def get_maturity_dict(self):
                exec_string = "SELECT origin_key, maturity FROM sys_main_conf WHERE maturity IS NOT NULL"
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                maturity_dict = df.set_index("origin_key").to_dict()["maturity"]
                return maturity_dict
                
        def get_chain_info(self, origin_key:str, column:str):
                try:
                        query = f"SELECT {column} FROM sys_main_conf WHERE origin_key = '{origin_key}' LIMIT 1"
                        with self.engine.connect() as connection:
                                result = connection.execute(text(query))
                                value = result.scalar()
                                return value
                except Exception as e:
                        print(f"Error retrieving {column} for {origin_key}.")
                        print(e)
                        return None
                
        def get_max_date(self, metric_key:str, origin_key:str):
                exec_string = f"SELECT MAX(date) as val FROM fact_kpis WHERE metric_key = '{metric_key}' AND origin_key = '{origin_key}';"

                with self.engine.connect() as connection:
                        val = connection.execute(text(exec_string)).scalar()
                return val
        
        def get_blockspace_max_date(self, origin_key:str):
                exec_string = text(f"SELECT MAX(date) as val FROM blockspace_fact_contract_level WHERE origin_key = '{origin_key}'")

                with self.engine.connect() as connection:
                        row = connection.execute(exec_string).mappings().first()
                val = row["val"] if row else None
                
                return val

        def get_max_block(self, table_name: str, date: str | None = None) -> int:
                if date is None:
                        exec_string = text(f"SELECT MAX(block_number) AS val FROM {table_name}")
                else:
                        exec_string = text(
                        f"""
                        SELECT MAX(block_number) AS val
                        FROM {table_name}
                        WHERE date_trunc('day', block_timestamp) = '{date}'
                        """
                        )

                with self.engine.connect() as connection:
                        row = connection.execute(exec_string).mappings().first()
                val = row["val"] if row else None

                return 0 if val is None else int(val)
                
        def get_min_block(self, table_name:str, date:str=None):
                if date is None:
                        exec_string = f"SELECT MIN(block_number) as val FROM {table_name};"
                else:
                        exec_string = f"SELECT MIN(block_number) as val FROM {table_name} WHERE date_trunc('day', block_timestamp) = '{date}';"

                with self.engine.connect() as connection:
                        val = connection.execute(text(exec_string)).scalar()
                
                if val is None:
                        return 0
                else:
                        return val
                
        def get_eim_fact(self, metric_key, origin_keys=None, days=7):
                if origin_keys is None or len(origin_keys) == 0:
                        ok_string = ''
                else:
                        ok_string = "AND origin_key in ('" + "', '".join(origin_keys) + "')"

                exec_string = f'''
                        SELECT 
                                date
                                ,origin_key
                                ,value
                        FROM eim_fact
                        WHERE metric_key = '{metric_key}'
                                {ok_string}
                                AND date >= date_trunc('day',now()) - interval '{days} days'
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df

        def get_eth_exported(self, days):
                exec_string = f"""
                        SELECT origin_key, "date", value, split_part(metric_key, '_', 3) AS asset
                        FROM public.eim_fact
                        where metric_key like 'eth_exported_%%'
                        AND date >= date_trunc('day', current_date - interval '{days}' day)
                        """
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_holders_raw_balances(self, days):
                exec_string = f"""
                        SELECT holder_key, "date", value, split_part(metric_key, '_', 2) AS asset
                        FROM public.eim_holders_balance
                        where metric_key like 'balance_%%'
                        AND date >= date_trunc('day', current_date - interval '{days}' day)
                        """
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_holders_with_balances(self):
                exec_string = f"""
                        WITH latest_data AS (
                                SELECT 
                                        holder_key, 
                                        metric_key, 
                                        value,
                                        ROW_NUMBER() OVER (PARTITION BY holder_key, metric_key ORDER BY date DESC) AS rn
                                FROM eim_holders_balance
                                WHERE metric_key IN ('eth_equivalent_balance_eth', 'eth_equivalent_balance_usd')
                        )
                        SELECT 
                                holder_key, 
                                name, 
                                type, 
                                holding_type,
                                SUM(CASE WHEN metric_key = 'eth_equivalent_balance_eth' THEN value END) AS eth_equivalent_balance_eth,
                                SUM(CASE WHEN metric_key = 'eth_equivalent_balance_usd' THEN value END) AS eth_equivalent_balance_usd
                        FROM latest_data
                        LEFT JOIN eim_holders USING (holder_key)
                        WHERE rn = 1
                        GROUP BY 1,2,3,4
                """
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df       

        """
        The get_economics_in_eth function is used to get the economics data on chain level in ETH. The following metrics are calculated:
        - blob_size_bytes: total blob size in bytes (currently sum of celestia and ethereum blob size)
        - costs_blobs_eth: costs for storing blobs in ETH (sum of celestia and ethereum blobs)
        - costs_l1_eth: costs for ethereuem excl blobs (sum of l1 data availability and l1 settlement)
        - rent_paid_eth: total amount of fees that is paid to Ethereum (blobs and l1 data availability and l1 settlement)
        - costs_total_eth: total costs in ETH (sum of all costs of a chain)
        - profit_eth: profit in ETH (fees paid - costs_total_eth)
        """
        def get_economics_in_eth(self, days, exclude_chains, origin_keys = None, incl_profit = True):               
                if exclude_chains is None or len(exclude_chains) == 0:
                        exclude_string = ''
                else:
                        exclude_string = "AND tkd.origin_key not in ('" + "', '".join(exclude_chains) + "')"
                
                if origin_keys is None:
                        ok_string = ''
                else:
                        ok_string = "AND tkd.origin_key in ('" + "', '".join(origin_keys) + "')"
                
                if incl_profit:
                        profit_string = ",SUM(CASE WHEN metric_key = 'fees_paid_eth' THEN value END) - SUM(CASE WHEN metric_key in ('ethereum_blobs_eth', 'celestia_blobs_eth', 'eigenda_blobs_eth', 'cost_l1_raw_eth', 'l1_settlement_custom_eth') THEN value END) AS profit_eth"
                else:
                        profit_string = ''

                exec_string = f'''
                        SELECT 
                                date
                                ,origin_key
                                ,SUM(CASE WHEN metric_key in ('ethereum_blob_size_bytes', 'celestia_blob_size_bytes', 'eigenda_blob_size_bytes') THEN value END) AS blob_size_bytes

                                ,SUM(CASE WHEN metric_key in ('ethereum_blobs_eth', 'celestia_blobs_eth', 'eigenda_blobs_eth') THEN value END) AS costs_blobs_eth
                                ,SUM(CASE WHEN metric_key in ('cost_l1_raw_eth', 'l1_settlement_custom_eth') THEN value END) AS costs_l1_eth
                                ,SUM(CASE WHEN metric_key in ('cost_l1_raw_eth', 'ethereum_blobs_eth') THEN value END) AS rent_paid_eth

                                ,SUM(CASE WHEN metric_key in ('ethereum_blobs_eth', 'celestia_blobs_eth', 'eigenda_blobs_eth', 'cost_l1_raw_eth', 'l1_settlement_custom_eth') THEN value END) AS costs_total_eth
                                {profit_string}
                        FROM fact_kpis tkd
                        WHERE metric_key in ('ethereum_blob_size_bytes', 'eigenda_blob_size_bytes', 'celestia_blob_size_bytes', 'eigenda_blobs_eth', 'celestia_blobs_eth', 'ethereum_blobs_eth', 'cost_l1_raw_eth', 'l1_settlement_custom_eth', 'fees_paid_eth')
                                {exclude_string}
                                {ok_string}
                                AND date >= date_trunc('day',now()) - interval '{days} days'
                                AND date < date_trunc('day', now())
                        GROUP BY 1,2
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_da_metrics_in_eth(self, days, origin_keys = None):
                if origin_keys is None or len(origin_keys) == 0:
                        ok_string = ''
                else:
                        ok_string = "AND tkd.origin_key in ('" + "', '".join(origin_keys) + "')"

                exec_string = f'''
                        SELECT 
                                date
                                ,origin_key
                                ,'da_fees_per_mbyte_eth' as metric_key
                                ,SUM(CASE WHEN metric_key = 'da_fees_eth' THEN value END) / (SUM(CASE WHEN metric_key = 'da_data_posted_bytes' THEN value END)/1024/1024) AS value
                        FROM fact_kpis tkd
                        WHERE metric_key in ('da_data_posted_bytes', 'da_fees_eth')
                                {ok_string}
                                AND date >= date_trunc('day',now()) - interval '{days} days'
                                AND date < date_trunc('day', now())
                        GROUP BY 1,2

                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_fdv_in_usd(self, days, origin_keys = None):               
                if origin_keys is None or len(origin_keys) == 0:
                        ok_string = ''
                else:
                        ok_string = "AND tkd.origin_key in ('" + "', '".join(origin_keys) + "')"

                exec_string = f'''
                        with tmp as (
                                SELECT 
                                        date,
                                        origin_key,
                                        SUM(CASE WHEN metric_key = 'price_usd' THEN value END) AS price_usd,
                                        SUM(CASE WHEN metric_key = 'total_supply' THEN value END) AS total_supply
                                FROM fact_kpis tkd
                                WHERE metric_key = 'price_usd' or metric_key = 'total_supply'
                                        {ok_string}
                                        AND date >= date_trunc('day',now()) - interval '{days} days'
                                GROUP BY 1,2
                        )

                        SELECT
                                date, 
                                origin_key,
                                'fdv_usd' as metric_key,
                                price_usd * total_supply as value 
                        FROM tmp
                        WHERE price_usd > 0 and total_supply > 0
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_values_in_eth(self, metric_keys, days, origin_keys = None): ## also make sure to add new metrics in adapter_sql
                mk_string = "'" + "', '".join(metric_keys) + "'"

                if origin_keys is None or len(origin_keys) == 0:
                        ok_string = ''
                else:
                        ok_string = "AND tkd.origin_key in ('" + "', '".join(origin_keys) + "')"

                print(f"load eth values for : {mk_string} and {origin_keys}")
                exec_string = f'''
                        with eth_price as (
                                SELECT "date", value
                                FROM fact_kpis
                                WHERE metric_key = 'price_usd' and origin_key = 'ethereum'
                        )

                        SELECT 
                                Case tkd.metric_key 
                                        WHEN 'rent_paid_usd' THEN 'rent_paid_eth'
                                        WHEN 'fees_paid_usd' THEN 'fees_paid_eth'
                                        WHEN 'profit_usd' THEN 'profit_eth'
                                        WHEN 'app_fees_usd' THEN 'app_fees_eth'
                                        WHEN 'tvl' THEN 'tvl_eth'
                                        WHEN 'stables_mcap' THEN 'stables_mcap_eth' 
                                        WHEN 'txcosts_median_usd' THEN 'txcosts_median_eth'
                                        WHEN 'fdv_usd' THEN 'fdv_eth'
                                        ELSE 'error'
                                END AS metric_key, 
                                tkd.origin_key,
                                tkd."date", 
                                tkd.value / p.value as value
                        FROM fact_kpis tkd
                        LEFT JOIN eth_price p on tkd."date" = p."date"
                        WHERE tkd.metric_key in ({mk_string})
                                {ok_string}
                                AND tkd.date >= date_trunc('day',now()) - interval '{days} days'
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_values_in_usd(self, metric_keys, days, origin_keys = None): ## also make sure to add new metrics in adapter_sql
                mk_string = "'" + "', '".join(metric_keys) + "'"

                if origin_keys is None or len(origin_keys) == 0:
                        ok_string = ''
                else:
                        ok_string = "AND tkd.origin_key in ('" + "', '".join(origin_keys) + "')"

                print(f"load usd values for : {mk_string} and {origin_keys}")
                exec_string = f'''
                        with eth_price as (
                                SELECT "date", value
                                FROM fact_kpis
                                WHERE metric_key = 'price_usd' and origin_key = 'ethereum'
                        )

                        SELECT 
                                Case tkd.metric_key 
                                        WHEN 'rent_paid_eth' THEN 'rent_paid_usd'
                                        WHEN 'ethereum_blobs_eth' THEN 'ethereum_blobs_usd'
                                        WHEN 'celestia_blobs_eth' THEN 'celestia_blobs_usd'
                                        WHEN 'eigenda_blobs_eth' THEN 'eigenda_blobs_usd'
                                        WHEN 'costs_blobs_eth' THEN 'costs_blobs_usd'
                                        WHEN 'cost_l1_raw_eth' THEN 'cost_l1_raw_usd'
                                        WHEN 'costs_l1_eth' THEN 'costs_l1_usd'
                                        WHEN 'costs_total_eth' THEN 'costs_total_usd'
                                        WHEN 'da_fees_eth' THEN 'da_fees_usd'
                                        WHEN 'fees_paid_eth' THEN 'fees_paid_usd'
                                        WHEN 'fees_paid_base_eth' THEN 'fees_paid_base_usd'
                                        WHEN 'fees_paid_priority_eth' THEN 'fees_paid_priority_usd'
                                        WHEN 'profit_eth' THEN 'profit_usd'
                                        WHEN 'txcosts_median_eth' THEN 'txcosts_median_usd'
                                        WHEN 'da_fees_per_mbyte_eth' THEN 'da_fees_per_mbyte_usd'
                                        ELSE 'error'
                                END AS metric_key, 
                                tkd.origin_key,
                                tkd."date", 
                                tkd.value * p.value as value
                        FROM fact_kpis tkd
                        LEFT JOIN eth_price p on tkd."date" = p."date"
                        WHERE tkd.metric_key in ({mk_string})
                                {ok_string}
                                AND tkd.date < date_trunc('day', NOW()) 
                                AND tkd.date >= date_trunc('day',now()) - interval '{days} days'
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_values_in_usd_hourly(self, metric_keys, days, origin_keys = None): ## also make sure to add new metrics in adapter_sql
                mk_string = "'" + "', '".join(metric_keys) + "'"

                if origin_keys is None or len(origin_keys) == 0:
                        ok_string = ''
                else:
                        ok_string = "AND tkd.origin_key in ('" + "', '".join(origin_keys) + "')"

                print(f"load usd values for : {mk_string} and {origin_keys}")
                exec_string = f'''
                        with eth_price as (
                                SELECT "date", value
                                FROM fact_kpis
                                WHERE metric_key = 'price_usd' and origin_key = 'ethereum'
                        )

                        SELECT 
                                Case tkd.metric_key 
                                        WHEN 'rent_paid_eth' THEN 'rent_paid_usd'
                                        WHEN 'ethereum_blobs_eth' THEN 'ethereum_blobs_usd'
                                        WHEN 'celestia_blobs_eth' THEN 'celestia_blobs_usd'
                                        WHEN 'eigenda_blobs_eth' THEN 'eigenda_blobs_usd'
                                        WHEN 'costs_blobs_eth' THEN 'costs_blobs_usd'
                                        WHEN 'cost_l1_raw_eth' THEN 'cost_l1_raw_usd'
                                        WHEN 'costs_l1_eth' THEN 'costs_l1_usd'
                                        WHEN 'costs_total_eth' THEN 'costs_total_usd'
                                        WHEN 'da_fees_eth' THEN 'da_fees_usd'
                                        WHEN 'fees_paid_eth' THEN 'fees_paid_usd'
                                        WHEN 'fees_paid_base_eth' THEN 'fees_paid_base_usd'
                                        WHEN 'fees_paid_priority_eth' THEN 'fees_paid_priority_usd'
                                        WHEN 'profit_eth' THEN 'profit_usd'
                                        WHEN 'txcosts_median_eth' THEN 'txcosts_median_usd'
                                        WHEN 'da_fees_per_mbyte_eth' THEN 'da_fees_per_mbyte_usd'
                                        ELSE 'error'
                                END AS metric_key, 
                                tkd.origin_key,
                                tkd.timestamp as timestamp, 
                                tkd.value * p.value as value,
                                'hourly' as granularity
                        FROM fact_kpis_granular tkd
                        LEFT JOIN eth_price p on date_trunc('day', tkd.timestamp) = p."date"
                        WHERE tkd.metric_key in ({mk_string})
                                {ok_string}
                                AND tkd.timestamp < date_trunc('hour', NOW()) 
                                AND tkd.timestamp >= date_trunc('hour',now()) - interval '{days} days'
                                AND tkd.granularity = 'hourly'
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_values_in_usd_eim(self, metric_keys, days, origin_keys = None):
                mk_string = "'" + "', '".join(metric_keys) + "'"

                if origin_keys is None or len(origin_keys) == 0:
                        ok_string = ''
                else:
                        ok_string = "AND tkd.origin_key in ('" + "', '".join(origin_keys) + "')"

                print(f"load usd values for : {mk_string} and {origin_keys}")
                exec_string = f'''
                        with eth_price as (
                                SELECT "date", value
                                FROM fact_kpis
                                WHERE metric_key = 'price_usd' and origin_key = 'ethereum'
                        )

                        SELECT 
                                Case tkd.metric_key 
                                        WHEN 'eth_equivalent_exported_eth' THEN 'eth_equivalent_exported_usd'
                                        WHEN 'eth_supply_eth' THEN 'eth_supply_usd'
                                        ELSE 'error'
                                END AS metric_key, 
                                tkd.origin_key,
                                tkd."date", 
                                tkd.value * p.value as value
                        FROM eim_fact tkd
                        LEFT JOIN eth_price p on tkd."date" = p."date"
                        WHERE tkd.metric_key in ({mk_string})
                                {ok_string}
                                AND tkd.date >= date_trunc('day',now()) - interval '{days} days'
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_values_in_usd_eim_holders(self, metric_keys, days, holder_keys = None):
                mk_string = "'" + "', '".join(metric_keys) + "'"

                if holder_keys is None or len(holder_keys) == 0:
                        ok_string = ''
                else:
                        ok_string = "AND tkd.origin_key in ('" + "', '".join(holder_keys) + "')"

                print(f"load usd values for : {mk_string} and {holder_keys}")
                exec_string = f'''
                        with eth_price as (
                                SELECT "date", value
                                FROM fact_kpis
                                WHERE metric_key = 'price_usd' and origin_key = 'ethereum'
                        )

                        SELECT 
                                Case tkd.metric_key 
                                        WHEN 'eth_equivalent_balance_eth' THEN 'eth_equivalent_balance_usd'
                                        ELSE 'error'
                                END AS metric_key, 
                                tkd.holder_key,
                                tkd."date", 
                                tkd.value * p.value as value
                        FROM eim_holders_balance tkd
                        LEFT JOIN eth_price p on tkd."date" = p."date"
                        WHERE tkd.metric_key in ({mk_string})
                                {ok_string}
                                AND tkd.date >= date_trunc('day',now()) - interval '{days} days'
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        """
        Get the inflation rate for ETH. The inflation rate is calculated as the daily change in ETH supply over the past 7 days.       
        """
        def get_eth_issuance_rate(self, days):
                exec_string = f'''
                        WITH rolling_avg AS (
                                SELECT
                                        date,
                                        value,
                                        AVG(value) OVER (ORDER BY date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS rolling_7d_avg
                                FROM
                                        eim_fact
                                WHERE metric_key = 'eth_supply_eth' and origin_key = 'ethereum'
                                        and date >= date_trunc('day',now()) - interval '{days+14} days'
                                ),
                        dod_change AS (
                                SELECT
                                        date,
                                        rolling_7d_avg,
                                        LAG(rolling_7d_avg) OVER (ORDER BY date) AS previous_day_avg
                                FROM
                                        rolling_avg
                        )
                        SELECT
                                date,
                                CASE
                                        WHEN previous_day_avg IS NULL THEN NULL
                                        ELSE (rolling_7d_avg - previous_day_avg) / previous_day_avg
                                END * 365 AS value
                        FROM dod_change
                        WHERE date >= date_trunc('day',now()) - interval '{days} days'

                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
                
        def get_metric_sources(self, metric_id:str, origin_keys:list):
                if len(origin_keys) == 0:
                        exec_string = f'''
                                SELECT DISTINCT source
                                FROM metric_sources
                                WHERE metric_id = '{metric_id}'
                        '''
                else:
                        ok_string = "'" + "', '".join(origin_keys) + "'"
                        exec_string = f'''
                                SELECT DISTINCT source
                                FROM metric_sources
                                WHERE metric_id = '{metric_id}'
                                        AND origin_key in ({ok_string})
                        '''
                        # print (exec_string)
                

                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df['source'].to_list()
        
        ## Unique sender and addresses
        def aggregate_unique_addresses(self, chain:str, days:int, days_end:int=None):

                if days_end is None:
                        days_end_string = "DATE_TRUNC('day', NOW())"
                else:
                        if days_end > days:
                                raise ValueError("days_end must be smaller than days")
                        days_end_string = f"DATE_TRUNC('day', NOW() - INTERVAL '{days_end} days')"

                exec_string = f'''
                        INSERT INTO fact_active_addresses (address, date, origin_key, txcount)
                                SELECT 
                                        from_address as address,
                                        date_trunc('day', block_timestamp) as date,                                                
                                        '{chain}' as origin_key,
                                        count(*) as txcount
                                FROM {chain}_tx
                                WHERE block_timestamp < {days_end_string}
                                        AND block_timestamp >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                        and from_address is not null
                                GROUP BY 1,2,3
                        ON CONFLICT (origin_key, date, address)
                        DO UPDATE SET txcount = EXCLUDED.txcount;
                '''

                with self.engine.connect() as connection:
                        with connection.begin():
                                connection.execute(text(exec_string))
                print(f"Unique addresses for {chain} and {days} days aggregated and loaded into fact_active_addresses.")

                
        
        ## This method aggregates on top of fact_active_addresses and stores memory efficient hll hashes in fact_active_addresses_hll
        def aggregate_unique_addresses_hll(self, chain:str, days:int, days_end:int=None):   
                if days_end is None:
                        days_end_string = "DATE_TRUNC('day', NOW())"
                else:
                        if days_end > days:
                                raise ValueError("days_end must be smaller than days")
                        days_end_string = f"DATE_TRUNC('day', NOW() - INTERVAL '{days_end} days')"

                ## in starknets case go straight to the source (raw tx data) because we don't add it to fact_active_addresses  
                if chain in ['starknet']:    
                        exec_string = f'''
                                INSERT INTO fact_active_addresses_hll (origin_key, date, hll_addresses)
                                        SELECT 
                                                '{chain}' as origin_key,
                                                date_trunc('day', block_timestamp) as date,
                                                hll_add_agg(hll_hash_text(from_address), 17,5,-1,1)        
                                        FROM {chain}_tx
                                        WHERE block_timestamp < {days_end_string}
                                                AND block_timestamp >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                        GROUP BY 1,2
                                ON CONFLICT (origin_key, date)
                                DO UPDATE SET hll_addresses = EXCLUDED.hll_addresses;
                        '''

                else:
                        exec_string = f'''
                                INSERT INTO fact_active_addresses_hll (origin_key, date, hll_addresses) 
                                        select 
                                                origin_key, 
                                                date,
                                                hll_add_agg(hll_hash_bytea(address), 17,5,-1,1)
                                        from fact_active_addresses 
                                        where origin_key = '{chain}' 
                                                and date < {days_end_string}
                                                AND date >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                        group by 1,2
                                ON CONFLICT (origin_key, date)
                                DO UPDATE SET hll_addresses = EXCLUDED.hll_addresses;
                        '''

                with self.engine.connect() as connection:
                        with connection.begin():
                                connection.execute(text(exec_string))
                print(f"HLL hashes for {chain} and {days} days loaded into fact_active_addresses_hll.")

        def aggregate_unique_addresses_contracts_hll(self, chain:str, days:int, days_end:int=None):   
                if days_end is None:
                        days_end_string = "DATE_TRUNC('day', NOW())"
                else:
                        if days_end > days:
                                raise ValueError("days_end must be smaller than days")
                        days_end_string = f"DATE_TRUNC('day', NOW() - INTERVAL '{days_end} days')"
                
                
                if chain in ['megaeth', 'starknet', 'ronin']: # Dune chains (polygon_pos on own raw data since 2026-11-17, robinhood since 2026-11-18)
                        exec_string= f'''
                        INSERT INTO fact_active_addresses_contract_hll (address, origin_key, date, hll_addresses)
                                SELECT 
                                        address,
                                        origin_key,
                                        date,
                                        hll_add_agg(hll_hash_bytea(from_address), 17,5,-1,1)        
                                FROM fact_active_addresses_contract
                                WHERE 
                                        date < {days_end_string}
                                        and date >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                        and origin_key = '{chain}'
                                GROUP BY 1,2,3
                        ON CONFLICT (address, origin_key, date)
                        DO UPDATE SET hll_addresses = EXCLUDED.hll_addresses;
                        '''     
                ## Having clause: not worth it to add addresses that where only called by one from_address (which is the case for 90% of to_addresses)
                else:
                        exec_string = f'''
                                INSERT INTO fact_active_addresses_contract_hll (address, origin_key, date, hll_addresses)
                                        SELECT 
                                                to_address as address,
                                                '{chain}' as origin_key,
                                                date_trunc('day', block_timestamp) as date,
                                                hll_add_agg(hll_hash_bytea(from_address), 17,5,-1,1)        
                                        FROM {chain}_tx
                                        WHERE 
                                                to_address is not null
                                                AND block_timestamp < {days_end_string}
                                                AND block_timestamp >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                        GROUP BY 1,2,3
                                        HAVING COUNT(DISTINCT from_address) > 1
                                ON CONFLICT (address, origin_key, date)
                                DO UPDATE SET hll_addresses = EXCLUDED.hll_addresses;
                        '''

                with self.engine.connect() as connection:
                        with connection.begin():
                                connection.execute(text(exec_string))
                print(f"HLL hashes on contract level for {chain} and {days} days loaded into fact_active_addresses_contract_hll.")

        def aggregate_unique_addresses_contracts_hll_bigquery(
                self,
                chain: str,
                days: int,
                days_end: int = None,
                bq_project: str = "growthepie",
                bq_dataset: str = "gtp_archive",
                bq_table: str = None,
                batch_days: int = 1,
        ):
                """
                Backfill fact_active_addresses_contract_hll from archived raw tx data in BigQuery.

                BigQuery HLL sketches are not binary-compatible with the Postgres hll extension,
                so BigQuery only pre-deduplicates (contract, day, sender). Postgres then builds
                the hll values with hll_hash_bytea/hll_add_agg.
                """
                from google.cloud import bigquery
                from google.oauth2 import service_account
                from psycopg2.extras import execute_values

                if days_end is None:
                        days_end = 0
                if days_end > days:
                        raise ValueError("days_end must be smaller than days")
                if batch_days < 1:
                        raise ValueError("batch_days must be at least 1")
                if not chain.replace("_", "").isalnum():
                        raise ValueError(f"Invalid chain identifier: {chain}")
                if bq_table is None:
                        bq_table = f"{chain}_tx"
                if not bq_table.replace("_", "").isalnum():
                        raise ValueError(f"Invalid BigQuery table identifier: {bq_table}")

                credentials_json = os.getenv("GOOGLE_CREDENTIALS")
                if not credentials_json:
                        raise ValueError("Missing GOOGLE_CREDENTIALS environment variable")
                credentials_info = json.loads(credentials_json)
                credentials = service_account.Credentials.from_service_account_info(credentials_info)
                bq_client = bigquery.Client(credentials=credentials, project=credentials.project_id)

                start_date = (datetime.now() - timedelta(days=days)).date()
                end_date = (datetime.now() - timedelta(days=days_end)).date()

                def coerce_address(value):
                        if value is None:
                                return None
                        if isinstance(value, bytes):
                                return value
                        if isinstance(value, bytearray):
                                return bytes(value)
                        if isinstance(value, memoryview):
                                return value.tobytes()
                        if isinstance(value, str):
                                address = value.lower()
                                if address.startswith("\\x") or address.startswith("0x"):
                                        address = address[2:]
                                return bytes.fromhex(address)
                        raise TypeError(f"Unsupported address type from BigQuery: {type(value)}")

                def format_seconds(seconds):
                        return f"{seconds:.2f}s"

                bq_sql = f"""
                        SELECT
                                to_address AS address,
                                date,
                                from_address
                        FROM `{bq_project}.{bq_dataset}.{bq_table}`
                        WHERE date >= @start_date
                          AND date < @end_date
                          AND to_address IS NOT NULL
                          AND from_address IS NOT NULL
                        GROUP BY 1,2,3
                """

                current_start = start_date
                total_rows = 0
                total_started_at = time.perf_counter()
                while current_start < end_date:
                        batch_started_at = time.perf_counter()
                        current_end = min(current_start + timedelta(days=batch_days), end_date)
                        job_config = bigquery.QueryJobConfig(
                                query_parameters=[
                                        bigquery.ScalarQueryParameter("start_date", "DATE", current_start.isoformat()),
                                        bigquery.ScalarQueryParameter("end_date", "DATE", current_end.isoformat()),
                                ]
                        )
                        print(f"...querying BigQuery {bq_project}.{bq_dataset}.{bq_table} for {chain}: {current_start} to {current_end}...")
                        phase_started_at = time.perf_counter()
                        query_job = bq_client.query(bq_sql, job_config=job_config)
                        result = query_job.result()
                        bq_wait_seconds = time.perf_counter() - phase_started_at

                        phase_started_at = time.perf_counter()
                        df = result.to_dataframe(create_bqstorage_client=False)
                        bq_download_seconds = time.perf_counter() - phase_started_at
                        bytes_processed = query_job.total_bytes_processed or 0
                        print(
                                f"...timing {chain} {current_start}->{current_end}: "
                                f"bq_wait={format_seconds(bq_wait_seconds)}, "
                                f"bq_download={format_seconds(bq_download_seconds)}, "
                                f"bq_rows={len(df)}, "
                                f"bq_bytes={bytes_processed / 1_000_000_000:.2f}GB"
                        )

                        if df.empty:
                                print(f"...no BigQuery contract active address rows for {chain}: {current_start} to {current_end}.")
                                current_start = current_end
                                continue

                        phase_started_at = time.perf_counter()
                        df["address"] = df["address"].apply(coerce_address)
                        df["from_address"] = df["from_address"].apply(coerce_address)
                        df["date"] = df["date"].apply(pd.to_datetime).dt.date
                        df = df.dropna(subset=["address", "from_address", "date"])
                        convert_seconds = time.perf_counter() - phase_started_at

                        phase_started_at = time.perf_counter()
                        records = list(df[["address", "date", "from_address"]].itertuples(index=False, name=None))
                        records_seconds = time.perf_counter() - phase_started_at

                        create_seconds = 0
                        insert_seconds = 0
                        hll_seconds = 0

                        raw_connection = self.engine.raw_connection()
                        try:
                                with raw_connection.cursor() as cursor:
                                        phase_started_at = time.perf_counter()
                                        cursor.execute("""
                                                CREATE TEMP TABLE tmp_contract_hll_bq (
                                                        address bytea NOT NULL,
                                                        date date NOT NULL,
                                                        from_address bytea NOT NULL
                                                ) ON COMMIT DROP;
                                        """)
                                        create_seconds = time.perf_counter() - phase_started_at

                                        phase_started_at = time.perf_counter()
                                        if records:
                                                execute_values(
                                                        cursor,
                                                        """
                                                        INSERT INTO tmp_contract_hll_bq (address, date, from_address)
                                                        VALUES %s
                                                        """,
                                                        records,
                                                        page_size=10000,
                                                )
                                        insert_seconds = time.perf_counter() - phase_started_at

                                        phase_started_at = time.perf_counter()
                                        cursor.execute(f"""
                                                INSERT INTO fact_active_addresses_contract_hll (address, origin_key, date, hll_addresses)
                                                        SELECT
                                                                address,
                                                                '{chain}' AS origin_key,
                                                                date,
                                                                hll_add_agg(hll_hash_bytea(from_address), 17,5,-1,1)
                                                        FROM tmp_contract_hll_bq
                                                        GROUP BY 1,2,3
                                                        HAVING COUNT(DISTINCT from_address) > 1
                                                ON CONFLICT (address, origin_key, date)
                                                DO UPDATE SET hll_addresses = EXCLUDED.hll_addresses;
                                        """)
                                        hll_seconds = time.perf_counter() - phase_started_at
                                raw_connection.commit()
                        except Exception:
                                raw_connection.rollback()
                                raise
                        finally:
                                raw_connection.close()

                        total_rows += len(df)
                        batch_seconds = time.perf_counter() - batch_started_at
                        print(
                                f"...timing {chain} {current_start}->{current_end}: "
                                f"convert={format_seconds(convert_seconds)}, "
                                f"records={format_seconds(records_seconds)}, "
                                f"pg_create={format_seconds(create_seconds)}, "
                                f"pg_insert={format_seconds(insert_seconds)}, "
                                f"pg_hll_upsert={format_seconds(hll_seconds)}, "
                                f"total={format_seconds(batch_seconds)}"
                        )
                        print(f"...loaded HLL batch for {chain}: {current_start} to {current_end}. BigQuery rows staged: {len(df)}.")
                        current_start = current_end

                print(f"HLL hashes on contract level for {chain} and {days} days loaded from BigQuery archive into fact_active_addresses_contract_hll. Total staged rows: {total_rows}. Total time: {format_seconds(time.perf_counter() - total_started_at)}.")
               
        def aggregate_unique_addresses_contracts_hll_hourly(self, chain:str, hours:int, hours_end:int=None):   
                if hours_end is None:
                        hours_end_string = "DATE_TRUNC('hour', NOW())"
                else:
                        if hours_end > hours:
                                raise ValueError("hours_end must be smaller than days * 24")
                        hours_end_string = f"DATE_TRUNC('hour', NOW() - INTERVAL '{hours_end} hours')"
                
                
                if chain in ['megaeth', 'starknet', 'ronin']: # Dune chains (polygon_pos on own raw data since 2026-11-17, robinhood since 2026-11-18)
                        exec_string= f'''
                        INSERT INTO fact_active_addresses_contract_hourly_hll (address, origin_key, hour, hll_addresses)
                                SELECT 
                                        address,
                                        origin_key,
                                        hour,
                                        hll_add_agg(hll_hash_bytea(from_address), 17,5,-1,1)        
                                FROM fact_active_addresses_contract_hourly
                                WHERE 
                                        hour < {hours_end_string}
                                        and hour >= DATE_TRUNC('hour', NOW() - INTERVAL '{hours} hours')
                                        and origin_key = '{chain}'
                                GROUP BY 1,2,3
                        ON CONFLICT (address, origin_key, hour)
                        DO UPDATE SET hll_addresses = EXCLUDED.hll_addresses;
                        '''     
                ## Having clause: not worth it to add addresses that where only called by one from_address (which is the case for 90% of to_addresses)
                else:
                        exec_string = f'''
                                INSERT INTO fact_active_addresses_contract_hourly_hll (address, origin_key, hour, hll_addresses)
                                        SELECT 
                                                to_address as address,
                                                '{chain}' as origin_key,
                                                date_trunc('hour', block_timestamp) as hour,
                                                hll_add_agg(hll_hash_bytea(from_address), 17,5,-1,1)        
                                        FROM {chain}_tx
                                        WHERE 
                                                to_address is not null
                                                AND block_timestamp < {hours_end_string}
                                                AND block_timestamp >= DATE_TRUNC('hour', NOW() - INTERVAL '{hours} hours')
                                        GROUP BY 1,2,3
                                        HAVING COUNT(DISTINCT from_address) > 1
                                ON CONFLICT (address, origin_key, hour)
                                DO UPDATE SET hll_addresses = EXCLUDED.hll_addresses;
                        '''

                with self.engine.connect() as connection:
                        with connection.begin():
                                connection.execute(text(exec_string))
                print(f"HLL hashes on contract level for {chain} and {hours} hours loaded into fact_active_addresses_contract_hourly_hll.")

        ## Blockspace queries
        # This function is used to get aggregate the blockspace data on contract level for a specific chain. The data will be loaded into fact_contract_level table
        # it only aggregates transactions that are NOT native transfers, system transactionsm contract creations, or inscriptions. These are aggregated separately and output is stored directly in the fact_sub_category_level table
        def get_blockspace_contracts(self, chain, days):
                ## Mantle and Metis store fees in own tokens: hence different logic for gas_fees_eth and gas_fees_usd
                if chain in ['mantle', 'metis', 'celo', 'polygon_pos']: # custom gas token chains (fees converted to ETH)
                        additional_cte = f"""
                                , token_price AS (
                                        SELECT "date", value
                                        FROM public.fact_kpis
                                        WHERE origin_key = '{chain}' and metric_key = 'price_usd'
                                )
                        """
                        tx_fee_eth_string = 'tx_fee * mp.value / p.value'
                        tx_fee_usd_string = 'tx_fee * mp.value'                        
                        additional_join = """LEFT JOIN token_price mp on date_trunc('day', tx.block_timestamp) = mp."date" """
                else:
                        additional_cte = ''
                        tx_fee_eth_string = 'tx_fee'
                        tx_fee_usd_string = 'tx_fee * p.value'                       
                        additional_join = ''

                exec_string = f'''
                        with eth_price as (
                                SELECT "date", value
                                FROM fact_kpis
                                WHERE metric_key = 'price_usd' and origin_key = 'ethereum'
                        )

                        {additional_cte}
                        
                        INSERT INTO blockspace_fact_contract_level (address, date, gas_fees_eth, gas_fees_usd, txcount, daa, origin_key, success_rate, median_tx_fee)
                                select
                                        to_address as address,
                                        date_trunc('day', block_timestamp) as date,
                                        sum({tx_fee_eth_string}) as gas_fees_eth,
                                        sum({tx_fee_usd_string}) as gas_fees_usd,
                                        count(*) as txcount,
                                        count(distinct from_address) as daa,
                                        '{chain}' as origin_key,
                                        sum(status)*1.0/count(*) as success_rate,
                                        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY tx_fee) AS median_tx_fee
                                from {chain}_tx tx 
                                LEFT JOIN eth_price p on date_trunc('day', tx.block_timestamp) = p."date"
                                {additional_join}
                                where block_timestamp < DATE_TRUNC('day', NOW())
                                        and block_timestamp >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                        and empty_input = false -- we don't have to store addresses that received native transfers
                                        and tx_fee > 0 -- no point in counting txs with 0 fees (most likely system tx)
                                        and to_address <> '' 
                                        and to_address is not null -- filter out contract creations arbitrum, optimism
                                        and to_address <> '\\x0000000000000000000000000000000000008006' -- filter out contract creations zksync
                                        and to_address <> 'None' -- filter out zora and pgn contract creation
                                        and not (from_address = to_address and empty_input = false) -- filter out inscriptions (step 1: from_address = to_address + empty_input = false)
                                        and not (to_address in (select distinct address from inscription_addresses) and empty_input = false) -- filter out inscriptions (step 2: to_address in inscription_addresses + empty_input = false)
                                group by 1,2
                                having count(*) > 1
                        ON CONFLICT (origin_key, date, address)
                        DO UPDATE SET
                                txcount = EXCLUDED.txcount,
                                daa = EXCLUDED.daa,
                                gas_fees_eth = EXCLUDED.gas_fees_eth,
                                gas_fees_usd = EXCLUDED.gas_fees_usd,
                                success_rate = EXCLUDED.success_rate,
                                median_tx_fee = EXCLUDED.median_tx_fee;
                '''
                # df = pd.read_sql(exec_string, self.engine.connect())
                # return df

                with self.engine.connect() as connection:
                        with connection.begin():
                                connection.execute(text(exec_string))
                print(f"...data inserted successfully for {chain} and {days}.")
                
        def get_blockspace_contracts_hourly(self, chain, hours):
                ## Mantle and Metis store fees in own tokens: hence different logic for gas_fees_eth and gas_fees_usd
                if chain in ['mantle', 'metis', 'celo', 'polygon_pos']: # custom gas token chains (fees converted to ETH)
                        additional_cte = f"""
                                , token_price AS (
                                        SELECT "date", value
                                        FROM public.fact_kpis
                                        WHERE origin_key = '{chain}' and metric_key = 'price_usd'
                                )
                        """
                        tx_fee_eth_string = 'tx_fee * mp.value / p.value'
                        tx_fee_usd_string = 'tx_fee * mp.value'                        
                        additional_join = """LEFT JOIN token_price mp on date_trunc('day', tx.block_timestamp) = mp."date" """
                else:
                        additional_cte = ''
                        tx_fee_eth_string = 'tx_fee'
                        tx_fee_usd_string = 'tx_fee * p.value'                       
                        additional_join = ''

                exec_string = f'''
                        with eth_price as (
                                SELECT "date", value
                                FROM fact_kpis
                                WHERE metric_key = 'price_usd' and origin_key = 'ethereum'
                        )

                        {additional_cte}
                        
                        INSERT INTO blockspace_fact_contract_level_hourly (address, hour, gas_fees_eth, gas_fees_usd, txcount, daa, origin_key, success_rate, median_tx_fee, gas_used)
                                select
                                        to_address as address,
                                        date_trunc('hour', block_timestamp) as hour,
                                        sum({tx_fee_eth_string}) as gas_fees_eth,
                                        sum({tx_fee_usd_string}) as gas_fees_usd,
                                        count(*) as txcount,
                                        count(distinct from_address) as daa,
                                        '{chain}' as origin_key,
                                        sum(status)*1.0/count(*) as success_rate,
                                        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY tx_fee) AS median_tx_fee,
                                        sum(gas_used) as gas_used
                                from {chain}_tx tx 
                                LEFT JOIN eth_price p on date_trunc('day', tx.block_timestamp) = p."date"
                                {additional_join}
                                where block_timestamp < DATE_TRUNC('hour', NOW())
                                        and block_timestamp >= DATE_TRUNC('hour', NOW() - INTERVAL '{hours} hours')
                                        and empty_input = false -- we don't have to store addresses that received native transfers
                                        and tx_fee > 0 -- no point in counting txs with 0 fees (most likely system tx)
                                        and to_address <> '' 
                                        and to_address is not null -- filter out contract creations arbitrum, optimism
                                        and to_address <> '\\x0000000000000000000000000000000000008006' -- filter out contract creations zksync
                                        and to_address <> 'None' -- filter out zora and pgn contract creation
                                group by 1,2
                                having count(*) > 1
                        ON CONFLICT (origin_key, hour, address)
                        DO UPDATE SET
                                txcount = EXCLUDED.txcount,
                                daa = EXCLUDED.daa,
                                gas_fees_eth = EXCLUDED.gas_fees_eth,
                                gas_fees_usd = EXCLUDED.gas_fees_usd,
                                success_rate = EXCLUDED.success_rate,
                                median_tx_fee = EXCLUDED.median_tx_fee,
                                gas_used = EXCLUDED.gas_used;
                '''
                # df = pd.read_sql(exec_string, self.engine.connect())
                # return df

                with self.engine.connect() as connection:
                        with connection.begin():
                                connection.execute(text(exec_string))
                print(f"...data inserted successfully for {chain} and {hours} hours.")
        
        # This function is used to get the native_transfer daily aggregate per chain. The data will be loaded into fact_sub_category_level table        
        def get_blockspace_native_transfers(self, chain, days):
                ## Mantle and Metis store fees in own tokens: hence different logic for gas_fees_eth and gas_fees_usd
                if chain in ['mantle', 'metis', 'celo', 'polygon_pos']: # custom gas token chains (fees converted to ETH)
                        additional_cte = f"""
                                , token_price AS (
                                        SELECT "date", value
                                        FROM public.fact_kpis
                                        WHERE origin_key = '{chain}' and metric_key = 'price_usd'
                                )
                        """
                        tx_fee_eth_string = 'tx_fee * mp.value / p.value'
                        tx_fee_usd_string = 'tx_fee * mp.value'                        
                        additional_join = """LEFT JOIN token_price mp on date_trunc('day', tx.block_timestamp) = mp."date" """
                else:
                        additional_cte = ''
                        tx_fee_eth_string = 'tx_fee'
                        tx_fee_usd_string = 'tx_fee * p.value'                        
                        additional_join = ''


                ## native transfers: all transactions that have no input data
                exec_string = f'''
                        with eth_price as (
                                SELECT "date", value
                                FROM fact_kpis
                                WHERE metric_key = 'price_usd' and origin_key = 'ethereum'
                        )
                        {additional_cte}

                        SELECT 
                                date_trunc('day', block_timestamp) as date,
                                'native_transfer' as category_id,
                                '{chain}' as origin_key,
                                sum({tx_fee_eth_string}) as gas_fees_eth,
                                sum({tx_fee_usd_string}) as gas_fees_usd,
                                count(*) as txcount,
                                count(distinct from_address) as daa,
                                sum(status)*1.0/count(*) as success_rate -- used by the 'eth' app in vw_apps_contract_level_materialized
                        FROM {chain}_tx tx
                        LEFT JOIN eth_price p on date_trunc('day', tx.block_timestamp) = p."date"
                        {additional_join}
                        where block_timestamp < DATE_TRUNC('day', NOW())
                                and block_timestamp >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                and empty_input = true
                        group by 1
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
         # This function is used to get the inscriptions per chain. The data will be loaded into fact_sub_category_level table        
        def get_blockspace_inscriptions(self, chain, days):
                ## Mantle and Metis stores fees in own token: hence different logic for gas_fees_eth and gas_fees_usd
                if chain in ['mantle', 'metis', 'celo', 'polygon_pos']: # custom gas token chains (fees converted to ETH)
                        additional_cte = f"""
                                , token_price AS (
                                        SELECT "date", value
                                        FROM public.fact_kpis
                                        WHERE origin_key = '{chain}' and metric_key = 'price_usd'
                                )
                        """
                        tx_fee_eth_string = 'tx_fee * mp.value / p.value'
                        tx_fee_usd_string = 'tx_fee * mp.value'                        
                        additional_join = """LEFT JOIN token_price mp on date_trunc('day', tx.block_timestamp) = mp."date" """
                else:
                        additional_cte = ''
                        tx_fee_eth_string = 'tx_fee'
                        tx_fee_usd_string = 'tx_fee * p.value'                        
                        additional_join = ''


                ## native transfers: all transactions that have no input data
                exec_string = f'''
                        with eth_price as (
                                SELECT "date", value
                                FROM fact_kpis
                                WHERE metric_key = 'price_usd' and origin_key = 'ethereum'
                        )
                        {additional_cte}

                        SELECT 
                                date_trunc('day', block_timestamp) as date,
                                'inscriptions' as category_id,
                                '{chain}' as origin_key,
                                sum({tx_fee_eth_string}) as gas_fees_eth,
                                sum({tx_fee_usd_string}) as gas_fees_usd,
                                count(*) as txcount,
                                count(distinct from_address) as daa
                        FROM {chain}_tx tx 
                        LEFT JOIN eth_price p on date_trunc('day', tx.block_timestamp) = p."date"
                        {additional_join}
                        where block_timestamp < DATE_TRUNC('day', NOW())
                                and block_timestamp >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                and tx_fee > 0
                                and (
                                        (from_address = to_address and empty_input = false)
                                        or 
                                        (to_address in (select distinct address from inscription_addresses) and empty_input = false)
                                )
                        group by 1
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        # This function is used to get the contract_deployment daily aggregate per chain. The data will be loaded into fact_sub_category_level table
        def get_blockspace_contract_deplyments(self, chain, days):
                ## Mantle and Metis store fees in own token: hence different logic for gas_fees_eth and gas_fees_usd
                if chain in ['mantle', 'metis', 'celo', 'polygon_pos']: # custom gas token chains (fees converted to ETH)
                        additional_cte = f"""
                                , token_price AS (
                                        SELECT "date", value
                                        FROM public.fact_kpis
                                        WHERE origin_key = '{chain}' and metric_key = 'price_usd'
                                )
                        """
                        tx_fee_eth_string = 'tx_fee * mp.value / p.value'
                        tx_fee_usd_string = 'tx_fee * mp.value'                        
                        additional_join = """LEFT JOIN token_price mp on date_trunc('day', tx.block_timestamp) = mp."date" """
                else:
                        additional_cte = ''
                        tx_fee_eth_string = 'tx_fee'
                        tx_fee_usd_string = 'tx_fee * p.value'                        
                        additional_join = ''

                if chain == 'zksync_era':
                        filter_string = "and to_address = '\\x0000000000000000000000000000000000008006'"
                elif chain == 'polygon_zkevm':
                        filter_string = "and receipt_contract_address is not null"
                else:
                        filter_string = "and (to_address = '' or to_address is null)"

                exec_string = f'''
                        with eth_price as (
                                SELECT "date", value
                                FROM fact_kpis
                                WHERE metric_key = 'price_usd' and origin_key = 'ethereum'
                        )
                        {additional_cte}

                        SELECT 
                                date_trunc('day', block_timestamp) as date,
                                'contract_deployment' as category_id,
                                '{chain}' as origin_key,
                                sum({tx_fee_eth_string}) as gas_fees_eth,
                                sum({tx_fee_usd_string}) as gas_fees_usd,
                                count(*) as txcount,
                                count(distinct from_address) as daa
                        FROM {chain}_tx tx 
                        LEFT JOIN eth_price p on date_trunc('day', tx.block_timestamp) = p."date"
                        {additional_join}
                        where block_timestamp < DATE_TRUNC('day', NOW())
                                and block_timestamp >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                {filter_string}
                        group by 1
                '''
                #print(exec_string)
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        # This function is used to get the total blockspace fees per day for a specific chain. The data will be loaded into fact_sub_category_level table.
        def get_blockspace_total(self, chain, days):
                ## Mantle and Metis store fees in own tokens: hence different logic for gas_fees_eth and gas_fees_usd
                if chain in ['mantle', 'metis', 'celo', 'polygon_pos']: # custom gas token chains (fees converted to ETH)
                        additional_cte = f"""
                                , token_price AS (
                                        SELECT "date", value
                                        FROM public.fact_kpis
                                        WHERE origin_key = '{chain}' and metric_key = 'price_usd'
                                )
                        """
                        tx_fee_eth_string = 'tx_fee * mp.value / p.value'
                        tx_fee_usd_string = 'tx_fee * mp.value'                        
                        additional_join = """LEFT JOIN token_price mp on date_trunc('day', tx.block_timestamp) = mp."date" """
                else:
                        additional_cte = ''
                        tx_fee_eth_string = 'tx_fee'
                        tx_fee_usd_string = 'tx_fee * p.value'                        
                        additional_join = ''

                exec_string = f'''
                        with eth_price as (
                                SELECT "date", value
                                FROM fact_kpis
                                WHERE metric_key = 'price_usd' and origin_key = 'ethereum'
                        )
                        {additional_cte}

                        select 
                                date_trunc('day', block_timestamp) as date,
                                'total_usage' as category_id,
                                '{chain}' as origin_key,
                                sum({tx_fee_eth_string}) as gas_fees_eth,
                                sum({tx_fee_usd_string}) as gas_fees_usd, 
                                count(*) as txcount,
                                count(distinct from_address) as daa
                        from {chain}_tx tx
                        left join eth_price p on date_trunc('day', tx.block_timestamp) = p."date"
                        {additional_join}
                        where block_timestamp < DATE_TRUNC('day', NOW())
                                and block_timestamp >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                and tx_fee > 0 -- no point in counting txs with 0 fees (most likely system tx)
                        group by 1
                        '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_blockspace_total_starknet(self, days):
                exec_string = f'''
                        SELECT 
                                "date", 
                                'total_usage' as category_id,
                                'starknet' as origin_key,
                                sum(gas_fees_eth) as gas_fees_eth,
                                sum(gas_fees_usd) as gas_fees_usd, 
                                sum(txcount) as txcount,
                                sum(daa) as daa
                        FROM public.blockspace_fact_contract_level
                        where origin_key = 'starknet'
                                and "date" < DATE_TRUNC('day', NOW())
                                and "date" >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                        group by 1
                        '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        # This function is used to aggregate the blockspace data from contract_level, map it to categories, and then it will be loaded into the sub_category level table. The data will be loaded into fact_sub_category_level table
        def get_blockspace_sub_categories(self, chain, days):
                exec_string = f'''
                        SELECT 
                                lower(bl.usage_category) as category_id,
                                '{chain}' as origin_key,
                                date,
                                sum(gas_fees_eth) as gas_fees_eth,
                                sum(gas_fees_usd) as gas_fees_usd,
                                sum(txcount) as txcount,
                                sum(daa) as daa
                        FROM public.blockspace_fact_contract_level cl
                        inner join vw_oli_label_pool_gold_pivoted_cross_chain_v1 bl on cl.address = bl.address and cl.origin_key = bl.origin_key
                        inner join vw_oli_category_mapping oli on oli.category_id = bl.usage_category
                        where date < DATE_TRUNC('day', NOW())
                                and date >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                and cl.origin_key = '{chain}'
                                and bl.usage_category is not null
                                and bl.usage_category <> 'contract_deployment'
                        group by 1,2,3
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        # This function is used to calculate the unlabeled blockspace data for a specific chain. The data will be loaded into fact_sub_category_level table
        def get_blockspace_unlabeled(self, chain, days):
                exec_string = f'''
                        with labeled_usage as (
                                SELECT 
                                        date,
                                        sum(gas_fees_eth) as gas_fees_eth,
                                        sum(gas_fees_usd) as gas_fees_usd,
                                        sum(txcount) as txcount
                                FROM public.blockspace_fact_category_level
                                where date < DATE_TRUNC('day', NOW())
                                        and date >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                        and origin_key = '{chain}'
                                        and category_id <> 'unlabeled' and category_id <> 'total_usage'
                                group by 1
                        ),
                        total_usage as (
                                SELECT 
                                        date,
                                        sum(gas_fees_eth) as gas_fees_eth,
                                        sum(gas_fees_usd) as gas_fees_usd,
                                        sum(txcount) as txcount
                                FROM public.blockspace_fact_category_level
                                where date < DATE_TRUNC('day', NOW())
                                        and date >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                        and origin_key = '{chain}'
                                        and category_id = 'total_usage'
                                group by 1
                        )

                        select 
                                t.date,
                                'unlabeled' as category_id,
                                '{chain}' as origin_key,
                                -- clamped at 0: total and labeled can come from different sources (e.g. Dune chains), so labeled can slightly exceed total
                                greatest(t.gas_fees_eth - coalesce(l.gas_fees_eth, 0), 0) as gas_fees_eth,
                                greatest(t.gas_fees_usd - coalesce(l.gas_fees_usd, 0), 0) as gas_fees_usd,
                                greatest(t.txcount - coalesce(l.txcount, 0), 0) as txcount
                        from total_usage t
                        left join labeled_usage l on t.date = l.date
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        
        """
        function for the blockspace overview json and the single chain blockspace jsons
        it returns the top 100 contracts by gas fees for the given main category
        and the top 20 contracts by gas fees, by txcount and by stablecoin balance for each chain in the main category

        stables_balance_usd/eth = stablecoin balance of the contract on the latest measured day of its chain (point-in-time,
        the same for every timeframe; same source and pricing as vw_stables_balance_apps_materialized).
        0 if the contract holds no stablecoins, null for chains without stablecoin balance tracking.
        """
        def get_contracts_overview(self, main_category, days, origin_keys, contract_limit=100):

                date_string = f"and date >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')" if days != 'max' else ''
                origin_keys_string = "','".join(origin_keys)

                if main_category.lower() != 'unlabeled':
                        main_category_string = f"and bcm.main_category_id = lower('{main_category}')" 
                        sub_main_string = """
                                bl.usage_category as sub_category_key,
                                bcm.category_name as sub_category_name,
                                bcm.main_category_id as main_category_key,
                                bcm.main_category_name,
                        """
                else:
                        main_category_string = 'and bcm.main_category_id is null'
                        sub_main_string = """
                                'unlabeled' as sub_category_key,
                                'Unlabeled' as sub_category_name,
                                'unlabeled' as main_category_key,
                                'Unlabeled' as main_category_name,
                        """       

                exec_string = f'''
                        with contracts_activity as (
                                SELECT
                                        cl.address,
                                        cl.origin_key,
                                        UPPER(LEFT(bl.contract_name , 1)) || SUBSTRING(bl.contract_name FROM 2) as contract_name,
                                        oss.display_name as project_name,
                                        {sub_main_string}
                                        sum(gas_fees_eth) as gas_fees_eth,
                                        sum(gas_fees_usd) as gas_fees_usd,
                                        sum(txcount) as txcount,
                                        round(avg(daa)) as daa
                                FROM public.blockspace_fact_contract_level cl
                                left join vw_oli_label_pool_gold_pivoted_cross_chain_v1 bl on cl.address = bl.address and cl.origin_key = bl.origin_key
                                left join vw_oli_category_mapping bcm on lower(bl.usage_category) = lower(bcm.category_id)
                                left join oli_oss_directory oss on bl.owner_project = oss.name
                                where 
                                        date < DATE_TRUNC('day', NOW())
                                        {date_string}
                                        {main_category_string}
                                        and cl.origin_key IN ('{origin_keys_string}')
                                group by 1,2,3,4,5,6,7,8
                                ),

                        -- latest measured stablecoin balance day per chain (chains without tracking have no row)
                        stables_latest as MATERIALIZED (
                                SELECT origin_key, MAX("date") AS "date"
                                FROM vw_stables_balance_categories_materialized
                                WHERE "date" < DATE_TRUNC('day', NOW())
                                        and origin_key IN ('{origin_keys_string}')
                                GROUP BY 1
                                ),

                        -- stablecoin prices on that day (same as vw_stables_balance_apps_materialized)
                        stables_prices as (
                                SELECT DISTINCT ON (m."date", m.origin_key, m.token_id)
                                        m."date",
                                        m.origin_key,
                                        m.token_id,
                                        m.value_usd / NULLIF(m.value, 0)::double precision AS price_usd
                                FROM vw_fact_stables_mcap_v2 m
                                JOIN stables_latest sl ON sl.origin_key = m.origin_key AND sl."date" = m."date"
                                WHERE m.metric_key IN ('total_supply', 'track_on_l1')
                                        and m.value > 0
                                ORDER BY m."date", m.origin_key, m.token_id, m.metric_key
                                ),

                        -- stablecoin balance (usd and eth at that day's eth price) per address on the latest day
                        contract_stables as MATERIALIZED (
                                SELECT
                                        b.address,
                                        b.origin_key,
                                        SUM(b.balance::double precision * COALESCE(p.price_usd, CASE WHEN s.fiat = 'usd' THEN 1 END)) AS usd,
                                        SUM(b.balance::double precision * COALESCE(p.price_usd, CASE WHEN s.fiat = 'usd' THEN 1 END)) / MAX(e.value) AS eth
                                FROM fact_stables_balances b
                                JOIN stables_latest sl ON sl.origin_key = b.origin_key AND sl."date" = b."date"
                                LEFT JOIN sys_stables_v2 s ON s.token_id = b.token_id
                                LEFT JOIN stables_prices p ON p."date" = b."date" AND p.origin_key = b.origin_key AND p.token_id = b.token_id
                                LEFT JOIN fact_kpis e ON e."date" = b."date" AND e.metric_key = 'price_usd' AND e.origin_key = 'ethereum' AND e.value > 0
                                GROUP BY 1,2
                                ),

                        top_contracts as (
                                SELECT
                                        t.*,
                                        CASE WHEN sl.origin_key IS NOT NULL THEN COALESCE(cs.usd, 0) END AS stables_balance_usd,
                                        CASE WHEN sl.origin_key IS NOT NULL THEN COALESCE(cs.eth, 0) END AS stables_balance_eth
                                FROM contracts_activity t
                                LEFT JOIN contract_stables cs ON cs.address = t.address AND cs.origin_key = t.origin_key
                                LEFT JOIN stables_latest sl ON sl.origin_key = t.origin_key
                                ),

                        top_contracts_main_category_and_origin_key_by_gas as (
                                SELECT
                                        address,origin_key,contract_name,project_name,sub_category_key,sub_category_name,main_category_key,main_category_name,gas_fees_eth,gas_fees_usd,txcount,daa,stables_balance_usd,stables_balance_eth
                                FROM (
                                        SELECT
                                                ROW_NUMBER() OVER (PARTITION BY main_category_key, origin_key ORDER BY gas_fees_eth desc) AS r,
                                                t.*
                                        FROM top_contracts t) x
                                WHERE x.r <= 20
                                ),

                        top_contracts_main_category_and_origin_key_by_txcount as (
                                SELECT
                                        address,origin_key,contract_name,project_name,sub_category_key,sub_category_name,main_category_key,main_category_name,gas_fees_eth,gas_fees_usd,txcount,daa,stables_balance_usd,stables_balance_eth
                                FROM (
                                        SELECT
                                                ROW_NUMBER() OVER (PARTITION BY main_category_key, origin_key ORDER BY txcount desc) AS r,
                                                t.*
                                        FROM top_contracts t) x
                                WHERE x.r <= 20
                                ),

                        -- contracts that hold a lot of stablecoins but send few transactions (vaults, bridges, treasuries)
                        top_contracts_main_category_and_origin_key_by_stables as (
                                SELECT
                                        address,origin_key,contract_name,project_name,sub_category_key,sub_category_name,main_category_key,main_category_name,gas_fees_eth,gas_fees_usd,txcount,daa,stables_balance_usd,stables_balance_eth
                                FROM (
                                        SELECT
                                                ROW_NUMBER() OVER (PARTITION BY main_category_key, origin_key ORDER BY stables_balance_usd desc) AS r,
                                                t.*
                                        FROM top_contracts t
                                        WHERE t.stables_balance_usd > 0) x
                                WHERE x.r <= 20
                                )

                        select * from (select * from top_contracts order by gas_fees_eth desc limit {contract_limit}) a
                        union
                        select * from top_contracts_main_category_and_origin_key_by_gas
                        union
                        select * from top_contracts_main_category_and_origin_key_by_txcount
                        union
                        select * from top_contracts_main_category_and_origin_key_by_stables
                '''
                # print(main_category)
                # print(exec_string)
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        

        """
        This function is used to get the top contracts by category for the landing page's top 6 contracts section and the single chain hottest contract.
        It returns the top 6 contracts by gas fees for all categories and also returns the change in the top_by metric for the given contract and time period.
        top_by: gas or txcount
        days: 1, 7, 30, 90, 180, 365
        """
        def get_top_contracts_for_all_chains_with_change(self, top_by, days, origin_keys, limit=6):
                if top_by == 'gas':
                        top_by_string = 'gas_fees_eth'
                elif top_by == 'txcount':
                        top_by_string = 'txcount'
                elif top_by == 'daa':
                        top_by_string = 'daa'


                exec_string = f'''
                        -- get top 6 contracts by gas fees for all chains for the given time period
                        with top_contracts as (
                                SELECT
                                        cl.address,
                                        cl.origin_key,
                                        UPPER(LEFT(bl.contract_name , 1)) || SUBSTRING(bl.contract_name FROM 2) as contract_name,
                                        oss.display_name as project_name,
                                        bl.usage_category as sub_category_key,
                                        bcm.category_name as sub_category_name,
                                        bcm.main_category_id as main_category_key,
                                        bcm.main_category_name,
                                        sum(gas_fees_eth) as gas_fees_eth,
                                        sum(gas_fees_usd) as gas_fees_usd,
                                        sum(txcount) as txcount,
                                        round(avg(daa)) as daa
                                FROM public.blockspace_fact_contract_level cl
                                left join vw_oli_label_pool_gold_pivoted_cross_chain_v1 bl on cl.address = bl.address and cl.origin_key = bl.origin_key
                                left join vw_oli_category_mapping bcm on lower(bl.usage_category) = lower(bcm.category_id)
                                left join oli_oss_directory oss on bl.owner_project = oss.name
                                where
                                        date < DATE_TRUNC('day', NOW())
                                        and date >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                        and cl.origin_key IN ('{"','".join(origin_keys)}')
                                group by 1,2,3,4,5,6,7,8
                                order by {top_by_string} desc
                                limit {limit}
                        ),
                        -- get the change in the gas_fees_eth, gas_fees_usd, txcount, and daa for the given contracts for the time period before the selected time period
                        prev as (
                                SELECT
                                        cl.address,
                                        cl.origin_key,
                                        sum(cl.gas_fees_eth) as gas_fees_eth,
                                        sum(cl.gas_fees_usd) as gas_fees_usd,
                                        sum(cl.txcount) as txcount,
                                        round(avg(cl.daa)) as daa
                                FROM public.blockspace_fact_contract_level cl
                                inner join top_contracts tc on tc.address = cl.address and tc.origin_key = cl.origin_key 
                                where
                                        date < DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                        and date >= DATE_TRUNC('day', NOW() - INTERVAL '{days*2} days')
                                        and cl.origin_key IN ('{"','".join(origin_keys)}')
                                group by 1,2
                        )
                        -- join the two tables together to get the change in the top_by metric for the given contracts
                        select
                                tc.address,
                                tc.origin_key,
                                tc.contract_name,
                                tc.project_name,
                                tc.sub_category_key,
                                tc.sub_category_name,
                                tc.main_category_key,
                                tc.main_category_name,
                                tc.gas_fees_eth,
                                tc.gas_fees_usd,
                                tc.txcount,
                                tc.daa,
                                tc.gas_fees_eth - p.gas_fees_eth as gas_fees_eth_change,
                                tc.gas_fees_usd - p.gas_fees_usd as gas_fees_usd_change,
                                tc.txcount - p.txcount as txcount_change,
                                tc.daa - p.daa as daa_change,
                                p.gas_fees_eth as prev_gas_fees_eth,
                                p.gas_fees_usd as prev_gas_fees_usd,
                                p.txcount as prev_txcount,
                                p.daa as prev_daa,
                                ROUND(((tc.gas_fees_eth - p.gas_fees_eth) / p.gas_fees_eth)::numeric, 4) as gas_fees_eth_change_percent,
                                ROUND(((tc.gas_fees_usd - p.gas_fees_usd) / p.gas_fees_usd)::numeric, 4) as gas_fees_usd_change_percent,
                                ROUND(((tc.txcount - p.txcount) / p.txcount)::numeric, 4) as txcount_change_percent,
                                ROUND(((tc.daa - p.daa) / p.daa)::numeric, 4) as daa_change_percent
                        from top_contracts tc
                        left join prev p on tc.address = p.address and tc.origin_key = p.origin_key
                '''

                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)

                return df
                
        
        """
        special function for the blockspace category comparison dashboard
        it returns the top 50 contracts by gas fees for the given main category
        and the top 10 contracts by gas fees for each sub category in the main category
        
        """
        def get_contracts_category_comparison(self, main_category, days, origin_keys:list):
                date_string = f"and date >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')" if days != 'max' else ''
                if main_category.lower() != 'unlabeled':
                        main_category_string = f"and bcm.main_category_id = lower('{main_category}')"
                        sub_main_string = """
                                bl.usage_category as sub_category_key,
                                bcm.category_name as sub_category_name,
                                bcm.main_category_id as main_category_key,
                                bcm.main_category_name,
                        """
                else:
                        main_category_string = 'and bcm.main_category_id is null'
                        sub_main_string = """
                                'unlabeled' as sub_category_key,
                                'Unlabeled' as sub_category_name,
                                'unlabeled' as main_category_key,
                                'Unlabeled' as main_category_name,
                        """


                exec_string = f'''
                        with top_contracts as (
                                SELECT
                                        cl.address,
                                        cl.origin_key,
                                        UPPER(LEFT(bl.contract_name , 1)) || SUBSTRING(bl.contract_name FROM 2) as contract_name,
                                        oss.display_name as project_name,
                                        {sub_main_string}
                                        sum(gas_fees_eth) as gas_fees_eth,
                                        sum(gas_fees_usd) as gas_fees_usd,
                                        sum(txcount) as txcount,
                                        round(avg(daa)) as daa
                                FROM public.blockspace_fact_contract_level cl
                                left join vw_oli_label_pool_gold_pivoted_cross_chain_v1 bl on cl.address = bl.address and cl.origin_key = bl.origin_key
                                left join vw_oli_category_mapping bcm on lower(bl.usage_category) = lower(bcm.category_id)
                                left join oli_oss_directory oss on bl.owner_project = oss.name
                                where
                                        date < DATE_TRUNC('day', NOW())
                                        and cl.origin_key IN ('{"','".join(origin_keys)}')
                                        {date_string}
                                        {main_category_string}
                                group by 1,2,3,4,5,6,7,8
                                order by gas_fees_eth desc
                                ),

                        top_contracts_category_and_origin_key_by_gas as (
                                SELECT
                                        address,origin_key,contract_name,project_name,sub_category_key,sub_category_name,main_category_key,main_category_name,gas_fees_eth,gas_fees_usd,txcount,daa
                                FROM (
                                        SELECT
                                                ROW_NUMBER() OVER (PARTITION BY sub_category_key, origin_key ORDER BY gas_fees_eth desc) AS r,
                                                t.*
                                        FROM
                                                top_contracts t) x
                                WHERE
                                x.r <= 20
                                ),

                        top_contracts_category_and_origin_key_by_txcount as (
                                SELECT
                                        address,origin_key,contract_name,project_name,sub_category_key,sub_category_name,main_category_key,main_category_name,gas_fees_eth,gas_fees_usd,txcount,daa
                                FROM (
                                        SELECT
                                                ROW_NUMBER() OVER (PARTITION BY sub_category_key, origin_key ORDER BY txcount desc) AS r,
                                                t.*
                                        FROM
                                                top_contracts t) x
                                WHERE
                                x.r <= 20
                                )

                        select * from (select * from top_contracts order by gas_fees_eth desc limit 50) a
                        union select * from top_contracts_category_and_origin_key_by_gas
                        union select * from top_contracts_category_and_origin_key_by_txcount
                '''
                # print(main_category)
                # print(exec_string)
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        # function to return the most used contracts by chain (used for blockscout adapter)
        def get_most_used_contracts(self, number_of_contracts, origin_key, days):
                number_of_contracts = int(number_of_contracts)
                exec_string = f'''
                        WITH ranked_contracts AS (
                                SELECT
                                        address, 
                                        origin_key, 
                                        SUM(gas_fees_eth) AS gas_eth, 
                                        SUM(txcount) AS txcount,
                                        ROUND(AVG(daa)) AS avg_daa,
                                        ROW_NUMBER() OVER (PARTITION BY origin_key ORDER BY SUM(gas_fees_eth) DESC) AS row_num_gas,
                                        ROW_NUMBER() OVER (PARTITION BY origin_key ORDER BY SUM(txcount) DESC) AS row_num_txcount,
                                        ROW_NUMBER() OVER (PARTITION BY origin_key ORDER BY SUM(daa) DESC) AS row_num_daa
                                FROM public.blockspace_fact_contract_level
                                WHERE origin_key = '{origin_key}' AND date >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                GROUP BY 1,2
                        )
                        SELECT 
                                rc.address, 
                                rc.origin_key
                        FROM ranked_contracts rc
                        WHERE row_num_gas <= {str(number_of_contracts)} or row_num_txcount <= {str(number_of_contracts)} or row_num_daa <= {str(number_of_contracts)}
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df

        ### Sys Chains functions
        # This function takes a dataframe with origin_key and an additional columns as input and updates row-by-row the table sys_main_conf without overwriting other columns
        def update_sys_main_conf(self, df, column_type='str'):
                columns = df.columns.str.lower()
                
                if 'origin_key' not in columns:
                        raise Exception("origin_key column is missing")
                
                value_columns = [col for col in columns if col != 'origin_key']
                
                if len(value_columns) == 0:
                        raise Exception("At least one additional column is required in the dataframe")
                
                ## for each row in the dataframe, create an update statement
                for index, row in df.iterrows():
                        set_clauses = []
                        
                        for col in value_columns:
                                if column_type == 'str':
                                        set_clauses.append(f"{col} = '{row[col]}'")
                                else:
                                        raise NotImplementedError("Only string type is supported so far")
                        
                        set_clause = ", ".join(set_clauses)
                        
                        exec_string = f"""
                        UPDATE sys_main_conf
                        SET {set_clause}
                        WHERE origin_key = '{row['origin_key']}';
                        """

                        with self.engine.begin() as connection:
                                connection.execute(text(exec_string))
                
                print(f"{len(df)} records updated in sys_main_conf")
                

        ### OLI functions, Open Labels Initative ###

        ## This function is used to get all active projects from the OLI directory for json creation
        def get_active_projects(self, add_category=False, filtered_by_chains=[]):
                if len(filtered_by_chains) >0:
                        chains_str = ', '.join([f"'{chain}'" for chain in filtered_by_chains])
                        exec_string = f"""
                                WITH app_chain_stats AS (
                                SELECT 
                                        fact.owner_project AS name, 
                                        ood.display_name, 
                                        ood.description, 
                                        REPLACE(ood.github->0->>'url', 'https://github.com/', '') AS main_github,
                                        REPLACE(REPLACE(ood.social->'twitter'->0->>'url','https://twitter.com/',''),'https://x.com/','') AS twitter,
                                        ood.websites->0->>'url' AS website,
                                        ood.logo_path,
                                        upper(cg.symbol) AS token_symbol,
                                        fact.origin_key,
                                        COALESCE(SUM(fact.txcount) FILTER (WHERE fact.date > current_date - 30),0) AS txcount
                                FROM vw_apps_contract_level_materialized fact
                                JOIN oli_oss_directory ood 
                                        ON fact.owner_project = ood.name
                                LEFT JOIN coingecko_coins_list cg
                                        ON ood.token_coingecko_api_id = cg.id
                                WHERE fact.origin_key IN ({chains_str})
                                AND ood.active
                                GROUP BY 1,2,3,4,5,6,7,8,9
                                ),
                                app_stats AS (
                                        SELECT
                                                name,
                                                display_name,
                                                description,
                                                main_github,
                                                twitter,
                                                website,
                                                logo_path,
                                                token_symbol,
                                                SUM(txcount) AS txcount,
                                                jsonb_object_agg(origin_key, txcount ORDER BY origin_key) FILTER (WHERE txcount > 0) AS active_on
                                        FROM app_chain_stats
                                        GROUP by 1,2,3,4,5,6,7,8
                                )

                                SELECT
                                *,
                                RANK() OVER (ORDER BY txcount DESC) AS ecosystem_rank
                                FROM app_stats
                                ORDER BY txcount DESC;
                                """       
                else:
                        exec_string = """
                                SELECT 
                                        ood."name", 
                                        ood.display_name, 
                                        ood.description, 
                                        replace((ood.github->0->>'url'), 'https://github.com/', '') AS main_github,
                                        replace(replace((ood.social->'twitter'->0->>'url'), 'https://twitter.com/', ''),'https://x.com/', '') AS twitter,
                                        (ood.websites->0->>'url') AS website,
                                        ood.logo_path,
                                        upper(cg.symbol) AS token_symbol
                                FROM public.oli_oss_directory ood
                                LEFT JOIN coingecko_coins_list cg
                                        ON ood.token_coingecko_api_id = cg.id
                                WHERE active = true
                                """
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)

                if add_category:
                        exec_string = """
                       with raw_counts as (
                                select 
                                        owner_project,
                                        sub_category_key as category_id,
                                        case 
                                                when sub_category_key in ('native_transfer', 'fungible_tokens') then sum(txcount) * 0.05
                                                else sum(txcount)
                                        end as txcount
                                from vw_apps_contract_level_materialized vw
                                where "date" >= current_date - interval '365 days'
                                and vw.sub_category_key is not null
                                group by 1,2
                        ),
                        
                        raw_counts_2 as (
                                select 
                                        owner_project,
                                        category_id,
                                                        txcount,
                                        ROW_NUMBER() OVER (PARTITION BY owner_project ORDER BY sum(txcount) DESC) AS row_num
                                from raw_counts
                                group by 1,2,3
                        ),

                        sub_cats as (
                                select 
                                        owner_project,
                                        array_agg(distinct sub_category_key) as category_ids
                                from vw_apps_contract_level_materialized vw
                                where "date" >= current_date - interval '365 days'
                                and vw.sub_category_key is not null
                                group by 1
                        )

                        SELECT 
                                owner_project as "name", 
                                oc.name as "sub_category",
                                ocm."name" as main_category,
                                sc.category_ids as "sub_categories"
                        FROM raw_counts_2 r
                        left join oli_categories oc using (category_id)
                        left join oli_categories_main ocm using (main_category_id)
                        left join sub_cats sc using (owner_project)
                        WHERE row_num = 1
                        """
                        with self.engine.connect() as conn:
                                df_categories = pd.read_sql(exec_string, conn)
                        df = df.merge(df_categories, on='name', how='left')

                return df

        def get_projects_for_airtable(self):
                exec_string = """
                        SELECT 
                                "name" AS "Name", 
                                display_name AS "Display Name", 
                                description AS "Description", 
                                replace((github->0->>'url'), 'https://github.com/', '') AS "Github" 
                        FROM public.oli_oss_directory
                        WHERE active = True;
                        """
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df

        def deactivate_projects(self, names:list):
                exec_string = f"""
                        UPDATE oli_oss_directory
                        SET active = false
                        WHERE name IN ({', '.join([f"'{name}'" for name in names])})
                """
                with self.engine.begin() as connection:
                        connection.execute(text(exec_string))
                print(f"{len(names)} projects deactivated in oli_oss_directory: {names}")

        def get_tags_inactive_projects(self):
                exec_string = """
                        WITH active_projects AS (
                                SELECT * 
                                FROM oli_oss_directory ood 
                                WHERE active = True 
                        )

                        SELECT gt.*
                        FROM vw_oli_label_pool_gold_v2 gt 
                        LEFT JOIN active_projects ip ON ip.name = gt.tag_value
                        WHERE 
                                tag_id = 'owner_project'
                                and ip.name IS NULL
                        ORDER BY tag_value ASC
                """
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        ## This function is used for our Airtable setup - it returns all rows from the gold table that match with an owner_project
        def get_oli_labels_gold_by_owner_project(self, owner_project):
                exec_string = f"""
                        SELECT address, origin_key, caip2, tag_id, tag_value, attester, time_created
                        FROM public.vw_oli_label_pool_gold_v2
                        WHERE (address, caip2) IN (
                                SELECT DISTINCT address, caip2
                                FROM public.vw_oli_label_pool_gold_v2
                                WHERE tag_id = 'owner_project'
                                AND tag_value = '{owner_project}'
                        );
                """
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                df['address'] = '\\x' + df['address'].apply(lambda x: x.hex())
                df['attester'] = '\\x' + df['attester'].apply(lambda x: x.hex())
                return df
        
        ## This function is used for our Airtable setup - it returns all prior attestations made by a specific attester for a specific address on a specific chain
        def get_all_prior_attested_labels(self, address, chain_id, attester):
                address = address.lower()
                if address.startswith('\\x'):
                        address = address.replace('\\x', '0x')
                attester = attester[2:] if attester.startswith('0x') or attester.startswith('\\') else attester
                exec_string = f'''
                        SELECT 
                                l.address,
                                s.origin_key,
                                l.chain_id AS caip2,
                                l.tag_id,
                                l.tag_value AS value,
                                l.attester,
                                l."time"
                        FROM public.labels l
                        LEFT JOIN public.sys_main_conf s ON l.chain_id = s.caip2
                        WHERE 
                                l.address = '{address}'
                                AND l.chain_id = '{chain_id}'
                                AND l.attester = decode('{attester}', 'hex');
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                df['address'] = df['address'].str.replace('0x', '\\x')
                df['attester'] = '\\x' + df['attester'].apply(lambda x: x.hex())
                return df
        
        # This function is used for our Airtable setup - it returns list of all attestations that can be revoked, table has two columns UID (hex) & is_offchain (boolean). Based on later time_created value.
        def get_oli_to_be_revoked(self, attester = '0xA725646C05E6BB813D98C5ABB4E72DF4BCF00B56'):
                if attester.startswith('0x') or attester.startswith('\\'):
                        attester = attester[2:]
                exec_string = f'''
                        WITH filtered_labels AS (
                                SELECT *
                                FROM public.labels
                                WHERE attester = decode('{attester}', 'hex')
                        ),
                        with_max_time AS (
                                SELECT 
                                        *,
                                        MAX(time) OVER (PARTITION BY chain_id, address) AS max_time
                                FROM filtered_labels
                        )
                        SELECT DISTINCT ON (uid)
                                -- address,
                                '0x' || encode(uid, 'hex') AS id_hex,
                                is_offchain
                        FROM with_max_time
                        WHERE time < max_time;
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df


        ## This function is used for our Airtable setup - it returns the top unlabelled contracts (usage_category IS NULL) by gas fees
        def get_unlabelled_contracts(self, number_of_contracts, days):
                number_of_contracts = int(number_of_contracts)
                exec_string = f'''
                        WITH pivoted_gold AS(
                                SELECT
                                        address,
                                        caip2,
                                        MAX(origin_key) AS origin_key,
                                        MAX(CASE WHEN tag_id = 'contract_name' THEN tag_value END) AS contract_name,
                                        MAX(CASE WHEN tag_id = 'is_proxy' THEN tag_value END) AS is_proxy,
                                        MAX(CASE WHEN tag_id = 'owner_project' THEN tag_value END) AS owner_project,
                                        MAX(CASE WHEN tag_id = 'usage_category' THEN tag_value END) AS usage_category,
                                        MAX(CASE WHEN tag_id = '_comment' THEN tag_value END) AS _comment
                                FROM public.vw_oli_label_pool_gold_v2
                                GROUP BY
                                        address, caip2
                        ),
                        ranked_contracts AS (
                                SELECT
                                        cl.address, 
                                        cl.origin_key, 
                                        max(pg._comment) AS _comment,
                                        max(pg.contract_name) AS name,
                                        bool_and(
                                                CASE 
                                                        WHEN pg.is_proxy = 'true' THEN true
                                                        WHEN pg.is_proxy = 'false' THEN false
                                                        ELSE NULL
                                                END) AS is_proxy,
                                        max(pg.owner_project) AS owner_project,
                                        max(pg.usage_category) AS usage_category,
                                        SUM(cl.gas_fees_eth) AS gas_eth, 
                                        SUM(cl.txcount) AS txcount, 
                                        ROUND(AVG(cl.daa)) AS avg_daa,   
                                        AVG(cl.success_rate) AS avg_success,
                                        SUM(cl.gas_fees_eth)/SUM(cl.txcount) AS avg_contract_txcost_eth,
                                        ROW_NUMBER() OVER (PARTITION BY cl.origin_key ORDER BY SUM(gas_fees_eth) DESC) AS row_num_gas,
                                        ROW_NUMBER() OVER (PARTITION BY cl.origin_key ORDER BY SUM(daa) DESC) AS row_num_daa
                                FROM public.blockspace_fact_contract_level cl 
                                LEFT JOIN pivoted_gold pg ON cl.address = pg.address AND cl.origin_key = pg.origin_key 
                                WHERE
                                        pg.usage_category IS NULL
                                        AND cl.date >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                        -- Exclude contracts already attested by the automated labeler.
                                        -- Automated attestations never reach vw_oli_label_pool_gold_pivoted_v2
                                        -- (no owner_project), so pg.usage_category IS NULL stays true for them.
                                        -- Without this filter the pipeline would re-process its own output every run.
                                        AND NOT EXISTS (
                                                SELECT 1 FROM public.labels lbl
                                                JOIN sys_main_conf smc2 ON lbl.chain_id = smc2.caip2
                                                WHERE lbl.address = '0x' || encode(cl.address, 'hex')
                                                  AND smc2.origin_key = cl.origin_key
                                                  AND lbl.attester IN (
                                                        decode('aDbf2b56995b57525Aa9a45df19091a2C5a2A970', 'hex'),
                                                        decode('ab81887E560e7C7b5993cE45D1c584d7FC22e898', 'hex')
                                                  )
                                        )
                                GROUP BY 1,2
                        ),
                        chain_txcost AS(
                                SELECT
                                        origin_key,
                                        AVG(value) AS avg_chain_txcost_median_eth
                                FROM public.fact_kpis
                                WHERE
                                        metric_key = 'txcosts_median_eth'
                                        AND "date" >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                GROUP BY origin_key
                        )
                        SELECT 
                                rc.address, 
                                rc.origin_key,
                                smc.caip2,
                                rc._comment,
                                rc.name AS contract_name,
                                rc.is_proxy,
                                rc.owner_project,
                                rc.usage_category,
                                rc.gas_eth, 
                                rc.txcount, 
                                rc.avg_daa,
                                rc.avg_success,
                                rc.avg_contract_txcost_eth / mc.avg_chain_txcost_median_eth - 1 AS rel_cost
                        FROM ranked_contracts rc
                        LEFT JOIN chain_txcost mc ON rc.origin_key = mc.origin_key
                        JOIN sys_main_conf smc ON rc.origin_key = smc.origin_key
                                AND smc.caip2 IS NOT NULL
                        WHERE row_num_gas <= {str(int(number_of_contracts/2))} OR row_num_daa <= {str(int(number_of_contracts/2))}
                        ORDER BY origin_key, row_num_gas, row_num_daa
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                df['day_range'] = int(days)
                return df

        ## This function is used to generate the API endpoints for the OLI labels
        def get_oli_labels(self, chain_id='origin_key'):
                if chain_id == 'origin_key':
                        chain_str = 'g.origin_key'
                elif chain_id == 'caip2':
                        chain_str = 's.caip2 as chain_id'
                else:
                        raise ValueError("chain_id must be either 'origin_key' or 'caip2'")
                
                exec_string = f"""
                        SELECT 
                                g.address,
                                {chain_str},
                                g.contract_name as name,
                                g.owner_project,
                                g.usage_category,
                                g.is_factory_contract,
                                g.deployment_tx,
                                g.deployer_address,
                                g.deployment_date
                        FROM public.vw_oli_label_pool_gold_pivoted_v2 g
                        LEFT JOIN sys_main_conf s USING (origin_key)
                        WHERE owner_project IS NOT NULL
                        """

                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df

        ## TODO: filter by contracts only?
        def get_labels_lite_db(self, limit=50000, order_by='txcount', origin_keys=None):
                exec_string = f"""
                        with prev_period as (
                                SELECT 
                                        cl.address, 
                                        cl.origin_key, 
                                        sum(txcount) as txcount, 
                                        sum(gas_fees_usd) as gas_fees_usd, 	
                                        sum(daa) as daa	
                                FROM public.blockspace_fact_contract_level cl
                                where "date"  >= current_date - interval '14 days'
                                        and "date" < current_date - interval '7 days'
                                group by 1,2
                        )

                        , current_period as (
                                SELECT 
                                        cl.address, 
                                        cl.origin_key, 
                                        sum(txcount) as txcount, 
                                        sum(gas_fees_usd) as gas_fees_usd, 	
                                        sum(daa) as daa	
                                FROM public.blockspace_fact_contract_level cl
                                where "date"  >= current_date - interval '7 days'
                                        and "date" < current_date
                                group by 1,2
                        )

                        SELECT 
                                cl.address, 
                                cl.origin_key, 
                                syc.caip2 as chain_id,
                                UPPER(LEFT(lab.contract_name , 1)) || SUBSTRING(lab.contract_name FROM 2) as name,
                                lab.owner_project,
                                oss.display_name as owner_project_clear,
                                lab.usage_category,
                                lab.deployment_tx,
                                lab.deployer_address,
                                lab.deployment_date,
                                cl.txcount as txcount,
                                (cl.txcount - prev.txcount) / prev.txcount as txcount_change,
                                cl.gas_fees_usd as gas_fees_usd, 	
                                (cl.gas_fees_usd - prev.gas_fees_usd) / prev.gas_fees_usd as gas_fees_usd_change,
                                cl.daa as daa,
                                (cl.daa - prev.daa) / prev.daa as daa_change
                        FROM current_period cl
                        left join prev_period prev using (address, origin_key)
                        left join vw_oli_label_pool_gold_pivoted_v2 lab using (address, origin_key)
                        left join oli_oss_directory oss on oss.name = lab.owner_project
                        left join sys_main_conf syc on cl.origin_key = syc.origin_key
                        where cl.origin_key IN ('{"','".join(origin_keys)}')
                                and (lab.owner_project is null OR oss.active = true)
                        order by {order_by} desc
                        limit {limit}
                """

                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_labels_export_df(self, limit=50000, origin_keys=None, incl_aggregation=True):
                if incl_aggregation:
                        aggregation = """
                                ,sum(txcount) as txcount_180d 
                                ,sum(gas_fees_usd) as gas_fees_usd_180d
                        """
                else:
                        aggregation = ""

                exec_string = f"""
                        SELECT 
                                cl.address, 
                                cl.origin_key, 
                                syc.caip2 as chain_id,
                                UPPER(LEFT(lab.contract_name , 1)) || SUBSTRING(lab.contract_name FROM 2) as name,
                                lab.owner_project,
                                lab.usage_category,
                                lab.deployment_tx,
                                lab.deployer_address,
                                lab.deployment_date
                                {aggregation}
                        FROM public.blockspace_fact_contract_level cl
                        left join vw_oli_label_pool_gold_pivoted_v2 lab using (address, origin_key)
                        left join sys_main_conf syc on cl.origin_key = syc.origin_key
                        where cl."date"  >= current_date - interval '180 days'
                                and cl."date" < current_date
                                and (lab.contract_name is not null OR lab.owner_project is not null OR lab.deployment_tx is not null OR lab.deployer_address is not null OR lab.deployment_date is not null)
                                and cl.origin_key IN ('{"','".join(origin_keys)}')
                        group by 1,2,3,4,5,6,7,8,9
                        order by sum(txcount) desc
                        limit {limit}
                """
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_labels_export_gold_table(self):
                exec_string = f"""
                        SELECT
                                '0x' || encode(address, 'hex') AS address,
                                caip2 AS chain_id,
                                MAX(CASE WHEN tag_id = 'is_eoa' THEN tag_value END) AS is_eoa,
                                MAX(CASE WHEN tag_id = 'is_contract' THEN tag_value END) AS is_contract,
                                MAX(CASE WHEN tag_id = 'is_factory_contract' THEN tag_value END) AS is_factory_contract,
                                MAX(CASE WHEN tag_id = 'is_proxy' THEN tag_value END) AS is_proxy,
                                MAX(CASE WHEN tag_id = 'is_safe_contract' THEN tag_value END) AS is_safe_contract,
                                MAX(CASE WHEN tag_id = 'contract_name' THEN tag_value END) AS contract_name,
                                MAX(CASE WHEN tag_id = 'deployment_tx' THEN tag_value END) AS deployment_tx,
                                MAX(CASE WHEN tag_id = 'deployer_address' THEN tag_value END) AS deployer_address,
                                MAX(CASE WHEN tag_id = 'owner_project' THEN tag_value END) AS owner_project,
                                MAX(CASE WHEN tag_id = 'deployment_date' THEN tag_value END) AS deployment_date,
                                MAX(CASE WHEN tag_id = 'erc_type' THEN tag_value END) AS erc_type,
                                MAX(CASE WHEN tag_id = 'erc20.symbol' THEN tag_value END) AS "erc20.symbol",
                                MAX(CASE WHEN tag_id = 'erc20.decimals' THEN tag_value END) AS "erc20.decimals",
                                MAX(CASE WHEN tag_id = 'erc721.name' THEN tag_value END) AS "erc721.name",
                                MAX(CASE WHEN tag_id = 'erc721.symbol' THEN tag_value END) AS "erc721.symbol",
                                MAX(CASE WHEN tag_id = 'erc1155.name' THEN tag_value END) AS "erc1155.name",
                                MAX(CASE WHEN tag_id = 'erc1155.symbol' THEN tag_value END) AS "erc1155.symbol",
                                MAX(CASE WHEN tag_id = 'usage_category' THEN tag_value END) AS usage_category,
                                MAX(CASE WHEN tag_id = 'version' THEN tag_value END) AS version,
                                MAX(CASE WHEN tag_id = 'audit' THEN tag_value END) AS audit,
                                MAX(CASE WHEN tag_id = 'contract_monitored' THEN tag_value END) AS contract_monitored,
                                MAX(CASE WHEN tag_id = 'source_code_verified' THEN tag_value END) AS source_code_verified,
                                MAX(CASE WHEN tag_id = '_comment' THEN tag_value END) AS _comment
                        FROM public.vw_oli_label_pool_gold_v2
                        GROUP BY 1, 2
                """
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        ## OLI Label Pool functions
        def get_max_value(self, table_name:str, column_name:str):
                exec_string = f"""
                SELECT MAX({column_name}) AS max_value
                FROM public.{table_name};
                """
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df['max_value'][0]

        def get_labels_page_sparkline(self, limit=100, origin_keys=None):
                exec_string = f"""
                        with top as (
                                SELECT 
                                address, 
                                origin_key, 
                                sum(txcount) as txcount_limit
                        FROM public.blockspace_fact_contract_level
                        where "date"  >= date_trunc('day',now()) - interval '7 days'
                                and "date" < date_trunc('day', now())
                                and origin_key IN ('{"','".join(origin_keys)}')
                        group by 1,2
                        order by 3 desc
                        limit {limit}
                        )

                        SELECT 
                                address, 
                                origin_key,
                                "date",
                                sum(txcount) as txcount, 
                                sum(gas_fees_usd) as gas_fees_usd, 	
                                sum(daa) as daa
                        FROM blockspace_fact_contract_level
                        inner join top using (address, origin_key)
                        where "date"  >= date_trunc('day',now()) - interval '30 days'
                                and "date" < date_trunc('day', now())
                        group by 1,2,3
                """

                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df
        
        def get_special_use_rpc(self, origin_key:str, check_realtime:bool = False):
                if check_realtime:
                        query = f"""
                                SELECT url
                                FROM sys_rpc_config
                                WHERE realtime_use = true
                                and origin_key = '{origin_key}'

                                UNION ALL

                                SELECT url
                                FROM sys_rpc_config
                                WHERE special_use = true
                                and origin_key = '{origin_key}'
                                AND NOT EXISTS (
                                        SELECT 1
                                        FROM sys_rpc_config
                                        WHERE realtime_use = true
                                        and origin_key = '{origin_key}'
                                )
                                LIMIT 1;
                        """
                else:
                         query = f"SELECT url FROM sys_rpc_config WHERE origin_key = '{origin_key}' and special_use = true LIMIT 1"
                try:
                       
                        with self.engine.connect() as connection:
                                result = connection.execute(text(query))
                                rpc = result.scalar()
                                return rpc
                except Exception as e:
                        print(f"Error retrieving a synced rpc for {origin_key}.")
                        print(e)
                        return None
        
        def get_all_rpcs_for_chain(self, origin_key:str):
                query = f"SELECT url FROM sys_rpc_config WHERE origin_key = '{origin_key}'"
                try:
                        with self.engine.connect() as connection:
                                result = connection.execute(text(query))
                                rpcs = [row[0] for row in result.fetchall()]
                                return rpcs
                except Exception as e:
                        print(f"Error retrieving rpcs for {origin_key}.")
                        print(e)
                        return []

        def get_realtime_rpcs_for_chain(self, origin_key: str):
                """Return healthy, non-special RPCs suitable for realtime traffic.

                Unsynced endpoints are included but ranked lower, rather than
                excluded outright, so a chain isn't left without any realtime
                endpoints if none happen to be marked synced.
                """
                query = text("""
                        SELECT url
                        FROM sys_rpc_config
                        WHERE origin_key = :origin_key
                        AND active = true
                        AND COALESCE(special_use, false) = false
                        ORDER BY realtime_use DESC NULLS LAST, COALESCE(synced, false) DESC
                """)
                try:
                        with self.engine.connect() as connection:
                                result = connection.execute(query, {"origin_key": origin_key})
                                return [row[0] for row in result.fetchall()]
                except Exception as e:
                        print(f"Error retrieving realtime RPCs for {origin_key}.")
                        print(e)
                        return []
                
        def get_block_by_date(self, table_name:str, date:datetime):
                # Check if the table has a 'block_timestamp' column
                insp = sqlalchemy.inspect(self.engine)
                columns = [col['name'] for col in insp.get_columns(table_name)]
                
                if 'block_timestamp' not in columns:
                        raise ValueError(f"Table {table_name} does not have a 'block_timestamp' column.")
                
                # Format the date to ensure it's in the correct format for SQL
                date_str = date.strftime('%Y-%m-%d')
                
                # Execute the query to get the block number for the given date
                exec_string = f"""
                SELECT MIN(block_number) as block_number 
                FROM {table_name} 
                WHERE date_trunc('day', block_timestamp) = '{date_str}';
                """
                
                with self.engine.connect() as connection:
                        row = connection.execute(text(exec_string)).mappings().first()
                        block_number = row['block_number'] if row else None
                                
                if block_number is None:
                        raise ValueError(f"No block found for the date {date_str} in table {table_name}.")
                
                return block_number
        
        def get_first_block_of_the_day(self, chain:str, date:datetime='today'):
                if date == 'today':
                        date = datetime.today().date()
                query = f"""
                        SELECT value
                        FROM public.fact_kpis
                        where 
                                metric_key = 'first_block_of_day'
                                and origin_key = '{chain}'
                                and "date" = '{date.strftime('%Y-%m-%d')}';
                        """
                with self.engine.connect() as connection:
                        block_number = connection.execute(text(query)).scalar()
                return int(block_number)
        
        def get_first_block_of_the_day_range(self, chain: str, from_date: str, to_date: str='latest'):
                # make sure from_date & to_date are in the correct format
                from_date = datetime.strptime(from_date, '%Y-%m-%d').date()
                if to_date != 'latest':
                        to_date = datetime.strptime(to_date, '%Y-%m-%d').date()
                else:
                        to_date = datetime.today().date()
                query = f"""
                        SELECT date, value AS block
                        FROM public.fact_kpis
                        WHERE 
                                metric_key = 'first_block_of_day'
                                AND origin_key = '{chain}'
                                AND date >= '{from_date}'
                                AND date <= '{to_date}'
                        ORDER BY date DESC; -- desc order here is important, please do not change!
                """
                with self.engine.connect() as connection:
                        result = connection.execute(text(query))
                        blocks = {row[0].strftime('%Y-%m-%d'): int(row[1]) for row in result}
                return blocks
        
        def get_all_L1_L2_origin_keys_prod(self, api_deployment_flags = ['PROD']):
                query = f"""
                        SELECT DISTINCT origin_key
                        FROM public.sys_main_conf
                        WHERE 
                                api_deployment_flag = ANY (ARRAY{api_deployment_flags})
                                AND chain_type IN ('L1', 'L2');
                """
                with self.engine.connect() as connection:
                        result = connection.execute(text(query))
                        origin_keys = [row[0] for row in result]
                return origin_keys

        # This function stores the daily HLL of native transfer senders in fact_active_addresses_contract_hll under the placeholder address 0x000000000000000000000000000000000000EeEe (0xEeee...EEeE is labeled as 'exactly' in OLI).
        # vw_apps_contract_level_materialized maps this address to the 'eth' app, so app pages pick up its active addresses like for any other contract.
        # Must run after aggregate_unique_addresses_contracts_hll, otherwise a real tx to the placeholder address would overwrite these rows.
        def aggregate_native_transfer_senders_hll(self, chain:str, days:int, days_end:int=None):
                if days_end is None:
                        days_end_string = "DATE_TRUNC('day', NOW())"
                else:
                        if days_end > days:
                                raise ValueError("days_end must be smaller than days")
                        days_end_string = f"DATE_TRUNC('day', NOW() - INTERVAL '{days_end} days')"

                exec_string = f'''
                        INSERT INTO fact_active_addresses_contract_hll (address, origin_key, date, hll_addresses)
                                SELECT
                                        decode('000000000000000000000000000000000000eeee', 'hex') as address,
                                        '{chain}' as origin_key,
                                        date_trunc('day', block_timestamp) as date,
                                        hll_add_agg(hll_hash_bytea(from_address), 17,5,-1,1)
                                FROM {chain}_tx
                                WHERE
                                        empty_input = true -- same definition of native transfers as in get_blockspace_native_transfers
                                        AND block_timestamp < {days_end_string}
                                        AND block_timestamp >= DATE_TRUNC('day', NOW() - INTERVAL '{days} days')
                                GROUP BY 1,2,3
                        ON CONFLICT (address, origin_key, date)
                        DO UPDATE SET hll_addresses = EXCLUDED.hll_addresses;
                '''

                with self.engine.connect() as connection:
                        with connection.begin():
                                connection.execute(text(exec_string))
                print(f"HLL hashes of native transfer senders for {chain} and {days} days loaded into fact_active_addresses_contract_hll.")

        # Hourly native transfers for the 'eth' app: stored in blockspace_fact_contract_level_hourly under the placeholder address 0x000000000000000000000000000000000000EeEe,
        # so load_app_data_hourly picks them up like any other contract. Only meant for chains with ETH as gas token (no custom gas token fee logic).
        def get_blockspace_native_transfers_hourly(self, chain:str, hours:int):
                exec_string = f'''
                        with eth_price as (
                                SELECT "date", value
                                FROM fact_kpis
                                WHERE metric_key = 'price_usd' and origin_key = 'ethereum'
                        )

                        INSERT INTO blockspace_fact_contract_level_hourly (address, hour, gas_fees_eth, gas_fees_usd, txcount, daa, origin_key, success_rate, median_tx_fee, gas_used)
                                select
                                        decode('000000000000000000000000000000000000eeee', 'hex') as address,
                                        date_trunc('hour', block_timestamp) as hour,
                                        sum(tx_fee) as gas_fees_eth,
                                        sum(tx_fee * p.value) as gas_fees_usd,
                                        count(*) as txcount,
                                        count(distinct from_address) as daa,
                                        '{chain}' as origin_key,
                                        sum(status)*1.0/count(*) as success_rate,
                                        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY tx_fee) AS median_tx_fee,
                                        sum(gas_used) as gas_used
                                from {chain}_tx tx
                                LEFT JOIN eth_price p on date_trunc('day', tx.block_timestamp) = p."date"
                                where block_timestamp < DATE_TRUNC('hour', NOW())
                                        and block_timestamp >= DATE_TRUNC('hour', NOW() - INTERVAL '{hours} hours')
                                        and empty_input = true -- same definition of native transfers as in get_blockspace_native_transfers
                                group by 1,2
                        ON CONFLICT (origin_key, hour, address)
                        DO UPDATE SET
                                txcount = EXCLUDED.txcount,
                                daa = EXCLUDED.daa,
                                gas_fees_eth = EXCLUDED.gas_fees_eth,
                                gas_fees_usd = EXCLUDED.gas_fees_usd,
                                success_rate = EXCLUDED.success_rate,
                                median_tx_fee = EXCLUDED.median_tx_fee,
                                gas_used = EXCLUDED.gas_used;
                '''

                with self.engine.connect() as connection:
                        with connection.begin():
                                connection.execute(text(exec_string))
                print(f"...native transfers inserted into blockspace_fact_contract_level_hourly for {chain} and {hours} hours.")

        # Hourly HLL of native transfer senders for the 'eth' app, see aggregate_native_transfer_senders_hll.
        # Must run after aggregate_unique_addresses_contracts_hll_hourly, otherwise a real tx to the placeholder address would overwrite these rows.
        def aggregate_native_transfer_senders_hll_hourly(self, chain:str, hours:int, hours_end:int=None):
                if hours_end is None:
                        hours_end_string = "DATE_TRUNC('hour', NOW())"
                else:
                        if hours_end > hours:
                                raise ValueError("hours_end must be smaller than hours")
                        hours_end_string = f"DATE_TRUNC('hour', NOW() - INTERVAL '{hours_end} hours')"

                exec_string = f'''
                        INSERT INTO fact_active_addresses_contract_hourly_hll (address, origin_key, hour, hll_addresses)
                                SELECT
                                        decode('000000000000000000000000000000000000eeee', 'hex') as address,
                                        '{chain}' as origin_key,
                                        date_trunc('hour', block_timestamp) as hour,
                                        hll_add_agg(hll_hash_bytea(from_address), 17,5,-1,1)
                                FROM {chain}_tx
                                WHERE
                                        empty_input = true -- same definition of native transfers as in get_blockspace_native_transfers
                                        AND block_timestamp < {hours_end_string}
                                        AND block_timestamp >= DATE_TRUNC('hour', NOW() - INTERVAL '{hours} hours')
                                GROUP BY 1,2,3
                        ON CONFLICT (address, origin_key, hour)
                        DO UPDATE SET hll_addresses = EXCLUDED.hll_addresses;
                '''

                with self.engine.connect() as connection:
                        with connection.begin():
                                connection.execute(text(exec_string))
                print(f"HLL hashes of native transfer senders for {chain} and {hours} hours loaded into fact_active_addresses_contract_hourly_hll.")

        ## Airtable: top unlabelled addresses (no OLI owner_project) per chain by stablecoin balance, same shape as get_unlabelled_contracts
        def get_unlabelled_stables_holders(self, number_of_addresses=20, activity_days=30):
                number_of_addresses = int(number_of_addresses)
                exec_string = f'''
                        WITH latest AS (
                                SELECT origin_key, MAX("date") AS "date"
                                FROM public.fact_stables_balances
                                GROUP BY 1
                        ),
                        holders AS (
                                SELECT
                                        b.address,
                                        b.origin_key,
                                        MAX(b.contract_name) AS contract_name,
                                        MAX(b.usage_category) AS usage_category,
                                        SUM(b.balance_usd) AS balance_usd,
                                        string_agg(b.symbol, ', ' ORDER BY b.balance_usd DESC NULLS LAST) AS tokens
                                FROM public.vw_fact_stables_balances_v1 b
                                JOIN latest l ON l.origin_key = b.origin_key AND l."date" = b."date"
                                WHERE b.owner_project IS NULL
                                        -- same exclusion as get_unlabelled_contracts: addresses the automated labeler already attested
                                        AND NOT EXISTS (
                                                SELECT 1 FROM public.labels lbl
                                                JOIN sys_main_conf smc2 ON lbl.chain_id = smc2.caip2
                                                WHERE lbl.address = '0x' || encode(b.address, 'hex')
                                                  AND smc2.origin_key = b.origin_key
                                                  AND lbl.attester IN (
                                                        decode('aDbf2b56995b57525Aa9a45df19091a2C5a2A970', 'hex'),
                                                        decode('ab81887E560e7C7b5993cE45D1c584d7FC22e898', 'hex')
                                                  )
                                        )
                                GROUP BY 1, 2
                        ),
                        ranked AS (
                                SELECT *, ROW_NUMBER() OVER (PARTITION BY origin_key ORDER BY balance_usd DESC NULLS LAST) AS rn
                                FROM holders
                        ),
                        activity AS (
                                SELECT address, origin_key, SUM(gas_fees_eth) AS gas_eth, SUM(txcount) AS txcount, ROUND(AVG(daa)) AS avg_daa, AVG(success_rate) AS avg_success
                                FROM public.blockspace_fact_contract_level
                                WHERE "date" >= current_date - interval '{int(activity_days)} days'
                                GROUP BY 1, 2
                        )
                        SELECT
                                '0x' || encode(r.address, 'hex') AS address,
                                r.origin_key,
                                smc.caip2,
                                'Stablecoins held: $' || to_char(r.balance_usd, 'FM999,999,999,999') || ' (' || r.tokens || ')' AS _comment,
                                r.contract_name,
                                NULL::boolean AS is_proxy,
                                NULL::text AS owner_project,
                                r.usage_category,
                                a.gas_eth,
                                a.txcount,
                                a.avg_daa,
                                a.avg_success,
                                NULL::float AS rel_cost
                        FROM ranked r
                        LEFT JOIN activity a ON a.address = r.address AND a.origin_key = r.origin_key
                        JOIN sys_main_conf smc ON smc.origin_key = r.origin_key AND smc.caip2 IS NOT NULL
                        WHERE r.rn <= {number_of_addresses}
                        ORDER BY r.origin_key, r.rn
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                df['day_range'] = int(activity_days)
                return df

        ## Airtable: USD value of stablecoins per address on each chain's latest measured day (metrics_stables_balances)
        def get_latest_stables_balances_usd(self):
                exec_string = '''
                        WITH latest AS (
                                SELECT origin_key, MAX("date") AS "date"
                                FROM public.fact_stables_balances
                                GROUP BY 1
                        )
                        SELECT
                                '0x' || encode(b.address, 'hex') AS address,
                                b.origin_key,
                                SUM(b.balance_usd) AS stablecoin_balance
                        FROM public.vw_fact_stables_balances_v1 b
                        JOIN latest l ON l.origin_key = b.origin_key AND l."date" = b."date"
                        GROUP BY 1, 2
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn)
                return df

        # ETH burned (EIP-1559 base fee + EIP-4844 blob fee) per hour or per day, aggregated from ethereum_blocks (starts at Dencun, 2024-03-13).
        # Only complete hours/days are returned. Returns df ready for fact_kpis_granular (hourly) or eim_fact (daily).
        def get_eth_burned(self, granularity:str='hourly', hours:int=48):
                if granularity == 'hourly':
                        time_col = "date_trunc('hour', \"timestamp\")"
                        time_end = "date_trunc('hour', now() at time zone 'utc')"
                elif granularity == 'daily':
                        time_col = "block_date"
                        time_end = "date_trunc('day', now() at time zone 'utc')"
                else:
                        raise ValueError("granularity must be 'hourly' or 'daily'")

                exec_string = f'''
                        SELECT
                                {time_col} AS ts,
                                SUM(
                                        base_fee_per_gas::NUMERIC * gas_used
                                        + COALESCE(blob_base_fee, 0)::NUMERIC * COALESCE(blob_gas_used, 0)
                                ) / 1e18 AS value
                        FROM public.ethereum_blocks
                        WHERE "timestamp" >= {time_end} - INTERVAL '{hours} hours'
                                AND "timestamp" < {time_end}
                        GROUP BY 1
                        ORDER BY 1
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(text(exec_string), conn)
                df['value'] = df['value'].astype(float)
                df['metric_key'] = 'eth_burned_eth'
                df['origin_key'] = 'ethereum'

                if granularity == 'hourly':
                        df['granularity'] = 'hourly'
                        df = df.rename(columns={'ts': 'timestamp'}).set_index(['metric_key', 'origin_key', 'timestamp', 'granularity'])
                else:
                        df = df.rename(columns={'ts': 'date'}).set_index(['metric_key', 'origin_key', 'date'])
                return df

        # Daily net CL staking rewards & yield, aggregated from hourly data in fact_kpis_granular (source: ethsupply.fyi).
        # Only complete days (all 24 hours present) are returned. Yield = daily rewards * 365 / avg staked ETH of the day.
        def get_eth_staking_cl_daily(self, days:int=3):
                exec_string = f'''
                        WITH h AS (
                                SELECT
                                        date_trunc('day', "timestamp")::date AS date,
                                        metric_key,
                                        SUM(value) AS value_sum,
                                        AVG(value) AS value_avg,
                                        COUNT(*) AS hours
                                FROM public.fact_kpis_granular
                                WHERE origin_key = 'ethereum'
                                        AND granularity = 'hourly'
                                        AND metric_key IN ('staking_rewards_cl_eth', 'eth_staked_eth')
                                        AND "timestamp" >= date_trunc('day', now() at time zone 'utc') - INTERVAL '{days} days'
                                        AND "timestamp" < date_trunc('day', now() at time zone 'utc')
                                GROUP BY 1,2
                        )
                        SELECT r.date, r.value_sum AS staking_rewards_cl_eth, r.value_sum * 365 / s.value_avg AS staking_yield_cl
                        FROM h r
                        JOIN h s ON s.date = r.date AND s.metric_key = 'eth_staked_eth'
                        WHERE r.metric_key = 'staking_rewards_cl_eth' AND r.hours = 24
                '''
                with self.engine.connect() as conn:
                        df = pd.read_sql(text(exec_string), conn)
                df = df.melt(id_vars=['date'], var_name='metric_key', value_name='value')
                df['origin_key'] = 'ethereum'
                return df.set_index(['metric_key', 'origin_key', 'date'])

        def insert_dune_execution_log(self, row: dict) -> int:
                """
                Append-only insert of one Dune execution (credit cost tracking, written by AdapterDune.log_execution_cost).
                Table: public.dune_execution_log (execution_id PK, query_id, query_name, params, performance, state, submitted_at,
                execution_started_at, execution_ended_at, pending_ms, execution_ms, compute_credits, result_rows, result_bytes,
                datapoints, dag_id, task_id, logged_at). Billed credits = compute_credits + result MB * plan export rate.
                """
                insert_sql = text("""
                    INSERT INTO public.dune_execution_log (
                        execution_id, query_id, query_name, params, performance, state, submitted_at, execution_started_at,
                        execution_ended_at, pending_ms, execution_ms, compute_credits, result_rows, result_bytes, datapoints, dag_id, task_id
                    ) VALUES (
                        :execution_id, :query_id, :query_name, :params, :performance, :state, :submitted_at, :execution_started_at,
                        :execution_ended_at, :pending_ms, :execution_ms, :compute_credits, :result_rows, :result_bytes, :datapoints, :dag_id, :task_id
                    )
                    ON CONFLICT (execution_id) DO NOTHING
                """)
                with self.engine.begin() as conn:
                        result = conn.execute(insert_sql, row)
                return result.rowcount

        def get_highlights_sent_log(self, channel: str, days: int = 10) -> pd.DataFrame:
                """
                Highlight messages already posted to `channel` with a highlight date in the last `days` days.
                Table: public.highlights_sent_log (see queries/postgres/highlights_sent_log_ddl.sql).
                """
                exec_string = text("""
                    SELECT channel, date, origin_key, metric_key, type, metric_group, kind, growth_pct_growth
                    FROM public.highlights_sent_log
                    WHERE channel = :channel
                        AND date >= current_date - make_interval(days => :days)
                """)
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn, params={"channel": channel, "days": days})
                return df

        def insert_highlights_sent_log(self, row: dict) -> int:
                """
                Append-only insert of one posted highlight message (written by other_highlights_bot right after sending).
                Expects keys: channel, date, origin_key, metric_key, type, metric_group, kind, growth_pct_growth.
                """
                insert_sql = text("""
                    INSERT INTO public.highlights_sent_log (channel, date, origin_key, metric_key, type, metric_group, kind, growth_pct_growth)
                    VALUES (:channel, :date, :origin_key, :metric_key, :type, :metric_group, :kind, :growth_pct_growth)
                    ON CONFLICT (channel, date, origin_key, metric_key, type) DO NOTHING
                """)
                with self.engine.begin() as conn:
                        result = conn.execute(insert_sql, row)
                return result.rowcount

        def get_trace_runs(self, origin_key: str, from_date) -> pd.DataFrame:
                """
                Days of the trace aggregation that are already loaded (public.sys_trace_runs) since `from_date`.
                Tables: src/queries/postgres/traces/traces_ddl.sql.
                """
                exec_string = text("""
                    SELECT date, source, ruleset_version, min_tx
                    FROM sys_trace_runs
                    WHERE origin_key = :origin_key AND date >= :from_date
                """)
                with self.engine.connect() as conn:
                        df = pd.read_sql(exec_string, conn, params={"origin_key": origin_key, "from_date": from_date})
                return df

        def upsert_trace_day(self, origin_key: str, date, files: dict, run_row: dict, dry_run: bool = False) -> dict:
                """
                Replaces one day of blockspace_fact_entry_usage / blockspace_fact_call_edges and its sys_trace_runs row,
                all in ONE transaction (delete + insert per (date, origin_key); hll columns can't go through upsert_table).

                files: CSVs written by src/adapters/traces/aggregate.export_csv -> keys usage, reg_tx, reg_users, edges.
                       reg_* hold one (row_id, register index, rank) per HyperLogLog register; the sketches are rebuilt
                       here with Postgres' own hll code, so they are byte-identical to sketches built in the database.
                run_row: source, ruleset_version, min_tx, tx_count, frame_count, usage_rows, edge_rows, stats, runtime_seconds.
                dry_run: load into session-temporary tables built from the real DDL (they shadow the real names) and
                         roll back. Nothing is written; works before the real tables exist. Returns sizes as well.
                Table names stay unqualified on purpose (that is what makes dry_run work).
                """
                from src.adapters.traces import hll

                day = str(date)
                staging = {
                        "usage": ("tmp_trace_usage", "row_id bigint, entry_address bytea, callee_address bytea, via_wallet boolean, "
                                                      "tx_count bigint, tx_count_success bigint, call_count bigint, users bigint"),
                        "reg_tx": ("tmp_trace_reg_tx", "row_id bigint, idx integer, rho integer"),
                        "reg_users": ("tmp_trace_reg_users", "row_id bigint, idx integer, rho integer"),
                        "edges": ("tmp_trace_edges", "caller_address bytea, callee_address bytea, call_type text, call_count bigint, "
                                                      "tx_count bigint, failed_call_count bigint, value_eth double precision, min_depth smallint"),
                }
                result = {"dry_run": dry_run}
                raw = self.engine.raw_connection()
                try:
                        cur = raw.cursor()
                        if dry_run:
                                ddl_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "queries", "postgres", "traces", "traces_ddl.sql")
                                with open(ddl_path) as fh:
                                        ddl = fh.read()
                                cur.execute(ddl.replace("CREATE TABLE IF NOT EXISTS public.", "CREATE TEMP TABLE ").replace(" ON public.", " ON "))
                        for name, (table, cols) in staging.items():
                                cur.execute(f"CREATE TEMP TABLE {table} ({cols}) ON COMMIT DROP")
                                with open(files[name]) as fh:
                                        cur.copy_expert(f"COPY {table} FROM STDIN WITH (FORMAT csv)", fh)
                        cur.execute("ANALYZE tmp_trace_usage; ANALYZE tmp_trace_reg_tx; ANALYZE tmp_trace_reg_users")

                        cur.execute("DELETE FROM blockspace_fact_entry_usage WHERE date = %s AND origin_key = %s", (day, origin_key))
                        cur.execute(f"""
                            INSERT INTO blockspace_fact_entry_usage
                                (date, origin_key, entry_address, callee_address, via_wallet, tx_count, tx_count_success, call_count, users, hll_tx, hll_users)
                            SELECT %s, %s, u.entry_address, u.callee_address, u.via_wallet, u.tx_count, u.tx_count_success, u.call_count, u.users,
                                   coalesce(t.s, hll_empty({hll.HLL_PARAMS_SQL})), coalesce(us.s, hll_empty({hll.HLL_PARAMS_SQL}))
                            FROM tmp_trace_usage u
                            LEFT JOIN (SELECT row_id, {hll.REBUILD_SQL_EXPR} AS s FROM tmp_trace_reg_tx GROUP BY 1) t ON t.row_id = u.row_id
                            LEFT JOIN (SELECT row_id, {hll.REBUILD_SQL_EXPR} AS s FROM tmp_trace_reg_users GROUP BY 1) us ON us.row_id = u.row_id
                        """, (day, origin_key))
                        result["usage_rows"] = cur.rowcount

                        cur.execute("DELETE FROM blockspace_fact_call_edges WHERE date = %s AND origin_key = %s", (day, origin_key))
                        cur.execute("""
                            INSERT INTO blockspace_fact_call_edges
                                (date, origin_key, caller_address, callee_address, call_type, call_count, tx_count, failed_call_count, value_eth, min_depth)
                            SELECT %s, %s, caller_address, callee_address, call_type, call_count, tx_count, failed_call_count, value_eth, min_depth
                            FROM tmp_trace_edges
                        """, (day, origin_key))
                        result["edge_rows"] = cur.rowcount

                        # sketch self-check on what was just written: union of all tx sketches, and the worst large row
                        cur.execute("""
                            SELECT hll_cardinality(hll_union_agg(hll_tx)),
                                   max(abs(hll_cardinality(hll_tx) - tx_count) / tx_count) FILTER (WHERE tx_count >= 1000),
                                   max(abs(hll_cardinality(hll_users) - users) / users) FILTER (WHERE users >= 1000)
                            FROM blockspace_fact_entry_usage WHERE date = %s AND origin_key = %s
                        """, (day, origin_key))
                        est, err_tx, err_users = cur.fetchone()
                        result["hll_tx_union_estimate"] = float(est) if est is not None else None
                        result["hll_tx_max_rel_error_large_rows"] = float(err_tx) if err_tx is not None else None
                        result["hll_users_max_rel_error_large_rows"] = float(err_users) if err_users is not None else None

                        stats = dict(run_row.get("stats") or {})
                        # The union of all tx sketches must match the exact number of transactions with usage
                        # (HLL error ~2.3%). Checked before the commit, so a day with broken sketches is never stored.
                        exact = stats.get("tx_usage")
                        if exact and exact > 10_000 and (est is None or abs(float(est) - exact) / exact > 0.10):
                                raise RuntimeError(f"Sketch check failed for {origin_key} {day}: union of hll_tx estimates {est} vs {exact} exact transactions")

                        stats.update({k: v for k, v in result.items() if k.startswith("hll_")})
                        cur.execute("""
                            INSERT INTO sys_trace_runs (origin_key, date, source, ruleset_version, min_tx, tx_count, frame_count,
                                                        usage_rows, edge_rows, stats, runtime_seconds, finished_at)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
                            ON CONFLICT (origin_key, date) DO UPDATE SET
                                source = EXCLUDED.source, ruleset_version = EXCLUDED.ruleset_version, min_tx = EXCLUDED.min_tx,
                                tx_count = EXCLUDED.tx_count, frame_count = EXCLUDED.frame_count, usage_rows = EXCLUDED.usage_rows,
                                edge_rows = EXCLUDED.edge_rows, stats = EXCLUDED.stats, runtime_seconds = EXCLUDED.runtime_seconds,
                                finished_at = EXCLUDED.finished_at
                        """, (origin_key, day, run_row["source"], run_row["ruleset_version"], run_row["min_tx"], run_row.get("tx_count"),
                              run_row.get("frame_count"), result["usage_rows"], result["edge_rows"], json.dumps(stats),
                              run_row.get("runtime_seconds")))

                        if dry_run:
                                cur.execute("""
                                    SELECT pg_total_relation_size('blockspace_fact_entry_usage'::regclass),
                                           pg_total_relation_size('blockspace_fact_call_edges'::regclass)
                                """)
                                result["usage_bytes"], result["edges_bytes"] = cur.fetchone()
                                raw.rollback()
                        else:
                                raw.commit()
                except Exception:
                        raw.rollback()
                        raise
                finally:
                        raw.close()
                return result

        def execute_trace_retention(self, origin_key: str, keep_days: int) -> dict:
                """
                Deletes trace aggregates older than `keep_days` days for one chain (blockspace_fact_entry_usage,
                blockspace_fact_call_edges) together with their sys_trace_runs rows, so the run log always says
                exactly which days are in the tables (a later backfill of a purged day is then not skipped as done).
                """
                deleted = {}
                with self.engine.begin() as conn:
                        for table in ("blockspace_fact_entry_usage", "blockspace_fact_call_edges", "sys_trace_runs"):
                                res = conn.execute(
                                        text(f"DELETE FROM {table} WHERE origin_key = :origin_key AND date < current_date - make_interval(days => :days)"),
                                        {"origin_key": origin_key, "days": int(keep_days)},
                                )
                                deleted[table] = res.rowcount
                return deleted

        # ------------------------------------------------------------------ label registry (reg_* tables)
        def get_reg_address_owner(self, origin_keys: list = None, include_pending: bool = True) -> pd.DataFrame:
                """
                Address -> owner_project from the label registry (vw_reg_address_owner; verdict 'delete' already excluded).
                address is returned as lowercase 0x hex. include_pending=False keeps only verdict 'approve'.
                """
                where, params = [], {}
                if origin_keys:
                        where.append("origin_key = ANY(:origin_keys)")
                        params["origin_keys"] = list(origin_keys)
                if not include_pending:
                        where.append("verdict = 'approve'")
                sql = ("SELECT '0x' || encode(address, 'hex') AS address, origin_key, owner_project, product_key, org_slug, "
                       "usage_category, contract_name, deployment_role, show_on_page, verdict, review_status, verification, "
                       "confidence, updated_at FROM vw_reg_address_owner"
                       + (" WHERE " + " AND ".join(where) if where else ""))
                with self.engine.connect() as conn:
                        return pd.read_sql(text(sql), conn, params=params)

        def get_reg_apps(self) -> pd.DataFrame:
                """All applications in the label registry (reg_apps) with their operating org."""
                with self.engine.connect() as conn:
                        return pd.read_sql(text("SELECT * FROM reg_apps ORDER BY slug"), conn)

        def get_reg_change_log(self, since: str = None, table_name: str = None) -> pd.DataFrame:
                """Label registry change log (reg_change_log), newest first. since: ISO timestamp, table_name: e.g. 'reg_addresses'."""
                where, params = [], {}
                if since:
                        where.append("changed_at >= :since")
                        params["since"] = since
                if table_name:
                        where.append("table_name = :table_name")
                        params["table_name"] = table_name
                sql = ("SELECT id, changed_at, table_name, row_key, action, actor, old_row, new_row FROM reg_change_log"
                       + (" WHERE " + " AND ".join(where) if where else "") + " ORDER BY id DESC")
                with self.engine.connect() as conn:
                        return pd.read_sql(text(sql), conn, params=params)
