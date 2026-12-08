from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task, Param
from src.misc.airflow_utils import alert_via_webhook

KEEP_DAYS = 92  # 3 months of trace aggregates per chain


@dag(
    default_args={
        'owner': 'mseidl',
        'retries': 1,
        'email_on_failure': False,
        'retry_delay': timedelta(minutes=15),
        'on_failure_callback': alert_via_webhook
    },
    dag_id='metrics_traces',
    description='Trace-based contract usage (direct vs via other contracts): call edges + entry usage per day',
    tags=['metrics', 'daily'],
    start_date=datetime(2026, 12, 8),
    schedule='15 05 * * *',  # AWS publishes day D at ~04:01 UTC on D+1; needs utility_first_block (00:10) for D+1
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,  # unpause after traces_ddl.sql has been run and duckdb + mmh3 are installed
    params={
        # Scheduled runs load every day of the last `lookback_days` that isn't loaded with the current ruleset yet.
        # Backfill: trigger manually with from_date (and optionally to_date), e.g. {"from_date": "2026-10-01"}.
        'lookback_days': Param(7, type='integer', minimum=1),
        'from_date': Param(None, type=['null', 'string']),
        'to_date': Param(None, type=['null', 'string']),
        'force': Param(False, type='boolean'),
        'dry_run': Param(False, type='boolean'),
    },
)
def etl():

    @task(execution_timeout=timedelta(hours=12))  # ~4 min per Ethereum day; a 3 month backfill is ~6 hours
    def run_ethereum():
        from airflow.sdk import get_current_context
        from src.db_connector import DbConnector
        from src.adapters.adapter_traces import AdapterTraces

        params = get_current_context()['params']
        db_connector = DbConnector()
        ad = AdapterTraces({}, db_connector)
        results = ad.run({
            'origin_keys': ['ethereum'],
            'lookback_days': params['lookback_days'],
            'from_date': params['from_date'],
            'to_date': params['to_date'],
            'force': params['force'],
            'dry_run': params['dry_run'],
        })
        for r in results:
            print(r['date'], r['status'], r.get('reason', ''))

        # A day that is still not loadable after 3 days is not "late", something is wrong (file missing, block range
        # off, first_block_of_day missing). Fail so the alert fires; loaded days stay loaded.
        stale_before = str((datetime.now(timezone.utc) - timedelta(days=3)).date())
        stale = [r for r in results if r['status'] == 'skipped' and r['date'] < stale_before]
        if stale:
            raise RuntimeError(f"{len(stale)} day(s) older than 3 days could not be loaded: "
                               + "; ".join(f"{r['date']}: {r['reason']}" for r in stale[:5]))

    @task()
    def apply_retention():
        from src.db_connector import DbConnector
        from src.adapters.adapter_traces import AdapterTraces

        db_connector = DbConnector()
        ad = AdapterTraces({}, db_connector)
        ad.apply_retention(['ethereum'], KEEP_DAYS)

    run_ethereum() >> apply_retention()

etl()
