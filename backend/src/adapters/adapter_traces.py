import os
import shutil
import time
from datetime import date, datetime, timedelta, timezone

from src.adapters.abstract_adapters import AbstractAdapter

#!# Trace-based contract usage (direct vs via other contracts), one day of one chain at a time:
#!#   source (frames) -> DuckDB ruleset (src/adapters/traces/aggregate.py) -> Postgres (DbConnector.upsert_trace_day)
#!# Tables must exist first: src/queries/postgres/traces/traces_ddl.sql
#!# Needs 'first_block_of_day' data in fact_kpis (a day is only loaded once the source holds its full block range).
#!# Contract level only: OLI labels are joined at read time, never during aggregation.

# Which frame-level source serves which chain. Switching a chain to another source (RPC, own node, ...) is a change
# here plus a new class in src/adapters/traces/sources/; rules and tables stay the same.
DEFAULT_CHAINS = {
    "ethereum": {"source": "aws_eth", "source_params": {}, "ruleset": {}},
}


class AdapterTraces(AbstractAdapter):
    """
    adapter_params:
        chains (dict): {origin_key: {'source': str, 'source_params': dict, 'ruleset': dict}}. Default DEFAULT_CHAINS.
        work_dir (str): scratch directory for the per-day DuckDB file (~1.5 GB per Ethereum day, removed after each day).
        memory_limit (str), threads (int): DuckDB limits. Defaults '6GB' / 4 (the Airflow host has 30 GB and an OOM history).
        block_tolerance (int): how many blocks the source may be short at either end of a day and still count as
                               complete. Only there because a block without transactions has no frames; on every day
                               checked so far the range matched exactly. Default 3.
    """

    def __init__(self, adapter_params: dict, db_connector):
        super().__init__("Traces", adapter_params, db_connector)
        self.chains = adapter_params.get("chains", DEFAULT_CHAINS)
        self.work_dir = adapter_params.get("work_dir", "/tmp/gtp_traces")
        self.memory_limit = adapter_params.get("memory_limit", "6GB")
        self.threads = int(adapter_params.get("threads", 4))
        self.block_tolerance = int(adapter_params.get("block_tolerance", 3))
        print(f"Adapter {self.name} initialized for chains {list(self.chains)}.")

    # ---------------------------------------------------------------- orchestration

    def run(self, load_params: dict) -> list:
        """
        load_params:
            origin_keys (list): chains to process. Default: all configured chains.
            lookback_days (int): process every day of the last N complete days that isn't loaded with the current
                                 ruleset yet. Default 7. Ignored when from_date is set.
            from_date / to_date (str 'YYYY-MM-DD'): explicit range (backfill). to_date defaults to yesterday.
            force (bool): reload days even if they are already loaded. Default False.
            dry_run (bool): run everything but roll the Postgres load back. Default False.
        Days that the source hasn't fully published yet are skipped, not failed. Returns one result dict per day.
        """
        from src.adapters.traces.rules import get_ruleset

        origin_keys = load_params.get("origin_keys") or list(self.chains)
        force = bool(load_params.get("force", False))
        dry_run = bool(load_params.get("dry_run", False))
        yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
        results = []
        for origin_key in origin_keys:
            cfg = self.chains[origin_key]
            rules = get_ruleset(origin_key, **cfg.get("ruleset", {}))
            if load_params.get("from_date"):
                first = date.fromisoformat(str(load_params["from_date"]))
                last = date.fromisoformat(str(load_params["to_date"])) if load_params.get("to_date") else yesterday
            else:
                last = yesterday
                first = last - timedelta(days=int(load_params.get("lookback_days", 7)) - 1)
            days = [first + timedelta(days=i) for i in range((last - first).days + 1)]

            if not force and not dry_run:
                runs = self.db_connector.get_trace_runs(origin_key, first)
                done = {
                    r.date for r in runs.itertuples()
                    if r.ruleset_version == rules.version and r.min_tx == rules.min_tx and r.source == cfg["source"]
                }
                days = [d for d in days if d not in done]
            print(f"{origin_key}: {len(days)} day(s) to process between {first} and {last}.")

            for day in days:
                ready, reason = self.is_ready(origin_key, day)
                if not ready:
                    print(f"{origin_key} {day}: skipped, {reason}")
                    results.append({"origin_key": origin_key, "date": str(day), "status": "skipped", "reason": reason})
                    continue
                res = self.run_day(origin_key, day, rules=rules, dry_run=dry_run)
                results.append(res)
        return results

    def is_ready(self, origin_key: str, day: date):
        """A day is ready once the source holds its block range: first block of the day .. first block of the next day - 1."""
        source = self._source(origin_key)
        rng = source.block_range(day)
        if rng is None:
            return False, "source has no data for this day yet"
        try:
            first = self.db_connector.get_first_block_of_the_day(origin_key, day)
            next_first = self.db_connector.get_first_block_of_the_day(origin_key, day + timedelta(days=1))
        except TypeError:
            return False, "first_block_of_day is missing in fact_kpis for this day or the next"
        last = next_first - 1
        if rng[0] < first or rng[1] > last:
            return False, f"source holds blocks {rng[0]}-{rng[1]}, outside the day's range {first}-{last}"
        # blocks without transactions have no frames, so the range may start / end a few blocks inside the day
        if rng[0] - first > self.block_tolerance or last - rng[1] > self.block_tolerance:
            return False, f"source holds blocks {rng[0]}-{rng[1]}, expected {first}-{last} (incomplete)"
        return True, {"first_block": rng[0], "last_block": rng[1]}

    def run_day(self, origin_key: str, day: date, rules=None, dry_run: bool = False, keep_work_dir: bool = False) -> dict:
        import duckdb

        from src.adapters.traces import aggregate
        from src.adapters.traces.rules import get_ruleset

        cfg = self.chains[origin_key]
        rules = rules or get_ruleset(origin_key, **cfg.get("ruleset", {}))
        source = self._source(origin_key)
        work = os.path.join(self.work_dir, f"{origin_key}_{day}")
        shutil.rmtree(work, ignore_errors=True)
        os.makedirs(work)
        t0 = time.time()
        con = None
        try:
            con = duckdb.connect(os.path.join(work, "frames.duckdb"))
            con.execute(f"SET memory_limit='{self.memory_limit}'; SET threads={self.threads}; "
                        f"SET preserve_insertion_order=false; SET temp_directory='{work}/tmp'")
            rng = source.block_range(day)
            n_frames = source.load_frames(day, con)
            t_load = time.time() - t0
            print(f"{origin_key} {day}: {n_frames:,} frames loaded from {source.name} in {t_load:.0f}s")

            stats = aggregate.run(con, rules)
            self._check(origin_key, day, stats)
            files = aggregate.export_csv(con, work)
            t_agg = time.time() - t0 - t_load
            stats.update({"first_block": rng[0], "last_block": rng[1], "seconds_load": round(t_load), "seconds_aggregate": round(t_agg)})
            stats["raw_tx_count"] = self._raw_tx_count(origin_key, day)
            if stats["raw_tx_count"] not in (None, 0, stats["tx_count"]):
                print(f"WARNING {origin_key} {day}: {stats['tx_count']:,} transactions in traces vs {stats['raw_tx_count']:,} in {origin_key}_tx")

            run_row = {
                "source": source.name, "ruleset_version": rules.version, "min_tx": rules.min_tx,
                "tx_count": stats["tx_count"], "frame_count": stats["frame_count"],
                "usage_rows": stats["usage_rows"], "edge_rows": stats["edge_rows"],
                "stats": stats, "runtime_seconds": round(time.time() - t0, 1),
            }
            try:
                loaded = self.db_connector.upsert_trace_day(origin_key, day, files, run_row, dry_run=dry_run)
            except Exception as e:
                if "UndefinedTable" in type(e).__name__ or "does not exist" in str(e):
                    raise RuntimeError("Trace tables are missing: run src/queries/postgres/traces/traces_ddl.sql first.") from e
                raise
            print(f"{origin_key} {day}: {'DRY RUN, ' if dry_run else ''}{loaded['usage_rows']:,} usage rows, "
                  f"{loaded['edge_rows']:,} edge rows in {time.time() - t0:.0f}s")
            return {"origin_key": origin_key, "date": str(day), "status": "dry_run" if dry_run else "loaded", **stats, **loaded}
        finally:
            if con is not None:
                con.close()
            if not keep_work_dir:
                shutil.rmtree(work, ignore_errors=True)

    def apply_retention(self, origin_keys: list, keep_days: int) -> dict:
        """Deletes aggregates older than keep_days per chain."""
        out = {}
        for origin_key in origin_keys:
            out[origin_key] = self.db_connector.execute_trace_retention(origin_key, keep_days)
            print(f"{origin_key}: retention {keep_days} days, deleted {out[origin_key]}")
        return out

    # ---------------------------------------------------------------- helpers

    def _source(self, origin_key: str):
        from src.adapters.traces.sources import get_source

        cfg = self.chains[origin_key]
        return get_source(cfg["source"], origin_key, cfg.get("source_params"))

    @staticmethod
    def _check(origin_key: str, day: date, stats: dict):
        """Refuse to load a day whose call trees are incomplete or whose transactions don't add up."""
        classes = sum(stats[k] for k in ("tx_usage", "tx_pure_transfer", "tx_wallet_or_infra_only", "tx_contract_creation", "tx_other"))
        problems = []
        if stats["frames_without_root"]:
            problems.append(f"{stats['frames_without_root']:,} frames belong to transactions without a root frame")
        if stats["frames_without_parent"]:
            problems.append(f"{stats['frames_without_parent']:,} frames have no parent frame")
        if classes != stats["tx_count"]:
            problems.append(f"transaction classes add up to {classes:,}, not {stats['tx_count']:,}")
        if problems:
            raise RuntimeError(f"Trace checks failed for {origin_key} {day}: " + "; ".join(problems))

    def _raw_tx_count(self, origin_key: str, day: date):
        """Transactions of the day in our own raw table (rolling window, so 0 for older days). None if there is no such table."""
        try:
            df = self.db_connector.execute_query(f"SELECT count(*) AS n FROM {origin_key}_tx WHERE block_date = '{day}'", load_df=True)
            return int(df.n.iloc[0])
        except Exception:
            return None
