"""Customer datasets for the paid growthepie API service.

Each dataset is written as parquet plus a manifest, and an index lists them all:

    <root>/<name>/v<version>/<name>.parquet
    <root>/<name>/v<version>/manifest.json
    <root>/index.json

The API box mirrors <root> and queries the parquet files with DuckDB.

<root> must not be publicly reachable. CloudFront serves the whole public bucket
(S3_CF_BUCKET, `growthepie`) from one origin, so any prefix in it is public. Use a
separate bucket that CloudFront does not serve, or a local folder for testing.

These datasets are a contract with paying customers: columns are only added within
a version; renaming or removing a column means a new version.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
from datetime import datetime, timezone
from typing import Dict, Iterable, List, Optional

import pandas as pd


def _now_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _column_type(series: pd.Series) -> str:
    kind = series.dtype.kind
    if kind in "iu":
        return "integer"
    if kind == "f":
        return "float"
    if kind == "b":
        return "boolean"
    if kind == "M":
        return "timestamp"
    sample = series.dropna()
    if len(sample) and hasattr(sample.iloc[0], "isoformat"):
        return "date"
    if len(sample) and isinstance(sample.iloc[0], (list, tuple)):
        return "list"
    return "string"


class DatasetWriter:
    """Writes parquet + manifest files to a local folder or a private S3 location."""

    def __init__(self, root: str):
        self.root = root.rstrip("/")
        self.is_s3 = self.root.startswith("s3://")
        if self.is_s3:
            import boto3

            self.bucket, _, prefix = self.root[len("s3://"):].partition("/")
            self.prefix = prefix.strip("/")
            public_bucket = os.getenv("S3_CF_BUCKET", "growthepie")
            if self.bucket == public_bucket:
                raise ValueError(
                    f"Refusing to write API datasets to '{self.bucket}': CloudFront serves that "
                    "whole bucket publicly. Use a private bucket instead."
                )
            self.s3 = boto3.client("s3")
        else:
            os.makedirs(self.root, exist_ok=True)

    def _key(self, path: str) -> str:
        return f"{self.prefix}/{path}" if self.prefix else path

    def _put(self, path: str, data: bytes, content_type: str) -> None:
        if self.is_s3:
            self.s3.put_object(Bucket=self.bucket, Key=self._key(path), Body=data, ContentType=content_type)
        else:
            full = os.path.join(self.root, path)
            os.makedirs(os.path.dirname(full), exist_ok=True)
            with open(full, "wb") as f:
                f.write(data)

    def _get(self, path: str) -> Optional[bytes]:
        if self.is_s3:
            try:
                return self.s3.get_object(Bucket=self.bucket, Key=self._key(path))["Body"].read()
            except self.s3.exceptions.NoSuchKey:
                return None
        full = os.path.join(self.root, path)
        if not os.path.exists(full):
            return None
        with open(full, "rb") as f:
            return f.read()

    def write(self, name: str, df: pd.DataFrame, version: int, description: str,
              columns: Dict[str, Dict[str, str]], source: str) -> dict:
        """Write one dataset. The manifest is written after the parquet file, so a
        reader that sees a manifest can rely on its file being complete."""
        missing = [c for c in df.columns if c not in columns]
        if missing:
            raise ValueError(f"{name}: columns without a schema entry: {missing}")

        buf = io.BytesIO()
        df.to_parquet(buf, index=False)
        data = buf.getvalue()
        file_path = f"{name}/v{version}/{name}.parquet"
        self._put(file_path, data, "application/vnd.apache.parquet")

        manifest = {
            "name": name,
            "version": version,
            "description": description,
            "source": source,
            "last_updated_utc": _now_utc(),
            "row_count": int(len(df)),
            "columns": [
                {"name": col, "type": _column_type(df[col]), **columns[col]}
                for col in df.columns
            ],
            "files": [{"path": file_path, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}],
        }
        self._put(f"{name}/v{version}/manifest.json",
                  json.dumps(manifest, indent=2).encode(), "application/json")
        return manifest

    def write_index(self, manifests: Iterable[dict]) -> dict:
        """Merge the given manifests into index.json (other datasets in it are kept)."""
        existing = self._get("index.json")
        index = json.loads(existing) if existing else {"datasets": {}}
        for m in manifests:
            index["datasets"][m["name"]] = {
                "version": m["version"],
                "description": m["description"],
                "last_updated_utc": m["last_updated_utc"],
                "row_count": m["row_count"],
                "manifest": f"{m['name']}/v{m['version']}/manifest.json",
            }
        index["last_updated_utc"] = _now_utc()
        self._put("index.json", json.dumps(index, indent=2, sort_keys=True).encode(), "application/json")
        return index


class ApiDatasets:
    """Builds the API datasets from existing growthepie queries and configs.

    Chain/metric configs, the metric definitions and the fundamentals query come from
    JSONCreation so the API uses the same rules as the website."""

    DATASETS = ["fundamentals_daily", "chains", "metrics", "apps", "contracts"]

    # Units that differ from the metric config because get_all_data converts the values.
    UNIT_OVERRIDES = {"gas_per_second": "mgas_per_second"}

    # Cross-chain user metrics are sold as paid user insights, not in fundamentals_daily.
    USER_INSIGHT_KEYS = {"user_base_daily", "user_base_weekly", "user_base_monthly", "cca_last7d_exclusive"}

    def __init__(self, db_connector, writer: DatasetWriter, api_version: str = "v1", json_creator=None):
        if json_creator is None:
            from src.api.json_creation import JSONCreation

            json_creator = JSONCreation(None, None, db_connector, api_version)
        self.jc = json_creator
        self.db_connector = db_connector
        self.writer = writer

    # -- helpers ---------------------------------------------------------------

    def api_chains(self) -> list:
        """Chains customers get: shown in the API main section and flagged PROD."""
        return [c for c in self.jc.main_config if c.api_in_main and c.api_deployment_flag == "PROD"]

    def _metric_units(self) -> Dict[str, Dict[str, str]]:
        """metric_key -> {metric, unit}; units pair up with metric_keys by position."""
        out = {}
        for metric, cfg in self.jc.metrics.items():
            units = list(cfg.get("units", {}).keys())
            for i, key in enumerate(cfg.get("metric_keys", [])):
                out[key] = {"metric": metric, "unit": units[i] if i < len(units) else (units[0] if units else None)}
        for key, unit in self.UNIT_OVERRIDES.items():
            if key in out:
                out[key]["unit"] = unit
        return out

    # -- builders --------------------------------------------------------------

    def build_fundamentals_daily(self) -> pd.DataFrame:
        # get_all_data is what the website exports use: same metric list (plus the extra
        # activity metrics such as aa_last7d, waa, maa) and the same unit conversions
        # (gas_per_second in Mgas/s).
        chains = self.api_chains()
        df = self.jc.get_all_data()
        df = df[df.origin_key.isin([c.origin_key for c in chains])]
        df = df[~df.metric_key.isin(self.USER_INSIGHT_KEYS)]
        df = df[["metric_key", "origin_key", "date", "value"]].copy()

        for chain in chains:
            for metric in chain.api_exclude_metrics or []:
                if metric != "blockspace" and metric in self.jc.metrics:
                    keys = self.jc.metrics[metric]["metric_keys"]
                    df = df[~((df.origin_key == chain.origin_key) & (df.metric_key.isin(keys)))]

        df["date"] = df["date"].dt.date
        return df.sort_values(["metric_key", "origin_key", "date"]).reset_index(drop=True)

    def build_metrics(self, extra_keys: Iterable[str] = ()) -> pd.DataFrame:
        """One row per metric key. extra_keys are keys present in fundamentals_daily
        without an entry in the metric config (aa_last7d, waa, ...): listed with unit
        'value' so every key in fundamentals_daily is described."""
        rows = []
        units = self._metric_units()
        for key in sorted(set(extra_keys) - set(units)):
            rows.append({"metric_key": key, "metric": key, "name": None, "category": "activity",
                         "unit": "value", "monthly_agg": None, "all_l2s_aggregate": None, "url_path": None})
        for metric, cfg in self.jc.metrics.items():
            for key in cfg.get("metric_keys", []):
                rows.append({
                    "metric_key": key,
                    "metric": metric,
                    "name": cfg.get("name"),
                    "category": cfg.get("category"),
                    "unit": units.get(key, {}).get("unit"),
                    "monthly_agg": cfg.get("monthly_agg"),
                    "all_l2s_aggregate": cfg.get("all_l2s_aggregate"),
                    "url_path": cfg.get("url_path"),
                })
        return pd.DataFrame(rows)

    def build_chains(self) -> pd.DataFrame:
        rows = []
        for c in self.api_chains():
            rows.append({
                "origin_key": c.origin_key,
                "name": c.name,
                "name_short": c.name_short,
                "chain_type": c.chain_type,
                "evm_chain_id": c.evm_chain_id,
                "caip2": c.caip2,
                "company": c.company,
                "maturity": c.maturity,
                "ecosystem": list(c.ecosystem or []),
                "launch_date": c.metadata_launch_date,
                "da_layer": c.metadata_da_layer,
                "technology": c.metadata_technology,
                "purpose": c.metadata_purpose,
                "raas": c.metadata_raas,
                "gas_token": c.metadata_gas_token,
                "symbol": c.metadata_symbol,
                "description": c.metadata_description,
            })
        return pd.DataFrame(rows)

    def build_apps(self) -> pd.DataFrame:
        df = self.db_connector.get_active_projects(add_category=True, filtered_by_chains=self.jc.chains_list_in_api_apps)
        df = df.rename(columns={"name": "owner_project"})
        return df.sort_values("owner_project").reset_index(drop=True)

    def build_contracts(self) -> pd.DataFrame:
        # Same source and filter as the public oli/project_labels.parquet export, limited
        # to the chains in the chains dataset (drops deprecated, DEV and testnet chains).
        exec_string = """
            SELECT
                concat('0x', encode(address, 'hex')) AS address,
                origin_key,
                caip2,
                contract_name,
                owner_project,
                usage_category
            FROM public.vw_oli_label_pool_gold_pivoted_v2
            WHERE owner_project IS NOT NULL
        """
        with self.db_connector.engine.connect() as connection:
            df = pd.read_sql(exec_string, connection)
        df = df[df.origin_key.isin([c.origin_key for c in self.api_chains()])]
        return df.sort_values(["address", "origin_key"]).reset_index(drop=True)

    # -- schemas ---------------------------------------------------------------

    def specs(self) -> Dict[str, dict]:
        return {
            "fundamentals_daily": {
                "version": 1,
                "description": "Daily chain metrics, one row per metric, chain and day.",
                "source": "public.fact_kpis via JSONCreation.get_all_data (same metrics and units as the website); PROD chains in the API main section",
                "columns": {
                    "metric_key": {"description": "Metric key; see the metrics dataset for name and unit"},
                    "origin_key": {"description": "Chain key; see the chains dataset"},
                    "date": {"description": "UTC day"},
                    "value": {"description": "Value in the metric's unit"},
                },
            },
            "metrics": {
                "version": 1,
                "description": "One row per chain metric key, with its name, category and unit.",
                "source": "src/config.py gtp_metrics_new['chains']",
                "columns": {
                    "metric_key": {"description": "Key used in fundamentals_daily"},
                    "metric": {"description": "Metric group (one group can have usd and eth keys)"},
                    "name": {"description": "Display name"},
                    "category": {"description": "Metric category on growthepie.com"},
                    "unit": {"description": "Unit of the value (usd, eth, value, ...)"},
                    "monthly_agg": {"description": "How daily values aggregate to a month"},
                    "all_l2s_aggregate": {"description": "How chains aggregate to an all-L2s total"},
                    "url_path": {"description": "Path of the metric page on growthepie.com"},
                },
            },
            "chains": {
                "version": 1,
                "description": "One row per chain available in the API.",
                "source": "main_config (PROD chains in the API main section)",
                "columns": {
                    "origin_key": {"description": "Chain key used across all datasets"},
                    "name": {"description": "Display name"},
                    "name_short": {"description": "Short display name"},
                    "chain_type": {"description": "Chain type in main_config"},
                    "evm_chain_id": {"description": "EVM chain id"},
                    "caip2": {"description": "CAIP-2 chain identifier"},
                    "company": {"description": "Company behind the chain"},
                    "maturity": {"description": "growthepie maturity level"},
                    "ecosystem": {"description": "Ecosystems the chain belongs to"},
                    "launch_date": {"description": "Launch date"},
                    "da_layer": {"description": "Data availability layer"},
                    "technology": {"description": "Technology"},
                    "purpose": {"description": "Purpose"},
                    "raas": {"description": "Rollup-as-a-service provider"},
                    "gas_token": {"description": "Gas token"},
                    "symbol": {"description": "Native token symbol"},
                    "description": {"description": "Short description"},
                },
            },
            "apps": {
                "version": 1,
                "description": "One row per active app (owner_project) on chains in the apps section.",
                "source": "DbConnector.get_active_projects (OSS directory + 30-day activity)",
                "columns": None,  # filled from the query's columns at build time
            },
            "contracts": {
                "version": 1,
                "description": "Contracts labelled with an owner_project, one row per address and chain.",
                "source": "public.vw_oli_label_pool_gold_pivoted_v2 (owner_project not null), chains in the chains dataset",
                "columns": {
                    "address": {"description": "Contract address, 0x-prefixed lowercase hex"},
                    "origin_key": {"description": "Chain key"},
                    "caip2": {"description": "CAIP-2 chain identifier"},
                    "contract_name": {"description": "Contract name"},
                    "owner_project": {"description": "App the contract belongs to; see the apps dataset"},
                    "usage_category": {"description": "OLI usage category"},
                },
            },
        }

    # -- run -------------------------------------------------------------------

    def run(self, names: Optional[List[str]] = None) -> dict:
        names = names or self.DATASETS
        specs = self.specs()
        manifests = []
        fundamentals_keys: List[str] = []
        # fundamentals first, so the metrics dataset can describe every key it contains
        for name in sorted(names, key=lambda n: n != "fundamentals_daily"):
            if name not in specs:
                raise ValueError(f"Unknown dataset {name}; known: {list(specs)}")
            if name == "metrics":
                df = self.build_metrics(extra_keys=fundamentals_keys)
            else:
                df = getattr(self, f"build_{name}")()
            if name == "fundamentals_daily":
                fundamentals_keys = df.metric_key.unique().tolist()
            spec = specs[name]
            columns = spec["columns"] or {c: {"description": ""} for c in df.columns}
            manifest = self.writer.write(name, df, spec["version"], spec["description"], columns, spec["source"])
            manifests.append(manifest)
            print(f"DONE -- dataset {name} v{spec['version']}: {manifest['row_count']} rows")
        return self.writer.write_index(manifests)


if __name__ == "__main__":
    # Local run, e.g.:  python -m src.api.api_datasets --root /tmp/api_datasets
    # A --root of s3://<private-bucket>/<prefix> writes to S3; the public bucket is refused.
    import argparse

    from src.db_connector import DbConnector

    parser = argparse.ArgumentParser(description="Build the API service datasets")
    parser.add_argument("--root", required=True, help="Local folder or s3://<private-bucket>/<prefix>")
    parser.add_argument("--datasets", nargs="*", default=None, help=f"Subset of {ApiDatasets.DATASETS}")
    args = parser.parse_args()
    ApiDatasets(DbConnector(), DatasetWriter(args.root)).run(args.datasets)
