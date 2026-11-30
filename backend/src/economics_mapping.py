"""
Economics mapping (L2 settlement / DA cost attribution) with Postgres as the source of truth.

Replaces economics_da/economics_mapping.yml in gtp-dna plus its GitHub workflows:
    - sys_economics_mapping        current mapping (shape unchanged so all SQL readers keep working)
    - sys_economics_mapping_log    append-only change history (who/what/why), replaces git history
    - dune.growthepie.l2economics_mapping   pushed from here (sync_to_dune), replaces update_economics_dune.yml

Every write goes through apply_changes(): the full target mapping is validated, the diff against the current
table is applied in one transaction and each changed row is logged. Manual edits use the same path:

    python -m src.economics_mapping export  mapping.yml          # current table as YAML (old gtp-dna format)
    # ... edit mapping.yml ...
    python -m src.economics_mapping apply   mapping.yml --reason "..." [--allow-delete] [--dry-run]
    python -m src.economics_mapping sync-dune [--dry-run]
    python -m src.economics_mapping migrate [--dry-run]           # one-off: load the YAML from gtp-dna main

Formats:
    canonical df (this module): origin_key, name, settlement_layer (l1|beacon|celestia|eigenda), from_address,
                                to_address, method, namespace, start_block, end_block, comment  -- None = wildcard
    db (sys_economics_mapping):  da_layer names (da_ethereum_calldata, ...) and 'NA' instead of NULL in key columns
    dune (l2economics_mapping):  l2, name, settlement_layer, from_address, to_address, method, namespace
                                 (celestia only), start_block, end_block -- identical to the old GitHub upload
"""

import hashlib
import io
import json
import os
import re
from datetime import datetime, timezone

import pandas as pd
from sqlalchemy import text

SCHEMA = "public"
MAPPING_TABLE = "sys_economics_mapping"
LOG_TABLE = "sys_economics_mapping_log"

LAYER_TO_DB = {
    "l1": "da_ethereum_calldata",
    "beacon": "da_ethereum_blobs",
    "celestia": "da_celestia",
    "eigenda": "eigenda",
}
DB_TO_LAYER = {v: k for k, v in LAYER_TO_DB.items()}
LAYER_ORDER = ["l1", "beacon", "celestia", "eigenda"]
NAMESPACE_LAYERS = ("celestia", "eigenda")

KEY_COLS = ["origin_key", "settlement_layer", "from_address", "to_address", "method", "namespace"]
VALUE_COLS = ["name", "start_block", "end_block", "comment"]
CANONICAL_COLS = ["origin_key", "name", "settlement_layer", "from_address", "to_address", "method",
                  "namespace", "start_block", "end_block", "comment"]
DB_KEY_COLS = ["origin_key", "da_layer", "from_address", "to_address", "method", "namespace"]
NA = "NA"

DUNE_TABLE_URL = "https://api.dune.com/api/v1/table/growthepie/l2economics_mapping"
DUNE_MIN_ROWS = 100            # refuse to push an obviously broken mapping
DUNE_MAX_SHRINK = 0.8          # refuse to push if the row count drops below 80% of the last push

ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")
METHOD_RE = re.compile(r"^0x[0-9a-fA-F]{8}$")


# ---------------------------------------------------------------------------
# format conversion
# ---------------------------------------------------------------------------

def _none(v):
    """Normalise empty/NaN/'NA' to None, keep everything else."""
    if v is None:
        return None
    if isinstance(v, float) and pd.isna(v):
        return None
    if v is pd.NA or v is pd.NaT:
        return None
    if isinstance(v, str) and v == NA:
        return None
    return v


def _int_or_none(v):
    v = _none(v)
    return None if v is None else int(v)


def _canonical(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for c in CANONICAL_COLS:
        if c not in df.columns:
            df[c] = None
    df = df[CANONICAL_COLS].astype(object)
    # build object Series explicitly: Series.map() would coerce int/None to float/NaN
    for c in CANONICAL_COLS:
        f = _int_or_none if c in ("start_block", "end_block") else _none
        df[c] = pd.Series([f(v) for v in df[c]], index=df.index, dtype=object)
    # namespace only exists for AltDA layers (same as convert_economics_mapping_into_df)
    df.loc[~df["settlement_layer"].isin(NAMESPACE_LAYERS), "namespace"] = None
    return df.reset_index(drop=True)


def yaml_to_df(data: dict) -> pd.DataFrame:
    """economics_mapping.yml (dict) -> canonical df. Keeps comment/start_block/end_block."""
    rows = []
    for origin_key, layers in data.items():
        for layer, filters in layers.items():
            if not isinstance(filters, list):
                continue
            for f in filters:
                rows.append({
                    "origin_key": origin_key,
                    "name": layers.get("name"),
                    "settlement_layer": layer,
                    "from_address": f.get("from_address"),
                    "to_address": f.get("to_address"),
                    "method": f.get("method"),
                    "namespace": f.get("namespace"),
                    "start_block": f.get("start_block"),
                    "end_block": f.get("end_block"),
                    "comment": f.get("comment"),
                })
    return _canonical(pd.DataFrame(rows, columns=CANONICAL_COLS))


def df_to_yaml_dict(df: pd.DataFrame) -> dict:
    """canonical df -> dict in the old economics_mapping.yml layout (for exports / manual edits)."""
    df = _canonical(df)
    df["_layer_order"] = df["settlement_layer"].map(lambda x: LAYER_ORDER.index(x) if x in LAYER_ORDER else 99)
    df = df.sort_values(["origin_key", "_layer_order", "from_address", "to_address", "method", "namespace"],
                        na_position="first", kind="stable")
    out = {}
    for origin_key, g in df.groupby("origin_key", sort=False):
        chain = {"name": g["name"].dropna().iloc[0] if g["name"].notna().any() else None}
        for layer, gl in g.groupby("settlement_layer", sort=False):
            entries = []
            for r in gl.itertuples(index=False):
                e = {"from_address": r.from_address, "to_address": r.to_address, "method": r.method}
                if layer in NAMESPACE_LAYERS or r.namespace is not None:
                    e["namespace"] = r.namespace
                if r.start_block is not None:
                    e["start_block"] = int(r.start_block)
                if r.end_block is not None:
                    e["end_block"] = int(r.end_block)
                e["comment"] = r.comment
                entries.append(e)
            chain[layer] = entries
        out[origin_key] = chain
    return out


def db_to_df(df_db: pd.DataFrame) -> pd.DataFrame:
    df = df_db.copy()
    df["settlement_layer"] = df["da_layer"].map(lambda x: DB_TO_LAYER.get(x, x))
    return _canonical(df)


def df_to_db(df: pd.DataFrame) -> pd.DataFrame:
    df = _canonical(df)
    out = df.copy()
    out["da_layer"] = out["settlement_layer"].map(LAYER_TO_DB)
    for c in ["from_address", "to_address", "method", "namespace"]:
        out[c] = out[c].map(lambda v: NA if v is None else v)
    return out[["origin_key", "da_layer", "name", "namespace", "from_address", "to_address", "method",
                "comment", "start_block", "end_block"]]


def to_dune_df(df: pd.DataFrame) -> pd.DataFrame:
    """canonical df -> frame uploaded to dune.growthepie.l2economics_mapping (same as the old GitHub script)."""
    df = _canonical(df)
    out = pd.DataFrame({
        "l2": df["origin_key"],
        "name": df["name"],
        "settlement_layer": df["settlement_layer"],
        "from_address": df["from_address"],
        "to_address": df["to_address"],
        "method": df["method"],
        "namespace": df["namespace"].where(df["settlement_layer"] == "celestia", None),
        "start_block": df["start_block"],
        "end_block": df["end_block"],
    })
    out["start_block"] = out["start_block"].astype("Int64")
    out["end_block"] = out["end_block"].astype("Int64")
    return out


# ---------------------------------------------------------------------------
# validation
# ---------------------------------------------------------------------------

def _lower(v):
    return v.lower() if isinstance(v, str) else v


def validate(df: pd.DataFrame) -> list:
    """Returns a list of error strings (empty = valid). Superset of gtp-dna validate_economics_mapping.py."""
    df = _canonical(df)
    errors = []

    bad_layer = df[~df["settlement_layer"].isin(LAYER_ORDER)]
    for r in bad_layer.itertuples():
        errors.append(f"{r.origin_key}: unsupported settlement_layer '{r.settlement_layer}'")

    for col in ["from_address", "to_address"]:
        bad = df[df[col].notna() & ~df[col].astype(str).str.match(ADDRESS_RE)]
        for r in bad.itertuples():
            errors.append(f"{r.origin_key}/{r.settlement_layer}: invalid {col} '{getattr(r, col)}'")

    bad = df[df["method"].notna() & ~df["method"].astype(str).str.match(METHOD_RE)]
    for r in bad.itertuples():
        errors.append(f"{r.origin_key}/{r.settlement_layer}: invalid method '{r.method}'")

    for col in ["from_address", "to_address", "method", "namespace", "origin_key", "name"]:
        bad = df[df[col].map(lambda v: isinstance(v, str) and v.strip() == "")]
        for r in bad.itertuples():
            errors.append(f"{r.origin_key}/{r.settlement_layer}: empty string in {col} (use null)")

    empty = df[df[["from_address", "to_address", "method", "namespace"]].isna().all(axis=1)]
    for r in empty.itertuples():
        errors.append(f"{r.origin_key}/{r.settlement_layer}: entry matches everything (all of from/to/method/namespace null)")

    for r in df[df["name"].isna()].itertuples():
        errors.append(f"{r.origin_key}: missing chain name")
    names = df.groupby("origin_key")["name"].nunique()
    for ok in names[names > 1].index:
        errors.append(f"{ok}: inconsistent chain names {sorted(df.loc[df.origin_key == ok, 'name'].dropna().unique())}")

    rng = df[df["start_block"].notna() & df["end_block"].notna()]
    for r in rng[rng["start_block"] > rng["end_block"]].itertuples():
        errors.append(f"{r.origin_key}/{r.settlement_layer}: start_block > end_block")

    # duplicates, case-insensitive (addresses are case-insensitive on Dune)
    low = df[KEY_COLS].map(_lower) if hasattr(df, "map") else df[KEY_COLS].applymap(_lower)
    dup = df[low.duplicated(keep=False)]
    for r in dup.itertuples():
        errors.append(f"{r.origin_key}/{r.settlement_layer}: duplicate entry from={r.from_address} to={r.to_address} "
                      f"method={r.method} namespace={r.namespace}")
    return errors


MATCH_FIELDS = ["from_address", "to_address", "method", "namespace"]


def _covers(a: dict, b: dict) -> bool:
    """True if every transaction matched by entry b is also matched by entry a (null = wildcard)."""
    return all(a[f] is None or (b[f] is not None and _lower(a[f]) == _lower(b[f])) for f in MATCH_FIELDS)


def _ranges_overlap(a_start, a_end, b_start, b_end):
    lo = max(a_start if a_start is not None else -1, b_start if b_start is not None else -1)
    hi = min(a_end if a_end is not None else 10**12, b_end if b_end is not None else 10**12)
    return lo <= hi


def find_conflicts(entry: dict, df: pd.DataFrame) -> pd.DataFrame:
    """
    Existing entries (any chain, same settlement layer, overlapping block range) that contain `entry` or are
    contained by it. The Dune join is non-exclusive, so such a pair counts the same transactions twice
    (e.g. a specific from_address added under an existing from_address=null wildcard). Exact duplicates included.
    Partial overlaps (e.g. taiko's method-only wildcards vs. an address-only entry) are not flagged.
    """
    entry = _canonical(pd.DataFrame([entry])).to_dict("records")[0]
    df = _canonical(df)
    same_layer = df[df["settlement_layer"] == entry["settlement_layer"]]
    mask = [
        (_covers(r, entry) or _covers(entry, r))
        and _ranges_overlap(entry["start_block"], entry["end_block"], r["start_block"], r["end_block"])
        for r in same_layer.to_dict("records")
    ]
    return same_layer[mask] if mask else same_layer.iloc[0:0]


# ---------------------------------------------------------------------------
# read / diff / write
# ---------------------------------------------------------------------------

def load_mapping(db_connector) -> pd.DataFrame:
    """Current mapping from Postgres as canonical df."""
    with db_connector.engine.connect() as conn:
        df_db = pd.read_sql(text(f"SELECT * FROM {SCHEMA}.{MAPPING_TABLE}"), conn)
    return db_to_df(df_db)


def _key(r) -> tuple:
    return tuple(r[c] for c in KEY_COLS)


def _row_dict(r) -> dict:
    return {c: (int(r[c]) if c in ("start_block", "end_block") and r[c] is not None else r[c]) for c in CANONICAL_COLS}


def plan_changes(current: pd.DataFrame, target: pd.DataFrame) -> dict:
    """Diff two canonical dfs by exact key -> {'add': [rows], 'delete': [rows], 'update': [(before, after)]}."""
    # to_dict('records') instead of iterrows(): iterrows infers a row dtype and turns None into NaN
    cur = {_key(r): _row_dict(r) for r in _canonical(current).to_dict("records")}
    tgt = {_key(r): _row_dict(r) for r in _canonical(target).to_dict("records")}
    add = [tgt[k] for k in tgt if k not in cur]
    delete = [cur[k] for k in cur if k not in tgt]
    update = [(cur[k], tgt[k]) for k in tgt if k in cur and any(cur[k][c] != tgt[k][c] for c in VALUE_COLS)]
    return {"add": add, "delete": delete, "update": update}


def _db_params(row: dict) -> dict:
    d = df_to_db(pd.DataFrame([row])).iloc[0].to_dict()
    for c in ("start_block", "end_block"):
        d[c] = None if pd.isna(d[c]) else int(d[c])
    return d


def _insert_log(conn, action, source, reason=None, row=None, payload=None):
    p = _db_params(row) if row is not None else {}
    conn.execute(text(f"""
        INSERT INTO {SCHEMA}.{LOG_TABLE}
            (action, source, origin_key, da_layer, from_address, to_address, method, namespace, reason, payload)
        VALUES (:action, :source, :origin_key, :da_layer, :from_address, :to_address, :method, :namespace, :reason,
                CAST(:payload AS jsonb))
    """), {
        "action": action, "source": source, "reason": reason,
        "origin_key": p.get("origin_key"), "da_layer": p.get("da_layer"),
        "from_address": p.get("from_address"), "to_address": p.get("to_address"),
        "method": p.get("method"), "namespace": p.get("namespace"),
        "payload": json.dumps(payload, default=str) if payload is not None else None,
    })


def log_event(db_connector, action: str, source: str, reason: str = None, row: dict = None, payload: dict = None):
    """Append one non-mapping event (alert, dune_sync, ...) to the log."""
    with db_connector.engine.begin() as conn:
        _insert_log(conn, action, source, reason, row, payload)


def apply_changes(db_connector, target: pd.DataFrame, source: str, reason: str,
                  allow_delete: bool = False, dry_run: bool = False) -> dict:
    """
    Make sys_economics_mapping equal to `target` (canonical df): validate, diff, apply in one transaction, log each row.
    Deletes are refused unless allow_delete (automated callers never delete; deprecate with end_block instead).
    Returns the plan. Raises ValueError on validation errors.
    """
    errors = validate(target)
    if errors:
        raise ValueError("economics mapping validation failed:\n" + "\n".join(errors[:50]))

    current = load_mapping(db_connector)
    plan = plan_changes(current, target)
    if plan["delete"] and not allow_delete:
        raise ValueError(f"{len(plan['delete'])} rows would be deleted; pass allow_delete=True to confirm "
                         f"(or set end_block to deprecate an entry instead)")
    print(f"economics mapping plan ({source}): +{len(plan['add'])} add, ~{len(plan['update'])} update, "
          f"-{len(plan['delete'])} delete")
    if dry_run or not any(plan.values()):
        return plan

    with db_connector.engine.begin() as conn:
        for row in plan["delete"]:
            p = _db_params(row)
            conn.execute(text(f"""
                DELETE FROM {SCHEMA}.{MAPPING_TABLE}
                WHERE origin_key = :origin_key AND da_layer = :da_layer AND namespace = :namespace
                  AND from_address = :from_address AND to_address = :to_address AND method = :method
            """), p)
            _insert_log(conn, "delete", source, reason, row, {"before": row})
        for row in plan["add"]:
            p = _db_params(row)
            p["source"] = source
            conn.execute(text(f"""
                INSERT INTO {SCHEMA}.{MAPPING_TABLE}
                    (origin_key, da_layer, name, namespace, from_address, to_address, method,
                     comment, start_block, end_block, source, updated_at)
                VALUES (:origin_key, :da_layer, :name, :namespace, :from_address, :to_address, :method,
                        :comment, :start_block, :end_block, :source, now())
            """), p)
            _insert_log(conn, "add", source, reason, row, {"after": row})
        for before, after in plan["update"]:
            p = _db_params(after)
            p["source"] = source
            conn.execute(text(f"""
                UPDATE {SCHEMA}.{MAPPING_TABLE}
                SET name = :name, comment = :comment, start_block = :start_block, end_block = :end_block,
                    source = :source, updated_at = now()
                WHERE origin_key = :origin_key AND da_layer = :da_layer AND namespace = :namespace
                  AND from_address = :from_address AND to_address = :to_address AND method = :method
            """), p)
            _insert_log(conn, "update", source, reason, after, {"before": before, "after": after})
    return plan


def add_entries(db_connector, entries: list, source: str, reason: str, dry_run: bool = False) -> dict:
    """Append new entries (list of canonical dicts) to the current mapping. Never deletes or edits existing rows."""
    current = load_mapping(db_connector)
    target = pd.concat([current, _canonical(pd.DataFrame(entries))], ignore_index=True)
    return apply_changes(db_connector, target, source=source, reason=reason, allow_delete=False, dry_run=dry_run)


def changes_since(db_connector, since: datetime, exclude_sources=("migration",)) -> pd.DataFrame:
    """Mapping rows added/deleted (or block range updated) since `since` -> distinct (origin_key, name, settlement_layer)."""
    with db_connector.engine.connect() as conn:
        df = pd.read_sql(text(f"""
            SELECT l.origin_key, l.da_layer, l.source, l.changed_at,
                   COALESCE(l.payload->'after'->>'name', l.payload->'before'->>'name') AS name
            FROM {SCHEMA}.{LOG_TABLE} l
            WHERE l.action IN ('add', 'update', 'delete') AND l.changed_at >= :since
              -- comment/name-only updates do not change costs, only block range changes do
              AND (l.action <> 'update'
                   OR (l.payload->'before'->>'start_block') IS DISTINCT FROM (l.payload->'after'->>'start_block')
                   OR (l.payload->'before'->>'end_block') IS DISTINCT FROM (l.payload->'after'->>'end_block'))
        """), conn, params={"since": since})
    df = df[~df["source"].isin(exclude_sources)]
    df["settlement_layer"] = df["da_layer"].map(lambda x: DB_TO_LAYER.get(x, x))
    return df[["origin_key", "name", "settlement_layer"]].drop_duplicates().reset_index(drop=True)


# ---------------------------------------------------------------------------
# Dune sync
# ---------------------------------------------------------------------------

def _last_dune_sync(db_connector):
    with db_connector.engine.connect() as conn:
        row = conn.execute(text(f"""
            SELECT payload, changed_at FROM {SCHEMA}.{LOG_TABLE} WHERE action = 'dune_sync' ORDER BY changed_at DESC LIMIT 1
        """)).fetchone()
    return (row[0], row[1]) if row else (None, None)


def sync_to_dune(db_connector, dry_run: bool = False, csv_path: str = None, source: str = "sync",
                 skip_if_unchanged_days: int = None) -> dict:
    """
    Push the Postgres mapping to dune.growthepie.l2economics_mapping (clear + insert, as the GitHub workflow did).
    Sanity checks run before the table is cleared, since clear+insert is not atomic (the table is briefly empty).
    skip_if_unchanged_days: skip when the content equals the last push and that push is younger than N days
    (used by the daily safety-net task; writers via apply_changes always push).
    """
    import requests

    with db_connector.engine.connect() as conn:
        migrated = conn.execute(text(f"SELECT 1 FROM {SCHEMA}.{LOG_TABLE} WHERE source = 'migration' LIMIT 1")).fetchone()
    if not migrated:
        raise RuntimeError("sys_economics_mapping has not been migrated from gtp-dna yet "
                           "(python -m src.economics_mapping migrate) - refusing to push it to Dune")

    df = load_mapping(db_connector)
    errors = validate(df)
    if errors:
        raise ValueError("refusing to push an invalid mapping to Dune:\n" + "\n".join(errors[:50]))
    dune_df = to_dune_df(df).sort_values(["l2", "settlement_layer", "from_address", "to_address", "method"],
                                         na_position="first", kind="stable")
    csv_bytes = dune_df.to_csv(index=False).encode()
    digest = hashlib.sha256(csv_bytes).hexdigest()
    info = {"rows": len(dune_df), "sha256": digest}

    if len(dune_df) < DUNE_MIN_ROWS:
        raise ValueError(f"refusing to push only {len(dune_df)} rows to Dune (min {DUNE_MIN_ROWS})")
    last, last_at = _last_dune_sync(db_connector)
    if (skip_if_unchanged_days and last and last.get("sha256") == digest and last_at is not None
            and last_at > datetime.now(timezone.utc) - pd.Timedelta(days=skip_if_unchanged_days)):
        print(f"Dune mapping unchanged since last push at {last_at} ({info['rows']} rows), skipping")
        return {**info, "skipped": True}
    if last and last.get("rows") and len(dune_df) < DUNE_MAX_SHRINK * last["rows"]:
        raise ValueError(f"refusing to push {len(dune_df)} rows to Dune, last push had {last['rows']} "
                         f"(> {int((1 - DUNE_MAX_SHRINK) * 100)}% shrink)")

    if csv_path:
        with open(csv_path, "wb") as f:
            f.write(csv_bytes)
    if dry_run:
        print(f"[dry-run] would push {info['rows']} rows to Dune (sha256 {digest[:12]})")
        return info

    api_key = os.getenv("DUNE_API")
    headers = {"X-DUNE-API-KEY": api_key}
    r = requests.post(f"{DUNE_TABLE_URL}/clear", headers=headers, timeout=60)
    if not r.ok:
        raise RuntimeError(f"Dune clear failed ({r.status_code}): {r.text} -- table unchanged")
    r = requests.post(f"{DUNE_TABLE_URL}/insert", headers={**headers, "Content-Type": "text/csv"},
                      data=csv_bytes, timeout=120)
    result = r.json() if r.content else {}
    if not r.ok or "error" in result:
        raise RuntimeError(f"Dune insert failed ({r.status_code}): {result} -- "
                           f"dune.growthepie.l2economics_mapping is EMPTY now, rerun sync_to_dune")
    log_event(db_connector, "dune_sync", source, payload={**info, "dune_response": result})
    print(f"pushed {info['rows']} rows to Dune: {result}")
    return info


# ---------------------------------------------------------------------------
# one-off migration from gtp-dna
# ---------------------------------------------------------------------------

def load_yaml_from_gtp_dna(ref: str = "main") -> pd.DataFrame:
    import yaml
    from src.gtp_dna import get_gtp_dna_file
    return yaml_to_df(yaml.safe_load(get_gtp_dna_file("economics_da/economics_mapping.yml", ref=ref)))


def migrate_from_gtp_dna(db_connector, dry_run: bool = False, ref: str = "main") -> dict:
    """Make Postgres equal to the gtp-dna YAML (incl. deleting stale rows). Logged with source='migration',
    which backfill_economics ignores."""
    target = load_yaml_from_gtp_dna(ref)
    return apply_changes(db_connector, target, source="migration",
                         reason=f"initial load from gtp-dna economics_da/economics_mapping.yml@{ref}",
                         allow_delete=True, dry_run=dry_run)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _print_plan(plan: dict):
    for r in plan["add"]:
        print(f"  + {r['origin_key']}/{r['settlement_layer']} from={r['from_address']} to={r['to_address']} "
              f"method={r['method']} ns={r['namespace']}  # {r['comment']}")
    for b, a in plan["update"]:
        diff = {c: (b[c], a[c]) for c in VALUE_COLS if b[c] != a[c]}
        print(f"  ~ {a['origin_key']}/{a['settlement_layer']} from={a['from_address']} to={a['to_address']} "
              f"method={a['method']}: {diff}")
    for r in plan["delete"]:
        print(f"  - {r['origin_key']}/{r['settlement_layer']} from={r['from_address']} to={r['to_address']} "
              f"method={r['method']} ns={r['namespace']}")


def main(argv=None):
    import argparse
    import yaml
    from src.db_connector import DbConnector

    p = argparse.ArgumentParser(prog="python -m src.economics_mapping")
    sub = p.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("export", help="write the current mapping as YAML")
    e.add_argument("path", nargs="?", default="-")
    a = sub.add_parser("apply", help="make the table equal to a YAML file (diff + validate + log)")
    a.add_argument("path")
    a.add_argument("--reason", required=True)
    a.add_argument("--allow-delete", action="store_true")
    a.add_argument("--dry-run", action="store_true")
    a.add_argument("--no-dune", action="store_true", help="skip the Dune push after applying")
    m = sub.add_parser("migrate", help="one-off: load gtp-dna economics_mapping.yml into Postgres")
    m.add_argument("--ref", default="main")
    m.add_argument("--dry-run", action="store_true")
    s = sub.add_parser("sync-dune", help="push the table to dune.growthepie.l2economics_mapping")
    s.add_argument("--dry-run", action="store_true")
    s.add_argument("--csv", help="also write the uploaded CSV here")
    sub.add_parser("validate", help="validate the current table")
    args = p.parse_args(argv)

    db = DbConnector()
    if args.cmd == "export":
        out = yaml.safe_dump(df_to_yaml_dict(load_mapping(db)), sort_keys=False, allow_unicode=True, width=200)
        if args.path == "-":
            print(out)
        else:
            with open(args.path, "w") as f:
                f.write(out)
            print(f"wrote {args.path}")
    elif args.cmd == "apply":
        with open(args.path) as f:
            target = yaml_to_df(yaml.safe_load(f))
        plan = apply_changes(db, target, source="manual", reason=args.reason,
                             allow_delete=args.allow_delete, dry_run=args.dry_run)
        _print_plan(plan)
        if not args.dry_run and not args.no_dune and any(plan.values()):
            sync_to_dune(db, source="manual")
    elif args.cmd == "migrate":
        plan = migrate_from_gtp_dna(db, dry_run=args.dry_run, ref=args.ref)
        _print_plan(plan)
    elif args.cmd == "sync-dune":
        print(sync_to_dune(db, dry_run=args.dry_run, csv_path=args.csv, source="manual"))
    elif args.cmd == "validate":
        errors = validate(load_mapping(db))
        print("\n".join(errors) if errors else "valid")


if __name__ == "__main__":
    main()
