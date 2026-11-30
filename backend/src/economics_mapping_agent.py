"""
Automatic handling of economics mapping alerts (Dune query 4544157 "check-for-depreciated-L2-trx").

    handle_alerts(df_alerts, db_connector)
        1. dedupe: alert keys already handled in the last ALERT_DEDUPE_DAYS days are skipped
        2. per chain: Claude investigates (Dune tx breakdown, L2Beat contracts, current mapping) and submits a verdict
        3. deterministic gate on the proposed additions (never trusts the model alone)
        4. gate passed  -> rows added to sys_economics_mapping (source="agent"), one-line Discord note
                           (Dune is synced by utility_sql_materialize at 02:30, backfill_economics recomputes at 09:30)
           gate failed / unclear / no API key -> Discord ping with the details, nothing written

Replaces the GitHub Actions dispatch (gtp-dna claude-pr.yml -> PR -> manual merge).
Needs ANTHROPIC_API_KEY (or another credential the anthropic SDK resolves) and the `anthropic` package;
without them it falls back to the old alert message.
"""

import json
import os
import re
from datetime import date, datetime, timedelta, timezone

import pandas as pd

from src import economics_mapping as em

MODEL = "claude-opus-5-5"
MAX_TURNS = 30
MAX_DUNE_CALLS = 10            # per investigation (credit guard)
ALERT_DEDUPE_DAYS = 14
GATE_LOOKBACK_DAYS = 30        # Dune re-verification window (each entry needs >= 1 tx in it)
GATE_MIN_TRX = 3               # per (from, to) pair: one entry needs this many tx ...
GATE_MAX_STALENESS_DAYS = 3    # ... and a tx within this many days (the new actor is live)
DUNE_BREAKDOWN_QUERY = 6819777          # tx breakdown by function/from/to (params: to_address, from_address, from_date)
DUNE_BREAKDOWN_QUERY_ELASTIC = 6823319  # same, for Elastic Chain (adds chain_address)
ALERT_PING = "<@1139314584671490089>"
DISCORD_MAX_CHARS = 1900
AUTOMATABLE_LAYERS = ("l1", "beacon")   # celestia/eigenda namespace changes still go to a human

L2BEAT_DISCOVERED = "https://raw.githubusercontent.com/l2beat/l2beat/main/packages/config/src/projects/{slug}/discovered.json"
BRIDGE_KEYWORDS = {"bridge", "escrow", "portal", "vault", "erc20", "erc721", "messenger", "multicall", "token"}

DA_LAYER_MAP = {
    "ethereum (blobs)": ["l1", "beacon"],
    "ethereum blobs": ["l1", "beacon"],
    "ethereum (calldata)": ["l1"],
    "celestia": ["celestia", "l1"],
    "celestiablobstream": ["celestia", "l1"],
    "eigenda": ["eigenda", "l1"],
}

SYSTEM_PROMPT = """You maintain growthepie's L2 economics mapping: the list of (settlement_layer, from_address, to_address, method) \
filters that attribute Ethereum L1 transactions (settlement_layer 'l1', execution gas) and blob fees ('beacon') to each L2. \
A null field is a wildcard. The mapping is matched against ethereum.transactions on Dune; matches are not exclusive, so an \
entry that is contained in (or contains) another entry double-counts costs.

You receive an alert from a monitoring query. HOW ALERTS WORK: the alerted entry is ALREADY in the mapping. The alert fires \
because that entry's last matching transaction was two days ago, i.e. it stopped. Usual causes:
  1. rotation: a new batcher/proposer/resolver EOA, or a new contract/method, took over -> find it and propose the new entries
  2. low-frequency function that just had a gap (e.g. a weekly closeGame) or a short chain outage -> false_positive
  3. chain shut down or migrated to another DA layer -> unclear (a human decides)
Never conclude "already mapped, nothing to do" just because the alerted entry exists - that is always expected.

Method:
- get_mapping and get_chain_info first. Compare suggested_layers with the mapped layers.
- dune_tx_breakdown on the same to_address with from_address 'all' (new senders to a known contract), and on the same \
from_address with to_address 'all' (where a known EOA now sends). from_date: ~30 days back. Rows are per \
(function, from, to) with first_used/last_used/no_of_trx/tx_type. Ignore low-count noise; settlement activity is a few \
high-count rows with a consistent pattern.
- fetch_l2beat_contracts (slug = aliases_l2beat) when Dune does not show the replacement; prefer settlement_contracts, \
bridges receive user transactions and are irrelevant.
- An EOA that proposes state roots usually also resolves/claims/closes games: check all its methods.

Proposing entries (additions only, never edits or deletions):
- tx_type 3 (blob tx) -> add to BOTH 'l1' and 'beacon'. Beacon entries keep only from_address (to_address and method null).
- otherwise -> 'l1' only, with the 4-byte method selector from the 'function' column (or null if the contract only \
receives settlement calls from that sender and all its methods should count).
- Never propose an entry with both from_address and to_address null.
- Do not propose an entry already covered by an existing wildcard entry, and keep address casing as returned by Dune.
- comment: "<function name if known> (first used YYYY-MM-DD)", e.g. "setAnchorState, new resolver (first used 2026-11-19)".
- start_block/end_block: null unless you have a concrete reason.

Finish by calling submit_result exactly once. verdict 'rotation' requires at least one addition with fresh Dune evidence \
(activity in the last few days). Use 'false_positive' when the alerted entry is still active or only had a normal gap and \
nothing new took over; 'unclear' when a human should look (shutdown, DA migration, conflicting evidence, Dune errors). \
The summary is posted to Discord: max 3 short sentences, name the old and new addresses (shortened 0x1234…abcd)."""


# ---------------------------------------------------------------------------
# tools
# ---------------------------------------------------------------------------

def _nullable(t):
    return {"anyOf": [{"type": t}, {"type": "null"}]}


TOOLS = [
    {
        "name": "get_mapping",
        "description": "Current economics mapping entries for one chain (all layers). Null fields are wildcards.",
        "input_schema": {"type": "object", "properties": {"origin_key": {"type": "string"}},
                         "required": ["origin_key"], "additionalProperties": False},
        "strict": True,
    },
    {
        "name": "get_chain_info",
        "description": "Chain metadata from growthepie main config: name, DA layer, suggested settlement layers, "
                       "L2Beat slug (aliases_l2beat), bucket and the Dune breakdown query to use.",
        "input_schema": {"type": "object", "properties": {"origin_key": {"type": "string"}},
                         "required": ["origin_key"], "additionalProperties": False},
        "strict": True,
    },
    {
        "name": "fetch_l2beat_contracts",
        "description": "Contracts and EOAs (with permission roles) from L2Beat's discovered.json for a project slug, "
                       "split into settlement_contracts, bridge_contracts and eoas.",
        "input_schema": {"type": "object", "properties": {"slug": {"type": "string"}},
                         "required": ["slug"], "additionalProperties": False},
        "strict": True,
    },
    {
        "name": "dune_tx_breakdown",
        "description": f"Ethereum L1 transactions grouped by (function, from, to) since from_date, sorted by no_of_trx desc "
                       f"(top 60 rows). Use 'all' as wildcard for one of the addresses. Costs Dune credits: "
                       f"max {MAX_DUNE_CALLS} calls per investigation.",
        "input_schema": {
            "type": "object",
            "properties": {
                "to_address": {"type": "string", "description": "0x... or 'all'"},
                "from_address": {"type": "string", "description": "0x... or 'all'"},
                "from_date": {"type": "string", "description": "YYYY-MM-DD"},
            },
            "required": ["to_address", "from_address", "from_date"],
            "additionalProperties": False,
        },
        "strict": True,
    },
    {
        "name": "submit_result",
        "description": "Submit the final verdict. Call exactly once, as the last step.",
        "input_schema": {
            "type": "object",
            "properties": {
                "verdict": {"type": "string", "enum": ["rotation", "false_positive", "unclear"]},
                "additions": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "settlement_layer": {"type": "string", "enum": ["l1", "beacon"]},
                            "from_address": _nullable("string"),
                            "to_address": _nullable("string"),
                            "method": _nullable("string"),
                            "start_block": _nullable("integer"),
                            "end_block": _nullable("integer"),
                            "comment": {"type": "string"},
                        },
                        "required": ["settlement_layer", "from_address", "to_address", "method",
                                     "start_block", "end_block", "comment"],
                        "additionalProperties": False,
                    },
                },
                "summary": {"type": "string"},
            },
            "required": ["verdict", "additions", "summary"],
            "additionalProperties": False,
        },
        "strict": True,
    },
]


def get_chain_info(origin_key: str) -> dict:
    from src.main_config import get_main_config
    conf = {c.origin_key: c for c in get_main_config()}
    c = conf.get(origin_key)
    if c is None:
        return {"origin_key": origin_key, "error": "not in growthepie main config (chain may not be listed)",
                "recommended_dune_query_id": DUNE_BREAKDOWN_QUERY}
    da = (c.metadata_da_layer or "").lower()
    elastic = (c.bucket or "").lower() == "elastic chain"
    return {
        "origin_key": origin_key,
        "name": c.name,
        "metadata_da_layer": c.metadata_da_layer,
        "suggested_layers": DA_LAYER_MAP.get(da, []),
        "aliases_l2beat": c.aliases_l2beat,
        "bucket": c.bucket,
        "recommended_dune_query_id": DUNE_BREAKDOWN_QUERY_ELASTIC if elastic else DUNE_BREAKDOWN_QUERY,
    }


def fetch_l2beat_contracts(slug: str) -> dict:
    import requests
    url = L2BEAT_DISCOVERED.format(slug=slug.strip().lower())
    r = requests.get(url, timeout=20)
    if r.status_code == 404:
        return {"error": f"no discovered.json for slug '{slug}'", "url": url}
    r.raise_for_status()
    out = {"slug": slug, "settlement_contracts": [], "bridge_contracts": [], "eoas": []}
    for e in r.json().get("entries", []):
        addr = e.get("address", "").split(":")[-1]
        if e.get("type") == "Contract":
            rec = {"name": e.get("name", ""), "address": addr}
            key = "bridge_contracts" if any(k in rec["name"].lower() for k in BRIDGE_KEYWORDS) else "settlement_contracts"
            out[key].append(rec)
        elif e.get("type") == "EOA":
            roles = []
            for p in e.get("receivedPermissions", []):
                label = (p.get("permission") or p.get("type") or "").capitalize()
                tgt = p.get("target", {}).get("name", "") if isinstance(p.get("target"), dict) else ""
                roles.append(f"{label} on {tgt}" if tgt else label)
            out["eoas"].append({"address": addr, "roles": roles})
    return out


def dune_tx_breakdown(adapter_dune, to_address: str, from_address: str, from_date: str,
                      query_id: int = DUNE_BREAKDOWN_QUERY) -> pd.DataFrame:
    # call the paginated runner directly: AdapterDune.extract() swallows errors and returns an empty frame,
    # which would look like "no transactions" to the model and the gate. Here a failed execution raises.
    from dune_client.query import QueryBase
    from dune_client.types import QueryParameter
    query = QueryBase(name="economics_mapping_tx_breakdown", query_id=query_id)
    query.params = [QueryParameter.text_type(name=k, value=v) for k, v in
                    {"to_address": to_address, "from_address": from_address, "from_date": from_date}.items()]
    df = adapter_dune.refresh_into_dataframe_paginated(query)
    if df is None or df.empty:
        return pd.DataFrame()
    df = df.copy()
    for c in df.columns:
        df[c] = df[c].map(lambda v: "0x" + v.hex() if isinstance(v, (bytes, bytearray)) else v)
    if "no_of_trx" in df.columns:
        df = df.sort_values("no_of_trx", ascending=False)
    return df


def _records(df: pd.DataFrame, limit: int = 60) -> list:
    return json.loads(df.head(limit).to_json(orient="records", date_format="iso", default_handler=str))


class _ToolBox:
    def __init__(self, db_connector, adapter_dune, mapping: pd.DataFrame):
        self.db = db_connector
        self.ad = adapter_dune
        self.mapping = mapping
        self.dune_calls = 0
        self.chain_info = {}

    def run(self, name: str, args: dict):
        if name == "get_mapping":
            m = self.mapping[self.mapping["origin_key"] == args["origin_key"]]
            return {"entries": _records(m.drop(columns=["name"]), limit=500)}
        if name == "get_chain_info":
            info = get_chain_info(args["origin_key"])
            self.chain_info[args["origin_key"]] = info
            return info
        if name == "fetch_l2beat_contracts":
            return fetch_l2beat_contracts(args["slug"])
        if name == "dune_tx_breakdown":
            if self.dune_calls >= MAX_DUNE_CALLS:
                return {"error": f"Dune call budget ({MAX_DUNE_CALLS}) used up - submit_result with what you have"}
            self.dune_calls += 1
            qid = next(iter(self.chain_info.values()), {}).get("recommended_dune_query_id", DUNE_BREAKDOWN_QUERY)
            df = dune_tx_breakdown(self.ad, args["to_address"], args["from_address"], args["from_date"], qid)
            return {"row_count": len(df), "rows": _records(df)}
        return {"error": f"unknown tool {name}"}


# ---------------------------------------------------------------------------
# investigation (Claude)
# ---------------------------------------------------------------------------

def agent_available() -> bool:
    try:
        import anthropic  # noqa: F401
    except ImportError:
        return False
    return bool(os.getenv("ANTHROPIC_API_KEY") or os.getenv("ANTHROPIC_AUTH_TOKEN"))


def investigate(origin_key: str, alert_rows: list, db_connector, adapter_dune, mapping: pd.DataFrame) -> dict:
    """Run the Claude tool loop for one chain. Returns the submit_result input (+ 'turns')."""
    import anthropic

    client = anthropic.Anthropic()
    tools = _ToolBox(db_connector, adapter_dune, mapping)
    alert_txt = "\n".join(
        f"- settlement_layer={r['settlement_layer']} from_address={r['from_address']} to_address={r['to_address']} "
        f"method={r['method']} no_of_trx={r.get('no_of_trx')} last_trx={r.get('last_trx')}"
        for r in alert_rows
    )
    messages = [{"role": "user", "content": (
        f"Today is {date.today().isoformat()}. Alert for chain '{origin_key}' - these existing mapping entries "
        f"stopped matching transactions:\n{alert_txt}\n\nInvestigate and call submit_result."
    )}]

    for turn in range(MAX_TURNS):
        response = client.beta.messages.create(
            model=MODEL,
            max_tokens=16000,
            betas=["server-side-fallback-2026-07-01"],
            fallbacks="default",
            output_config={"effort": "high"},
            system=SYSTEM_PROMPT,
            tools=TOOLS,
            messages=messages,
        )
        if response.stop_reason == "refusal":
            return {"verdict": "unclear", "additions": [], "summary": "Claude declined to answer (refusal).", "turns": turn + 1}
        messages.append({"role": "assistant", "content": response.content})
        tool_uses = [b for b in response.content if b.type == "tool_use"]
        if not tool_uses:
            if response.stop_reason == "max_tokens":
                return {"verdict": "unclear", "additions": [], "summary": "Investigation hit max_tokens.", "turns": turn + 1}
            messages.append({"role": "user", "content": "Call submit_result now with your verdict."})
            continue

        results = []
        for tu in tool_uses:
            if tu.name == "submit_result":
                return {**tu.input, "turns": turn + 1}
            try:
                out = tools.run(tu.name, tu.input)
                results.append({"type": "tool_result", "tool_use_id": tu.id, "content": json.dumps(out, default=str)})
            except Exception as e:  # tool errors go back to the model
                results.append({"type": "tool_result", "tool_use_id": tu.id, "content": f"error: {e}", "is_error": True})
        messages.append({"role": "user", "content": results})

    return {"verdict": "unclear", "additions": [], "summary": f"No verdict after {MAX_TURNS} turns.", "turns": MAX_TURNS}


# ---------------------------------------------------------------------------
# deterministic gate
# ---------------------------------------------------------------------------

def _match_activity(df: pd.DataFrame, entry: dict) -> pd.DataFrame:
    """Rows of a Dune breakdown that the entry would match."""
    if df.empty:
        return df
    m = pd.Series(True, index=df.index)
    if entry.get("method"):
        m &= df["function"].astype(str).str.lower() == entry["method"].lower()
    if entry.get("from_address"):
        m &= df["from"].astype(str).str.lower() == entry["from_address"].lower()
    if entry.get("to_address"):
        m &= df["to"].astype(str).str.lower() == entry["to_address"].lower()
    if entry["settlement_layer"] == "beacon" and "tx_type" in df.columns:
        m &= df["tx_type"].astype(str) == "3"
    return df[m]


def gate(origin_key: str, proposal: dict, mapping: pd.DataFrame, adapter_dune=None, dune_lookup=None,
         today: date = None) -> tuple:
    """
    Returns (ok, entries, reasons). entries are canonical rows ready for em.add_entries.
    dune_lookup(to_address, from_address, from_date) -> DataFrame can be injected for tests.
    """
    today = today or date.today()
    reasons = []
    if proposal.get("verdict") != "rotation":
        return False, [], [f"verdict is {proposal.get('verdict')}"]
    additions = proposal.get("additions") or []
    if not additions:
        return False, [], ["rotation without additions"]

    chain = mapping[mapping["origin_key"] == origin_key]
    if chain.empty:
        return False, [], [f"{origin_key} is not in the mapping (new chains are added manually)"]
    name = chain["name"].dropna().iloc[0]

    if dune_lookup is None:
        def dune_lookup(to_a, from_a, from_d):
            return dune_tx_breakdown(adapter_dune, to_a, from_a, from_d, get_chain_info(origin_key)["recommended_dune_query_id"])

    entries = []
    for a in additions:
        e = {"origin_key": origin_key, "name": name, "namespace": None, **{k: a.get(k) for k in
             ["settlement_layer", "from_address", "to_address", "method", "start_block", "end_block", "comment"]}}
        label = f"{e['settlement_layer']} from={e['from_address']} to={e['to_address']} method={e['method']}"
        if e["settlement_layer"] not in AUTOMATABLE_LAYERS:
            reasons.append(f"{label}: layer not automatable")
        if not e["from_address"] and not e["to_address"]:
            reasons.append(f"{label}: needs from_address or to_address")
        if e["settlement_layer"] == "beacon" and (e["to_address"] or e["method"]):
            reasons.append(f"{label}: beacon entries must only set from_address")
        if not chain["settlement_layer"].eq(e["settlement_layer"]).any():
            reasons.append(f"{label}: chain has no {e['settlement_layer']} entries yet (layer change -> human)")
        conflicts = em.find_conflicts(e, pd.concat([mapping, pd.DataFrame(entries)], ignore_index=True)
                                      if entries else mapping)
        if len(conflicts):
            c = conflicts.iloc[0]
            reasons.append(f"{label}: contained in / contains existing {c.origin_key} entry "
                           f"from={c.from_address} to={c.to_address} method={c.method}")
        entries.append(e)

    errors = em.validate(pd.concat([mapping, pd.DataFrame(entries)], ignore_index=True))
    reasons += [f"validation: {x}" for x in errors]
    if reasons:
        return False, entries, reasons

    # re-verify on Dune (one query per (to, from) pair):
    #   every entry: >= 1 matching tx in the lookback window (low-frequency methods like attack/defend are fine)
    #   every pair:  >= GATE_MIN_TRX tx on at least one entry, last one within GATE_MAX_STALENESS_DAYS (actor is live)
    from_date = (today - timedelta(days=GATE_LOOKBACK_DAYS)).isoformat()
    cache, live = {}, {}
    for e in entries:
        key = (e["to_address"] or "all", e["from_address"] or "all")
        if key not in cache:
            cache[key] = dune_lookup(key[0], key[1], from_date)
            live[key] = False
        act = _match_activity(cache[key], e)
        label = f"{e['settlement_layer']} from={e['from_address']} to={e['to_address']} method={e['method']}"
        n = int(act["no_of_trx"].sum()) if not act.empty else 0
        last = pd.to_datetime(act["last_used"]).max() if not act.empty else None
        if n < 1:
            reasons.append(f"{label}: no matching tx since {from_date}")
        elif n >= GATE_MIN_TRX and last.date() >= today - timedelta(days=GATE_MAX_STALENESS_DAYS):
            live[key] = True
    for key, ok in live.items():
        if not ok:
            reasons.append(f"to={key[0]} from={key[1]}: no entry with >= {GATE_MIN_TRX} tx and a tx in the last "
                           f"{GATE_MAX_STALENESS_DAYS} days")
    return (not reasons), entries, reasons


# ---------------------------------------------------------------------------
# orchestration
# ---------------------------------------------------------------------------

def _alert_key(r: dict) -> str:
    low = lambda v: (str(v).lower() if v is not None and str(v) not in ("", "<nil>", "None", "nan") else "null")
    return "|".join([str(r["l2"]), str(r["settlement_layer"]), low(r["from_address"]), low(r["to_address"]), low(r["method"])])


def _recent_alert_keys(db_connector, days: int) -> set:
    from sqlalchemy import text
    with db_connector.engine.connect() as conn:
        rows = conn.execute(text(f"""
            SELECT payload->>'alert_key' FROM {em.SCHEMA}.{em.LOG_TABLE}
            WHERE action = 'alert' AND changed_at >= now() - make_interval(days => :d)
        """), {"d": days}).fetchall()
    return {r[0] for r in rows if r[0]}


def _short(a):
    return f"{a[:6]}…{a[-4:]}" if isinstance(a, str) and a.startswith("0x") and len(a) == 42 else str(a)


def _norm_addr(v):
    if v is None:
        return None
    s = "0x" + v.hex() if isinstance(v, (bytes, bytearray)) else str(v)
    return None if s in ("", "<nil>", "None", "nan") else s


def handle_alerts(df_alerts: pd.DataFrame, db_connector, adapter_dune, notify=None, dry_run: bool = False) -> list:
    """
    df_alerts: rows of Dune query 4544157 (l2, settlement_layer, from_address, to_address, method, no_of_trx, last_trx).
    notify(message, ping: bool) defaults to send_discord_message on DISCORD_ALERTS.
    Returns one result dict per chain.
    """
    if notify is None:
        from src.misc.helper_functions import send_discord_message

        def notify(msg, ping=False):
            msg = f"{ALERT_PING} {msg}" if ping else msg
            if len(msg) > DISCORD_MAX_CHARS:  # Discord rejects messages > 2000 chars
                msg = msg[:DISCORD_MAX_CHARS - 1] + "…"
            send_discord_message(msg, os.getenv("DISCORD_ALERTS"))

    rows = []
    for r in df_alerts.to_dict("records"):
        r = {**r, "from_address": _norm_addr(r.get("from_address")), "to_address": _norm_addr(r.get("to_address")),
             "method": _norm_addr(r.get("method"))}
        r["alert_key"] = _alert_key(r)
        rows.append(r)

    seen = _recent_alert_keys(db_connector, ALERT_DEDUPE_DAYS)
    fresh = [r for r in rows if r["alert_key"] not in seen]
    skipped = len(rows) - len(fresh)
    if skipped:
        print(f"{skipped} alert rows already handled in the last {ALERT_DEDUPE_DAYS} days, skipped")
    if not fresh:
        return []

    mapping = em.load_mapping(db_connector)
    use_agent = agent_available()
    results = []

    for origin_key in sorted({r["l2"] for r in fresh}):
        chain_rows = [r for r in fresh if r["l2"] == origin_key]
        details = "; ".join(f"{r['settlement_layer']} from {_short(r['from_address'])} to {_short(r['to_address'])} "
                            f"method {r['method']} ({r.get('no_of_trx')} trx)" for r in chain_rows)
        result = {"origin_key": origin_key, "alerts": [r["alert_key"] for r in chain_rows]}

        if not use_agent:
            result.update(outcome="manual", reason="agent not configured (anthropic SDK / ANTHROPIC_API_KEY missing)")
            notify(f"The economics mapping function for **{origin_key}** has changed: {details}. "
                   f"Auto-fix is not configured, please update sys_economics_mapping "
                   f"(`python -m src.economics_mapping export/apply`).", ping=True)
        else:
            try:
                proposal = investigate(origin_key, chain_rows, db_connector, adapter_dune, mapping)
            except Exception as e:
                proposal = {"verdict": "unclear", "additions": [], "summary": f"investigation failed: {e}"}
            try:
                ok, entries, reasons = gate(origin_key, proposal, mapping, adapter_dune=adapter_dune)
            except Exception as e:  # e.g. Dune error during re-verification -> escalate, never auto-apply
                ok, entries, reasons = False, [], [f"gate error: {e}"]
            result.update(proposal=proposal, gate_ok=ok, gate_reasons=reasons)

            if ok:
                if not dry_run:
                    em.add_entries(db_connector, entries, source="agent",
                                   reason=f"auto-fix for alert: {proposal['summary']}")
                    mapping = em.load_mapping(db_connector)
                added = "; ".join(f"{e['settlement_layer']} from {_short(e['from_address'])} to {_short(e['to_address'])} "
                                  f"method {e['method']}" for e in entries)
                result["outcome"] = "fixed"
                notify(f"🔁 **{origin_key}** economics mapping updated automatically: +{len(entries)} "
                       f"({added}). {proposal['summary']} (Dune sync 02:30, backfill 09:30)")
            elif proposal.get("verdict") == "false_positive":
                result["outcome"] = "false_positive"
                notify(f"ℹ️ **{origin_key}** economics alert checked, no change needed: {proposal['summary']}")
            else:
                result["outcome"] = "needs_human"
                gate_txt = (" Gate: " + "; ".join(reasons[:3])) if reasons and proposal.get("verdict") == "rotation" else ""
                notify(f"The economics mapping for **{origin_key}** needs a look: {details}. "
                       f"Agent ({proposal.get('verdict')}): {proposal.get('summary')}{gate_txt}", ping=True)

        if not dry_run:
            for r in chain_rows:
                em.log_event(db_connector, "alert", "detector", reason=result.get("outcome"),
                             row={"origin_key": origin_key, "name": None, "settlement_layer": r["settlement_layer"]
                                  if r["settlement_layer"] in em.LAYER_TO_DB else "l1",
                                  "from_address": r["from_address"], "to_address": r["to_address"],
                                  "method": r["method"], "namespace": None, "start_block": None,
                                  "end_block": None, "comment": None},
                             payload={"alert_key": r["alert_key"], "alert": r, "result": result})
        results.append(result)

    # No immediate Dune push: this runs in metrics_dune in parallel with the economics queries, which read
    # dune.growthepie.l2economics_mapping, and clear+insert briefly empties it. utility_sql_materialize (02:30)
    # pushes on content change, before backfill_economics (09:30) recomputes the affected chains.
    return results
