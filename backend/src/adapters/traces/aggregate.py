"""Ruleset aggregation on the canonical `frames` table (DuckDB).

Input : table `frames` (see sources/base.py), one day of one chain.
Output: tables out_edges, out_usage, out_reg_tx, out_reg_users (+ a stats dict), written as CSV by export_csv().

How a frame gets its entry and user (the 'walk', top-down through the call tree):
- pass-through callees are skipped: ERC-4337 EntryPoints, batchers (Multicall3, Safe MultiSendCallOnly) and the
  wallets of this transaction (4337 accounts, Safes, the EOA of an EIP-7702 self-call)
- a call only took effect ('ok') if neither the frame itself nor any of its ancestors reverted
- delegatecall frames are skipped too: frames made inside them carry the proxy as caller already
- entry = callee of the shallowest frame that is not skipped; everything below inherits it
- user  = the last wallet passed before the entry was found, else tx.from
- EntryPoint housekeeping is excluded: validateUserOp subtrees and everything an EntryPoint calls directly that is
  not a wallet (paymasters, account creation, bundler payout)
- pure native transfers (empty calldata, nothing called below) count when the recipient is a contract and are
  dropped when it is an EOA or a wallet (Ruleset.pure_transfers)

No OLI labels are used anywhere in here.
"""

from src.adapters.traces import hll
from src.adapters.traces.rules import Ruleset


def _one(con, sql):
    return con.execute(sql).fetchone()[0]


def prepare(con, rules: Ruleset) -> dict:
    """tx, per-tx wallets and per-frame flags."""
    r = rules.sql()
    con.execute("""
        CREATE TABLE tx AS
        SELECT row_number() OVER () AS tx_id, tx_hash, caller AS tx_from, callee AS tx_to,
               frame_success AS tx_success, frame_type AS root_type
        FROM frames WHERE path = ''
    """)
    n_tx, n_tx_distinct = con.execute("SELECT count(*), count(DISTINCT tx_hash) FROM tx").fetchone()
    if n_tx != n_tx_distinct:
        raise RuntimeError(f"Source broke the canonical contract: {n_tx} root frames for {n_tx_distinct} transactions")

    con.execute("""
        CREATE TABLE f AS
        SELECT t.tx_id, fr.path,
               CASE WHEN fr.path = '' THEN NULL ELSE regexp_replace(fr.path, ',?[0-9]+$', '') END AS parent_path,
               CASE WHEN fr.path = '' THEN 0 ELSE len(fr.path) - len(replace(fr.path, ',', '')) + 1 END AS depth,
               fr.frame_type, fr.caller, fr.callee, fr.selector, fr.value_eth, fr.frame_success
        FROM frames fr JOIN tx t USING (tx_hash)
    """)
    n_frames_src = _one(con, "SELECT count(*) FROM frames")
    n_frames = _one(con, "SELECT count(*) FROM f")
    con.execute("DROP TABLE frames")

    con.execute("""
        CREATE TABLE nchild AS
        SELECT tx_id, parent_path AS path, count(*) AS n,
               count(*) FILTER (WHERE frame_type IN ('delegatecall', 'callcode')) AS n_dc
        FROM f WHERE depth > 0 GROUP BY 1, 2
    """)
    # Empty-calldata calls whose children are all delegatecalls (value sent to a proxy): do they do anything below
    # the proxy's own code? Only those few frames need a look at their whole subtree.
    con.execute("""
        CREATE TABLE proxy_recv_active AS
        SELECT DISTINCT c.tx_id, c.path
        FROM f c
        JOIN nchild nc ON nc.tx_id = c.tx_id AND nc.path = c.path AND nc.n = nc.n_dc
        JOIN f d ON d.tx_id = c.tx_id AND d.depth > c.depth AND d.frame_type NOT IN ('delegatecall', 'callcode')
                AND (c.path = '' OR starts_with(d.path, c.path || ','))
        WHERE c.frame_type = 'call' AND c.selector IS NULL
    """)

    # Wallets of each transaction. Purely structural: no labels.
    con.execute(f"""
        CREATE TABLE accounts AS
        SELECT tx_id, addr, min(kind) AS kind FROM (
            SELECT tx_id, callee AS addr, 'erc4337' AS kind FROM f
            WHERE frame_type = 'call' AND caller IN {r['entrypoints']} AND selector IN {r['validate_selectors']}
            UNION ALL
            SELECT tx_id, caller, 'safe' FROM f
            WHERE frame_type = 'delegatecall' AND callee IN {r['safe_singletons']}
            UNION ALL
            SELECT tx_id, tx_from, 'eip7702' FROM tx WHERE tx_from = tx_to
        )
        WHERE addr IS NOT NULL AND addr NOT IN {r['entrypoints']}
        GROUP BY 1, 2
    """)

    # Addresses that show code in today's frames (made a call of their own, or were created), minus everything that
    # acted as a wallet in any transaction today. Used to tell "value sent to a contract" from "value sent to a person".
    con.execute("""
        CREATE TABLE code_seen AS
        SELECT DISTINCT addr FROM (
            SELECT caller AS addr FROM f WHERE depth >= 1
            UNION ALL
            SELECT callee FROM f WHERE frame_type = 'create'
        )
        WHERE addr IS NOT NULL AND addr NOT IN (SELECT addr FROM accounts)
    """)

    # Pure native transfer: empty calldata and nothing called below it. Value sent to a proxy is one too when the
    # subtree holds nothing but the proxy's own delegatecalls.
    # is_value_only = the frame is such a transfer; is_transfer = it is dropped (see Ruleset.pure_transfers).
    value_only_expr = """(f.frame_type = 'call' AND f.selector IS NULL
                          AND (nc.n IS NULL OR (nc.n = nc.n_dc AND pa.path IS NULL)))"""
    transfer_expr = {"drop": value_only_expr,
                     "contracts": f"({value_only_expr} AND cs.addr IS NULL)",
                     "all": "FALSE"}[rules.pure_transfers]
    con.execute(f"""
        CREATE TABLE fx AS
        SELECT f.*,
               ac.addr IS NOT NULL                                  AS callee_is_acct,
               aw.addr IS NOT NULL                                  AS caller_is_acct,
               coalesce(f.caller IN {r['entrypoints']}, FALSE)      AS caller_is_ep,
               (ac.addr IS NOT NULL OR coalesce(f.callee IN {r['entrypoints']}, FALSE)
                    OR coalesce(f.callee IN {r['batchers']}, FALSE)) AS is_pt,
               {value_only_expr}                                    AS is_value_only,
               {transfer_expr}                                      AS is_transfer,
               coalesce(f.callee <= {r['precompile_max']}, FALSE)   AS is_precompile
        FROM f
        LEFT JOIN nchild nc   ON nc.tx_id = f.tx_id AND nc.path = f.path
        LEFT JOIN proxy_recv_active pa ON pa.tx_id = f.tx_id AND pa.path = f.path
        LEFT JOIN code_seen cs ON cs.addr = f.callee
        LEFT JOIN accounts ac ON ac.tx_id = f.tx_id AND ac.addr = f.callee
        LEFT JOIN accounts aw ON aw.tx_id = f.tx_id AND aw.addr = f.caller
    """)
    con.execute("DROP TABLE f; DROP TABLE nchild; DROP TABLE proxy_recv_active; DROP TABLE code_seen")
    return {"tx_count": n_tx, "frame_count": n_frames, "frames_without_root": n_frames_src - n_frames}


def walk(con, rules: Ruleset) -> dict:
    """Top-down pass, one tree level per step: entry, user, via_wallet, excluded, in_static per frame."""
    r = rules.sql()
    con.execute("""
        CREATE TABLE st AS
        SELECT tx_id, path, depth,
               CASE WHEN is_pt THEN NULL ELSE callee END            AS entry,
               CASE WHEN callee_is_acct THEN callee ELSE caller END AS usr,
               callee_is_acct                                       AS via_wallet,
               FALSE                                                AS excl,
               FALSE                                                AS in_static,
               coalesce(frame_success, FALSE)                       AS ok
        FROM fx WHERE depth = 0
    """)
    con.execute("CREATE TABLE st_prev AS SELECT * FROM st")
    max_depth = _one(con, "SELECT coalesce(max(depth), 0) FROM fx")
    for d in range(1, max_depth + 1):
        con.execute(f"""
            CREATE OR REPLACE TABLE st_cur AS
            SELECT c.tx_id, c.path, c.depth,
                   CASE WHEN p.entry IS NOT NULL THEN p.entry
                        WHEN c.frame_type <> 'call' AND c.frame_type <> 'create' THEN NULL
                        WHEN c.is_pt THEN NULL
                        ELSE c.callee END                                                       AS entry,
                   CASE WHEN p.entry IS NULL AND c.callee_is_acct AND c.frame_type = 'call'
                        THEN c.callee ELSE p.usr END                                            AS usr,
                   (p.via_wallet OR (p.entry IS NULL AND c.callee_is_acct AND c.frame_type = 'call')) AS via_wallet,
                   (p.excl OR (c.caller_is_ep AND c.frame_type = 'call'
                               AND (NOT c.is_pt OR (c.callee_is_acct AND c.selector IN {r['validate_selectors']})))) AS excl,
                   (p.in_static OR c.frame_type = 'staticcall')                                 AS in_static,
                   (p.ok AND coalesce(c.frame_success, FALSE))                                  AS ok
            FROM fx c JOIN st_prev p ON p.tx_id = c.tx_id AND p.path = c.parent_path
            WHERE c.depth = {d}
        """)
        if _one(con, "SELECT count(*) FROM st_cur") == 0:
            break
        con.execute("INSERT INTO st SELECT * FROM st_cur")
        con.execute("DROP TABLE st_prev; ALTER TABLE st_cur RENAME TO st_prev")
    con.execute("DROP TABLE IF EXISTS st_prev; DROP TABLE IF EXISTS st_cur")
    orphans = _one(con, "SELECT (SELECT count(*) FROM fx) - (SELECT count(*) FROM st)")
    return {"max_depth": max_depth, "frames_without_parent": orphans}


def _add_registers(con, name, id_col, source_sql):
    """Table <name>(id_col, idx, rho) with the HLL register of every value returned by source_sql (id, raw bytes)."""
    import pyarrow as pa

    tbl = con.execute(source_sql).arrow()
    if hasattr(tbl, "read_all"):
        tbl = tbl.read_all()
    idx, rho = hll.registers(tbl.column(1).to_pylist())
    reg = pa.table({id_col: tbl.column(0), "idx": pa.array(idx), "rho": pa.array(rho)})  # noqa: F841
    con.register("reg_arrow", reg)
    con.execute(f"CREATE TABLE {name} AS SELECT * FROM reg_arrow WHERE rho > 0")
    con.unregister("reg_arrow")


def aggregate(con, rules: Ruleset) -> dict:
    """Builds out_usage / out_edges and their sketch registers. Returns counts for the run log."""
    r = rules.sql()
    min_tx = int(rules.min_tx)

    # ---- entry usage: successful or not, every non-static call frame below an entry
    con.execute("""
        CREATE TABLE u AS
        SELECT c.tx_id, s.entry, c.callee, s.usr, s.via_wallet, s.ok
        FROM fx c JOIN st s ON s.tx_id = c.tx_id AND s.path = c.path
        WHERE c.frame_type = 'call' AND NOT s.in_static AND NOT s.excl AND s.entry IS NOT NULL
          AND c.callee IS NOT NULL AND NOT c.is_precompile AND NOT c.is_transfer
          AND c.caller <> c.callee AND NOT c.callee_is_acct
    """)
    # Rows below the cutoff are merged into one remainder row per callee (entry = zero address).
    # Direct rows (callee = entry) are never merged, so 'direct' stays exact for every contract.
    con.execute(f"""
        CREATE TABLE usage_keys AS
        SELECT entry, callee, via_wallet,
               CASE WHEN entry <> callee AND count(DISTINCT tx_id) < {min_tx} THEN {r['zero']} ELSE entry END AS entry_out
        FROM u GROUP BY 1, 2, 3
    """)
    con.execute("""
        CREATE TABLE usage_rows AS
        SELECT row_number() OVER () AS row_id, entry_out, callee, via_wallet
        FROM (SELECT DISTINCT entry_out, callee, via_wallet FROM usage_keys)
    """)
    con.execute("""
        CREATE TABLE uk AS
        SELECT ur.row_id, u.tx_id, u.usr, u.ok
        FROM u
        JOIN usage_keys k ON k.entry = u.entry AND k.callee = u.callee AND k.via_wallet = u.via_wallet
        JOIN usage_rows ur ON ur.entry_out = k.entry_out AND ur.callee = k.callee AND ur.via_wallet = k.via_wallet
    """)
    con.execute("""
        CREATE TABLE out_usage AS
        SELECT ur.row_id, ur.entry_out AS entry_address, ur.callee AS callee_address, ur.via_wallet,
               a.tx_count, a.tx_count_success, a.call_count, a.users
        FROM usage_rows ur JOIN (
            SELECT uk.row_id, count(DISTINCT uk.tx_id) AS tx_count,
                   count(DISTINCT uk.tx_id) FILTER (WHERE uk.ok) AS tx_count_success,
                   count(*) AS call_count, count(DISTINCT uk.usr) AS users
            FROM uk GROUP BY 1
        ) a ON a.row_id = ur.row_id
    """)

    # ---- sketches: hash distinct tx hashes / users once, then one register per (row, register index)
    _add_registers(con, "tx_reg", "tx_id", "SELECT tx_id, tx_hash FROM tx WHERE tx_id IN (SELECT DISTINCT tx_id FROM uk)")
    _add_registers(con, "usr_reg", "usr", "SELECT usr, usr FROM (SELECT DISTINCT usr FROM uk)")
    con.execute("CREATE TABLE out_reg_tx AS SELECT uk.row_id, g.idx, max(g.rho) AS rho FROM uk JOIN tx_reg g ON g.tx_id = uk.tx_id GROUP BY 1, 2")
    con.execute("CREATE TABLE out_reg_users AS SELECT uk.row_id, g.idx, max(g.rho) AS rho FROM uk JOIN usr_reg g ON g.usr = uk.usr GROUP BY 1, 2")

    # ---- call edges (dependency graph): depth >= 1, wallets left out like EOAs.
    # Creates are counted per creator (callee = zero address): the created address is new every time.
    con.execute(f"""
        CREATE TABLE e AS
        SELECT c.tx_id, c.caller, CASE WHEN c.frame_type = 'create' THEN {r['zero']} ELSE c.callee END AS callee,
               c.frame_type AS call_type, s.ok, c.value_eth, c.depth
        FROM fx c JOIN st s ON s.tx_id = c.tx_id AND s.path = c.path
        WHERE c.depth >= 1 AND c.frame_type IN ('call', 'staticcall', 'create')
          AND c.callee IS NOT NULL AND c.caller IS NOT NULL AND NOT c.is_precompile AND NOT c.is_transfer
          AND c.caller <> c.callee AND NOT c.callee_is_acct AND NOT c.caller_is_acct
    """)
    con.execute(f"""
        CREATE TABLE edge_keys AS
        SELECT caller, callee, call_type,
               CASE WHEN count(DISTINCT tx_id) < {min_tx} THEN {r['zero']} ELSE caller END AS caller_out
        FROM e GROUP BY 1, 2, 3
    """)
    con.execute("""
        CREATE TABLE out_edges AS
        SELECT k.caller_out AS caller_address, e.callee AS callee_address, e.call_type,
               count(*) AS call_count, count(DISTINCT e.tx_id) AS tx_count,
               count(*) FILTER (WHERE NOT e.ok) AS failed_call_count,
               coalesce(sum(e.value_eth) FILTER (WHERE e.ok), 0) AS value_eth, min(e.depth) AS min_depth
        FROM e JOIN edge_keys k ON k.caller = e.caller AND k.callee = e.callee AND k.call_type = e.call_type
        GROUP BY 1, 2, 3
    """)

    stats = {
        "usage_rows": _one(con, "SELECT count(*) FROM out_usage"),
        "usage_rows_direct": _one(con, "SELECT count(*) FROM out_usage WHERE entry_address = callee_address"),
        "usage_rows_remainder": _one(con, f"SELECT count(*) FROM out_usage WHERE entry_address = {r['zero']}"),
        "usage_registers": _one(con, "SELECT (SELECT count(*) FROM out_reg_tx) + (SELECT count(*) FROM out_reg_users)"),
        "edge_rows": _one(con, "SELECT count(*) FROM out_edges"),
        "edge_rows_static": _one(con, "SELECT count(*) FROM out_edges WHERE call_type = 'staticcall'"),
    }
    stats.update(_accounting(con, rules))
    return stats


def _accounting(con, rules: Ruleset) -> dict:
    """Every transaction lands in exactly one class; the classes must add up to the day's transactions."""
    r = rules.sql()
    rows = con.execute("""
        WITH has_usage AS (SELECT DISTINCT tx_id FROM u)
        SELECT CASE WHEN h.tx_id IS NOT NULL THEN 'tx_usage'
                    WHEN c.is_transfer THEN 'tx_pure_transfer'
                    WHEN c.is_pt THEN 'tx_wallet_or_infra_only'
                    WHEN c.frame_type = 'create' THEN 'tx_contract_creation'
                    ELSE 'tx_other' END AS cls, count(*)
        FROM fx c LEFT JOIN has_usage h ON h.tx_id = c.tx_id
        WHERE c.depth = 0 GROUP BY 1
    """).fetchall()
    out = {"tx_usage": 0, "tx_pure_transfer": 0, "tx_wallet_or_infra_only": 0, "tx_contract_creation": 0, "tx_other": 0}
    out.update({k: v for k, v in rows})
    out["tx_transfer_to_contract"] = _one(con, "SELECT count(*) FROM fx WHERE depth = 0 AND is_value_only AND NOT is_transfer")
    out["tx_via_wallet"] = _one(con, "SELECT count(DISTINCT uk.tx_id) FROM uk JOIN out_usage o ON o.row_id = uk.row_id WHERE o.via_wallet")
    for kind, n in con.execute("SELECT kind, count(*) FROM accounts GROUP BY 1").fetchall():
        out[f"wallets_{kind}"] = n
    out["user_ops"] = _one(con, f"""SELECT count(*) FROM fx WHERE caller_is_ep AND frame_type = 'call'
                                     AND selector IN {r['validate_selectors']}""")
    out["tx_entrypoint_root"], out["tx_entrypoint_root_without_account"] = con.execute(f"""
        SELECT count(*), count(*) FILTER (WHERE a.tx_id IS NULL)
        FROM fx c LEFT JOIN (SELECT DISTINCT tx_id FROM accounts WHERE kind = 'erc4337') a ON a.tx_id = c.tx_id
        WHERE c.depth = 0 AND c.callee IN {r['entrypoints']} AND c.frame_success
    """).fetchone()
    return out


def export_csv(con, out_dir: str) -> dict:
    """CSV files in Postgres COPY format (bytea as \\x hex). Returns {name: path}."""
    def bx(col):
        return f"'\\x' || lower(hex({col}))"

    files = {
        "usage": f"""SELECT row_id, {bx('entry_address')}, {bx('callee_address')}, via_wallet,
                            tx_count, tx_count_success, call_count, users FROM out_usage""",
        "reg_tx": "SELECT row_id, idx, rho FROM out_reg_tx",
        "reg_users": "SELECT row_id, idx, rho FROM out_reg_users",
        "edges": f"""SELECT {bx('caller_address')}, {bx('callee_address')}, call_type, call_count, tx_count,
                            failed_call_count, value_eth, min_depth FROM out_edges""",
    }
    paths = {}
    for name, sql in files.items():
        paths[name] = f"{out_dir}/{name}.csv"
        con.execute(f"COPY ({sql}) TO '{paths[name]}' (FORMAT csv, HEADER false)")
    return paths


def run(con, rules: Ruleset) -> dict:
    stats = prepare(con, rules)
    stats.update(walk(con, rules))
    stats.update(aggregate(con, rules))
    return stats
