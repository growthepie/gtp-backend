-- Trace-based contract usage: direct vs via other contracts. Written by AdapterTraces (src/adapters/adapter_traces.py)
-- through DbConnector.upsert_trace_day. Contract level only: OLI labels are joined at read time, never stored here.
-- Run once. Idempotent. Needs the table owner / an admin role (the app user in backend/.env has no CREATE on schema
-- public). Afterwards grant the app user access:
--   GRANT SELECT, INSERT, UPDATE, DELETE ON public.blockspace_fact_call_edges, public.blockspace_fact_entry_usage,
--         public.sys_trace_runs TO <app_user>;
-- Needs the hll extension (already installed, used by fact_active_addresses_contract_hll).

-- Who calls whom (dependency graph). One row per (day, caller contract, callee contract, call type).
-- Calls at depth >= 1 only; proxies collapsed (delegatecalls dropped); wallets, precompiles, self-calls and pure
-- native transfers to EOAs left out (value sent to a contract with empty calldata counts, in both tables).
-- call_type 'create' rows count creations per creator: callee_address is the zero address.
-- caller_address = zero address is the remainder row of a callee when a minimum-tx cutoff is active (see sys_trace_runs.min_tx).
CREATE TABLE IF NOT EXISTS public.blockspace_fact_call_edges (
    date               date     NOT NULL,
    origin_key         text     NOT NULL,
    caller_address     bytea    NOT NULL,
    callee_address     bytea    NOT NULL,
    call_type          text     NOT NULL,   -- call | staticcall | create
    call_count         bigint   NOT NULL,   -- frames
    tx_count           bigint   NOT NULL,   -- distinct transactions containing this edge
    failed_call_count  bigint   NOT NULL,   -- frames that did not take effect (the frame or an ancestor reverted)
    value_eth          double precision,    -- native value moved on the frames that took effect
    min_depth          smallint,            -- shallowest occurrence in a call tree
    PRIMARY KEY (date, origin_key, caller_address, callee_address, call_type)
);
CREATE INDEX IF NOT EXISTS blockspace_fact_call_edges_callee_idx
    ON public.blockspace_fact_call_edges (origin_key, callee_address, date);

-- Which entry point reached which contract. The row with callee_address = entry_address is direct use of that
-- contract; every other row of a callee is use via that entry. Only state-changing calls count (no staticcalls).
-- entry = first contract hit after skipping wallets / EntryPoints / batchers (Multicall3, Safe MultiSendCallOnly);
-- via_wallet = it was reached through a
-- smart wallet (ERC-4337 account, Safe, EIP-7702 EOA), in which case the wallet is the user.
-- entry_address = zero address is the remainder row of a callee when a minimum-tx cutoff is active.
-- hll_* are HyperLogLog sketches (log2m 11, regwidth 5, expthresh 0, sparseon 1) of tx hashes / user addresses:
-- union them AFTER joining labels to get distinct counts per project or across days. They cannot be unioned with
-- the default-parameter sketches in fact_active_addresses_contract_hll.
CREATE TABLE IF NOT EXISTS public.blockspace_fact_entry_usage (
    date              date     NOT NULL,
    origin_key        text     NOT NULL,
    entry_address     bytea    NOT NULL,
    callee_address    bytea    NOT NULL,
    via_wallet        boolean  NOT NULL,
    tx_count          bigint   NOT NULL,   -- distinct transactions (exact)
    tx_count_success  bigint   NOT NULL,   -- of those, transactions where at least one of the calls took effect (not reverted)
    call_count        bigint   NOT NULL,   -- frames
    users             bigint   NOT NULL,   -- distinct users that day (exact; not summable across rows or days)
    hll_tx            hll      NOT NULL,
    hll_users         hll      NOT NULL,
    PRIMARY KEY (date, origin_key, entry_address, callee_address, via_wallet)
);
CREATE INDEX IF NOT EXISTS blockspace_fact_entry_usage_callee_idx
    ON public.blockspace_fact_entry_usage (origin_key, callee_address, date);

-- One row per processed (origin_key, date): which source and ruleset produced the day, plus counts and checks.
-- The DAG processes every date of its lookback window that is missing here or has an older ruleset_version.
CREATE TABLE IF NOT EXISTS public.sys_trace_runs (
    origin_key        text     NOT NULL,
    date              date     NOT NULL,
    source            text     NOT NULL,   -- aws_eth | ...
    ruleset_version   text     NOT NULL,
    min_tx            integer  NOT NULL,   -- minimum-tx cutoff used (0 = none)
    tx_count          bigint,
    frame_count       bigint,
    usage_rows        bigint,
    edge_rows         bigint,
    stats             jsonb,               -- accounting classes, wallet counts, block range, timings
    runtime_seconds   double precision,
    finished_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (origin_key, date)
);
