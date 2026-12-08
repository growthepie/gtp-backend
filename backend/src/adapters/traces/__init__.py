"""Trace-based contract usage: direct vs via other contracts.

Layout:
    sources/      frame-level sources (AWS Open Data, later RPC / own node) -> canonical `frames` table
    rules.py      protocol constants and the ruleset version (no OLI labels anywhere in here)
    aggregate.py  DuckDB ruleset: effective entry, user, call edges, entry usage, sketch registers
    hll.py        Postgres-compatible HyperLogLog hashing (register index + rank)

Orchestration lives in src/adapters/adapter_traces.py, the Postgres load in DbConnector.
"""
