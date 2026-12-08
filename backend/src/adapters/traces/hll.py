"""Postgres-compatible HyperLogLog registers.

Postgres `hll_hash_bytea(x)` is MurmurHash3 x64 128 (seed 0), first 8 bytes read little-endian. `mmh3.hash64`
returns exactly that as its first value, so sketches built here union with sketches built inside Postgres
(and with Dune's `murmur3(x)`, same first 8 bytes).

A sketch is sent to Postgres as (register index, rank) pairs and rebuilt there with REBUILD_SQL_EXPR. That uses
Postgres' own hll code, so the stored bytes are identical to `hll_add_agg(hll_hash_bytea(x), 11, 5, 0, 1)`.

Always hash the RAW bytes (32-byte tx hash, 20-byte address), never the '0x..' string.
"""

import numpy as np

LOG2M = 11          # 2048 registers, ~2.3% standard error
REGWIDTH = 5        # max rank 31
EXPTHRESH = 0       # never store explicit values (needed so register-built sketches are byte-identical)
SPARSEON = 1
HLL_PARAMS_SQL = f"{LOG2M}, {REGWIDTH}, {EXPTHRESH}, {SPARSEON}"

_MAX_RANK = (1 << REGWIDTH) - 1
_IDX_MASK = np.uint64((1 << LOG2M) - 1)

# One synthetic hash value per register that reproduces (idx, rho): low LOG2M bits = idx, lowest set bit above = rho.
REBUILD_SQL_EXPR = f"hll_add_agg((((1::bigint << ({LOG2M} + rho - 1)) | idx))::hll_hashval, {HLL_PARAMS_SQL})"


def registers_from_hashes(h: np.ndarray):
    """(idx, rho) per 64-bit hash value. rho = 0 means 'no register update' (Postgres ignores those too)."""
    h = h.astype(np.uint64, copy=False)
    idx = (h & _IDX_MASK).astype(np.uint16)
    sub = h >> np.uint64(LOG2M)                      # logical shift: h is unsigned
    low = sub & (~sub + np.uint64(1))                # lowest set bit, 0 if sub == 0
    rho = np.zeros(len(h), dtype=np.uint8)
    nz = low != 0
    rho[nz] = np.minimum(_MAX_RANK, np.log2(low[nz].astype(np.float64)).astype(np.int64) + 1).astype(np.uint8)
    return idx, rho


def hash_values(values) -> np.ndarray:
    """Unsigned 64-bit hash per bytes value, identical bits to Postgres hll_hash_bytea."""
    import mmh3

    return np.fromiter((mmh3.hash64(bytes(v), 0, True, False)[0] for v in values), dtype=np.uint64, count=len(values))


def registers(values):
    """(idx, rho) per raw bytes value."""
    return registers_from_hashes(hash_values(values))
