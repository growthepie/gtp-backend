"""Frame-level trace source interface.

A source only translates its own format into the canonical `frames` table below. All rules live in
src/adapters/traces/aggregate.py, so a new source (RPC callTracer, own node, SonarX) needs no rule changes.

Canonical contract:
- one row per call frame of every transaction of the day (reverted frames included)
- every transaction has exactly ONE root frame: path = '', caller = tx.from, callee = tx.to (or the created address)
- frames made inside a delegatecall carry the calling contract (the proxy / storage context) as caller
- addresses and hashes are raw bytes, never hex strings
"""

from abc import ABC, abstractmethod
from datetime import date

FRAMES_DDL = """
CREATE TABLE frames (
    tx_hash        BLOB NOT NULL,     -- 32 bytes
    path           VARCHAR NOT NULL,  -- position in the call tree: '' = root, '0', '0,2', ...
    block_number   BIGINT,
    frame_type     VARCHAR NOT NULL,  -- call | staticcall | delegatecall | callcode | create | selfdestruct
    caller         BLOB,              -- 20 bytes
    callee         BLOB,              -- 20 bytes; created address for creates (NULL if the create failed)
    selector       BLOB,              -- first 4 bytes of calldata, NULL if calldata is shorter (calls only)
    value_eth      DOUBLE,
    frame_success  BOOLEAN            -- FALSE if this frame itself reverted (the aggregator applies reverts of ancestors)
)
"""


class TraceSource(ABC):
    name = "abstract"

    def __init__(self, origin_key: str, params: dict | None = None):
        self.origin_key = origin_key
        self.params = params or {}

    @abstractmethod
    def block_range(self, day: date):
        """(first_block, last_block) the source holds for `day`, or None if the day isn't published yet."""
        raise NotImplementedError

    @abstractmethod
    def load_frames(self, day: date, con) -> int:
        """Create and fill the canonical `frames` table in the DuckDB connection. Returns the row count."""
        raise NotImplementedError
