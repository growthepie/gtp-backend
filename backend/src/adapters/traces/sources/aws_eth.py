"""Ethereum traces from AWS Open Data (anonymous, free): s3://aws-public-blockchain/v1.0/eth/traces/date=YYYY-MM-DD/

ethereum-etl schema, one Parquet file per UTC day (~3 GB), published with ~1 day lag. Quirks handled here:
- nulls are stored as the string 'None' (trace_address of root frames, error, call_type of creates, ...)
- rows are not ordered by transaction, so nothing here assumes a transaction sits in one batch
- `input` is by far the largest column; it is read only to keep its first 4 bytes (the function selector)
"""

from datetime import date

from src.adapters.traces.sources.base import FRAMES_DDL, TraceSource

BUCKET_PREFIX = "aws-public-blockchain/v1.0/eth/traces"
REGION = "us-east-2"
COLUMNS = ["block_number", "transaction_hash", "trace_address", "trace_type", "call_type",
           "from_address", "to_address", "value", "status", "input"]

_INSERT_SQL = """
INSERT INTO frames
SELECT
    unhex(substr(transaction_hash, 3))                                              AS tx_hash,
    CASE WHEN trace_address IS NULL OR trace_address = 'None' THEN '' ELSE trace_address END AS path,
    block_number,
    CASE trace_type WHEN 'call' THEN call_type WHEN 'suicide' THEN 'selfdestruct' ELSE trace_type END AS frame_type,
    CASE WHEN from_address IS NULL OR from_address = 'None' THEN NULL ELSE unhex(substr(from_address, 3)) END AS caller,
    CASE WHEN to_address IS NULL OR to_address = 'None' THEN NULL ELSE unhex(substr(to_address, 3)) END     AS callee,
    CASE WHEN trace_type = 'call' AND length(input_head) = 10 THEN unhex(substr(input_head, 3)) END         AS selector,
    value / 1e18                                                                    AS value_eth,
    status = 1                                                                      AS frame_success
FROM batch
WHERE transaction_hash IS NOT NULL AND transaction_hash <> 'None'   -- block rewards (pre-merge) have no tx
  AND trace_type IN ('call', 'create', 'suicide')
"""


class AwsEthTraceSource(TraceSource):
    name = "aws_eth"

    def __init__(self, origin_key: str, params: dict | None = None):
        super().__init__(origin_key, params)
        if origin_key != "ethereum":
            raise ValueError("aws_eth only serves ethereum")
        self.batch_size = self.params.get("batch_size", 200_000)
        self._fs = None

    @property
    def fs(self):
        if self._fs is None:
            from pyarrow import fs

            self._fs = fs.S3FileSystem(anonymous=True, region=REGION)
        return self._fs

    def _files(self, day: date):
        from pyarrow import fs

        selector = fs.FileSelector(f"{BUCKET_PREFIX}/date={day:%Y-%m-%d}/", allow_not_found=True)
        return sorted(f.path for f in self.fs.get_file_info(selector) if f.path.endswith(".parquet"))

    def block_range(self, day: date):
        """From Parquet row-group statistics only (no data download)."""
        import pyarrow.parquet as pq

        files = self._files(day)
        if not files:
            return None
        lo, hi = None, None
        for path in files:
            md = pq.ParquetFile(path, filesystem=self.fs).metadata
            col = md.schema.to_arrow_schema().get_field_index("block_number")
            for i in range(md.num_row_groups):
                stats = md.row_group(i).column(col).statistics
                if stats is None or not stats.has_min_max:
                    raise RuntimeError(f"No block_number statistics in {path}")
                lo = stats.min if lo is None else min(lo, stats.min)
                hi = stats.max if hi is None else max(hi, stats.max)
        return int(lo), int(hi)

    def load_frames(self, day: date, con) -> int:
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        files = self._files(day)
        if not files:
            raise RuntimeError(f"No AWS trace files for {day}")
        con.execute(FRAMES_DDL)
        for path in files:
            pf = pq.ParquetFile(path, filesystem=self.fs)
            for rb in pf.iter_batches(batch_size=self.batch_size, columns=COLUMNS):
                # keep only '0x' + 4 bytes of calldata before DuckDB sees the batch
                head = pc.utf8_slice_codeunits(rb.column("input"), 0, 10)
                batch = pa.Table.from_batches([rb.drop_columns(["input"])]).append_column("input_head", head)  # noqa: F841
                con.register("batch", batch)
                con.execute(_INSERT_SQL)
                con.unregister("batch")
        return con.execute("SELECT count(*) FROM frames").fetchone()[0]
