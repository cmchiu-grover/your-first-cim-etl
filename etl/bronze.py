"""Task: bronze_ingest — append raw source extracts to Bronze Delta tables.

Bronze keeps the data exactly as received (duplicates and invalid rows
included) and only adds ingestion metadata: _ingested_at, _source,
_batch_id. Append-only, so a rerun adds another batch; Silver dedupes.
"""
from __future__ import annotations

import uuid
from datetime import date, datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from .config import Config
from .storage import write_delta

SOURCES = {
    "eqp_status_events": "eqp_status_events.parquet",
    "eqp_wip": "eqp_wip.parquet",
}


def bronze_ingest(cfg: Config, work_date: date) -> dict:
    batch_id = uuid.uuid4().hex[:12]
    ingested_at = datetime.now(timezone.utc).isoformat()
    counts = {}
    for table_name, filename in SOURCES.items():
        raw = pq.read_table(cfg.layer("source") / work_date.isoformat() / filename)
        n = raw.num_rows
        enriched = (
            raw.append_column("_ingested_at", pa.array([ingested_at] * n))
            .append_column("_source", pa.array([f"simulated_mes/{filename}"] * n))
            .append_column("_batch_id", pa.array([batch_id] * n))
        )
        write_delta(cfg.table("bronze", table_name), enriched, mode="append")
        counts[table_name] = n
    return {"batch_id": batch_id, **counts}
