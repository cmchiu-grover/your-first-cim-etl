"""Delta Lake helpers (delta-rs via the ``deltalake`` package + pyarrow)."""
from __future__ import annotations

from pathlib import Path

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake


def write_delta(path: Path, table: pa.Table, mode: str = "overwrite") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    write_deltalake(str(path), table, mode=mode,
                    schema_mode="overwrite" if mode == "overwrite" else None)


def read_delta(path: Path) -> pa.Table:
    return DeltaTable(str(path)).to_pyarrow_table()


def merge_delta(path: Path, source: pa.Table, keys: list[str]) -> None:
    """Idempotent upsert on ``keys`` (Delta MERGE), creating the table if needed."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if not (path / "_delta_log").exists():
        write_deltalake(str(path), source, mode="overwrite")
        return
    predicate = " AND ".join(f"target.{k} = source.{k}" for k in keys)
    (
        DeltaTable(str(path))
        .merge(source=source, predicate=predicate,
               source_alias="source", target_alias="target")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )
