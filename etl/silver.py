"""Task: silver_transform — clean, validate and conform Bronze into Silver.

- dedupe equipment-status events by event_id (Bronze is append-only and
  the source itself can emit duplicates)
- drop invalid intervals (end_time <= start_time) into a quarantine count
- join dimensions (equipment / station / product / standard times)
- recompute hours from the interval instead of trusting the source value

Silver is rebuilt deterministically from Bronze for the work date
(overwrite), which makes reruns and backfills safe.
"""
from __future__ import annotations

from datetime import date, datetime

import pyarrow as pa

from .config import Config
from .dimensions import EQUIPMENT_BY_ID, PRODUCTS_BY_ID, STANDARD_TIMES, STATUS_TYPES
from .storage import read_delta, write_delta


def clean_status_events(rows: list[dict], work_date: date) -> tuple[list[dict], dict]:
    seen: set[str] = set()
    cleaned, duplicates, invalid = [], 0, 0
    for row in rows:
        if row["work_date"] != work_date.isoformat():
            continue
        if row["event_id"] in seen:
            duplicates += 1
            continue
        seen.add(row["event_id"])
        start = datetime.fromisoformat(row["start_time"])
        end = datetime.fromisoformat(row["end_time"])
        if end <= start:
            invalid += 1
            continue
        eqp = EQUIPMENT_BY_ID[row["eqp_id"]]
        cleaned.append({
            "event_id": row["event_id"],
            "eqp_id": row["eqp_id"],
            "eqp_code": eqp["eqp_code"],
            "eqp_type": eqp["eqp_type"],
            "station_name": eqp["station_name"],
            "module_name": eqp["module_name"],
            "work_date": row["work_date"],
            "start_time": row["start_time"],
            "end_time": row["end_time"],
            "hours": round((end - start).total_seconds() / 3600, 6),
            "status_id": row["status_id"],
            "status_name": STATUS_TYPES[row["status_id"]],
        })
    cleaned.sort(key=lambda r: (r["eqp_id"], r["start_time"]))
    return cleaned, {"duplicates_removed": duplicates, "invalid_dropped": invalid}


def conform_wip(rows: list[dict], work_date: date) -> list[dict]:
    out, seen = [], set()
    for row in rows:
        if row["work_date"] != work_date.isoformat():
            continue
        key = (row["eqp_id"], row["prod_id"], row["work_date"])
        if key in seen:
            continue
        seen.add(key)
        eqp = EQUIPMENT_BY_ID[row["eqp_id"]]
        prod = PRODUCTS_BY_ID[row["prod_id"]]
        std = STANDARD_TIMES[(row["prod_id"], eqp["eqp_type_id"])]
        out.append({
            "eqp_id": row["eqp_id"],
            "eqp_code": eqp["eqp_code"],
            "prod_id": row["prod_id"],
            "prod_code": prod["prod_code"],
            "wip_qty": row["wip_qty"],
            "standard_time_value": std,
            "wip_operation_mins": round(std * row["wip_qty"], 2),
            "work_date": row["work_date"],
        })
    return out


def silver_transform(cfg: Config, work_date: date) -> dict:
    bronze_status = read_delta(cfg.table("bronze", "eqp_status_events")).to_pylist()
    bronze_wip = read_delta(cfg.table("bronze", "eqp_wip")).to_pylist()
    cleaned, stats = clean_status_events(bronze_status, work_date)
    wip = conform_wip(bronze_wip, work_date)
    write_delta(cfg.table("silver", "eqp_status"), pa.Table.from_pylist(cleaned))
    write_delta(cfg.table("silver", "eqp_wip"), pa.Table.from_pylist(wip))
    return {"eqp_status": len(cleaned), "eqp_wip": len(wip), **stats}
