"""Task: simulate_sources.

Extracted from Your First CIM's daily jobs (generate_eqp_status /
generate_eqp_wip) and refactored into a deterministic, date-parameterised
source simulation. It plays the role of the MES source system: raw
equipment-status events and WIP snapshots for one work date.

The status-slot allocation follows the original logic: pick a target run
time and down time for the day, idle takes the remainder, cut the day into
5-90 minute slots, shuffle, assign statuses against the targets, then sort
back into chronological order.

Two dirty records are injected on purpose (one duplicate event, one
invalid interval) so the Silver layer has something real to clean.
"""
from __future__ import annotations

import random
from datetime import date, datetime, time, timedelta

import pyarrow as pa
import pyarrow.parquet as pq

from .config import Config
from .dimensions import EQUIPMENT, PRODUCTS, STATUS_TYPES

STATUS_ID = {name: sid for sid, name in STATUS_TYPES.items()}


def simulate_eqp_status(work_date: date) -> list[dict]:
    rng = random.Random(f"eqp_status:{work_date.isoformat()}")
    rows: list[dict] = []
    for eqp in EQUIPMENT:
        start_of_day = datetime.combine(work_date, time.min)
        end_of_day = start_of_day + timedelta(days=1)
        target_run = rng.uniform(14 * 3600, 18 * 3600)
        target_down = rng.uniform(3024, 5616)  # original range, seconds
        target_idle = 86400 - target_run - target_down
        if target_idle < 0:
            target_idle = 0
            target_down = 86400 - target_run

        slots, cursor = [], start_of_day
        while cursor < end_of_day:
            end = min(cursor + timedelta(seconds=rng.randint(300, 5400)), end_of_day)
            if end > cursor:
                slots.append({"start": cursor, "end": end,
                              "duration": (end - cursor).total_seconds()})
            cursor = end
        rng.shuffle(slots)
        remaining = {"run": target_run, "down": target_down, "idle": target_idle}
        for slot in slots:
            for status in ("run", "down", "idle"):
                if remaining[status] >= slot["duration"]:
                    slot["status"] = status
                    remaining[status] -= slot["duration"]
                    break
            else:
                slot["status"] = "idle"
        slots.sort(key=lambda s: s["start"])
        for i, slot in enumerate(slots):
            rows.append({
                "event_id": f"{work_date.isoformat()}-{eqp['eqp_id']}-{i:03d}",
                "eqp_id": eqp["eqp_id"],
                "work_date": work_date.isoformat(),
                "start_time": slot["start"].isoformat(),
                "end_time": slot["end"].isoformat(),
                "hours": round(slot["duration"] / 3600, 6),
                "status_id": STATUS_ID[slot["status"]],
            })

    # Dirty data on purpose: a duplicated event and an invalid interval.
    rows.append(dict(rows[0]))
    bad = dict(rows[1])
    bad["event_id"] = f"{work_date.isoformat()}-invalid-001"
    bad["start_time"], bad["end_time"] = bad["end_time"], bad["start_time"]
    rows.append(bad)
    return rows


def simulate_eqp_wip(work_date: date) -> list[dict]:
    rng = random.Random(f"eqp_wip:{work_date.isoformat()}")
    rows = []
    for eqp in EQUIPMENT:
        for prod in rng.sample(PRODUCTS, k=2):
            rows.append({
                "eqp_id": eqp["eqp_id"],
                "prod_id": prod["prod_id"],
                "wip_qty": rng.randint(16, 30),
                "work_date": work_date.isoformat(),
            })
    return rows


def simulate_sources(cfg: Config, work_date: date) -> dict:
    """Write simulated source extracts as Parquet under data/<env>/source/."""
    out = cfg.layer("source") / work_date.isoformat()
    out.mkdir(parents=True, exist_ok=True)
    status = simulate_eqp_status(work_date)
    wip = simulate_eqp_wip(work_date)
    pq.write_table(pa.Table.from_pylist(status), out / "eqp_status_events.parquet")
    pq.write_table(pa.Table.from_pylist(wip), out / "eqp_wip.parquet")
    return {"eqp_status_events": len(status), "eqp_wip": len(wip)}
