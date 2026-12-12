"""Task: gold_publish — daily OEE aggregates for Dashboard / MCP consumers.

Formulas carried over from the original generate_temp_oee /
process_oee_data jobs:

    avail_rate = run_hours / 24 * 100
    perf_rate  = sum(wip_qty * standard_time) / avail_minutes * 100
    oee_rate   = avail_rate * perf_rate / 100

Published with a Delta MERGE on (eqp_code, work_date), so rerunning the
same date updates in place instead of duplicating rows — the idempotent
equivalent of temp_oee -> final_oee.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date

import pyarrow as pa

from .config import Config
from .storage import merge_delta, read_delta


def compute_oee(status_rows: list[dict], wip_rows: list[dict]) -> list[dict]:
    run_hours: dict[str, float] = defaultdict(float)
    meta: dict[str, dict] = {}
    for r in status_rows:
        meta[r["eqp_code"]] = r
        if r["status_name"] == "run":
            run_hours[r["eqp_code"]] += r["hours"]
    wip_mins: dict[str, float] = defaultdict(float)
    for r in wip_rows:
        wip_mins[r["eqp_code"]] += r["wip_operation_mins"]

    out = []
    for eqp_code in sorted(meta):
        r = meta[eqp_code]
        avail_rate = round(run_hours[eqp_code] / 24 * 100, 2)
        avail_mins = avail_rate * 1440 / 100
        perf_rate = round(wip_mins[eqp_code] / avail_mins * 100, 2) if avail_mins else 0.0
        out.append({
            "eqp_code": eqp_code,
            "station_name": r["station_name"],
            "module_name": r["module_name"],
            "work_date": r["work_date"],
            "oee_rate": round(avail_rate * perf_rate / 100, 2),
            "avail_rate": avail_rate,
            "perf_rate": perf_rate,
        })
    return out


def compute_utilization(status_rows: list[dict]) -> list[dict]:
    hours: dict[tuple, float] = defaultdict(float)
    for r in status_rows:
        hours[(r["eqp_code"], r["work_date"], r["status_name"])] += r["hours"]
    return [
        {"eqp_code": k[0], "work_date": k[1], "status_name": k[2],
         "hours": round(v, 2), "pct_of_day": round(v / 24 * 100, 2)}
        for k, v in sorted(hours.items())
    ]


def gold_publish(cfg: Config, work_date: date) -> dict:
    status = read_delta(cfg.table("silver", "eqp_status")).to_pylist()
    wip = read_delta(cfg.table("silver", "eqp_wip")).to_pylist()
    oee = compute_oee(status, wip)
    utilization = compute_utilization(status)
    merge_delta(cfg.table("gold", "final_oee"),
                pa.Table.from_pylist(oee), keys=["eqp_code", "work_date"])
    merge_delta(cfg.table("gold", "equipment_utilization"),
                pa.Table.from_pylist(utilization),
                keys=["eqp_code", "work_date", "status_name"])
    return {"final_oee_rows": len(oee), "utilization_rows": len(utilization),
            "oee": oee}
