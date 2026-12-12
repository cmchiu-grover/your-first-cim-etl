"""Task: data_quality — gate between Silver and Gold.

Writes a JSON report to data/<env>/dq/ and raises (failing the job, so
Gold is not published) if any check fails.
"""
from __future__ import annotations

import json
from collections import defaultdict
from datetime import date

from .config import Config
from .dimensions import STATUS_TYPES
from .storage import read_delta


class DataQualityError(RuntimeError):
    pass


def run_checks(status_rows: list[dict], wip_rows: list[dict]) -> list[dict]:
    checks = []

    def check(name: str, passed: bool, detail: str):
        checks.append({"check": name, "passed": bool(passed), "detail": detail})

    check("eqp_status_not_empty", len(status_rows) > 0, f"{len(status_rows)} rows")
    check("eqp_wip_not_empty", len(wip_rows) > 0, f"{len(wip_rows)} rows")

    ids = [r["event_id"] for r in status_rows]
    check("no_duplicate_event_ids", len(ids) == len(set(ids)),
          f"{len(ids) - len(set(ids))} duplicates")

    invalid = [r for r in status_rows if r["end_time"] <= r["start_time"]]
    check("valid_intervals", not invalid, f"{len(invalid)} invalid intervals")

    hours: dict[tuple, float] = defaultdict(float)
    for r in status_rows:
        hours[(r["eqp_code"], r["work_date"])] += r["hours"]
    over = {k: round(v, 2) for k, v in hours.items() if v > 24.01}
    check("hours_per_equipment_day_le_24", not over, f"over: {over or 'none'}")

    bad_status = sorted({r["status_name"] for r in status_rows} - set(STATUS_TYPES.values()))
    check("status_in_known_set", not bad_status, f"unknown: {bad_status or 'none'}")

    bad_wip = [r for r in wip_rows if r["wip_qty"] < 0]
    check("wip_qty_non_negative", not bad_wip, f"{len(bad_wip)} negative rows")
    return checks


def data_quality(cfg: Config, work_date: date) -> dict:
    status = read_delta(cfg.table("silver", "eqp_status")).to_pylist()
    wip = read_delta(cfg.table("silver", "eqp_wip")).to_pylist()
    checks = run_checks(status, wip)
    report = {
        "env": cfg.env,
        "work_date": work_date.isoformat(),
        "passed": all(c["passed"] for c in checks),
        "checks": checks,
    }
    out = cfg.layer("dq")
    out.mkdir(parents=True, exist_ok=True)
    (out / f"report_{work_date.isoformat()}.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False))
    if not report["passed"]:
        failed = [c["check"] for c in checks if not c["passed"]]
        raise DataQualityError(f"data quality checks failed: {failed}")
    return {"checks_passed": len(checks), "checks_total": len(checks)}
