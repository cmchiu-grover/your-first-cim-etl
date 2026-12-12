from datetime import date

import pytest

from etl.config import Config
from etl.gold import compute_oee
from etl.job import run_job
from etl.silver import clean_status_events
from etl.simulate import simulate_eqp_status, simulate_eqp_wip
from etl.storage import read_delta

WORK_DATE = date(2026, 12, 12)


def test_simulation_is_deterministic():
    assert simulate_eqp_status(WORK_DATE) == simulate_eqp_status(WORK_DATE)
    assert simulate_eqp_wip(WORK_DATE) == simulate_eqp_wip(WORK_DATE)
    assert simulate_eqp_status(WORK_DATE) != simulate_eqp_status(date(2026, 12, 13))


def test_silver_dedupes_and_drops_invalid():
    rows = simulate_eqp_status(WORK_DATE)
    cleaned, stats = clean_status_events(rows, WORK_DATE)
    assert stats["duplicates_removed"] >= 1
    assert stats["invalid_dropped"] == 1
    ids = [r["event_id"] for r in cleaned]
    assert len(ids) == len(set(ids))
    assert all(r["end_time"] > r["start_time"] for r in cleaned)
    assert all(r["status_name"] in ("run", "down", "idle") for r in cleaned)


def test_gold_oee_formula():
    status = [{
        "eqp_code": "EQP-01", "station_name": "ETCH-01", "module_name": "ETCH",
        "work_date": "2026-12-12", "status_name": "run", "hours": 12.0,
    }, {
        "eqp_code": "EQP-01", "station_name": "ETCH-01", "module_name": "ETCH",
        "work_date": "2026-12-12", "status_name": "idle", "hours": 12.0,
    }]
    wip = [{"eqp_code": "EQP-01", "wip_operation_mins": 360.0}]
    [row] = compute_oee(status, wip)
    assert row["avail_rate"] == 50.0          # 12 / 24 * 100
    assert row["perf_rate"] == 50.0           # 360 / 720 * 100
    assert row["oee_rate"] == 25.0            # 50 * 50 / 100


def test_full_job_and_idempotent_rerun(tmp_path):
    cfg = Config(env="dev", data_root=tmp_path)
    run_job(cfg, WORK_DATE)
    gold_first = read_delta(cfg.table("gold", "final_oee")).to_pylist()
    assert len(gold_first) == 6  # one row per equipment
    assert all(0 < r["oee_rate"] <= 100 for r in gold_first)

    run_job(cfg, WORK_DATE)  # rerun same date: merge, no duplicates
    gold_second = read_delta(cfg.table("gold", "final_oee")).to_pylist()
    assert len(gold_second) == len(gold_first)
    keys = [(r["eqp_code"], r["work_date"]) for r in gold_second]
    assert len(keys) == len(set(keys))


def test_env_isolation(tmp_path):
    with pytest.raises(ValueError):
        Config(env="staging", data_root=tmp_path)
    assert Config(env="prod", data_root=tmp_path).base.name == "prod"
