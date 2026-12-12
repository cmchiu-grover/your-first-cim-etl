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


def test_publish_skipped_without_db_env(tmp_path, monkeypatch):
    from etl.publish import publish_mysql
    monkeypatch.delenv("CIM_DB_HOST", raising=False)
    cfg = Config(env="dev", data_root=tmp_path)
    result = publish_mysql(cfg, WORK_DATE)
    assert "skipped" in result


class _FakeCursor:
    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, params=()):
        self.conn.calls.append((sql, params))
        self._rows = []
        if "FROM eqp_info" in sql:
            self._rows = [(1, "EQP-01")]
        elif "FROM prod_info" in sql:
            self._rows = [(1, "P-100")]

    def fetchall(self):
        return self._rows

    def close(self):
        pass


class _FakeConn:
    def __init__(self):
        self.calls = []
        self.committed = False

    def cursor(self):
        return _FakeCursor(self)

    def commit(self):
        self.committed = True


def test_publish_rows_idempotent_replace_and_skip_unmatched():
    from etl.publish import publish_rows
    conn = _FakeConn()
    oee = [{"eqp_code": "EQP-01", "station_name": "ETCH-01",
            "module_name": "ETCH", "oee_rate": 25.0,
            "avail_rate": 50.0, "perf_rate": 50.0}]
    status = [
        {"eqp_code": "EQP-01", "start_time": "2026-12-12T00:00:00",
         "end_time": "2026-12-12T01:00:00", "hours": 1.0, "status_id": 1},
        {"eqp_code": "EQP-99", "start_time": "2026-12-12T00:00:00",
         "end_time": "2026-12-12T01:00:00", "hours": 1.0, "status_id": 1},
    ]
    wip = [{"eqp_code": "EQP-01", "prod_code": "P-100", "wip_qty": 10},
           {"eqp_code": "EQP-01", "prod_code": "P-999", "wip_qty": 5}]
    report = publish_rows(conn, WORK_DATE, oee, status, wip)
    assert report == {"final_oee": 1, "eqp_status": 1, "eqp_wip": 1,
                      "skipped_eqp_codes": ["EQP-99"],
                      "skipped_prod_codes": ["P-999"]}
    assert conn.committed
    deletes = [sql for sql, _ in conn.calls if sql.startswith("DELETE")]
    assert len(deletes) == 3  # final_oee + eqp_status + eqp_wip, by date


def test_service_health_and_manual_run(tmp_path, monkeypatch):
    monkeypatch.setenv("ETL_DATA_ROOT", str(tmp_path))
    monkeypatch.delenv("CIM_DB_HOST", raising=False)
    monkeypatch.delenv("ETL_RUN_ON_STARTUP", raising=False)
    # Config reads ETL_DATA_ROOT at import time via dataclass default;
    # point the service at tmp_path explicitly instead.
    import etl.service as service
    from fastapi.testclient import TestClient
    orig_config = service.Config
    service.Config = lambda env="dev": orig_config(env=env, data_root=tmp_path)
    try:
        with TestClient(service.app) as client:
            health = client.get("/health").json()
            assert health["status"] == "ok" and health["next_run"]
            resp = client.post("/jobs/run",
                               json={"date": "2026-12-12", "env": "dev"})
            assert resp.status_code == 200
            tasks = resp.json()["last"]["tasks"]
            assert tasks["gold_publish"]["result"]["final_oee_rows"] == 6
            assert "skipped" in tasks["publish_mysql"]["result"]
    finally:
        service.Config = orig_config
