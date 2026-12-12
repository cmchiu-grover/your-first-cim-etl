"""ETL microservice: APScheduler trigger + manual-run HTTP API.

The pipeline itself stays the explicit task DAG in etl/job.py (the
Databricks Jobs model). Locally there is no Databricks scheduler, so
APScheduler plays that one role — fire the DAG once a day — exactly the
split the original app lacked: scheduling is the trigger, dependencies
live in the DAG, not in clock gaps between five separate jobs.

    uvicorn etl.service:app --host 0.0.0.0 --port 8002

Endpoints:
    GET  /health      liveness + scheduler state
    GET  /jobs/status last run summary and next scheduled run
    POST /jobs/run    {"date": "2026-12-12", "env": "dev",
                       "backfill_days": 7}  (all optional; synchronous,
                       for demo/manual rerun — no waiting for 06:30)

Env:
    ETL_ENV=dev|prod            (default dev)
    ETL_CRON_HOUR / ETL_CRON_MINUTE   daily trigger, Asia/Taipei (06:30)
    ETL_RUN_ON_STARTUP=true     backfill on boot so the demo has data
    ETL_STARTUP_BACKFILL_DAYS=7
    CIM_DB_*                    see etl/publish.py (optional)
"""
from __future__ import annotations

import asyncio
import os
import threading
from contextlib import asynccontextmanager
from datetime import date, timedelta

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from .config import Config
from .job import run_job

TIMEZONE = "Asia/Taipei"
_lock = threading.Lock()
_state: dict = {"last_run": None, "running": False}
scheduler = AsyncIOScheduler(timezone=TIMEZONE)


def _run(work_date: date, env: str, backfill_days: int = 1) -> dict:
    """Run the DAG for backfill_days ending at work_date. One at a time."""
    if not _lock.acquire(blocking=False):
        raise RuntimeError("an ETL run is already in progress")
    _state["running"] = True
    try:
        cfg = Config(env=env)
        summaries = [
            run_job(cfg, work_date - timedelta(days=offset))
            for offset in range(backfill_days - 1, -1, -1)
        ]
        _state["last_run"] = summaries[-1]
        return {"runs": len(summaries), "last": summaries[-1]}
    finally:
        _state["running"] = False
        _lock.release()


def _scheduled() -> None:
    _run(date.today(), os.environ.get("ETL_ENV", "dev"))


@asynccontextmanager
async def lifespan(app: FastAPI):
    scheduler.add_job(
        _scheduled,
        CronTrigger(hour=int(os.environ.get("ETL_CRON_HOUR", "6")),
                    minute=int(os.environ.get("ETL_CRON_MINUTE", "30")),
                    timezone=TIMEZONE),
        id="daily_etl", replace_existing=True,
        coalesce=True, max_instances=1, misfire_grace_time=3600,
    )
    scheduler.start()
    if os.environ.get("ETL_RUN_ON_STARTUP", "").lower() == "true":
        days = int(os.environ.get("ETL_STARTUP_BACKFILL_DAYS", "7"))
        env = os.environ.get("ETL_ENV", "dev")
        asyncio.create_task(asyncio.to_thread(_run, date.today(), env, days))
    yield
    scheduler.shutdown(wait=False)


app = FastAPI(title="Your First CIM ETL", lifespan=lifespan)


class RunRequest(BaseModel):
    date: str | None = None
    env: str | None = None
    backfill_days: int = 1


@app.get("/health")
def health() -> dict:
    job = scheduler.get_job("daily_etl")
    return {"status": "ok", "running": _state["running"],
            "next_run": str(job.next_run_time) if job else None}


@app.get("/jobs/status")
def status() -> dict:
    job = scheduler.get_job("daily_etl")
    return {"running": _state["running"],
            "next_run": str(job.next_run_time) if job else None,
            "last_run": _state["last_run"]}


@app.post("/jobs/run")
async def run(req: RunRequest) -> dict:
    work_date = date.fromisoformat(req.date) if req.date else date.today()
    env = req.env or os.environ.get("ETL_ENV", "dev")
    if env not in ("dev", "prod") or not 1 <= req.backfill_days <= 31:
        raise HTTPException(422, "env must be dev|prod, backfill_days 1-31")
    try:
        return await asyncio.to_thread(_run, work_date, env, req.backfill_days)
    except RuntimeError as exc:
        raise HTTPException(409, str(exc)) from exc
