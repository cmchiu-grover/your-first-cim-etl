"""Job runner: explicit task DAG with dependencies and retries.

Replaces the original APScheduler setup, where five daily jobs were
ordered only by clock time (06:30, 06:36, 06:39, 06:42, 06:45) and a slow
or failed task silently broke the next one. Here each task declares its
dependencies — the same model as a Databricks Job — and the runner
executes them in topological order, retrying failures and stopping the
job (so Gold is never published on bad data).

Usage:
    python -m etl.job --date 2026-12-12 --env dev
    python -m etl.job --date 2026-12-12 --env prod --backfill-days 7
"""
from __future__ import annotations

import argparse
import json
import time
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Callable

from .bronze import bronze_ingest
from .config import Config
from .gold import gold_publish
from .publish import publish_mysql
from .quality import data_quality
from .silver import silver_transform
from .simulate import simulate_sources

MAX_RETRIES = 2


@dataclass
class Task:
    name: str
    func: Callable
    depends_on: list[str] = field(default_factory=list)


# The DAG. Note gantt/dashboard rendering from the original schedule is a
# downstream consumer of Gold, not a pipeline task, so it is not here.
TASKS = [
    Task("simulate_sources", simulate_sources),
    Task("bronze_ingest", bronze_ingest, ["simulate_sources"]),
    Task("silver_transform", silver_transform, ["bronze_ingest"]),
    Task("data_quality", data_quality, ["silver_transform"]),
    Task("gold_publish", gold_publish, ["data_quality"]),
    # Local microservice only: publish Gold/Silver into the CIM MySQL
    # the web app and MCP server read. Skipped when CIM_DB_HOST unset.
    Task("publish_mysql", publish_mysql, ["gold_publish"]),
]


def topological_order(tasks: list[Task]) -> list[Task]:
    done, order, pending = set(), [], list(tasks)
    while pending:
        ready = [t for t in pending if all(d in done for d in t.depends_on)]
        if not ready:
            raise ValueError(f"cycle or missing dependency among {[t.name for t in pending]}")
        for t in ready:
            order.append(t)
            done.add(t.name)
            pending.remove(t)
    return order


def run_job(cfg: Config, work_date: date) -> dict:
    summary = {"env": cfg.env, "work_date": work_date.isoformat(), "tasks": {}}
    print(f"=== job start env={cfg.env} work_date={work_date} ===")
    for task in topological_order(TASKS):
        started = time.time()
        for attempt in range(1, MAX_RETRIES + 2):
            try:
                result = task.func(cfg, work_date)
                break
            except Exception as exc:
                if attempt > MAX_RETRIES:
                    print(f"[FAIL] {task.name}: {exc}")
                    raise
                print(f"[retry {attempt}/{MAX_RETRIES}] {task.name}: {exc}")
        elapsed = round(time.time() - started, 2)
        summary["tasks"][task.name] = {"seconds": elapsed, "result": result}
        printable = {k: v for k, v in result.items() if k != "oee"}
        print(f"[ok] {task.name} ({elapsed}s) {json.dumps(printable, ensure_ascii=False)}")
    gold = summary["tasks"]["gold_publish"]["result"].get("oee", [])
    for row in gold:
        print(f"  gold {row['eqp_code']} {row['work_date']} "
              f"OEE={row['oee_rate']} avail={row['avail_rate']} perf={row['perf_rate']}")
    print(f"=== job succeeded env={cfg.env} work_date={work_date} ===")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Your First CIM ETL job")
    parser.add_argument("--date", default=date.today().isoformat(),
                        help="work date YYYY-MM-DD (default: today)")
    parser.add_argument("--env", default="dev", choices=["dev", "prod"])
    parser.add_argument("--backfill-days", type=int, default=1,
                        help="run this many consecutive days ending at --date")
    args = parser.parse_args()
    cfg = Config(env=args.env)
    end = date.fromisoformat(args.date)
    for offset in range(args.backfill_days - 1, -1, -1):
        run_job(cfg, end - timedelta(days=offset))


if __name__ == "__main__":
    main()
