# Your First CIM ETL

A public demonstration of the **Databricks Jobs & pipelines** pattern —
explicit task DAG, Bronze/Silver/Gold medallion layers, dev/prod schema
separation, data-quality gates, idempotent publishing — rebuilt on the
simulated manufacturing data from
[Your First CIM](https://github.com/cmchiu-grover/your-first-cim).

The internal version of this workflow runs on proprietary systems and
cannot be published, so the same architecture is reproduced here with
public demo data: no internal code, data, or system names. The Gold layer
published by this pipeline is what a dashboard — or the SKILL + MCP agent
in [your-first-cim-agent](https://github.com/cmchiu-grover/your-first-cim-agent) —
queries.

## Architecture

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "Segoe UI, Noto Sans TC, sans-serif", "fontSize": "16px", "primaryTextColor": "#17233b", "lineColor": "#64748b"}, "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 60, "padding": 16}}}%%
flowchart LR
    subgraph Z1["① SOURCE SIMULATION"]
        direction TB
        SIM["🏭 Simulated MES events<br/><small>eqp_status slots · eqp_wip</small>"]
    end
    subgraph Z2["② BRONZE"]
        direction TB
        BR["🥉 Raw Delta tables<br/><small>append-only + _ingested_at<br/>_source · _batch_id</small>"]
    end
    subgraph Z3["③ SILVER"]
        direction TB
        SI["🥈 Cleaned + conformed<br/><small>dedupe · validate intervals<br/>join equipment / station / product</small>"]
        DQ["✅ Data quality gate<br/><small>7 checks · JSON report</small>"]
        SI --> DQ
    end
    subgraph Z4["④ GOLD"]
        direction TB
        GO["🥇 final_oee<br/><small>daily OEE per equipment<br/>Delta MERGE (idempotent)</small>"]
        GU["🥇 equipment_utilization<br/><small>run / down / idle hours</small>"]
    end
    subgraph Z5["⑤ CONSUMERS"]
        direction TB
        DASH["📊 Dashboard / Gantt"]
        MCP["🤖 MCP Agent<br/><small>your-first-cim-agent</small>"]
    end
    SIM ==>|"1 · simulate"| BR
    BR ==>|"2 · clean"| SI
    DQ ==>|"3 · publish"| GO
    DQ ==> GU
    GO -.-> DASH
    GO -.-> MCP

    classDef src fill:#ffedd5,stroke:#ea580c,stroke-width:2px,color:#17233b
    classDef bronze fill:#fde68a,stroke:#b45309,stroke-width:2px,color:#17233b
    classDef silver fill:#e2e8f0,stroke:#64748b,stroke-width:2px,color:#17233b
    classDef gold fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#17233b
    classDef consumer fill:#dbeafe,stroke:#2563eb,stroke-width:2px,color:#17233b
    class SIM src
    class BR bronze
    class SI,DQ silver
    class GO,GU gold
    class DASH,MCP consumer
    style Z1 fill:#fff7ed,stroke:#ea580c,stroke-width:2px,color:#c2410c
    style Z2 fill:#fffbeb,stroke:#b45309,stroke-width:2px,color:#92400e
    style Z3 fill:#f8fafc,stroke:#64748b,stroke-width:2px,color:#475569
    style Z4 fill:#fffbeb,stroke:#d97706,stroke-width:2px,color:#b45309
    style Z5 fill:#eff6ff,stroke:#2563eb,stroke-width:2px,color:#1d4ed8
```

## Job workflow (task DAG)

One scheduled job, five tasks with explicit `depends_on` — the same shape
as a Databricks Job. A task only starts when its upstream task succeeded;
the data-quality gate must pass before anything is published to Gold.

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "Segoe UI, Noto Sans TC, sans-serif", "fontSize": "16px", "primaryTextColor": "#17233b", "lineColor": "#64748b"}, "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 16}}}%%
flowchart LR
    TRIG["⏰ Schedule trigger<br/><small>daily 06:30 Asia/Taipei<br/>parameters: env · work_date</small>"]
    T1["1 · simulate_sources<br/><small>eqp_status slots + eqp_wip<br/>deterministic per date</small>"]
    T2["2 · bronze_ingest<br/><small>append raw events<br/>_ingested_at · _batch_id</small>"]
    T3["3 · silver_transform<br/><small>dedupe · validate · join dims</small>"]
    T4{"4 · data_quality<br/><small>7 checks · DQ report</small>"}
    T5["5 · gold_publish<br/><small>daily OEE · Delta MERGE<br/>idempotent rerun / backfill</small>"]
    FAIL["⛔ Job fails<br/><small>Gold not published</small>"]
    OUT["📊 Dashboard / Gantt<br/>🤖 MCP Agent"]

    TRIG ==> T1
    T1 ==>|depends_on| T2
    T2 ==>|depends_on| T3
    T3 ==>|depends_on| T4
    T4 ==>|pass| T5
    T4 -.->|fail| FAIL
    T5 -.-> OUT

    classDef trig fill:#ede9fe,stroke:#7c3aed,stroke-width:2px,color:#17233b
    classDef task fill:#f1f5f9,stroke:#475569,stroke-width:2px,color:#17233b
    classDef gate fill:#ecfdf5,stroke:#059669,stroke-width:2px,color:#17233b
    classDef gold fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#17233b
    classDef fail fill:#fee2e2,stroke:#dc2626,stroke-width:2px,color:#17233b
    classDef consumer fill:#dbeafe,stroke:#2563eb,stroke-width:2px,color:#17233b
    class TRIG trig
    class T1,T2,T3 task
    class T4 gate
    class T5 gold
    class FAIL fail
    class OUT consumer
```

Every task retries up to 2 times; a failed task stops the job instead of
letting downstream tasks run on stale data. The same DAG is declared for
Databricks in [`resources/job.yml`](resources/job.yml) and executed
locally by [`etl/job.py`](etl/job.py).

## Origin: from time-based schedule to task DAG

This code was extracted and refactored from Your First CIM's daily jobs.
The original used APScheduler with five clock-time triggers; ordering was
implied by the gaps between them, so a slow or failed task silently broke
the next one. The refactor declares real dependencies instead:

| Original (APScheduler, Asia/Taipei) | This repo (task DAG) |
|---|---|
| 06:30 `generate_eqp_status` | `simulate_sources` (status slots + WIP, deterministic per date) |
| 06:39 `generate_eqp_wip` | folded into `simulate_sources` |
| — (wrote straight to MySQL) | `bronze_ingest` (raw append + ingestion metadata) |
| 06:42 `generate_temp_oee` | `silver_transform` + `data_quality` gate |
| 06:45 `process_oee_data` (temp_oee → final_oee) | `gold_publish` (Delta MERGE, idempotent rerun) |
| 06:36 `generate_gantt_chart` | downstream consumer of Gold, not a pipeline task |
| ordering by clock gaps | explicit `depends_on`, retries, fail-stop before Gold |

## Internal pattern vs this demo

| Internal pattern (not public) | This repo (Your First CIM) |
|---|---|
| Databricks Jobs & pipelines, scheduled tasks | `etl/job.py` DAG runner + `databricks.yml` Asset Bundle |
| MES metadata as source | Simulated equipment-status events + WIP |
| Bronze / Silver / Gold Delta tables | Same layers, local Delta Lake tables (delta-rs) |
| Dev schema for testing, prod schema after merge | `--env dev\|prod` → `data/<env>/{bronze,silver,gold}` |
| Version control separating dev/prod | Same code, env parameter; bundle targets `dev` / `prod` |
| Dashboard-ready aggregates | `gold/final_oee`, `gold/equipment_utilization` |
| Proprietary data | Simulated production data only |

## Dev / Prod flow

```
local development ──► run with --env dev ──► verify Silver/Gold + DQ report
        │                                            │
        └────────────── merge to main ───────────────┘
                              │
                    scheduled job runs --env prod
```

The same code runs against both namespaces; only the `env` parameter
changes, so what was tested in dev is exactly what publishes to prod.

## Run locally

```bash
pip install -r requirements.txt
python -m etl.job --date 2026-12-12 --env dev
python -m etl.job --date 2026-12-12 --env prod --backfill-days 7
pytest tests -q
```

Sample output:

```
=== job start env=dev work_date=2026-12-12 ===
[ok] simulate_sources (0.01s) {"eqp_status_events": 194, "eqp_wip": 12}
[ok] bronze_ingest (0.03s) {"batch_id": "90d8e9b7f3d7", "eqp_status_events": 194, "eqp_wip": 12}
[ok] silver_transform (0.05s) {"eqp_status": 192, "eqp_wip": 12, "duplicates_removed": 1, "invalid_dropped": 1}
[ok] data_quality (0.01s) {"checks_passed": 7, "checks_total": 7}
[ok] gold_publish (0.02s) {"final_oee_rows": 6, "utilization_rows": 18}
  gold EQP-01 2026-12-12 OEE=51.66 avail=62.06 perf=83.25
  gold EQP-02 2026-12-12 OEE=46.53 avail=74.0 perf=62.88
  gold EQP-03 2026-12-12 OEE=51.94 avail=74.59 perf=69.64
  gold EQP-04 2026-12-12 OEE=45.69 avail=61.89 perf=73.83
  gold EQP-05 2026-12-12 OEE=33.75 avail=73.08 perf=46.18
  gold EQP-06 2026-12-12 OEE=33.12 avail=68.66 perf=48.24
=== job succeeded env=dev work_date=2026-12-12 ===
```

Notes on the sample: the source simulation deliberately emits one
duplicate event and one invalid interval; Silver removes both
(194 → 192 rows) and the DQ gate verifies the result before Gold is
published. Rerunning the same date is safe: Bronze appends a new batch,
Silver dedupes by `event_id`, and Gold merges on `(eqp_code, work_date)`.

OEE formulas are carried over from the original jobs:
`avail_rate = run_hours / 24 * 100`,
`perf_rate = sum(wip_qty * standard_time) / avail_minutes * 100`,
`oee_rate = avail_rate * perf_rate / 100`.

## Databricks deployment

`databricks.yml` + `resources/job.yml` define the same DAG as a
Databricks Asset Bundle job: daily 06:30 Asia/Taipei schedule,
`depends_on` between tasks, `env` / `work_date` job parameters, and
per-task retries. Deploy with `databricks bundle deploy -t dev`
(or `-t prod` after merge).

## Layout

```
etl/
  simulate.py     source simulation (extracted daily generators)
  bronze.py       raw append + ingestion metadata
  silver.py       dedupe / validate / conform dimensions
  quality.py      data-quality gate + JSON report
  gold.py         daily OEE + utilization, Delta MERGE publish
  job.py          DAG runner (dependencies, retries, backfill)
  tasks/          Databricks spark_python_task entry points
databricks.yml    Asset Bundle (dev/prod targets)
resources/job.yml Job definition (schedule, tasks, depends_on)
tests/            determinism, Silver cleaning, OEE formula, idempotent rerun
data/<env>/       generated Delta tables (gitignored)
```

## Related repos

- [your-first-cim](https://github.com/cmchiu-grover/your-first-cim) — the CIM web app this data comes from
- [your-first-cim-agent](https://github.com/cmchiu-grover/your-first-cim-agent) — SKILL + FastMCP agent querying the Gold layer
