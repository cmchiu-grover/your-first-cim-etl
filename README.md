# Your First CIM ETL

## 相關 repo

- [your-first-cim](https://github.com/cmchiu-grover/your-first-cim) — 這份資料的來源 CIM web app
- [your-first-cim-agent](https://github.com/cmchiu-grover/your-first-cim-agent) — 查詢 Gold 層的 SKILL + FastMCP agent

**Databricks Jobs & pipelines** 模式的示範。

會顯示 task DAG、
Bronze/Silver/Gold 三層架構、dev/prod schema 分離等，用 [Your First CIM](https://github.com/cmchiu-grover/your-first-cim)
的模擬製造資料重現。

這條 pipeline 發布的 Gold 層，就是 dashboard，也是
[your-first-cim-agent](https://github.com/cmchiu-grover/your-first-cim-agent)
裡的 SKILL + MCP Agent 所查詢的資料來源。

## 目錄結構

```
etl/
  simulate.py     來源模擬（抽離的每日產生器）
  bronze.py       原始附加寫入＋擷取 metadata
  silver.py       去重 / 驗證 / 對齊維度
  quality.py      資料品質關卡 + JSON 報告
  gold.py         每日 OEE + 稼動率，Delta MERGE 發布
  job.py          DAG runner（依賴、重試、backfill）
  tasks/          Databricks spark_python_task 進入點
databricks.yml    Asset Bundle (dev/prod targets)
resources/job.yml Job 定義（排程、tasks、depends_on）
tests/            決定性、Silver 清理、OEE 公式、冪等重跑
data/<env>/       產生的 Delta 表（gitignored）
```

## 架構

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "Segoe UI, Noto Sans TC, sans-serif", "fontSize": "16px", "primaryTextColor": "#17233b", "lineColor": "#64748b"}, "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 60, "padding": 16}}}%%
flowchart LR
    subgraph Z1["① 來源模擬"]
        direction TB
        SIM["🏭 模擬 MES 事件<br/><small>eqp_status slots · eqp_wip</small>"]
    end
    subgraph Z2["② BRONZE"]
        direction TB
        BR["🥉 原始 Delta 表<br/><small>只附加寫入 + _ingested_at<br/>_source · _batch_id</small>"]
    end
    subgraph Z3["③ SILVER"]
        direction TB
        SI["🥈 清理＋對齊維度<br/><small>去重 · 驗證時間區間<br/>join 設備 / 站點 / 產品</small>"]
        DQ["✅ 資料品質關卡<br/><small>7 項檢查 · JSON 報告</small>"]
        SI --> DQ
    end
    subgraph Z4["④ GOLD"]
        direction TB
        GO["🥇 final_oee<br/><small>每台設備每日 OEE<br/>Delta MERGE（冪等）</small>"]
        GU["🥇 equipment_utilization<br/><small>run / down / idle 時數</small>"]
    end
    subgraph Z5["⑤ 消費者"]
        direction TB
        DASH["📊 Dashboard / Gantt"]
        MCP["🤖 MCP Agent<br/><small>your-first-cim-agent</small>"]
    end
    SIM ==>|"1 · 模擬"| BR
    BR ==>|"2 · 清理"| SI
    DQ ==>|"3 · 發布"| GO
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

## Job workflow（task DAG）

排程 job & 5個 task，架構和 Databricks Job
模式的類似。

Task 只會在上一層的成功後才啟動；並且設有資料品質測試，必須通過才能發布到 Gold。

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "Segoe UI, Noto Sans TC, sans-serif", "fontSize": "16px", "primaryTextColor": "#17233b", "lineColor": "#64748b"}, "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 16}}}%%
flowchart LR
    TRIG["⏰ 排程觸發<br/><small>每日 06:30 Asia/Taipei<br/>參數：env · work_date</small>"]
    T1["1 · 模擬_sources<br/><small>eqp_status 時段 + eqp_wip<br/>依日期決定性產生</small>"]
    T2["2 · bronze_ingest<br/><small>附加原始事件<br/>_ingested_at · _batch_id</small>"]
    T3["3 · silver_transform<br/><small>去重 · 驗證 · join 維度</small>"]
    T4{"4 · data_quality<br/><small>7 項檢查 · DQ 報告</small>"}
    T5["5 · gold_publish<br/><small>每日 OEE · Delta MERGE<br/>冪等重跑 / backfill</small>"]
    FAIL["⛔ Job 失敗<br/><small>不發布 Gold</small>"]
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

每個 task 最多重試 2 次；task 失敗就停掉整個 job，不讓下游拿舊資料繼續跑。

同一份 DAG 在[`resources/job.yml`](resources/job.yml) 是示範給在 Databricks 上使用的，
本專案則由 [`etl/job.py`](etl/job.py) 執行。

## 公司內部模式 vs 這個示範

本專案從 Your First CIM 的每日 job 抽離並重構而來。

| 內部模式                                | Your First CIM                                            |
| --------------------------------------- | --------------------------------------------------------- |
| Databricks Jobs & pipelines，排程 task  | `etl/job.py` DAG runner + `databricks.yml` Asset Bundle   |
| MES metadata 作為來源                   | 模擬設備狀態事件 + WIP                                    |
| Bronze / Silver / Gold Delta 表         | 相同三層，本機 Delta Lake 表（delta-rs）                  |
| dev schema 測試，merge 後寫 prod schema | `--env dev\|prod` → `data/<env>/{bronze,silver,gold}`     |
| 版本控制分離 dev/prod                   | 同一份程式碼，env 參數切換；bundle targets `dev` / `prod` |
| 可直接給 dashboard 用的彙總             | `gold/final_oee`, `gold/equipment_utilization`            |
| 專有資料                                | 只有模擬資料                                              |

## Dev / Prod 流程

```
本機開發 ──► 用 --env dev 執行 ──► 驗證 Silver/Gold + DQ 報告
        │                                            │
        └────────────── merge 到 main ───────────────┘
                              │
                    排程 job 用 --env prod 執行
```

## 本機執行

```bash
pip install -r requirements.txt
python -m etl.job --date 2026-12-12 --env dev
python -m etl.job --date 2026-12-12 --env prod --backfill-days 7
pytest tests -q
```

範例輸出：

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
