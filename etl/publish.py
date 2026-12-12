"""Task: publish_mysql — publish Gold/Silver results into the CIM MySQL.

The Delta layers are the pipeline's own store; the Your First CIM web app
and the MCP server read MySQL. This final task closes that loop for the
local microservice demo:

    gold/final_oee     -> MySQL final_oee   (MCP get_oee_summary/compare_oee)
    silver/eqp_status  -> MySQL eqp_status  (MCP get_equipment_status)
    silver/eqp_wip     -> MySQL eqp_wip

Publishing is idempotent per work_date: rows for that date (and, for
eqp_status/eqp_wip, only the equipment matched in eqp_info) are deleted
and re-inserted, so a rerun or backfill never duplicates. Equipment and
products are matched by code (eqp_code / prod_code); unmatched rows are
skipped and reported instead of guessed.

It runs only when CIM_DB_HOST is set (same env names as
your-first-cim-agent). Without it — e.g. the Databricks-style run — the
task reports {"skipped": ...} and the job still succeeds.
"""
from __future__ import annotations

import os
from datetime import date

from .config import Config
from .storage import read_delta


def _connect():
    import mysql.connector

    return mysql.connector.connect(
        host=os.environ["CIM_DB_HOST"],
        port=int(os.environ.get("CIM_DB_PORT", "3306")),
        user=os.environ["CIM_DB_USER"],
        password=os.environ["CIM_DB_PASSWORD"],
        database=os.environ.get("CIM_DB_NAME", "your_first_cim"),
    )


def _table_columns(cur, table: str) -> set[str]:
    """Actual columns of a table in the target DB (schema may drift
    from the repo DDL, e.g. an older final_oee with eqp_id NOT NULL)."""
    cur.execute(
        "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s", (table,))
    return {row[0] for row in cur.fetchall()}


def _id_map(cur, table: str, code_col: str) -> dict[str, int]:
    cur.execute(f"SELECT id, {code_col} FROM {table}")
    return {code: row_id for row_id, code in cur.fetchall()}


def publish_rows(conn, work_date: date, oee_rows, status_rows, wip_rows) -> dict:
    """Replace one work_date in MySQL. Split out for unit testing."""
    cur = conn.cursor()
    eqp_ids = _id_map(cur, "eqp_info", "eqp_code")
    prod_ids = _id_map(cur, "prod_info", "prod_code")
    iso = work_date.isocalendar()
    report = {"final_oee": 0, "eqp_status": 0, "eqp_wip": 0,
              "skipped_eqp_codes": [], "skipped_prod_codes": []}

    cur.execute("DELETE FROM final_oee WHERE work_date = %s", (work_date,))
    oee_cols = _table_columns(cur, "final_oee")
    for r in oee_rows:
        values = {
            "eqp_id": eqp_ids.get(r["eqp_code"]),
            "eqp_code": r["eqp_code"],
            "station_name": r["station_name"],
            "module_name": r["module_name"],
            "year": work_date.year,
            "month": work_date.month,
            "week": iso.week,
            "work_date": work_date,
            "oee_rate": r["oee_rate"],
            "avail_rate": r["avail_rate"],
            "perf_rate": r["perf_rate"],
        }
        # Only insert columns the target table actually has; an older
        # final_oee may carry eqp_id NOT NULL that the repo DDL lacks.
        cols = [c for c in values if c in oee_cols]
        if "eqp_id" in cols and values["eqp_id"] is None:
            if r["eqp_code"] not in report["skipped_eqp_codes"]:
                report["skipped_eqp_codes"].append(r["eqp_code"])
            continue
        marks = ", ".join(["%s"] * len(cols))
        cur.execute(
            f"INSERT INTO final_oee ({', '.join(cols)}) VALUES ({marks})",
            tuple(values[c] for c in cols),
        )
        report["final_oee"] += 1
    report["skipped_eqp_codes"] = sorted(set(report["skipped_eqp_codes"]))

    matched_eqp = sorted({eqp_ids[r["eqp_code"]] for r in status_rows
                            if r["eqp_code"] in eqp_ids})
    report["skipped_eqp_codes"] = sorted(
        set(report["skipped_eqp_codes"])
        | {r["eqp_code"] for r in status_rows if r["eqp_code"] not in eqp_ids})
    if matched_eqp:
        marks = ", ".join(["%s"] * len(matched_eqp))
        cur.execute(
            f"DELETE FROM eqp_status WHERE work_date = %s AND eqp_id IN ({marks})",
            (work_date, *matched_eqp))
        cur.execute(
            f"DELETE FROM eqp_wip WHERE work_date = %s AND eqp_id IN ({marks})",
            (work_date, *matched_eqp))
    for r in status_rows:
        if r["eqp_code"] not in eqp_ids:
            continue
        cur.execute(
            "INSERT INTO eqp_status (eqp_id, work_date, start_time, end_time, "
            "hours, status_id, comment) VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (eqp_ids[r["eqp_code"]], work_date, r["start_time"],
             r["end_time"], r["hours"], r["status_id"], "etl:your-first-cim-etl"),
        )
        report["eqp_status"] += 1
    for r in wip_rows:
        if r["eqp_code"] not in eqp_ids:
            continue
        if r["prod_code"] not in prod_ids:
            report["skipped_prod_codes"].append(r["prod_code"])
            continue
        cur.execute(
            "INSERT INTO eqp_wip (eqp_id, prod_id, wip_qty, work_date) "
            "VALUES (%s, %s, %s, %s)",
            (eqp_ids[r["eqp_code"]], prod_ids[r["prod_code"]],
             r["wip_qty"], work_date),
        )
        report["eqp_wip"] += 1
    report["skipped_prod_codes"] = sorted(set(report["skipped_prod_codes"]))
    conn.commit()
    cur.close()
    return report


def publish_mysql(cfg: Config, work_date: date) -> dict:
    if not os.environ.get("CIM_DB_HOST"):
        return {"skipped": "CIM_DB_HOST not set; Delta Gold only"}
    oee = [r for r in read_delta(cfg.table("gold", "final_oee")).to_pylist()
           if r["work_date"] == work_date.isoformat()]
    status = read_delta(cfg.table("silver", "eqp_status")).to_pylist()
    wip = read_delta(cfg.table("silver", "eqp_wip")).to_pylist()
    conn = _connect()
    try:
        return publish_rows(conn, work_date, oee, status, wip)
    finally:
        conn.close()
