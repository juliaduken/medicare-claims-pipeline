"""QC checks. Each returns a list of result dicts; write_results saves them to Delta."""

from __future__ import annotations

import datetime as dt

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

RESULT_COLUMNS = ["run_id", "checked_at", "layer", "table", "check", "severity", "status", "detail"]

# Primary key for each silver table.
SILVER_KEYS: dict[str, list[str]] = {
    "beneficiary": ["DESYNPUF_ID", "BENE_YEAR"],
    "carrier": ["CLM_ID"],
    "inpatient": ["CLM_ID"],
    "outpatient": ["CLM_ID"],
    "pde": ["PDE_ID"],
}


def result(layer: str, table: str, check: str, severity: str, passed: bool, detail: str) -> dict:
    """Build one QC result row (run_id and checked_at are filled in when written)."""
    return {
        "layer": layer,
        "table": table,
        "check": check,
        "severity": severity,
        "status": "pass" if passed else "fail",
        "detail": detail,
    }


def check_row_reconciliation(table: str, counts: dict[str, int]) -> dict:
    """Silver rows must equal bronze rows minus logged duplicates and dropped segments."""
    expected = (
        counts["bronze_rows"]
        - counts["exact_duplicates_dropped"]
        - counts["extra_segments_dropped"]
    )
    got = counts["silver_rows"]
    return result(
        "silver",
        table,
        "row_count_reconciliation",
        "error",
        got == expected,
        f"bronze={counts['bronze_rows']} dupes={counts['exact_duplicates_dropped']} "
        f"segments={counts['extra_segments_dropped']} expected={expected} silver={got}",
    )


def check_unique_key(df: DataFrame, table: str, keys: list[str], layer: str = "silver") -> dict:
    """Every key combination appears exactly once, and no key column is null."""
    dupes = df.groupBy(*keys).count().where(F.col("count") > 1).count()
    null_cond = " OR ".join(f"`{k}` IS NULL" for k in keys)
    nulls = df.where(null_cond).count()
    return result(
        layer,
        table,
        "primary_key_unique",
        "error",
        dupes == 0 and nulls == 0,
        f"keys={'+'.join(keys)} duplicate_keys={dupes} null_keys={nulls}",
    )


def write_results(
    spark: SparkSession, results: list[dict], target: str = "medicare.silver.qc_results"
) -> DataFrame:
    """Append results to a Delta table, stamped with one run_id. Returns the rows written."""
    now = dt.datetime.now(dt.UTC)
    run_id = now.strftime("%Y%m%dT%H%M%SZ")
    rows = [{**r, "run_id": run_id, "checked_at": now} for r in results]
    df = spark.createDataFrame(rows).select(*RESULT_COLUMNS)
    df.write.mode("append").saveAsTable(target)
    return df


def errors(results: list[dict]) -> list[dict]:
    """The failed checks with severity 'error'; a pipeline run should stop if any exist."""
    return [r for r in results if r["severity"] == "error" and r["status"] == "fail"]
