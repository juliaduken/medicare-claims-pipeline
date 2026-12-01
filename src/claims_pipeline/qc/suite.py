"""More QC checks: required columns, date ranges, non-negative amounts, orphans, drift."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from claims_pipeline.qc.checks import result

# Columns that must never be blank, per silver table.
REQUIRED: dict[str, list[str]] = {
    "beneficiary": ["DESYNPUF_ID", "BENE_YEAR", "BENE_BIRTH_DT", "BENE_SEX_IDENT_CD"],
    "carrier": ["DESYNPUF_ID", "CLM_ID", "CLM_FROM_DT"],
    "inpatient": ["DESYNPUF_ID", "CLM_ID", "CLM_FROM_DT", "CLM_THRU_DT"],
    "outpatient": ["DESYNPUF_ID", "CLM_ID", "CLM_FROM_DT"],
    "pde": ["DESYNPUF_ID", "PDE_ID", "SRVC_DT"],
}

# Service dates that must fall inside the data years.
DATE_COLS: dict[str, list[str]] = {
    "carrier": ["CLM_FROM_DT", "CLM_THRU_DT"],
    "inpatient": ["CLM_FROM_DT", "CLM_THRU_DT"],
    "outpatient": ["CLM_FROM_DT", "CLM_THRU_DT"],
    "pde": ["SRVC_DT"],
}

# Amounts that should never be negative.
AMOUNT_COLS: dict[str, list[str]] = {
    "inpatient": ["CLM_PMT_AMT"],
    "outpatient": ["CLM_PMT_AMT"],
    "pde": ["TOT_RX_CST_AMT", "PTNT_PAY_AMT"],
}

# Gold measures to watch year over year.
DRIFT_METRICS = ["total_ffs_payment", "ip_stays", "op_visits", "carrier_claims", "pd_fills"]


def check_required(df: DataFrame, table: str, cols: list[str], max_null_fraction: float) -> dict:
    """Required columns have at most max_null_fraction nulls."""
    total = df.count()
    nulls = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in cols]).first()
    bad = {c: nulls[c] or 0 for c in cols if total and (nulls[c] or 0) / total > max_null_fraction}
    return result(
        "silver",
        table,
        "required_not_null",
        "error",
        not bad,
        f"rows={total} columns_over_limit={bad or 'none'}",
    )


def check_date_range(df: DataFrame, table: str, cols: list[str], lo: str, hi: str) -> dict:
    """Non-null dates fall between lo and hi."""
    cond = " OR ".join(f"(`{c}` < DATE'{lo}' OR `{c}` > DATE'{hi}')" for c in cols)
    out = df.where(cond).count()
    return result(
        "silver",
        table,
        "dates_in_range",
        "warn",
        out == 0,
        f"range={lo}..{hi} columns={'+'.join(cols)} rows_out_of_range={out}",
    )


def check_non_negative(df: DataFrame, table: str, cols: list[str]) -> dict:
    """Payment and cost columns are never below zero."""
    cond = " OR ".join(f"`{c}` < 0" for c in cols)
    neg = df.where(cond).count()
    return result(
        "silver",
        table,
        "amounts_non_negative",
        "warn",
        neg == 0,
        f"columns={'+'.join(cols)} negative_rows={neg}",
    )


def check_orphans(claims: DataFrame, bene: DataFrame, table: str) -> dict:
    """Every claim's DESYNPUF_ID exists in the beneficiary table."""
    ids = bene.select("DESYNPUF_ID").distinct()
    orphans = claims.select("DESYNPUF_ID").distinct().join(ids, "DESYNPUF_ID", "left_anti").count()
    return result(
        "silver",
        table,
        "no_orphan_beneficiaries",
        "error",
        orphans == 0,
        f"claim_people_missing_from_beneficiary={orphans}",
    )


def check_drift(
    df: DataFrame, table: str, metric: str, threshold: float, year_col: str = "year"
) -> list[dict]:
    """Yearly mean of metric moves less than threshold (as a fraction) vs. the prior year."""
    rows = df.groupBy(year_col).agg(F.avg(metric).alias("m")).orderBy(year_col).collect()
    out = []
    for prev, cur in zip(rows, rows[1:], strict=False):
        base, now = prev["m"] or 0.0, cur["m"] or 0.0
        change = (now - base) / base if base else 0.0
        out.append(
            result(
                "gold",
                table,
                f"drift_{metric}_{cur[year_col]}",
                "warn",
                abs(change) <= threshold,
                f"{prev[year_col]}={base:.2f} {cur[year_col]}={now:.2f} change={change:+.1%}",
            )
        )
    return out


def run_silver(spark, rules: dict) -> list[dict]:
    """All silver checks except row reconciliation (that needs the clean() counts)."""
    from claims_pipeline.qc.checks import SILVER_KEYS, check_unique_key

    qc = rules["qc"]
    t = {name: spark.table(f"medicare.silver.{name}") for name in SILVER_KEYS}
    res = [check_unique_key(t[n], n, k) for n, k in SILVER_KEYS.items()]
    res += [check_required(t[n], n, c, qc["max_null_fraction"]) for n, c in REQUIRED.items()]
    res += [
        check_date_range(t[n], n, c, qc["min_date"], qc["max_date"]) for n, c in DATE_COLS.items()
    ]
    res += [check_non_negative(t[n], n, c) for n, c in AMOUNT_COLS.items()]
    res += [
        check_orphans(t[n], t["beneficiary"], n)
        for n in ["carrier", "inpatient", "outpatient", "pde"]
    ]
    return res


def run_gold(spark, rules: dict) -> list[dict]:
    """Gold checks: one row per person-year, and year-over-year drift."""
    from claims_pipeline.qc.checks import check_unique_key

    an = spark.table("medicare.gold.bene_year_analytic")
    res = [check_unique_key(an, "bene_year_analytic", ["DESYNPUF_ID", "year"], layer="gold")]
    cohort = an.where("in_cohort")
    for m in DRIFT_METRICS:
        res += check_drift(cohort, "bene_year_analytic", m, rules["qc"]["drift_threshold"])
    return res
