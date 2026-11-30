"""Gold analytic file: one row per beneficiary-year with utilization and spending."""

from __future__ import annotations

from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

KEYS = ["DESYNPUF_ID", "year"]


def carrier_payment(df: DataFrame) -> Column:
    """Carrier claims have no claim-level payment, so sum the 13 line payments."""
    lines = [F.coalesce(F.col(f"LINE_NCH_PMT_AMT_{i}"), F.lit(0.0)) for i in range(1, 14)]
    return reduce(lambda a, b: a + b, lines)


def ip_by_year(stays: DataFrame) -> DataFrame:
    """Inpatient stays, days and payment, counted in the year of admission."""
    return stays.groupBy("DESYNPUF_ID", F.year("admit_dt").alias("year")).agg(
        F.count("*").alias("ip_stays"),
        F.sum("los_days").alias("ip_days"),
        F.sum(F.col("readmit_30d").cast("int")).alias("ip_readmits"),
        F.sum("payment").alias("ip_payment"),
    )


def op_by_year(op: DataFrame) -> DataFrame:
    """Outpatient visits (claims) and payment by year of service."""
    return op.groupBy("DESYNPUF_ID", F.year("CLM_FROM_DT").alias("year")).agg(
        F.count("*").alias("op_visits"),
        F.sum("CLM_PMT_AMT").alias("op_payment"),
    )


def carrier_by_year(car: DataFrame) -> DataFrame:
    """Carrier (physician/supplier) claims and payment by year of service."""
    return (
        car.withColumn("_pay", carrier_payment(car))
        .groupBy("DESYNPUF_ID", F.year("CLM_FROM_DT").alias("year"))
        .agg(F.count("*").alias("carrier_claims"), F.sum("_pay").alias("carrier_payment"))
    )


def pde_by_year(pde: DataFrame) -> DataFrame:
    """Part D fills, days supply and total drug cost by year of service."""
    return pde.groupBy("DESYNPUF_ID", F.year("SRVC_DT").alias("year")).agg(
        F.count("*").alias("pd_fills"),
        F.sum("DAYS_SUPLY_NUM").alias("pd_days_supply"),
        F.sum("TOT_RX_CST_AMT").alias("pd_total_cost"),
    )


def build_analytic(
    bene_year: DataFrame,
    stays: DataFrame,
    op: DataFrame,
    car: DataFrame,
    pde: DataFrame,
) -> DataFrame:
    """Left-join every rollup onto bene_year; people with no use get 0, not null."""
    parts = [ip_by_year(stays), op_by_year(op), carrier_by_year(car), pde_by_year(pde)]
    out = reduce(lambda acc, p: acc.join(p, KEYS, "left"), parts, bene_year)
    measures = [c for p in parts for c in p.columns if c not in KEYS]
    out = out.fillna(0, subset=measures)
    return out.withColumn(
        "total_ffs_payment", F.col("ip_payment") + F.col("op_payment") + F.col("carrier_payment")
    )
