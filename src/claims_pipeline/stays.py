"""Gold inpatient stays: combine claims into stays, then flag 30-day readmissions."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def build_stays(ip: DataFrame, rules: dict) -> DataFrame:
    """Silver inpatient claims -> one row per stay.

    Claims for the same person are merged into one stay when a claim starts no more
    than `merge_gap_days` after the latest discharge so far. That joins interim bills
    of one hospitalization and transfers (discharge from one hospital, admit to
    another the same or next day), so transfers never count as readmissions.
    """
    gap = rules["stays"]["merge_gap_days"]
    claims = ip.select(
        "DESYNPUF_ID",
        "CLM_ID",
        F.coalesce("CLM_ADMSN_DT", "CLM_FROM_DT").alias("start_dt"),
        F.coalesce("NCH_BENE_DSCHRG_DT", "CLM_THRU_DT").alias("end_dt"),
        "CLM_DRG_CD",
        "CLM_PMT_AMT",
        "CLM_UTLZTN_DAY_CNT",
    )
    ordered = Window.partitionBy("DESYNPUF_ID").orderBy("start_dt", "end_dt", "CLM_ID")
    prior = ordered.rowsBetween(Window.unboundedPreceding, -1)
    flagged = claims.withColumn("_prev_max_end", F.max("end_dt").over(prior)).withColumn(
        "_new_stay",
        F.when(
            F.col("_prev_max_end").isNull() | (F.datediff("start_dt", "_prev_max_end") > gap),
            1,
        ).otherwise(0),
    )
    numbered = flagged.withColumn("stay_seq", F.sum("_new_stay").over(ordered))
    return (
        numbered.groupBy("DESYNPUF_ID", "stay_seq")
        .agg(
            F.min("start_dt").alias("admit_dt"),
            F.max("end_dt").alias("discharge_dt"),
            F.min_by("CLM_DRG_CD", "start_dt").alias("drg_cd"),
            F.sum("CLM_PMT_AMT").alias("payment"),
            F.count("*").alias("n_claims"),
        )
        .withColumn("los_days", F.datediff("discharge_dt", "admit_dt"))
        .withColumn("stay_id", F.concat_ws("-", "DESYNPUF_ID", F.col("stay_seq").cast("string")))
    )


def flag_readmissions(stays: DataFrame, rules: dict) -> DataFrame:
    """Add index_eligible and readmit_30d (next admission within the window)."""
    window_days = rules["readmission"]["window_days"]
    data_end = F.to_date(F.lit(rules["readmission"]["data_end"]))
    w = Window.partitionBy("DESYNPUF_ID").orderBy("admit_dt", "stay_seq")
    out = stays.withColumn("next_admit_dt", F.lead("admit_dt").over(w))
    eligible = F.datediff(data_end, F.col("discharge_dt")) >= window_days
    days_to_next = F.datediff("next_admit_dt", "discharge_dt")
    readmit = F.coalesce(days_to_next <= window_days, F.lit(False))
    return (
        out.withColumn("index_eligible", eligible)
        .withColumn("days_to_next_admit", days_to_next)
        .withColumn("readmit_30d", eligible & readmit)
    )
