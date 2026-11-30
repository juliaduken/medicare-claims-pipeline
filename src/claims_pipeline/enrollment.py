"""Gold enrollment: one row per beneficiary-year with demographics, coverage,
cohort flag and chronic conditions."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# CMS chronic condition flags: 1 = has condition, 2 = does not.
CONDITION_COLS = {
    "SP_ALZHDMTA": "cc_alzheimers",
    "SP_CHF": "cc_heart_failure",
    "SP_CHRNKIDN": "cc_kidney_disease",
    "SP_CNCR": "cc_cancer",
    "SP_COPD": "cc_copd",
    "SP_DEPRESSN": "cc_depression",
    "SP_DIABETES": "cc_diabetes",
    "SP_ISCHMCHT": "cc_ischemic_heart",
    "SP_OSTEOPRS": "cc_osteoporosis",
    "SP_RA_OA": "cc_arthritis",
    "SP_STRKETIA": "cc_stroke_tia",
}


def months_alive(year: Column, death_dt: Column) -> Column:
    """Months of the year the person was alive: 12, or the death month if they died that year."""
    died_this_year = death_dt.isNotNull() & (F.year(death_dt) == year)
    return F.when(died_this_year, F.month(death_dt)).otherwise(F.lit(12))


def cohort_flag(df: DataFrame, rules: dict) -> Column:
    """True when the beneficiary-year meets the configured FFS cohort definition."""
    r = rules["cohort"]
    hmo_ok = F.coalesce(F.col("hmo_months"), F.lit(0)) <= r["max_hmo_months"]
    full_year = (F.col("part_a_months") >= r["part_a_months"]) & (
        F.col("part_b_months") >= r["part_b_months"]
    )
    if not r.get("allow_through_death", False):
        return full_year & hmo_ok
    alive = F.col("months_alive")
    through_death = (
        (F.col("death_dt").isNotNull())
        & (F.col("part_a_months") >= alive)
        & (F.col("part_b_months") >= alive)
    )
    return (full_year | through_death) & hmo_ok


def build_bene_year(bene: DataFrame, rules: dict) -> DataFrame:
    """Silver beneficiary -> gold bene_year (one row per DESYNPUF_ID + BENE_YEAR)."""
    year = F.col("BENE_YEAR")
    year_end = F.make_date(year, F.lit(12), F.lit(31))
    conditions = [(F.col(src) == 1).alias(dst) for src, dst in CONDITION_COLS.items()]
    base = bene.select(
        "DESYNPUF_ID",
        year.alias("year"),
        F.col("BENE_BIRTH_DT").alias("birth_dt"),
        F.col("BENE_DEATH_DT").alias("death_dt"),
        F.floor(F.months_between(year_end, F.col("BENE_BIRTH_DT")) / 12).cast("int").alias("age"),
        F.when(F.col("BENE_SEX_IDENT_CD") == "1", "M")
        .when(F.col("BENE_SEX_IDENT_CD") == "2", "F")
        .alias("sex"),
        F.col("BENE_RACE_CD").alias("race_cd"),
        F.col("SP_STATE_CODE").alias("state_cd"),
        F.col("BENE_ESRD_IND").alias("esrd_ind"),
        F.col("BENE_HI_CVRAGE_TOT_MONS").alias("part_a_months"),
        F.col("BENE_SMI_CVRAGE_TOT_MONS").alias("part_b_months"),
        F.col("BENE_HMO_CVRAGE_TOT_MONS").alias("hmo_months"),
        F.col("PLAN_CVRG_MOS_NUM").alias("part_d_months"),
        *conditions,
    ).withColumn("months_alive", months_alive(F.col("year"), F.col("death_dt")))
    cc_count = sum(F.col(c).cast("int") for c in CONDITION_COLS.values())
    return base.withColumn("cc_count", cc_count).withColumn("in_cohort", cohort_flag(base, rules))
