"""Silver reshaping: wide diagnosis/procedure columns -> long tables."""

from __future__ import annotations

import re

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

DX_RE = re.compile(r"^(ADMTNG_)?ICD9_DGNS_CD(_\d+)?$|^LINE_ICD9_DGNS_CD_\d+$")
PX_RE = re.compile(r"^ICD9_PRCDR_CD_\d+$")


def code_columns(df: DataFrame, pattern: re.Pattern[str]) -> list[str]:
    """Return the columns of df whose names match pattern, in table order."""
    return [c for c in df.columns if pattern.match(c)]


def unpivot_codes(df: DataFrame, columns: list[str], setting: str) -> DataFrame:
    """Turn wide code columns into rows of (DESYNPUF_ID, CLM_ID, setting, position, code).

    `position` is the source column name, e.g. ICD9_DGNS_CD_3 or ADMTNG_ICD9_DGNS_CD.
    Null codes are dropped.
    """
    pairs = ", ".join(f"'{c}', `{c}`" for c in columns)
    stacked = df.select(
        "DESYNPUF_ID",
        "CLM_ID",
        F.expr(f"stack({len(columns)}, {pairs}) as (position, code)"),
    )
    return stacked.where(F.col("code").isNotNull()).withColumn("setting", F.lit(setting))


def claim_dx(df: DataFrame, setting: str) -> DataFrame:
    """Long diagnosis table for one claim type."""
    return unpivot_codes(df, code_columns(df, DX_RE), setting)


def claim_px(df: DataFrame, setting: str) -> DataFrame:
    """Long procedure table for one claim type (inpatient/outpatient only)."""
    return unpivot_codes(df, code_columns(df, PX_RE), setting)
