"""Silver cleaning: bronze strings -> typed, deduplicated tables.

Column types are inferred from CMS naming conventions, so the rules stay short:
    *_DT                         -> date (YYYYMMDD)
    *_AMT, *_AM, MEDREIMB_*, ...  -> double (dollars)
    *_MONS, *_NUM, *_CNT, SEGMENT -> int
    ICD9_* / *_ICD9_*             -> code string, trimmed, upper-case, dots removed
Everything else stays a string. Blank strings become nulls everywhere.
"""

from __future__ import annotations

import re

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

METADATA_COLS = ["_source_file", "_ingested_at"]

DATE_RE = re.compile(r"_DT$")
MONEY_RE = re.compile(r"(_AMT(_\d+)?$|_AM$|^(MEDREIMB|BENRES|PPPYMT)_)")
INT_RE = re.compile(r"(_MONS$|_NUM$|_CNT$|^SEGMENT$)")
ICD9_RE = re.compile(r"ICD9_")
# Identifiers that look numeric by name but must keep leading zeros.
ID_COLS = {"PRVDR_NUM"}
# Quantities that can be fractional, e.g. "210.000" units dispensed.
DECIMAL_COLS = {"QTY_DSPNSD_NUM"}


def column_type(name: str) -> str:
    """Return the silver type ('date', 'double', 'int', 'icd9' or 'string') for a column."""
    if name in ID_COLS:
        return "string"
    if name in DECIMAL_COLS:
        return "double"
    if DATE_RE.search(name):
        return "date"
    if MONEY_RE.search(name):
        return "double"
    if INT_RE.search(name):
        return "int"
    if ICD9_RE.search(name):
        return "icd9"
    return "string"


def blank_to_null(c: Column) -> Column:
    """Trim a string column and turn empty strings into nulls."""
    t = F.trim(c)
    return F.when(t == "", None).otherwise(t)


def standardize_icd9(c: Column) -> Column:
    """Upper-case, remove dots and whitespace from an ICD-9 code."""
    return F.upper(F.regexp_replace(c, r"[.\s]", ""))


def cast_column(name: str) -> Column:
    """Build the typed silver expression for one bronze column."""
    raw = blank_to_null(F.col(name))
    kind = column_type(name)
    if kind == "date":
        out = F.to_date(raw, "yyyyMMdd")
    elif kind == "double":
        out = raw.cast("double")
    elif kind == "int":
        out = raw.cast("int")
    elif kind == "icd9":
        out = blank_to_null(standardize_icd9(raw))
    else:
        out = raw
    return out.alias(name)


def add_bene_year(df: DataFrame) -> DataFrame:
    """Add BENE_YEAR to beneficiary rows, taken from the source file name.

    The yearly summary files carry no year column, so without this a person whose
    2008 and 2009 rows happen to match would be wrongly dropped as a duplicate.
    """
    if "BENE_BIRTH_DT" not in df.columns or "_source_file" not in df.columns:
        return df
    year = F.regexp_extract(F.col("_source_file"), r"(\d{4})_Beneficiary", 1).cast("int")
    return df.withColumn("BENE_YEAR", year)


def type_columns(df: DataFrame) -> DataFrame:
    """Apply silver typing to every data column; keep load metadata as-is."""
    data_cols = [c for c in df.columns if c not in METADATA_COLS and c != "BENE_YEAR"]
    extra = [F.col(c) for c in ["BENE_YEAR", *METADATA_COLS] if c in df.columns]
    return df.select(*[cast_column(c) for c in data_cols], *extra)


def drop_exact_duplicates(df: DataFrame) -> tuple[DataFrame, int]:
    """Drop rows that are identical on every data column. Returns (df, rows_dropped)."""
    data_cols = [c for c in df.columns if c not in METADATA_COLS]
    before = df.count()
    out = df.dropDuplicates(data_cols)
    return out, before - out.count()


def keep_first_segment(df: DataFrame) -> tuple[DataFrame, int]:
    """Keep one header row per claim: the lowest SEGMENT. Returns (df, rows_dropped).

    Decision (see docs/decisions.md): in DE-SynPUF, later segments repeat the claim
    header, so silver keeps segment 1 and logs how many extra segments were dropped.
    """
    if "SEGMENT" not in df.columns:
        return df, 0
    first = df.groupBy("CLM_ID").agg(F.min("SEGMENT").alias("_min_seg"))
    out = (
        df.join(first, "CLM_ID")
        .where(F.col("SEGMENT") == F.col("_min_seg"))
        .drop("_min_seg")
        .dropDuplicates(["CLM_ID"])
    )
    before = df.count()
    return out, before - out.count()


def clean(df: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    """Full silver cleaning for one bronze table. Returns (df, counts for QC)."""
    typed = type_columns(add_bene_year(df))
    deduped, n_dupes = drop_exact_duplicates(typed)
    final, n_segments = keep_first_segment(deduped)
    counts = {
        "bronze_rows": df.count(),
        "exact_duplicates_dropped": n_dupes,
        "extra_segments_dropped": n_segments,
        "silver_rows": final.count(),
    }
    return final, counts
