import datetime as dt
import sys

import pytest

from claims_pipeline import clean


def test_column_type_rules() -> None:
    assert clean.column_type("CLM_FROM_DT") == "date"
    assert clean.column_type("CLM_PMT_AMT") == "double"
    assert clean.column_type("LINE_NCH_PMT_AMT_3") == "double"
    assert clean.column_type("NCH_BENE_BLOOD_DDCTBL_LBLTY_AM") == "double"
    assert clean.column_type("MEDREIMB_IP") == "double"
    assert clean.column_type("BENE_HI_CVRAGE_TOT_MONS") == "int"
    assert clean.column_type("SEGMENT") == "int"
    assert clean.column_type("ICD9_DGNS_CD_1") == "icd9"
    assert clean.column_type("PRVDR_NUM") == "string"  # an ID, keeps leading zeros
    assert clean.column_type("DAYS_SUPLY_NUM") == "int"
    assert clean.column_type("QTY_DSPNSD_NUM") == "double"
    assert clean.column_type("DESYNPUF_ID") == "string"


def test_type_columns_parses_dates_money_blanks_and_codes(spark) -> None:
    df = spark.createDataFrame(
        [("A", "20080412", "12.50", " 250.00 ", ""), ("B", "", "", "v5869", "3")],
        ["DESYNPUF_ID", "CLM_FROM_DT", "CLM_PMT_AMT", "ICD9_DGNS_CD_1", "SEGMENT"],
    )
    rows = {r.DESYNPUF_ID: r for r in clean.type_columns(df).collect()}
    assert rows["A"].CLM_FROM_DT == dt.date(2008, 4, 12)
    assert rows["A"].CLM_PMT_AMT == 12.5
    assert rows["A"].ICD9_DGNS_CD_1 == "25000"
    assert rows["A"].SEGMENT is None
    assert rows["B"].CLM_FROM_DT is None
    assert rows["B"].CLM_PMT_AMT is None
    assert rows["B"].ICD9_DGNS_CD_1 == "V5869"
    assert rows["B"].SEGMENT == 3


def test_drop_exact_duplicates_counts(spark) -> None:
    df = spark.createDataFrame([("A", "1"), ("A", "1"), ("B", "2")], ["DESYNPUF_ID", "CLM_ID"])
    out, dropped = clean.drop_exact_duplicates(df)
    assert out.count() == 2
    assert dropped == 1


def test_keep_first_segment(spark) -> None:
    df = spark.createDataFrame(
        [("A", "c1", 1, 100.0), ("A", "c1", 2, 100.0), ("B", "c2", 1, 50.0)],
        ["DESYNPUF_ID", "CLM_ID", "SEGMENT", "CLM_PMT_AMT"],
    )
    out, dropped = clean.keep_first_segment(df)
    assert dropped == 1
    assert sorted(r.CLM_ID for r in out.collect()) == ["c1", "c2"]
    assert out.where("CLM_ID = 'c1'").first().SEGMENT == 1


def test_identical_bene_rows_in_different_years_are_kept(spark) -> None:
    df = spark.createDataFrame(
        [
            ("A", "19400101", "DE1_0_2008_Beneficiary_Summary_File_Sample_11.csv"),
            ("A", "19400101", "DE1_0_2009_Beneficiary_Summary_File_Sample_11.csv"),
            ("A", "19400101", "DE1_0_2009_Beneficiary_Summary_File_Sample_11.csv"),
        ],
        ["DESYNPUF_ID", "BENE_BIRTH_DT", "_source_file"],
    )
    out, counts = clean.clean(df)
    assert sorted(r.BENE_YEAR for r in out.collect()) == [2008, 2009]
    assert counts["exact_duplicates_dropped"] == 1


@pytest.mark.skipif(sys.platform == "win32", reason="Spark table writes need winutils on Windows")
def test_clean_and_write_matches_clean_counts(spark) -> None:
    rows = [
        ("A", "c1", "1", "100", "20080105"),
        ("A", "c1", "1", "100", "20080105"),  # exact duplicate
        ("A", "c1", "2", "100", "20080105"),  # extra segment
        ("B", "c2", "1", "50", "20090301"),
    ]
    cols = ["DESYNPUF_ID", "CLM_ID", "SEGMENT", "CLM_PMT_AMT", "CLM_FROM_DT"]
    spark.createDataFrame(rows, cols).createOrReplaceTempView("bronze_fixture")
    spark.sql("DROP TABLE IF EXISTS silver_fixture")
    counts = clean.clean_and_write(spark, "bronze_fixture", "silver_fixture")
    _, expected = clean.clean(spark.table("bronze_fixture"))
    assert counts == expected
    assert counts == {
        "bronze_rows": 4,
        "exact_duplicates_dropped": 1,
        "extra_segments_dropped": 1,
        "silver_rows": 2,
    }
