import datetime as dt

from claims_pipeline.qc import suite


def test_required_flags_nulls(spark) -> None:
    df = spark.createDataFrame([("A", "1"), ("B", None)], "DESYNPUF_ID string, CLM_ID string")
    assert suite.check_required(df, "t", ["DESYNPUF_ID"], 0.0)["status"] == "pass"
    assert suite.check_required(df, "t", ["CLM_ID"], 0.0)["status"] == "fail"
    assert suite.check_required(df, "t", ["CLM_ID"], 0.6)["status"] == "pass"


def test_date_range(spark) -> None:
    df = spark.createDataFrame(
        [(dt.date(2009, 5, 1),), (None,), (dt.date(2011, 1, 2),)], "SRVC_DT date"
    )
    r = suite.check_date_range(df, "pde", ["SRVC_DT"], "2008-01-01", "2010-12-31")
    assert r["status"] == "fail"
    assert "rows_out_of_range=1" in r["detail"]


def test_non_negative(spark) -> None:
    df = spark.createDataFrame([(10.0,), (0.0,), (-5.0,)], "CLM_PMT_AMT double")
    assert suite.check_non_negative(df, "inpatient", ["CLM_PMT_AMT"])["status"] == "fail"


def test_orphans(spark) -> None:
    bene = spark.createDataFrame([("A",)], ["DESYNPUF_ID"])
    claims = spark.createDataFrame([("A",), ("A",), ("Z",)], ["DESYNPUF_ID"])
    r = suite.check_orphans(claims, bene, "carrier")
    assert r["status"] == "fail"
    assert r["detail"].endswith("=1")


def test_drift_flags_big_drop(spark) -> None:
    df = spark.createDataFrame(
        [(2008, 100.0), (2009, 110.0), (2010, 60.0)], "year int, total_ffs_payment double"
    )
    rs = suite.check_drift(df, "an", "total_ffs_payment", 0.25)
    assert [r["status"] for r in rs] == ["pass", "fail"]
    assert "change=-45.5%" in rs[1]["detail"]
