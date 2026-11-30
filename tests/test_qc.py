from claims_pipeline.qc import checks


def test_row_reconciliation_passes_when_counts_add_up() -> None:
    counts = {
        "bronze_rows": 100,
        "exact_duplicates_dropped": 3,
        "extra_segments_dropped": 2,
        "silver_rows": 95,
    }
    assert checks.check_row_reconciliation("inpatient", counts)["status"] == "pass"


def test_row_reconciliation_fails_on_unexplained_loss() -> None:
    counts = {
        "bronze_rows": 100,
        "exact_duplicates_dropped": 0,
        "extra_segments_dropped": 0,
        "silver_rows": 90,
    }
    r = checks.check_row_reconciliation("inpatient", counts)
    assert r["status"] == "fail"
    assert checks.errors([r]) == [r]


def test_unique_key_catches_duplicates_and_nulls(spark) -> None:
    ok = spark.createDataFrame([("A", 2008), ("A", 2009)], ["DESYNPUF_ID", "BENE_YEAR"])
    dup = spark.createDataFrame([("A", 2008), ("A", 2008)], ["DESYNPUF_ID", "BENE_YEAR"])
    null = spark.createDataFrame([("A", None)], "DESYNPUF_ID string, BENE_YEAR int")
    keys = ["DESYNPUF_ID", "BENE_YEAR"]
    assert checks.check_unique_key(ok, "beneficiary", keys)["status"] == "pass"
    assert checks.check_unique_key(dup, "beneficiary", keys)["status"] == "fail"
    assert checks.check_unique_key(null, "beneficiary", keys)["status"] == "fail"
