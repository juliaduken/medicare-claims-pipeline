from claims_pipeline import reshape


def test_claim_dx_unpivots_and_drops_nulls(spark) -> None:
    df = spark.createDataFrame(
        [("A", "c1", "4019", None, "25000", "V5869")],
        "DESYNPUF_ID string, CLM_ID string, ICD9_DGNS_CD_1 string, ICD9_DGNS_CD_2 string, "
        "ICD9_DGNS_CD_3 string, ADMTNG_ICD9_DGNS_CD string",
    )
    rows = reshape.claim_dx(df, "inpatient").collect()
    got = sorted((r.position, r.code) for r in rows)
    assert got == [
        ("ADMTNG_ICD9_DGNS_CD", "V5869"),
        ("ICD9_DGNS_CD_1", "4019"),
        ("ICD9_DGNS_CD_3", "25000"),
    ]
    assert {r.setting for r in rows} == {"inpatient"}


def test_claim_px_only_picks_procedure_columns(spark) -> None:
    df = spark.createDataFrame(
        [("A", "c1", "4019", "3893", None)],
        "DESYNPUF_ID string, CLM_ID string, ICD9_DGNS_CD_1 string, "
        "ICD9_PRCDR_CD_1 string, ICD9_PRCDR_CD_2 string",
    )
    rows = reshape.claim_px(df, "inpatient").collect()
    assert [(r.position, r.code) for r in rows] == [("ICD9_PRCDR_CD_1", "3893")]
