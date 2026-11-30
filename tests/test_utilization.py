import datetime as dt

from claims_pipeline import utilization


def test_analytic_rolls_up_by_year_and_fills_zeros(spark) -> None:
    bene_year = spark.createDataFrame(
        [("A", 2008), ("A", 2009), ("B", 2008)], ["DESYNPUF_ID", "year"]
    )
    stays = spark.createDataFrame(
        [("A", dt.date(2008, 3, 1), 4, False, 1000.0), ("A", dt.date(2008, 6, 1), 2, True, 500.0)],
        "DESYNPUF_ID string, admit_dt date, los_days int, readmit_30d boolean, payment double",
    )
    op = spark.createDataFrame(
        [("A", dt.date(2009, 1, 5), 50.0)],
        "DESYNPUF_ID string, CLM_FROM_DT date, CLM_PMT_AMT double",
    )
    line_cols = ", ".join(f"LINE_NCH_PMT_AMT_{i} double" for i in range(1, 14))
    car = spark.createDataFrame(
        [("A", dt.date(2008, 2, 2), 10.0, 5.0, *([None] * 11))],
        f"DESYNPUF_ID string, CLM_FROM_DT date, {line_cols}",
    )
    pde = spark.createDataFrame(
        [("B", dt.date(2008, 7, 7), 30, 12.5)],
        "DESYNPUF_ID string, SRVC_DT date, DAYS_SUPLY_NUM int, TOT_RX_CST_AMT double",
    )
    out = utilization.build_analytic(bene_year, stays, op, car, pde)
    rows = {(r.DESYNPUF_ID, r.year): r for r in out.collect()}

    a08 = rows[("A", 2008)]
    assert (a08.ip_stays, a08.ip_days, a08.ip_readmits, a08.ip_payment) == (2, 6, 1, 1500.0)
    assert a08.carrier_claims == 1 and a08.carrier_payment == 15.0
    assert a08.total_ffs_payment == 1515.0
    assert rows[("A", 2009)].op_visits == 1 and rows[("A", 2009)].ip_stays == 0
    assert rows[("B", 2008)].pd_fills == 1 and rows[("B", 2008)].pd_days_supply == 30
    assert out.count() == 3
