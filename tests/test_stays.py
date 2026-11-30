import datetime as dt

from claims_pipeline import stays
from claims_pipeline.config import load_rules

COLS = (
    "DESYNPUF_ID string, CLM_ID string, CLM_ADMSN_DT date, CLM_FROM_DT date, "
    "NCH_BENE_DSCHRG_DT date, CLM_THRU_DT date, CLM_DRG_CD string, CLM_PMT_AMT double, "
    "CLM_UTLZTN_DAY_CNT int"
)


def d(m, day, y=2009):
    return dt.date(y, m, day)


def claim(bene, clm, admit, discharge, drg="470", pay=1000.0):
    return (bene, clm, admit, admit, discharge, discharge, drg, pay, None)


def run(spark, rows):
    rules = load_rules()
    df = spark.createDataFrame(rows, COLS)
    out = stays.flag_readmissions(stays.build_stays(df, rules), rules)
    return sorted(out.collect(), key=lambda r: (r.DESYNPUF_ID, r.admit_dt))


def test_single_stay(spark) -> None:
    [s] = run(spark, [claim("A", "1", d(3, 1), d(3, 5))])
    assert s.los_days == 4
    assert s.readmit_30d is False
    assert s.index_eligible is True


def test_interim_bills_combine_into_one_stay(spark) -> None:
    rows = [claim("A", "1", d(3, 1), d(3, 10), pay=500.0), claim("A", "2", d(3, 10), d(3, 15))]
    [s] = run(spark, rows)
    assert (s.admit_dt, s.discharge_dt, s.n_claims, s.payment) == (d(3, 1), d(3, 15), 2, 1500.0)


def test_transfer_next_day_is_not_a_readmission(spark) -> None:
    rows = [claim("A", "1", d(3, 1), d(3, 5)), claim("A", "2", d(3, 6), d(3, 9))]
    [s] = run(spark, rows)
    assert s.n_claims == 2
    assert s.readmit_30d is False


def test_readmission_within_30_days(spark) -> None:
    rows = [claim("A", "1", d(3, 1), d(3, 5)), claim("A", "2", d(4, 1), d(4, 3))]
    first, second = run(spark, rows)
    assert first.readmit_30d is True
    assert first.days_to_next_admit == 27
    assert second.readmit_30d is False


def test_readmission_after_30_days_does_not_count(spark) -> None:
    rows = [claim("A", "1", d(3, 1), d(3, 5)), claim("A", "2", d(4, 10), d(4, 12))]
    first, _ = run(spark, rows)
    assert first.readmit_30d is False


def test_discharge_in_last_30_days_of_data_is_not_eligible(spark) -> None:
    rows = [claim("A", "1", d(12, 10, 2010), d(12, 12, 2010))]
    [s] = run(spark, rows)
    assert s.index_eligible is False
    assert s.readmit_30d is False


def test_people_are_kept_separate(spark) -> None:
    rows = [claim("A", "1", d(3, 1), d(3, 5)), claim("B", "2", d(3, 6), d(3, 9))]
    a, b = run(spark, rows)
    assert a.n_claims == 1 and b.n_claims == 1
    assert a.readmit_30d is False
