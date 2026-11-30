import datetime as dt

from claims_pipeline import enrollment
from claims_pipeline.config import load_rules

COLS = (
    "DESYNPUF_ID string, BENE_YEAR int, BENE_BIRTH_DT date, BENE_DEATH_DT date, "
    "BENE_SEX_IDENT_CD string, BENE_RACE_CD string, SP_STATE_CODE string, BENE_ESRD_IND string, "
    "BENE_HI_CVRAGE_TOT_MONS int, BENE_SMI_CVRAGE_TOT_MONS int, BENE_HMO_CVRAGE_TOT_MONS int, "
    "PLAN_CVRG_MOS_NUM int, "
) + ", ".join(f"{c} int" for c in enrollment.CONDITION_COLS)


def row(bene_id, a=12, b=12, hmo=0, death=None, cc=(2,) * 11):
    return (bene_id, 2008, dt.date(1940, 6, 15), death, "2", "1", "39", "0", a, b, hmo, 12, *cc)


def build(spark, rows):
    df = spark.createDataFrame(rows, COLS)
    out = enrollment.build_bene_year(df, load_rules())
    return {r.DESYNPUF_ID: r for r in out.collect()}


def test_full_year_ffs_is_in_cohort(spark) -> None:
    r = build(spark, [row("A")])["A"]
    assert r.in_cohort is True
    assert r.age == 68
    assert r.sex == "F"


def test_hmo_months_exclude(spark) -> None:
    assert build(spark, [row("A", hmo=3)])["A"].in_cohort is False


def test_partial_part_b_excludes(spark) -> None:
    assert build(spark, [row("A", b=8)])["A"].in_cohort is False


def test_death_mid_year_covered_through_death_is_in_cohort(spark) -> None:
    r = build(spark, [row("A", a=5, b=5, death=dt.date(2008, 5, 20))])["A"]
    assert r.months_alive == 5
    assert r.in_cohort is True


def test_death_mid_year_with_gap_is_out(spark) -> None:
    assert build(spark, [row("A", a=5, b=3, death=dt.date(2008, 5, 20))])["A"].in_cohort is False


def test_conditions_recode_and_count(spark) -> None:
    cc = (1, 2, 1, 2, 2, 2, 1, 2, 2, 2, 2)
    r = build(spark, [row("A", cc=cc)])["A"]
    assert r.cc_alzheimers is True
    assert r.cc_heart_failure is False
    assert r.cc_diabetes is True
    assert r.cc_count == 3
