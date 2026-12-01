from claims_pipeline.config import load_rules


def test_qc_rules_present() -> None:
    qc = load_rules()["qc"]
    assert qc["min_date"] < qc["max_date"]
    assert 0 < qc["drift_threshold"] < 1
