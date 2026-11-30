from pathlib import Path

import yaml

SCHEMA_DIR = Path(__file__).resolve().parents[1] / "config" / "schemas"
EXPECTED_COLUMNS = {"beneficiary": 32, "carrier": 142, "inpatient": 81, "outpatient": 76, "pde": 8}


def test_each_schema_has_expected_column_count() -> None:
    for table, n in EXPECTED_COLUMNS.items():
        spec = yaml.safe_load((SCHEMA_DIR / f"{table}.yaml").read_text())
        assert len(spec["columns"]) == n, table


def test_every_schema_starts_with_beneficiary_id() -> None:
    for table in EXPECTED_COLUMNS:
        spec = yaml.safe_load((SCHEMA_DIR / f"{table}.yaml").read_text())
        assert spec["columns"][0] == "DESYNPUF_ID"
        assert len(set(spec["columns"])) == len(spec["columns"]), f"duplicate column in {table}"
