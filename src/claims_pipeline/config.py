"""Load business rules from config/rules.yaml."""

from __future__ import annotations

from pathlib import Path

import yaml

RULES_PATH = Path(__file__).resolve().parents[2] / "config" / "rules.yaml"


def load_rules(path: Path = RULES_PATH) -> dict:
    """Return the rules file as a dict."""
    with open(path) as f:
        return yaml.safe_load(f)
