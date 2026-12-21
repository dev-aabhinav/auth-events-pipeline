"""docs/DATA_QUALITY.md must list exactly the rules the code applies."""

from __future__ import annotations

import re
from pathlib import Path

from pipeline.validate import RULES

DOC = Path(__file__).resolve().parents[2] / "docs" / "DATA_QUALITY.md"


def test_rule_table_matches_the_code() -> None:
    rows = re.findall(r"^\| `([a-z_]+)` \| (both|user|admin) \| (.+) \|$", DOC.read_text(), re.M)
    documented = {rule_id: (stream, text) for rule_id, stream, text in rows}
    in_code = {
        rule.rule_id: ("both" if len(rule.streams) == 2 else next(iter(rule.streams)),
                       rule.description)
        for rule in RULES
    }  # fmt: skip
    assert documented == in_code
