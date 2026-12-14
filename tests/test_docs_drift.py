"""Numbers the docs quote about the repo itself: a drifted one is a wrong claim to a reviewer.

(The number of health checks is guarded next to the checks, in tests/test_checks.py.)
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_the_adr_count_and_range_match_docs_adr():
    numbers = sorted(int(p.name[:4]) for p in (ROOT / "docs/adr").glob("[0-9][0-9][0-9][0-9]-*.md"))
    assert numbers == list(range(1, len(numbers) + 1)), "ADR numbers must be 0001..N with no gap"
    readme = re.search(r"(\d+) ADRs in \[docs/adr\]", (ROOT / "README.md").read_text(encoding="utf-8"))
    claude = re.search(r"`docs/adr/` \(0001–(\d{4})\)", (ROOT / "CLAUDE.md").read_text(encoding="utf-8"))
    assert readme and int(readme.group(1)) == len(numbers), f"README quotes {readme and readme.group(1)} ADRs"
    assert claude and int(claude.group(1)) == numbers[-1], f"CLAUDE.md quotes 0001–{claude and claude.group(1)}"
