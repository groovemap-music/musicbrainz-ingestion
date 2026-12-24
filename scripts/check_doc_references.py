#!/usr/bin/env python3
"""Fail on an unresolvable ADR citation, or a recipe that hard-codes `target/`.

Decision records live in the `design` repository (and `docs/decisions/` for this one). A bare
"ADR 0007" sends the reader nowhere, so every ADR mention in README.md, docs/ and src/ must be the
text of a markdown link whose target is an https URL or an existing local file. A record's own
heading (`# ADR 0001: ...`) is exempt. Recipes (Justfile, scripts/*.sh) must not hard-code
`target/`: `CARGO_TARGET_DIR` or a workspace moves it, so they ask `scripts/release_binary.py`.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ADR = re.compile(r"ADR[ -]?\d+")
LINK = re.compile(r"\[([^\]]*)\]\(([^)\s]+)\)")
HARD_CODED_TARGET = re.compile(r"(?<![\w-])target/")


def adr_violations(text: str, source: Path) -> list[str]:
    found = []
    for number, line in enumerate(text.splitlines(), 1):
        if re.match(r"#\s+ADR[ -]?\d+", line):
            continue
        linked = []
        for match in LINK.finditer(line):
            target = match.group(2).split("#")[0]
            ok = target.startswith("https://") or (source.parent / target).exists()
            linked.append((match.start(1), match.end(1), ok))
        for adr in ADR.finditer(line):
            hit = [ok for start, end, ok in linked if start <= adr.start() < end]
            if not hit:
                found.append(f"{source}:{number}: {adr.group()} is not a link to a record")
            elif not all(hit):
                found.append(f"{source}:{number}: {adr.group()} links to a file that does not exist")
    return found


def recipe_violations(text: str, source: Path) -> list[str]:
    return [
        f"{source}:{number}: hard-codes target/ (use scripts/release_binary.py)"
        for number, line in enumerate(text.splitlines(), 1)
        if HARD_CODED_TARGET.search(line)
    ]


def doc_files() -> list[Path]:
    return [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.md")), *sorted((ROOT / "src").rglob("*.rs"))]


def recipe_files() -> list[Path]:
    return [ROOT / "Justfile", *sorted((ROOT / "scripts").glob("*.sh"))]


def main() -> int:
    problems = []
    for path in doc_files():
        problems += adr_violations(path.read_text(encoding="utf-8"), path.relative_to(ROOT))
    for path in recipe_files():
        problems += recipe_violations(path.read_text(encoding="utf-8"), path.relative_to(ROOT))
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
