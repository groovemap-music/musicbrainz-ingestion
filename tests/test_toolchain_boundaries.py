"""Keep repository-pinned non-Rust tools behind explicit Mise boundaries."""

from __future__ import annotations

import hashlib
import re
import unittest
from pathlib import Path

from scripts import check_bump_preview


ROOT = Path(__file__).resolve().parents[1]
REQUIRED_TOOL = re.compile(r"(?<![\w./-])(python(?:3(?:\.\d+)*)?|uvx?|gitleaks)(?=\s|$)")
MISE_BOUNDARY = re.compile(r"\bmise\s+exec\s+--\s*$")
# The `hygiene` recipe is groovemap-music/automation's interface-guide recipe ("Run publication hygiene
# locally") with this repository's tag-verified pin guard (scripts/verify_automation_pin.py). It runs the fetched publication-hygiene script with the system
# python3 by design, so its block (comment through `exec` line) is exempt only while it is
# byte-identical to the recorded recipe. Any other edit to it, or any other ambient Python, still fails.
DOCUMENTED_HYGIENE_RECIPE_SHA256 = "0f9366dcb47d1e16772fe819c612cfc434bcb840b3579c36a2ba07f6fd91b291"


def documented_hygiene_lines(path: Path, lines: list[str]) -> set[int]:
    """Return the 1-based line numbers of the verbatim hygiene recipe, or none if it has been edited."""
    if path != ROOT / "Justfile" or "hygiene *args:\n" not in lines:
        return set()
    start = lines.index("hygiene *args:\n") - 1
    end = next((index for index in range(start + 2, len(lines)) if lines[index].startswith("    exec ")), None)
    if end is None or not lines[start].startswith("# CI's required publication-hygiene step"):
        return set()
    block = "".join(lines[start : end + 1])
    if hashlib.sha256(block.encode("utf-8")).hexdigest() != DOCUMENTED_HYGIENE_RECIPE_SHA256:
        return set()
    return set(range(start + 1, end + 2))


class ToolchainBoundaryTests(unittest.TestCase):
    """Reject ambient Python, UV, or Gitleaks fallback in executable shell sources."""

    def test_just_and_shell_invocations_cross_mise_boundary(self) -> None:
        shell_sources = (
            *ROOT.rglob("Justfile"),
            *ROOT.rglob("*.just"),
            *(ROOT / "scripts").rglob("*.sh"),
        )

        for path in shell_sources:
            lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
            exempt = documented_hygiene_lines(path, lines)
            for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
                if line_number in exempt or line.lstrip().startswith("#"):
                    continue
                for invocation in REQUIRED_TOOL.finditer(line):
                    with self.subTest(path=path.relative_to(ROOT), line=line_number, tool=invocation.group()):
                        self.assertRegex(
                            line[: invocation.start()],
                            MISE_BOUNDARY,
                            "repository-pinned tool invocation must follow `mise exec --`",
                        )

    def test_bump_preview_runs_uvx_through_mise(self) -> None:
        self.assertEqual(check_bump_preview.COMMAND[:4], ("mise", "exec", "--", "uvx"))


if __name__ == "__main__":
    unittest.main()
