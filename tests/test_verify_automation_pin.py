"""Offline tests for the automation pin verifier, run on recorded `git ls-remote` output."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from scripts import verify_automation_pin as pin

SHA = "8e00573c94eac5e4f9a5cad6b989b51f6572fde5"
OTHER = "233a6a1d" + "0" * 32
TAG_OBJECT = "1127a8f8" + "0" * 32
USES = "groovemap-music/automation/.github/workflows/reusable-ci.yml"
GOOD = f"jobs:\n  required:\n    uses: {USES}@{SHA} # v0.1.0\n"
ANNOTATED = f"{TAG_OBJECT}\trefs/tags/v0.1.0\n{SHA}\trefs/tags/v0.1.0^{{}}\n"
LIGHTWEIGHT = f"{SHA}\trefs/tags/v0.1.0\n"


def scan(text: str) -> list[tuple[str, str, str]]:
    return pin.scan_text("ci.yml", text.encode())


class ParseTests(unittest.TestCase):
    def test_accepts_the_pinned_shape(self) -> None:
        self.assertEqual(scan(GOOD), [("reusable-ci.yml", SHA, "v0.1.0")])
        self.assertEqual(scan(GOOD.replace("    uses", "  - uses")), [("reusable-ci.yml", SHA, "v0.1.0")])

    def test_ignores_files_without_a_reference(self) -> None:
        self.assertEqual(scan("jobs:\n  a:\n    uses: actions/checkout@" + SHA + " # v7.0.1\n"), [])

    def test_rejects_every_malformed_or_hidden_reference(self) -> None:
        cases = {
            "missing comment": f"    uses: {USES}@{SHA}\n",
            "missing v": f"    uses: {USES}@{SHA} # 0.1.0\n",
            "two spaces": f"    uses: {USES}@{SHA}  # v0.1.0\n",
            "trailing space": f"    uses: {USES}@{SHA} # v0.1.0 \n",
            "tab before comment": f"    uses: {USES}@{SHA}\t# v0.1.0\n",
            "uppercase hex": f"    uses: {USES}@{SHA.upper()} # v0.1.0\n",
            "short sha": f"    uses: {USES}@{SHA[:39]} # v0.1.0\n",
            "branch ref": f"    uses: {USES}@main # v0.1.0\n",
            "mixed case name": f"    uses: GrooveMap-Music/Automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0\n",
            "double quoted": f'    uses: "{USES}@{SHA} # v0.1.0"\n',
            "single quoted": f"    uses: '{USES}@{SHA}' # v0.1.0\n",
            "quoted key": f'    "uses": {USES}@{SHA} # v0.1.0\n',
            "flow mapping": f"    {{uses: {USES}@{SHA} # v0.1.0}}\n",
            "anchor": f"    uses: &pin {USES}@{SHA} # v0.1.0\n",
            "tag": f"    uses: !!str {USES}@{SHA} # v0.1.0\n",
            "alias": "    uses: *pin\n",
            "block scalar": f"    uses: |\n      {USES}@{SHA} # v0.1.0\n",
            "folded onto next line": f"    uses:\n      {USES}@{SHA} # v0.1.0\n",
            "complex key": f"    ? uses\n    : {USES}@{SHA} # v0.1.0\n",
            "backslash": f"    run: echo \\\n    uses: {USES}@{SHA} # v0.1.0\n",
            "escape in quotes": f'    uses: "groovemap-music/\\x61utomation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0"\n',
            "bare CR": f"    run: echo\r    uses: {USES}@{SHA} # v0.1.0\n",
            "CRLF": f"    uses: {USES}@{SHA} # v0.1.0\r\n",
            "tab indentation": f"\tuses: {USES}@{SHA} # v0.1.0\n",
            "named in a comment": f"# see {USES}@main\n",
            "named in a with value": f"      with: {USES}@{SHA} # v0.1.0\n",
        }
        for label, text in cases.items():
            with self.subTest(label), self.assertRaises(pin.PinError):
                scan(text)

    def test_scan_workflows_reports_each_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "ci.yml").write_text(GOOD, encoding="utf-8")
            Path(directory, "release.yaml").write_text(GOOD.replace("reusable-ci", "reusable-release"), encoding="utf-8")
            found = pin.scan_workflows(Path(directory))
            self.assertEqual([item[0] for item in found], ["ci.yml->reusable-ci.yml", "release.yaml->reusable-release.yml"])
            Path(directory, "bad.yml").write_text(f"uses: {USES}@main\n", encoding="utf-8")
            with self.assertRaises(pin.PinError):
                pin.scan_workflows(Path(directory))


class TagTests(unittest.TestCase):
    def check(self, output: str, sha: str = SHA) -> None:
        pin.verify([("ci.yml->reusable-ci.yml", sha, "v0.1.0")], remote=lambda tag: output)

    def test_annotated_tag_matches_through_the_peeled_line(self) -> None:
        self.check(ANNOTATED)

    def test_lightweight_tag_matches_the_direct_line(self) -> None:
        self.check(LIGHTWEIGHT)

    def test_mismatched_sha_fails(self) -> None:
        with self.assertRaises(pin.PinError):
            self.check(ANNOTATED, OTHER)
        with self.assertRaises(pin.PinError):
            self.check(LIGHTWEIGHT, OTHER)

    def test_annotated_tag_object_is_not_the_commit(self) -> None:
        with self.assertRaises(pin.PinError):
            self.check(ANNOTATED, TAG_OBJECT)

    def test_missing_tag_fails(self) -> None:
        with self.assertRaises(pin.PinError):
            self.check("")

    def test_unexpected_or_duplicate_refs_fail(self) -> None:
        for output in (
            f"{SHA}\trefs/tags/v0.1.1\n",
            f"{SHA}\trefs/heads/v0.1.0\n",
            f"{SHA}\trefs/tags/v0.1.0\n{SHA}\trefs/tags/v0.1.0\n",
            f"{SHA} refs/tags/v0.1.0\n",
            f"nothex\trefs/tags/v0.1.0\n",
        ):
            with self.subTest(output), self.assertRaises(pin.PinError):
                self.check(output)

    def test_no_pins_fails(self) -> None:
        with self.assertRaises(pin.PinError):
            pin.verify([], remote=lambda tag: LIGHTWEIGHT)


class RepositoryTests(unittest.TestCase):
    def test_repository_workflows_are_well_formed(self) -> None:
        self.assertEqual(pin.main(["--offline"]), 0)


if __name__ == "__main__":
    unittest.main()
