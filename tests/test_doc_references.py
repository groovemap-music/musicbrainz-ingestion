"""The doc-reference check rejects bare ADR numbers and hard-coded `target/` paths."""

from __future__ import annotations

import unittest
from pathlib import Path

from scripts import check_doc_references as check

SRC = Path("README.md")


class DocReferenceTests(unittest.TestCase):
    def test_rejects_bare_adr_numbers(self) -> None:
        for text in ("see ADR 0007.", "the ADR-0005 contract", "//! Media (ADR 0007)."):
            with self.subTest(text=text):
                self.assertTrue(check.adr_violations(text, SRC))

    def test_accepts_linked_adr_and_record_heading(self) -> None:
        for text in (
            "see [ADR 0007](https://github.com/groovemap-music/design/blob/main/docs/adr/0007.md).",
            "[ADR 0005, \"x\"](https://example.com/a.md#h)",
            "# ADR 0001: Finalize",
        ):
            with self.subTest(text=text):
                self.assertEqual(check.adr_violations(text, SRC), [])

    def test_rejects_link_to_missing_local_file(self) -> None:
        self.assertTrue(check.adr_violations("[ADR 0009](docs/decisions/0009-missing.md)", SRC))

    def test_accepts_link_to_existing_local_file(self) -> None:
        text = "[ADR 0001](docs/decisions/0001-producer-normalization-boundary.md)"
        self.assertEqual(check.adr_violations(text, check.ROOT / "README.md"), [])

    def test_rejects_hard_coded_target_dir(self) -> None:
        for text in ("test -x target/release/musicbrainz-ingestion", 'cp "${r}/target/release/x" d'):
            with self.subTest(text=text):
                self.assertTrue(check.recipe_violations(text, Path("Justfile")))

    def test_accepts_metadata_lookup(self) -> None:
        self.assertEqual(check.recipe_violations('bin="$(python scripts/release_binary.py)"', Path("Justfile")), [])

    def test_repository_is_clean(self) -> None:
        self.assertEqual(check.main(), 0)


if __name__ == "__main__":
    unittest.main()
