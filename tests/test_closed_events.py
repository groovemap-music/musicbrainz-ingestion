"""contract-check rejects a closed v1 event that changes without a recorded version decision."""

from __future__ import annotations

import copy
import importlib.util
import json
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("catalog_generate", ROOT / "contracts" / "generate.py")
assert _spec is not None and _spec.loader is not None
generate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(generate)


class ClosedEventTests(unittest.TestCase):
    def setUp(self) -> None:
        self.record = json.loads(generate.CLOSED_EVENTS_PATH.read_text(encoding="utf-8"))
        self.defs = copy.deepcopy(json.loads(generate.SCHEMA_PATH.read_text(encoding="utf-8"))["$defs"])

    def errors(self) -> list[str]:
        return generate.closed_event_errors(self.record, self.defs)

    def test_published_schema_passes(self) -> None:
        self.assertEqual(self.errors(), [])

    def test_new_property_without_decision_fails(self) -> None:
        self.defs["file_complete"]["properties"]["extra"] = {"type": "string"}
        self.assertTrue(any("extra was added with no version decision" in e for e in self.errors()))

    def test_removed_property_fails(self) -> None:
        del self.defs["file_complete"]["properties"]["total_processed"]
        self.assertTrue(any("total_processed was removed" in e for e in self.errors()))

    def test_changed_property_fails(self) -> None:
        self.defs["file_complete"]["properties"]["file"] = {"type": "integer"}
        self.assertTrue(any("file was changed" in e for e in self.errors()))

    def test_required_change_fails(self) -> None:
        self.defs["file_complete"]["required"].append("skipped_lines")
        self.assertTrue(any("required was changed" in e for e in self.errors()))

    def test_opening_a_closed_event_fails(self) -> None:
        self.defs["file_complete"]["additionalProperties"] = True
        self.assertTrue(any("no longer closed" in e for e in self.errors()))

    def test_decided_addition_must_stay_optional(self) -> None:
        self.defs["file_complete"]["required"].append("skipped_lines")
        self.record["decisions"].append(
            {"event": "file_complete", "property": "required", "change": "changed", "decision": "additive-optional"}
        )
        self.assertTrue(any("cannot be decided inside v1" in e for e in self.errors()))

    def test_decision_for_nothing_fails(self) -> None:
        self.record["decisions"].append(
            {"event": "file_complete", "property": "ghost", "change": "added", "decision": "additive-optional"}
        )
        self.assertTrue(any("ghost" in e and "matches no change" in e for e in self.errors()))


if __name__ == "__main__":
    unittest.main()
