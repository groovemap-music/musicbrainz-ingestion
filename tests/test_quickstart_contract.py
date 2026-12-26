"""The Quick start must lead to a first run that can publish.

Every publish is `mandatory` (src/message_queue.rs), so a run fails on its first message
unless a queue is bound to all four exchanges. These checks tie the shipped Compose stack
and the README to the exchange names the code really declares.
"""

from __future__ import annotations

import json
import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def code_exchanges() -> set[str]:
    types = (ROOT / "src" / "types.rs").read_text(encoding="utf-8")
    contract = (ROOT / "src" / "generated" / "catalog_contract.rs").read_text(encoding="utf-8")
    suffixes = set(re.findall(r'DataType::\w+ => "([a-z-]+)"', types))
    prefix = re.search(r'DEFAULT_EXCHANGE_PREFIX: &str = "([^"]+)"', contract)
    assert prefix and len(suffixes) == 4, "could not derive exchange names from the source"
    return {f"{prefix.group(1)}-{suffix}" for suffix in suffixes}


class QuickstartContractTest(unittest.TestCase):
    def test_compose_definitions_bind_a_queue_to_every_exchange(self) -> None:
        definitions = json.loads((ROOT / "deploy" / "rabbitmq-definitions.json").read_text(encoding="utf-8"))
        expected = code_exchanges()
        self.assertEqual({e["name"] for e in definitions["exchanges"]}, expected)
        self.assertTrue(all(e["type"] == "fanout" and e["durable"] for e in definitions["exchanges"]))
        queues = {q["name"] for q in definitions["queues"]}
        for exchange in expected:
            bound = {b["destination"] for b in definitions["bindings"] if b["source"] == exchange and b["destination_type"] == "queue"}
            self.assertTrue(bound & queues, f"no queue is bound to {exchange}")

    def test_compose_uses_the_definitions_and_the_published_image(self) -> None:
        compose = (ROOT / "compose.yaml").read_text(encoding="utf-8")
        self.assertIn("deploy/rabbitmq-definitions.json", compose)
        images = re.findall(r"^\s*image:\s*(.+)$", compose, re.MULTILINE)
        self.assertEqual(len(images), 2)
        for image in images:
            self.assertNotIn(":latest", image)
            if "MUSICBRAINZ_INGESTION_IMAGE" in image:
                self.assertIn("${MUSICBRAINZ_INGESTION_IMAGE:?", image, "ingestion image must be required, with no default")
            else:
                self.assertRegex(image, r"@sha256:[0-9a-f]{64}\s*$", "broker image must be digest-pinned")
        self.assertNotIn(":-", "".join(i for i in images if "MUSICBRAINZ" in i))

    def test_readme_quick_start_binds_queue_and_states_cost(self) -> None:
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        quick = readme[readme.index("## Quick start") : readme.index("## Configuration")]
        for exchange_suffix in ("artists", "labels", "release-groups", "releases"):
            self.assertIn(exchange_suffix, quick)
        self.assertNotIn(":latest", readme)
        for needle in ("rabbitmqadmin declare binding", "mandatory", "docker pull \"$MUSICBRAINZ_INGESTION_IMAGE\"", "imagetools inspect", "@sha256:<digest>", "compose.yaml", "hours", "disk"):
            self.assertIn(needle, quick, f"Quick start omits {needle!r}")


if __name__ == "__main__":
    unittest.main()
