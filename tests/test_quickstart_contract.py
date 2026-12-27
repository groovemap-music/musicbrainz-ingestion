"""The Quick start must lead to a first run that can publish.

Every publish is `mandatory` (src/message_queue.rs), so a run fails on its first message unless a
queue is bound to all four exchanges, and the producer must be able to log in. A version of this
file that only read strings passed while the Compose broker had no user and the README's
bring-your-own-broker commands failed on RabbitMQ 4. The proof that both starts work is
`scripts/quickstart_smoke.py`, which CI runs with the built image (the `quickstart-smoke` job).
These checks keep the pieces that script relies on consistent with each other and with the code,
and test the script's own fixture dump and queue check.
"""

from __future__ import annotations

import hashlib
import io
import json
import lzma
import re
import tarfile
import tempfile
import unittest
from pathlib import Path

from scripts import quickstart_smoke as smoke


ROOT = Path(__file__).resolve().parents[1]
COMPOSE = (ROOT / "compose.yaml").read_text(encoding="utf-8")
README = (ROOT / "README.md").read_text(encoding="utf-8")
CONFIG = (ROOT / "src" / "config.rs").read_text(encoding="utf-8")


def code_exchanges() -> set[str]:
    types = (ROOT / "src" / "types.rs").read_text(encoding="utf-8")
    contract = (ROOT / "src" / "generated" / "catalog_contract.rs").read_text(encoding="utf-8")
    suffixes = set(re.findall(r'DataType::\w+ => "([a-z-]+)"', types))
    prefix = re.search(r'DEFAULT_EXCHANGE_PREFIX: &str = "([^"]+)"', contract)
    assert prefix and len(suffixes) == 4, "could not derive exchange names from the source"
    return {f"{prefix.group(1)}-{suffix}" for suffix in suffixes}


def producer_default(variable: str) -> str:
    match = re.search(rf'read_secret\("{variable}", "([^"]+)"\)', CONFIG)
    assert match, f"could not find the default of {variable} in src/config.rs"
    return match.group(1)


def definitions(name: str) -> dict:
    return json.loads((ROOT / "deploy" / name).read_text(encoding="utf-8"))


def service(name: str) -> str:
    """The text of one top-level service of compose.yaml."""
    match = re.search(rf"^  {re.escape(name)}:\n((?:    .*\n|\n)*)", COMPOSE, re.MULTILINE)
    assert match, f"compose.yaml has no service {name}"
    return match.group(1)


class TopologyTest(unittest.TestCase):
    def test_definitions_bind_a_queue_to_every_exchange(self) -> None:
        topology = definitions("rabbitmq-definitions.json")
        expected = code_exchanges()
        self.assertEqual({e["name"] for e in topology["exchanges"]}, expected)
        self.assertTrue(all(e["type"] == "fanout" and e["durable"] and not e["auto_delete"] for e in topology["exchanges"]))
        queues = {q["name"] for q in topology["queues"]}
        self.assertEqual(queues, {smoke.QUEUE})
        for exchange in expected:
            bound = {b["destination"] for b in topology["bindings"] if b["source"] == exchange and b["destination_type"] == "queue"}
            self.assertTrue(bound & queues, f"no queue is bound to {exchange}")

    def test_topology_holds_no_user(self) -> None:
        # The bring-your-own-broker steps import this file into someone else's broker: it must not
        # create a user with a known password there.
        topology = definitions("rabbitmq-definitions.json")
        self.assertNotIn("users", topology)
        self.assertNotIn("permissions", topology)

    def test_every_definitions_file_declares_its_vhost(self) -> None:
        # RabbitMQ refuses to boot on a definitions file that uses a vhost it has not seen yet, and
        # a directory of files is imported one file at a time.
        for name in ("rabbitmq-definitions.json", "rabbitmq-compose-user.json"):
            self.assertIn({"name": "/"}, definitions(name)["vhosts"], name)


class ComposeTest(unittest.TestCase):
    def test_broker_defines_the_producers_default_user(self) -> None:
        # With definitions to load, RabbitMQ seeds no default user, so the file must hold the one the
        # producer logs in as by default. The smoke script reads the queue with the same login.
        user_file = definitions("rabbitmq-compose-user.json")
        user, password = producer_default("RABBITMQ_USERNAME"), producer_default("RABBITMQ_PASSWORD")
        self.assertEqual((user, password), (smoke.BROKER_USER, smoke.BROKER_PASSWORD))
        self.assertEqual([(u["name"], u["password"]) for u in user_file["users"]], [(user, password)])
        # `management` lets the login use the loopback-published management UI and API, nothing more.
        self.assertEqual(user_file["users"][0]["tags"], ["management"])
        self.assertEqual(user_file["permissions"], [{"user": user, "vhost": "/", "configure": ".*", "write": ".*", "read": ".*"}])

    def test_broker_loads_the_user_and_the_topology(self) -> None:
        broker = service("rabbitmq")
        directory = re.search(r'load_definitions "([^"]+)"', broker)
        self.assertIsNotNone(directory, "the broker loads no definitions")
        assert directory
        mounts = dict(re.findall(r"^\s*- \./deploy/([\w.-]+\.json):(\S+?):ro\s*$", broker, re.MULTILINE))
        self.assertEqual(set(mounts), {"rabbitmq-compose-user.json", "rabbitmq-definitions.json"})
        for target in mounts.values():
            self.assertEqual(str(Path(target).parent), directory.group(1))
            self.assertTrue(target.endswith(".json"), "RabbitMQ loads only .json files from a definitions directory")
        # Ignored once definitions load: setting them would only suggest a login that does not exist.
        self.assertNotIn("RABBITMQ_DEFAULT_", COMPOSE)

    def test_broker_and_its_health_check_run_as_the_rabbitmq_user(self) -> None:
        # `docker exec`, which runs the health check, takes the container's user. Run as root, the
        # check's rabbitmq-diagnostics can create the Erlang cookie before the server does, owned
        # by root, and the broker then cannot boot.
        broker = service("rabbitmq")
        self.assertRegex(broker, r"(?m)^    user: rabbitmq\s*$")
        self.assertIn('test: ["CMD", "rabbitmq-diagnostics", "-q", "ping"]', broker)
        self.assertNotRegex(broker, r"(?m)^\s*user: (root|0)\b")

    def test_nothing_is_published_beyond_loopback(self) -> None:
        ports = re.findall(r'^\s*- "([^"]+)"\s*$', "".join(re.findall(r"^    ports:\n((?:      - .*\n)+)", COMPOSE, re.MULTILINE)), re.MULTILINE)
        self.assertEqual(sorted(ports), ["127.0.0.1:15672:15672", "127.0.0.1:8000:8000"])
        self.assertEqual(tuple(sorted(int(p.rsplit(":", 1)[1]) for p in ports)), tuple(sorted(smoke.PUBLISHED_PORTS)))
        self.assertNotIn("5672:5672", COMPOSE.replace("15672:15672", ""), "AMQP stays inside the Compose network")

    def test_images_are_pinned(self) -> None:
        images = re.findall(r"^\s*image:\s*(.+)$", COMPOSE, re.MULTILINE)
        self.assertEqual(len(images), 2)
        for image in images:
            self.assertNotIn(":latest", image)
            if "MUSICBRAINZ_INGESTION_IMAGE" in image:
                self.assertIn("${MUSICBRAINZ_INGESTION_IMAGE:?", image, "ingestion image must be required, with no default")
            else:
                self.assertRegex(image, r"@sha256:[0-9a-f]{64}\s*$", "broker image must be digest-pinned")
        self.assertTrue(smoke.compose_broker_image().startswith("rabbitmq:4"), "the smoke's plain broker is compose.yaml's")


class ReadmeTest(unittest.TestCase):
    def quick_start(self) -> str:
        return README[README.index("## Quick start") : README.index("## Configuration")]

    def test_broker_setup_is_rabbitmqctl_and_imports_the_topology(self) -> None:
        setup = smoke.readme_broker_setup(README)
        self.assertTrue(setup)
        for line in setup:
            # rabbitmqadmin's key=value form is gone in RabbitMQ 4's rabbitmqadmin 2.x.
            self.assertTrue(line.startswith("rabbitmqctl "), f"not a rabbitmqctl command: {line}")
        self.assertIn("rabbitmqctl import_definitions < deploy/rabbitmq-definitions.json", setup)
        self.assertIn('rabbitmqctl add_user groovemap "$RABBITMQ_PASSWORD"', setup)
        self.assertNotRegex(self.quick_start(), r"rabbitmqadmin declare \w+ \w+=")

    def test_docker_run_passes_the_chosen_password(self) -> None:
        command = smoke.readme_docker_run(README)
        self.assertIn(" -e RABBITMQ_PASSWORD ", command)
        self.assertIn(" -v musicbrainz-data:/musicbrainz-data ", command)
        self.assertIn(" -p 127.0.0.1:8000:8000 ", command)
        self.assertTrue(command.endswith('"$MUSICBRAINZ_INGESTION_IMAGE"'))

    def test_quick_start_says_how_to_get_an_image_and_what_it_costs(self) -> None:
        quick = self.quick_start()
        self.assertNotIn(":latest", README)
        for needle in (
            "imagetools inspect",
            "@sha256:<digest>",
            "just image",
            "export MUSICBRAINZ_INGESTION_IMAGE=musicbrainz-ingestion:local",
            "docker compose up",
            "deploy/rabbitmq-compose-user.json",
            "just quickstart-smoke",
            "mandatory",
            "hours",
            "disk",
        ):
            self.assertIn(needle, quick, f"Quick start omits {needle!r}")


class FixtureDumpTest(unittest.TestCase):
    def test_fixture_is_a_dump_the_downloader_accepts(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            smoke.write_fixture_dump(root)
            index = (root / "index.html").read_text(encoding="utf-8")
            # The downloader's own pattern (src/musicbrainz/downloader.rs, parse_version_directories).
            self.assertEqual(re.findall(r'href="(\d{8}-\d{6})/?"', index), [smoke.VERSION])
            version_dir = root / smoke.VERSION
            sums = dict(reversed(line.split(" *")) for line in (version_dir / "SHA256SUMS").read_text(encoding="utf-8").splitlines())
            self.assertEqual(set(sums), {f"{entity}.tar.xz" for entity in smoke.ENTITIES})
            for entity, (data_type, count) in smoke.ENTITIES.items():
                data = (version_dir / f"{entity}.tar.xz").read_bytes()
                self.assertEqual(sums[f"{entity}.tar.xz"], hashlib.sha256(data).hexdigest())
                with tarfile.open(fileobj=io.BytesIO(lzma.decompress(data))) as archive:
                    member = archive.extractfile(f"mbdump/{entity}")
                    assert member
                    lines = member.read().decode().splitlines()
                self.assertEqual(len(lines), count)
                self.assertEqual({json.loads(line)["id"] for line in lines}, smoke.expected_ids()[data_type])

    def test_entity_types_get_different_counts(self) -> None:
        counts = [count for _, count in smoke.ENTITIES.values()]
        self.assertEqual(len(set(counts)), len(counts), "a record counted under the wrong type would go unseen")


def complete_ingestion() -> list[dict]:
    """The queue after a complete ingestion of the fixture, as the management API returns it."""
    messages = []
    counts = {data_type: count for data_type, count in smoke.ENTITIES.values()}
    for entity, (data_type, count) in smoke.ENTITIES.items():
        exchange = f"{smoke.EXCHANGE_PREFIX}-{data_type}"
        for n in range(1, count + 1):
            body = {"type": "data", "id": smoke.mbid(entity, n), "sha256": "x", "dump_version": smoke.VERSION}
            messages.append({"exchange": exchange, "payload": json.dumps(body)})
        file_complete = {"type": "file_complete", "data_type": data_type, "total_processed": count, "skipped_lines": 0, "file": f"{entity}.jsonl.xz"}
        messages.append({"exchange": exchange, "payload": json.dumps(file_complete)})
        final = {"type": "extraction_complete", "version": smoke.VERSION, "record_counts": counts, "skipped_line_counts": dict.fromkeys(counts, 0)}
        messages.append({"exchange": exchange, "payload": json.dumps(final)})
    return messages


class QueueCheckTest(unittest.TestCase):
    def test_complete_ingestion_passes(self) -> None:
        messages = complete_ingestion()
        self.assertEqual(len(messages), smoke.expected_message_count())
        self.assertEqual(smoke.check_queue(messages), [])

    def test_missing_extraction_complete_fails(self) -> None:
        messages = [m for m in complete_ingestion() if not (m["exchange"].endswith("-labels") and "extraction_complete" in m["payload"])]
        self.assertEqual(smoke.check_queue(messages), ["labels: 0 extraction_complete messages, not 1"])

    def test_missing_and_duplicated_records_fail(self) -> None:
        messages = complete_ingestion()
        dropped = next(i for i, m in enumerate(messages) if smoke.mbid("release", 2) in m["payload"])
        duplicate = next(m for m in messages if smoke.mbid("artist", 1) in m["payload"])
        messages = [*messages[:dropped], *messages[dropped + 1 :], duplicate]
        problems = smoke.check_queue(messages)
        self.assertEqual(len(problems), 2)
        self.assertIn(smoke.mbid("release", 2), problems[0] + problems[1])
        self.assertIn("duplicated", problems[0])

    def test_skipped_lines_or_wrong_counts_fail(self) -> None:
        messages = complete_ingestion()
        for message in messages:
            body = json.loads(message["payload"])
            if body["type"] == "file_complete" and body["data_type"] == "artists":
                body["skipped_lines"] = 1
            if body["type"] == "extraction_complete" and message["exchange"].endswith("-releases"):
                body["record_counts"] = {**body["record_counts"], "releases": 4}
            message["payload"] = json.dumps(body)
        problems = smoke.check_queue(messages)
        self.assertEqual(len(problems), 2)
        self.assertTrue(problems[0].startswith("artists: file_complete"))
        self.assertTrue(problems[1].startswith("releases: extraction_complete"))

    def test_a_message_from_another_exchange_fails(self) -> None:
        messages = [*complete_ingestion(), {"exchange": "", "payload": "{}"}]
        self.assertEqual(smoke.check_queue(messages), ["a message came from an unexpected exchange ''"])


if __name__ == "__main__":
    unittest.main()
