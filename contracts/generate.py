"""Generate the MusicBrainz-owned catalog event contract and bindings."""

from __future__ import annotations

import argparse
from hashlib import sha256
import json
from pathlib import Path
import sys
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
EVENTS_ROOT = Path(__file__).resolve().parent / "catalog-events"
DEFINITION_PATH = EVENTS_ROOT / "definitions" / "musicbrainz.json"
CONTRACT_ROOT = EVENTS_ROOT / "v1"
SCHEMA_PATH = CONTRACT_ROOT / "schemas" / "event.schema.json"
SOURCE = "musicbrainz"
# The additive v1 field every data message carries: the dump version the record came from,
# equal to the `version` of that extraction's extraction_complete message.
DUMP_VERSION_FIELD = "dump_version"
# Additive v1 fields on the control events: the unparsable lines a file skipped, on
# file_complete, and the same count per entity type, on extraction_complete.
SKIPPED_LINES_FIELD = "skipped_lines"
SKIPPED_LINE_COUNTS_FIELD = "skipped_line_counts"

# The media taxonomy is vendored verbatim from the design repository (see
# contracts/catalog-events/README.md); it is never generated or rewritten here.
VOCAB_ROOT = EVENTS_ROOT / "vocab"
# Closed events (additionalProperties: false) as first published, plus the recorded decisions
# that let one change inside v1. See "Changing a closed event" in the contract README.
CLOSED_EVENTS_PATH = EVENTS_ROOT / "closed-events.json"
VENDORED_MEDIA_TAXONOMY_PATH = VOCAB_ROOT / "media-taxonomy.json"
VENDORED_VOCAB_SOURCE_PATH = VOCAB_ROOT / "source.json"
VENDORED_MEDIA_CONTRACT_PATH = VOCAB_ROOT / "media-contract.sha256"


def json_text(value: Any) -> str:
    return json.dumps(value, indent=2, sort_keys=True) + "\n"


def source_manifest(definition: dict[str, Any]) -> dict[str, Any]:
    source = definition["source"]
    prefix = source["default_exchange_prefix"]
    entities = source["entities"]
    consumers = definition["consumers"]
    exchanges = {entity: f"{prefix}-{entity}" for entity in entities}
    queues = {
        consumer: {
            entity: {
                "name": f"{prefix}-{consumer}-{entity}",
                "dead_letter_exchange": f"{prefix}-{consumer}-{entity}.dlx",
                "dead_letter_queue": f"{prefix}-{consumer}-{entity}.dlq",
            }
            for entity in entities
        }
        for consumer in consumers
    }
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "contract": "groovemap.catalog-events",
        "version": 1,
        "event_schema": "schemas/event.schema.json",
        "event_schema_sha256": sha256(SCHEMA_PATH.read_bytes()).hexdigest(),
        "exchange": {"kind": "fanout", "name_template": "{exchange_prefix}-{entity}"},
        "queue": {
            "name_template": "{exchange_prefix}-{consumer}-{entity}",
            "dead_letter_exchange_template": "{queue}.dlx",
            "dead_letter_queue_template": "{queue}.dlq",
        },
        "sources": {SOURCE: {key: value for key, value in source.items() if key != "name"}},
        "consumers": {consumer: {"source": SOURCE} for consumer in consumers},
        "fixture_payloads": {SOURCE: definition["fixture_payloads"]},
        "runtime_identifiers": {"source": SOURCE, "exchanges": exchanges, "queues": queues},
    }


def render_rust(manifest: dict[str, Any]) -> str:
    source = manifest["sources"][SOURCE]
    entities = ", ".join(json.dumps(item) for item in source["entities"])
    consumers = ", ".join(json.dumps(item) for item in sorted(manifest["consumers"]))
    return f"""// Generated from contracts/catalog-events/definitions/musicbrainz.json; do not edit.

pub const CONTRACT_NAME: &str = {json.dumps(manifest["contract"])};
pub const CONTRACT_VERSION: u32 = {manifest["version"]};
pub const SOURCE: &str = {json.dumps(SOURCE)};
pub const DUMP_VERSION_FIELD: &str = {json.dumps(DUMP_VERSION_FIELD)};
pub const SKIPPED_LINES_FIELD: &str = {json.dumps(SKIPPED_LINES_FIELD)};
pub const SKIPPED_LINE_COUNTS_FIELD: &str = {json.dumps(SKIPPED_LINE_COUNTS_FIELD)};
pub const AMQP_EXCHANGE_TYPE: &str = {json.dumps(manifest["exchange"]["kind"])};
pub const EXCHANGE_PREFIX_ENV: &str = {json.dumps(source["exchange_prefix_env"])};
pub const DEFAULT_EXCHANGE_PREFIX: &str = {json.dumps(source["default_exchange_prefix"])};
pub const ENTITY_TYPES: &[&str] = &[{entities}];
pub const CONSUMERS: &[&str] = &[{consumers}];
"""


def render_python(manifest: dict[str, Any]) -> str:
    source = manifest["sources"][SOURCE]
    return f'''"""Generated from contracts/catalog-events/definitions/musicbrainz.json; do not edit."""

from os import getenv

CONTRACT_NAME = {json.dumps(manifest["contract"])}
CONTRACT_VERSION = {manifest["version"]}
SOURCE = {json.dumps(SOURCE)}
DUMP_VERSION_FIELD = {json.dumps(DUMP_VERSION_FIELD)}
SKIPPED_LINES_FIELD = {json.dumps(SKIPPED_LINES_FIELD)}
SKIPPED_LINE_COUNTS_FIELD = {json.dumps(SKIPPED_LINE_COUNTS_FIELD)}
AMQP_EXCHANGE_TYPE = {json.dumps(manifest["exchange"]["kind"])}
ENTITY_TYPES = {json.dumps(source["entities"])}
CONSUMERS = {json.dumps(sorted(manifest["consumers"]))}
EXCHANGE_PREFIX = getenv({json.dumps(source["exchange_prefix_env"])}, {json.dumps(source["default_exchange_prefix"])})


def exchange_name(entity: str) -> str:
    if entity not in ENTITY_TYPES:
        raise ValueError(f"Unknown MusicBrainz entity: {{entity}}")
    return f"{{EXCHANGE_PREFIX}}-{{entity}}"


def queue_name(consumer: str, entity: str) -> str:
    if consumer not in CONSUMERS:
        raise ValueError(f"Unknown MusicBrainz consumer: {{consumer}}")
    if entity not in ENTITY_TYPES:
        raise ValueError(f"Unknown MusicBrainz entity: {{entity}}")
    return f"{{EXCHANGE_PREFIX}}-{{consumer}}-{{entity}}"
'''


def render_all() -> dict[Path, str]:
    definition = json.loads(DEFINITION_PATH.read_text(encoding="utf-8"))
    if definition["source"]["name"] != SOURCE:
        raise ValueError("definition is not MusicBrainz-owned")
    manifest = source_manifest(definition)
    # One version for the whole fixture extraction: the data fixtures carry it as
    # `dump_version` and the extraction_complete fixture as `version`, as a real run does.
    fixture_dump_version = definition["fixture_dump_version"]
    rendered = {
        CONTRACT_ROOT / "contract.json": json_text(manifest),
        CONTRACT_ROOT / "bindings" / "python" / "catalog_contract.py": render_python(manifest),
        ROOT / "src" / "generated" / "catalog_contract.rs": render_rust(manifest),
        CONTRACT_ROOT / "fixtures" / "file-complete.json": json_text({
            "type": "file_complete", "data_type": "artists", "file": "artist.jsonl.xz",
            "timestamp": "2000-01-01T00:00:00Z", "total_processed": 1, SKIPPED_LINES_FIELD: 0,
        }),
        CONTRACT_ROOT / "fixtures" / "extraction-complete.json": json_text({
            "type": "extraction_complete", "version": fixture_dump_version,
            "started_at": "2000-01-01T00:00:00Z", "timestamp": "2000-01-01T00:00:01Z",
            "record_counts": {"artists": 1}, SKIPPED_LINE_COUNTS_FIELD: {"artists": 0},
        }),
    }
    for name, payload in definition["fixture_payloads"].items():
        rendered[CONTRACT_ROOT / "fixtures" / f"{SOURCE}-{name}.data.json"] = json_text(
            {"type": "data", "id": f"contract-{SOURCE}-{name}", "sha256": "", "dump_version": fixture_dump_version, **payload}
        )
    return rendered


def vendored_vocab_errors() -> list[str]:
    """Check the vendored media taxonomy against its recorded digest.

    This never writes anything -- it only reports drift so ``contract-check``
    fails loudly instead of silently accepting a stale or missing vendor copy.
    """
    errors: list[str] = []
    if not VENDORED_VOCAB_SOURCE_PATH.exists():
        errors.append(f"missing vendor source record: {VENDORED_VOCAB_SOURCE_PATH.relative_to(ROOT)}")
        return errors
    try:
        record = json.loads(VENDORED_VOCAB_SOURCE_PATH.read_text(encoding="utf-8"))
        expected_digest = record["sha256"]
    except (json.JSONDecodeError, KeyError, TypeError) as exc:
        errors.append(f"invalid vendor source record {VENDORED_VOCAB_SOURCE_PATH.relative_to(ROOT)}: {exc}")
        return errors
    if not VENDORED_MEDIA_TAXONOMY_PATH.exists():
        errors.append(f"missing vendored media taxonomy: {VENDORED_MEDIA_TAXONOMY_PATH.relative_to(ROOT)}")
        return errors
    actual_digest = sha256(VENDORED_MEDIA_TAXONOMY_PATH.read_bytes()).hexdigest()
    if actual_digest != expected_digest:
        errors.append(
            f"vendored media taxonomy digest mismatch: {VENDORED_MEDIA_TAXONOMY_PATH.relative_to(ROOT)} "
            f"has sha256 {actual_digest}, but {VENDORED_VOCAB_SOURCE_PATH.relative_to(ROOT)} records {expected_digest}"
        )
    try:
        expected_contract = record["contract_sha256"]
        actual_contract = sha256(VENDORED_MEDIA_CONTRACT_PATH.read_bytes()).hexdigest()
        if actual_contract != expected_contract:
            errors.append(
                f"vendored media contract manifest digest mismatch: {VENDORED_MEDIA_CONTRACT_PATH.relative_to(ROOT)} "
                f"has sha256 {actual_contract}, but {VENDORED_VOCAB_SOURCE_PATH.relative_to(ROOT)} records {expected_contract}"
            )
    except (OSError, KeyError, TypeError) as exc:
        errors.append(f"media contract digest is not pinned in {VENDORED_VOCAB_SOURCE_PATH.relative_to(ROOT)}: {exc}")
    identifier_source = VOCAB_ROOT / "identifiers-source.json"
    try:
        record = json.loads(identifier_source.read_text(encoding="utf-8"))
        if record["commit"] != "5bfdf1005c5d95c99143e8c2acd189e127e1cb10":
            errors.append("identifier vocabulary source commit differs from reviewed design commit")
        for filename, source in record["files"].items():
            actual = sha256((VOCAB_ROOT / filename).read_bytes()).hexdigest()
            if actual != source["sha256"]:
                errors.append(f"vendored identifier file digest mismatch: {filename}")
    except (OSError, KeyError, TypeError, json.JSONDecodeError) as exc:
        errors.append(f"invalid identifier vocabulary source record: {exc}")
    return errors


def schema_errors() -> list[str]:
    """Check that the hand-maintained event schema declares what the generated bindings name.

    The schema is not generated, so without this the binding constant could drift from it.
    """
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    data = schema["$defs"]["data"]
    errors: list[str] = []
    if DUMP_VERSION_FIELD not in data["properties"]:
        errors.append(f"data events do not declare {DUMP_VERSION_FIELD}")
    if DUMP_VERSION_FIELD in data["required"]:
        errors.append(f"{DUMP_VERSION_FIELD} must stay optional so the change is additive within v1")
    # Skipped-line counts on the control events: declared (the control schemas reject unknown
    # properties) but optional, since a message published before they existed has none.
    for event, field in (("file_complete", SKIPPED_LINES_FIELD), ("extraction_complete", SKIPPED_LINE_COUNTS_FIELD)):
        definition = schema["$defs"][event]
        if field not in definition["properties"]:
            errors.append(f"{event} events do not declare {field}")
        if field in definition["required"]:
            errors.append(f"{field} must stay optional so the change is additive within v1")
    return errors


def closed_event_errors(record: dict[str, Any] | None = None, defs: dict[str, Any] | None = None) -> list[str]:
    """Fail when a closed event gains, loses or changes a property without a recorded decision.

    A consumer that validates against the schema it vendored rejects any message with a property
    that schema forbids, so growing a closed event is a version decision, not a silent edit.
    Inside v1 the only decision available is an optional property added (`additive-optional`),
    which consumers must promote before the producer ships. Anything else needs a new version.
    """
    if record is None:
        record = json.loads(CLOSED_EVENTS_PATH.read_text(encoding="utf-8"))
    published = record["published"]
    decisions = {(d["event"], d["property"], d["change"]): d for d in record["decisions"]}
    if defs is None:
        defs = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))["$defs"]
    errors: list[str] = []
    seen: set[tuple[str, str, str]] = set()
    for event, old in published.items():
        current = defs.get(event)
        if current is None:
            errors.append(f"closed event {event} was removed; that needs a new contract version")
            continue
        if current.get("additionalProperties") is not False:
            errors.append(f"closed event {event} is no longer closed; that needs a new contract version")
        changes: list[tuple[str, str]] = []
        for name in sorted(old["properties"].keys() | current["properties"].keys()):
            before, after = old["properties"].get(name), current["properties"].get(name)
            if before == after:
                continue
            changes.append((name, "added" if before is None else "removed" if after is None else "changed"))
        if sorted(old["required"]) != sorted(current["required"]):
            changes.append(("required", "changed"))
        for name, change in changes:
            key = (event, name, change)
            seen.add(key)
            decision = decisions.get(key)
            if decision is None:
                errors.append(
                    f"{event}: property {name} was {change} with no version decision; record one in "
                    f"{CLOSED_EVENTS_PATH.relative_to(ROOT)} or move to a new contract version"
                )
            elif decision.get("decision") != "additive-optional" or change != "added":
                errors.append(f"{event}: {name} {change} cannot be decided inside v1; it needs a new contract version")
            elif name in current["required"]:
                errors.append(f"{event}: {name} was added as required; an additive field must stay optional")
    for key in sorted(decisions.keys() - seen):
        errors.append(f"decision for {key[0]}.{key[1]} ({key[2]}) matches no change in the schema; remove it")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    try:
        rendered = render_all()
    except (KeyError, TypeError, ValueError) as exc:
        sys.stderr.write(f"invalid MusicBrainz contract: {exc}\n")
        return 1
    expected = {*rendered, SCHEMA_PATH}
    stale: list[Path] = []
    for path, content in rendered.items():
        if args.check:
            if not path.exists() or path.read_text(encoding="utf-8") != content:
                stale.append(path)
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
    actual = {path for path in CONTRACT_ROOT.rglob("*") if path.is_file()}
    stale.extend(sorted(actual - expected))
    if stale:
        sys.stderr.write("stale MusicBrainz contract artifacts:\n")
        sys.stderr.write("".join(f"  {path.relative_to(ROOT)}\n" for path in stale))
        return 1
    schema_problems = schema_errors()
    if schema_problems:
        sys.stderr.write("event schema disagrees with the generated bindings:\n")
        sys.stderr.write("".join(f"  {error}\n" for error in schema_problems))
        return 1
    closed_problems = closed_event_errors()
    if closed_problems:
        sys.stderr.write("closed event changed without a version decision:\n")
        sys.stderr.write("".join(f"  {error}\n" for error in closed_problems))
        return 1
    vocab_errors = vendored_vocab_errors()
    if vocab_errors:
        sys.stderr.write("vendored media taxonomy is out of date:\n")
        sys.stderr.write("".join(f"  {error}\n" for error in vocab_errors))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
