#!/usr/bin/env python3
"""Credential-free repository boundary and metadata checks."""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
import tomllib
from pathlib import Path
from urllib.parse import unquote, urlsplit

import check_image_build
import verify_automation_pin

ROOT = Path(__file__).resolve().parents[1]


def require(condition: bool, message: str) -> None:
    if not condition:
        raise SystemExit(message)


def markdown_anchors(path: Path) -> set[str]:
    """Return GitHub-style anchors for the ordinary headings used by maintained docs."""
    anchors: set[str] = set()
    duplicates: dict[str, int] = {}
    for heading in re.findall(r"^#{1,6}\s+(.+?)\s*#*\s*$", path.read_text(encoding="utf-8"), re.MULTILINE):
        plain = re.sub(r"<[^>]+>", "", heading)
        plain = re.sub(r"[`*_~]", "", plain).strip().lower()
        slug = re.sub(r"[^\w\s-]", "", plain)
        slug = re.sub(r"\s+", "-", slug)
        duplicate = duplicates.get(slug, 0)
        duplicates[slug] = duplicate + 1
        anchors.add(slug if duplicate == 0 else f"{slug}-{duplicate}")
    return anchors


def check_local_markdown_links(index: Path) -> None:
    """Require every local README/index link and Markdown anchor to resolve."""
    text = index.read_text(encoding="utf-8")
    for raw_target in re.findall(r"(?<!!)\[[^]]+\]\(([^)\s]+)", text):
        target = raw_target.strip("<>")
        parsed = urlsplit(target)
        if parsed.scheme or parsed.netloc:
            continue

        relative_path = unquote(parsed.path)
        destination = index if not relative_path else (index.parent / relative_path).resolve()
        require(destination.is_relative_to(ROOT), f"Markdown link escapes the repository in {index.relative_to(ROOT)}: {target}")
        require(destination.exists(), f"Broken Markdown link in {index.relative_to(ROOT)}: {target}")

        if parsed.fragment:
            require(destination.is_file(), f"Markdown anchor does not target a file in {index.relative_to(ROOT)}: {target}")
            anchor = unquote(parsed.fragment).lower()
            require(anchor in markdown_anchors(destination), f"Broken Markdown anchor in {index.relative_to(ROOT)}: {target}")


def check_conceptual_diagrams() -> None:
    """Keep maintained conceptual diagrams in reviewable, source-native Mermaid."""
    diagram_docs = (
        ROOT / "README.md",
        ROOT / "docs" / "extraction.md",
        ROOT / "docs" / "state-marker-system.md",
        ROOT / "docs" / "state-marker-periodic-updates.md",
        ROOT / "docs" / "decisions" / "0001-producer-normalization-boundary.md",
    )
    non_mermaid_diagram_fences = {"blockdiag", "d2", "dot", "graphviz", "nomnoml", "plantuml", "puml", "seqdiag"}

    for path in diagram_docs:
        text = path.read_text(encoding="utf-8")
        require("```mermaid" in text, f"Maintained conceptual diagram must use Mermaid in {path.relative_to(ROOT)}")

    for path in (ROOT / "README.md", *(ROOT / "docs").rglob("*.md")):
        languages = {language.lower() for language in re.findall(r"^\s*```([\w+-]+)\s*$", path.read_text(encoding="utf-8"), re.MULTILINE)}
        forbidden = sorted(languages & non_mermaid_diagram_fences)
        require(not forbidden, f"Conceptual diagrams must use Mermaid in {path.relative_to(ROOT)}; found {', '.join(forbidden)}")


cargo = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["package"]
require(cargo["license"] == "MIT", "Cargo package must use the approved MIT license")
require(cargo["repository"] == "https://github.com/groovemap-music/musicbrainz-ingestion", "stale repository URL")
require(cargo["publish"] is False, "crate publication must remain disabled")

dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
require(len(re.findall(r"^FROM .+@sha256:[0-9a-f]{64}(?: AS \w+)?$", dockerfile, re.MULTILINE)) == 2, "both image stages must be digest-pinned")
require("COPY Cargo.toml ./" in dockerfile and "COPY src ./src" in dockerfile, "Dockerfile still assumes a monorepo-relative root")
require(re.search(r"^ARG UID=1000$", dockerfile, re.MULTILINE) is not None, "Dockerfile must pin the default UID")
require(re.search(r"^ARG GID=1000$", dockerfile, re.MULTILINE) is not None, "Dockerfile must pin the default GID")
require("useradd -r -l -u ${UID}" in dockerfile, "runtime user must use the configured UID")
require(re.search(r"^USER \$\{UID\}:\$\{GID\}$", dockerfile, re.MULTILINE) is not None, "runtime USER must match the owned directories")
require('org.opencontainers.image.title="musicbrainz-ingestion"' in dockerfile, "container image title must match the repository")
require("RUST_EXTRACTOR_CONFIG" not in dockerfile, "unused legacy extractor configuration variable must stay removed")

release_workflow = (ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
require("repository-name: musicbrainz-ingestion" in release_workflow, "release workflow must use the repository identity")
require("publish-image: true" in release_workflow, "release workflow must publish the repository-named image")
require(
    re.search(r"(?m)^      platforms: linux/amd64,linux/arm64$", release_workflow) is not None,
    "release workflow must publish both linux/amd64 and linux/arm64",
)

polite_http = (ROOT / "src" / "polite_http.rs").read_text(encoding="utf-8")
require("groovemap-musicbrainz-ingestion/" in polite_http, "default User-Agent must identify GrooveMap catalog ingestion")

for runtime_identity_source in (ROOT / "src" / "main.rs", ROOT / "src" / "health.rs"):
    text = runtime_identity_source.read_text(encoding="utf-8").lower()
    require("rust-extractor" not in text, f"legacy runtime identity remains in {runtime_identity_source.relative_to(ROOT)}")

maintained_guides = (ROOT / "README.md", *(path for path in (ROOT / "docs").rglob("*.md") if path.name != "publication-readiness.md"))
for path in maintained_guides:
    text = path.read_text(encoding="utf-8")
    require("--source discogs" not in text, f"retired Discogs source selection remains in {path.relative_to(ROOT)}")
    require("EXTRACTOR_SOURCE" not in text, f"retired dual-source environment variable remains in {path.relative_to(ROOT)}")
    require("extraction-rules.yaml" not in text, f"nonexistent extraction-rules path remains in {path.relative_to(ROOT)}")
require(not (ROOT / "docs" / "extraction-rules-guide.md").exists(), "copied Discogs extraction-rules guide must stay removed")

extraction_guide = (ROOT / "docs" / "extraction.md").read_text(encoding="utf-8")
for documented_interface, implementation, implementation_marker in (
    ("--force-reprocess", ROOT / "src" / "main.rs", "force_reprocess"),
    ("FORCE_REPROCESS", ROOT / "src" / "main.rs", "FORCE_REPROCESS"),
    ("MUSICBRAINZ_DUMP_URL", ROOT / "src" / "config.rs", "MUSICBRAINZ_DUMP_URL"),
    ("MUSICBRAINZ_ROOT", ROOT / "src" / "config.rs", "MUSICBRAINZ_ROOT"),
    ("PERIODIC_CHECK_DAYS", ROOT / "src" / "config.rs", "PERIODIC_CHECK_DAYS"),
    ("MUSICBRAINZ_EXCHANGE_PREFIX", ROOT / "src" / "config.rs", "MUSICBRAINZ_EXCHANGE_PREFIX"),
    ("HEALTH_PORT", ROOT / "src" / "config.rs", "HEALTH_PORT"),
    ("/health", ROOT / "src" / "health.rs", "/health"),
    ("/metrics", ROOT / "src" / "health.rs", "/metrics"),
    ("/ready", ROOT / "src" / "health.rs", "/ready"),
    ("/trigger", ROOT / "src" / "health.rs", "/trigger"),
    ("file_complete", ROOT / "src" / "types.rs", "file_complete"),
    ("extraction_complete", ROOT / "src" / "types.rs", "extraction_complete"),
):
    require(documented_interface in extraction_guide, f"MusicBrainz guide omits {documented_interface}")
    require(
        implementation_marker in implementation.read_text(encoding="utf-8"),
        f"documented interface does not resolve in {implementation.relative_to(ROOT)}: {documented_interface}",
    )

contract = json.loads((ROOT / "contracts/catalog-events/v1/contract.json").read_text(encoding="utf-8"))
require(contract["version"] == 1, "unexpected catalog contract version")
require((ROOT / "contracts/catalog-events/v1/bindings/python/catalog_contract.py").is_file(), "generated Python binding is absent")

# The source split left a few Discogs constructors, selectors, and comments in this
# provider-owned repository. Keep the boundary executable: the retained cross-provider
# vocabulary below is wire/state compatibility, not permission to restore a second runtime.
boundary_sources = {
    "src/types.rs": ("pub enum Source", "pub fn discogs() -> Vec<DataType>"),
    "src/polite_http.rs": ("pub fn discogs() -> Self", "data.discogs.com"),
    "src/state_marker.rs": ("pub fn file_path(discogs_root", "Try Discogs format first"),
    "src/message_queue.rs": ("groovemap-discogs-artists",),
    "src/musicbrainz/mod.rs": ("run_discogs_loop",),
    "src/runtime.rs": ("process_discogs_data", "wait_for_discogs_idle", "both the Discogs and MusicBrainz loops", "5-day wait"),
    "src/main.rs": ("Retry-After cooldowns up to 2h",),
}
for relative_path, forbidden_markers in boundary_sources.items():
    source = (ROOT / relative_path).read_text(encoding="utf-8")
    for marker in forbidden_markers:
        require(marker not in source, f"dormant cross-source runtime surface remains in {relative_path}: {marker}")

types_source = (ROOT / "src" / "types.rs").read_text(encoding="utf-8")
health_source = (ROOT / "src" / "health.rs").read_text(encoding="utf-8")
state_marker_source = (ROOT / "src" / "state_marker.rs").read_text(encoding="utf-8")
require("DataType::Masters" not in types_source, "Discogs-only Masters variant must not return to the MusicBrainz extractor")
require("masters" not in types_source, "Discogs-only masters progress field must not return to the MusicBrainz extractor")
require("masters" not in health_source, "health and metrics must not expose the Discogs-only masters field")
require("musicbrainz_file_path" in state_marker_source, "MusicBrainz state-marker path helper is missing")

contract_path = ROOT / "contracts" / "catalog-events" / "v1" / "contract.json"
contract_digest = hashlib.sha256(contract_path.read_bytes()).hexdigest()
require(
    contract_digest == "b56cc3857f6a9c2e8dd21ca05c95ad11b730e2edd4c2deeda7090bc906d25880",
    "versioned MusicBrainz event contract bytes changed",
)

for forbidden in (ROOT / "target", ROOT / "dist", ROOT / ".env"):
    require(not forbidden.is_file(), f"generated or local file is tracked at {forbidden.name}")

for private_planning in (
    ROOT / ".planning",
    ROOT / "docs" / "superpowers",
    ROOT / "docs" / "specs",
):
    require(
        not private_planning.exists(),
        f"private planning material must not be published at {private_planning.relative_to(ROOT)}",
    )

for maintained_markdown in (ROOT / "README.md", *(ROOT / "docs").rglob("*.md"), *(ROOT / "contracts").rglob("README.md")):
    check_local_markdown_links(maintained_markdown)

check_conceptual_diagrams()

ci_workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
release_workflow = (ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
# Pins are validated by shape, so a Dependabot bump to a newer release does not break this check. The tag lookup
# itself needs the network and runs in the "Automation pin" CI job and before `just hygiene --fetch`.
try:
    automation_pins = verify_automation_pin.scan_workflows(ROOT / ".github" / "workflows")
except verify_automation_pin.PinError as error:
    raise SystemExit(f"automation pin: {error}") from error
require(
    sorted(pin[0] for pin in automation_pins) == ["ci.yml->reusable-ci.yml", "release.yml->reusable-release.yml"],
    "CI and release must each pin one reusable workflow from groovemap-music/automation",
)
require(len({(sha, tag) for _, sha, tag in automation_pins}) == 1, "CI and release must pin the same automation release")
require(
    re.search(r"(?m)^  attestations: write$", release_workflow) is not None,
    "release caller must grant artifact and image attestation permission",
)
require("pull_request:" in ci_workflow, "ordinary and Dependabot pull requests must share the pull_request trigger")
require("pull_request_target" not in ci_workflow, "pull_request_target is forbidden")
require(not re.search(r"github\.actor|dependabot\[bot\]", ci_workflow, re.IGNORECASE), "CI must not branch on the pull-request actor")
require("fallback-command" not in ci_workflow, "CI must not provide a reduced validation fallback")
require("secrets: inherit" not in ci_workflow, "CI must map only the Codecov secret it consumes")

jobs_block = ci_workflow.split("\njobs:\n", maxsplit=1)[1]
require(
    re.findall(r"^  ([A-Za-z0-9_-]+):\s*$", jobs_block, re.MULTILINE) == ["automation-pin", "required", "quickstart-smoke"],
    "normal and Dependabot pull requests must use one identical required job graph",
)
for marker in (
    "language: rust",
    "setup-command: just setup",
    "check-command: just check",
    "coverage-command: just coverage",
    "audit-command: just audit",
    "license-command: just license-check",
    "secret-scan-command: just secret-scan",
    "package-command: just build",
    "install-command: just install-check",
    "image-command: just image",
    "coverage-files: lcov.info",
    "upload-codecov: true",
    "CODECOV_TOKEN: ${{ secrets.CODECOV_TOKEN }}",
):
    require(marker in ci_workflow, f"CI contract marker is missing: {marker}")

automation_pin_job = jobs_block.split("\n  required:\n", maxsplit=1)[0]
for marker in (
    "name: Automation pin",
    "runs-on: ubuntu-24.04",
    "permissions:\n      contents: read",
    "persist-credentials: false",
    "run: python3 -I -B scripts/verify_automation_pin.py",
):
    require(marker in automation_pin_job, f"the caller-owned Automation pin job is missing: {marker}")
require("secrets" not in automation_pin_job and "check-command" not in automation_pin_job, "Automation pin must not use secrets or caller commands")
require("uses:" in automation_pin_job and automation_pin_job.count("uses:") == 1, "Automation pin may use only actions/checkout")

# The Quick start smoke runs both documented starts with the image built from the commit; a test that
# only read the README's text once passed while neither start could ingest anything.
quickstart_job = jobs_block.split("\n  quickstart-smoke:\n", maxsplit=1)[1]
for marker in (
    "runs-on: ubuntu-24.04",
    "permissions:\n      contents: read",
    "persist-credentials: false",
    "--tag musicbrainz-ingestion:local .",
    "run: python3 -I -B scripts/quickstart_smoke.py --image musicbrainz-ingestion:local",
):
    require(marker in quickstart_job, f"the Quick start smoke job is missing: {marker}")
require("secrets" not in quickstart_job, "the Quick start smoke must not use secrets")
require(quickstart_job.count("uses:") == 1, "the Quick start smoke may use only actions/checkout")

for workflow in (ci_workflow, release_workflow):
    for reference in re.findall(r"^\s*uses:\s*([^\s#]+)", workflow, re.MULTILINE):
        require(
            re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_./-]+)?@[0-9a-f]{40}", reference)
            is not None,
            f"workflow reference must use a full commit SHA: {reference}",
        )

tracked_paths = {
    path
    for path in (
        subprocess.run(
            ["git", "ls-files"],
            cwd=ROOT,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.splitlines()
    )
}
require(not any("renovate" in path.lower() for path in tracked_paths), "Renovate configuration must not be present")
require(not any("claude" in path.lower() for path in tracked_paths), "legacy Claude automation must not be present")
require("lcov.info" not in tracked_paths, "generated coverage evidence must not be tracked")

justfile = (ROOT / "Justfile").read_text(encoding="utf-8")
require("-C link-arg=-fuse-ld=bfd" in justfile, "Linux coverage must override the crashing bundled rust-lld linker")
require("cargo llvm-cov --all-features --locked --lcov" in justfile, "Rust coverage must remain enabled")
require("commitizen==4.9.1" in justfile, "version bumps must retain the pinned Commitizen compatibility version")
require("publication-history-test:" not in justfile, "redundant publication-history-test recipe must stay retired")
require("history-rehearsal " not in justfile, "one-time history-rehearsal recipe must stay retired")
check_dependencies = re.search(r"^check:\s*(.+)$", justfile, re.MULTILINE)
require(check_dependencies is not None, "check recipe is missing")
for unsafe_recipe in ("audit", "image", "release-dry-run", "history-rehearsal"):
    require(unsafe_recipe not in check_dependencies.group(1).split(), f"check must not include {unsafe_recipe}")
require("unused-deps" in check_dependencies.group(1).split(), "check must run the unused-dependency gate")
require(
    re.search(r'^cargo_machete_tool := "cargo:cargo-machete@\d+\.\d+\.\d+"$', justfile, re.MULTILINE) is not None,
    "cargo-machete must be pinned to an exact version",
)
require(
    "CARGO_BUILD_WARNINGS=deny cargo check --all-targets --all-features --locked" in justfile,
    "unused-deps must make cargo's unused_dependencies warning fatal",
)
rust_toolchain = (ROOT / "rust-toolchain.toml").read_text(encoding="utf-8")
require("llvm-tools-preview" in rust_toolchain, "the pinned Rust toolchain must install coverage support noninteractively")

# The image builder compiles with rust-toolchain.toml's exact channel (by digest), and its version
# label comes from Cargo.toml. See scripts/check_image_build.py.
image_build_problems = check_image_build.violations(
    (ROOT / "Dockerfile").read_text(encoding="utf-8"), rust_toolchain, justfile
)
require(not image_build_problems, "image build: " + "; ".join(image_build_problems))

print("repository boundary and metadata checks passed")
