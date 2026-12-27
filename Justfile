set shell := ["bash", "-euo", "pipefail", "-c"]

cargo_audit_tool := "cargo:cargo-audit@0.22.2"
cargo_cyclonedx_tool := "cargo:cargo-cyclonedx@0.5.9"
cargo_deny_tool := "cargo:cargo-deny@0.20.2"
cargo_llvm_cov_tool := "cargo:cargo-llvm-cov@0.9.0"
cargo_machete_tool := "cargo:cargo-machete@0.10.1"

default:
    @just --list

bootstrap:
    mise install --jobs 1
    mise install --jobs 1 {{cargo_audit_tool}} {{cargo_cyclonedx_tool}} {{cargo_deny_tool}} {{cargo_llvm_cov_tool}} {{cargo_machete_tool}}
    # .mise.toml [env] sets RUSTC_WRAPPER=sccache, so the pinned sccache must be on PATH.
    sccache --version

setup: bootstrap
    just hygiene --fetch
    cargo fetch --locked

check: bootstrap format-check lint test unused-deps contract-check repository-check repository-tests build-check license-check secret-scan bump-preview (hygiene "--base" "origin/main")

format:
    cargo fmt --all

format-check:
    cargo fmt --all -- --check

lint:
    cargo clippy --all-targets --all-features --locked -- -D warnings

test:
    cargo test --all-features --locked

source-characterization:
    cargo test --all-features --locked musicbrainz::jsonl_parser::tests::

coverage: bootstrap
    cargo clean
    if [[ "$(uname -s)" == Linux ]]; then export RUSTFLAGS="${RUSTFLAGS:+${RUSTFLAGS} }-C link-arg=-fuse-ld=bfd"; fi; mise exec {{cargo_llvm_cov_tool}} -- cargo llvm-cov --all-features --locked --lcov --output-path lcov.info

contract:
    mise exec -- python contracts/generate.py

contract-check:
    mise exec -- python contracts/generate.py --check

repository-check:
    mise exec -- python scripts/check-repository.py
    mise exec -- python scripts/check_error_logging.py
    mise exec -- python scripts/check_audit_policy.py
    mise exec -- python scripts/check_doc_references.py

repository-tests:
    PYTHONDONTWRITEBYTECODE=1 mise exec -- python -m unittest discover -s tests -p 'test_*.py'

build:
    cargo build --release --locked

install-check:
    bin="$(mise exec -- python scripts/release_binary.py)"; test -x "${bin}"; install_root="$(mktemp -d)"; trap 'rm -rf "${install_root}"' EXIT; install -m 0755 "${bin}" "${install_root}/musicbrainz-ingestion"; "${install_root}/musicbrainz-ingestion" --help >/dev/null

build-check:
    cargo check --all-targets --all-features --locked

# Two checks, each covering what the other misses:
# - cargo-machete, with --with-metadata because without it it misses unused dev-dependencies here.
#   It is a text search, so a crate named like a module of this crate (`config`) passes it.
# - cargo's own `unused_dependencies` lint, which does catch `config`, but not a crate another
#   dependency also pulls in (it missed bytes, once_cell and encoding_rs). It is only a warning, made
#   fatal here and not in Cargo.toml: [lints.cargo] = "deny" would break the Dockerfile's
#   dependency-cache stage, which builds an empty main.rs that uses no dependency.
unused-deps: bootstrap
    mise exec {{cargo_machete_tool}} -- cargo machete --with-metadata
    CARGO_BUILD_WARNINGS=deny cargo check --all-targets --all-features --locked

license-check: bootstrap
    mise exec {{cargo_deny_tool}} -- cargo deny --log-level error check licenses bans sources

secret-scan:
    mise exec -- gitleaks git --redact --no-banner
    mise exec -- gitleaks dir . --redact --no-banner

# CI's required publication-hygiene step, at the revision this repository pins reusable-ci.yml to.
hygiene *args:
    #!/usr/bin/env bash
    set -euo pipefail
    set -- {{args}}
    # The pin is parsed fail-closed, offline: '@<40 lowercase hex> # vX.Y.Z' on every automation reference.
    pin="$(python3 -I -B scripts/verify_automation_pin.py --offline --only reusable-ci.yml --print-sha)" || exit 2
    cache="$(git rev-parse --git-common-dir)/publication-hygiene"
    script="$cache/$pin.py"
    if [[ "${1:-}" == --fetch ]]; then
      if [[ ! -s "$script" ]]; then
        # Before fetching any automation code, confirm the pinned SHA is the commit its '# vX.Y.Z' tag peels to.
        [[ "$(python3 -I -B scripts/verify_automation_pin.py --only reusable-ci.yml --print-sha)" == "$pin" ]] || exit 2
        mkdir -p "$cache"
        work="$(mktemp -d "$cache/fetch.XXXXXX")"
        trap 'rm -rf "$work"' EXIT
        git init --quiet --bare "$work/source"
        git --git-dir="$work/source" fetch --quiet --depth=1 --no-tags https://github.com/groovemap-music/automation.git "$pin"
        git --git-dir="$work/source" show "$pin:scripts/publication-hygiene.py" > "$work/script.py"
        mv "$work/script.py" "$script"
      fi
      exit 0
    fi
    if [[ ! -s "$script" ]]; then
      echo "ERROR publication hygiene for $pin is not fetched; run: just hygiene --fetch" >&2
      exit 2
    fi
    exec python3 -I -B "$script" "$@"

audit: bootstrap
    mise exec {{cargo_audit_tool}} -- cargo audit

cyclonedx: bootstrap
    mise exec {{cargo_cyclonedx_tool}} -- cargo cyclonedx --format json

# The README's two Quick starts, for real: `docker compose up`, then the bring-your-own-broker
# commands, each against a small fixture dump served from this machine. Needs Docker and an image
# (`just image` builds the default); CI runs it with the image built from the commit.
quickstart-smoke image="musicbrainz-ingestion:local":
    mise exec -- python scripts/quickstart_smoke.py --image "{{image}}"

# A SIGTERM, a broker restart and a long broker outage in the middle of a file, against a real
# RabbitMQ in a throwaway container and the release binary. Needs Docker; pulls the broker image
# compose.yaml pins unless `broker-image` names one already on the machine.
broker-outage-smoke broker-image="": build
    mise exec -- python scripts/broker_outage_smoke.py --binary "$(mise exec -- python scripts/release_binary.py)" {{ if broker-image != "" { "--broker-image " + broker-image } else { "" } }}

# The version label comes from Cargo.toml; scripts/check_image_build.py rejects a literal default.
image:
    docker build --pull --build-arg "BUILD_VERSION=$(mise exec -- python scripts/check_image_build.py --cargo-version)" --tag musicbrainz-ingestion:local .

bump-preview:
    mise exec -- python scripts/check_bump_preview.py

# Update Cargo metadata and changelog only; do not commit, tag, push, or publish.
bump:
    mise exec -- uvx --from commitizen==4.9.1 cz bump --files-only --changelog --yes --check-consistency

release-dry-run: check
    bash scripts/release-dry-run.sh
