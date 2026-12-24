#!/usr/bin/env python3
"""Keep the container build on the checked toolchain and the released version.

`just check` (format, lint, test, coverage) runs on rust-toolchain.toml's channel. The image's builder
stage compiles with whatever Rust its base image carries, and Cargo.toml denies all warnings, so the
two must be one pinned version: otherwise the shipped binary comes from a compiler nothing checked,
and a lint new to it breaks the image build after `just check` passed. The builder must also be
pinned by digest, and the Dockerfile must verify the digest's compiler at build time.

The image's version label must come from Cargo.toml: `ARG BUILD_VERSION` takes no literal default
(one goes stale on the next release), and the `image` recipe passes the Cargo.toml version.

`--cargo-version` prints Cargo.toml's package version for the `image` recipe.
"""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXACT_VERSION = re.compile(r"\d+\.\d+\.\d+")
BUILDER = re.compile(
    r"^FROM\s+rust:(?P<version>[^\s@-]+)(?P<variant>-[^\s@]+)?(?:@sha256:(?P<digest>[0-9a-f]{64}))?\s+AS\s+builder\s*$",
    re.MULTILINE | re.IGNORECASE,
)
BUILD_VERSION_ARG = re.compile(r"^ARG\s+BUILD_VERSION\b(?P<default>.*)$", re.MULTILINE)
TOOLCHAIN_VERIFICATION = "COPY rust-toolchain.toml /tmp/rust-toolchain.toml"
IMAGE_VERSION_ARG = '--build-arg "BUILD_VERSION=$(mise exec -- python scripts/check_image_build.py --cargo-version)"'


def toolchain_channel(rust_toolchain: str) -> str | None:
    return tomllib.loads(rust_toolchain).get("toolchain", {}).get("channel")


def cargo_version(cargo_toml: str) -> str:
    return tomllib.loads(cargo_toml)["package"]["version"]


def recipe_body(justfile: str, name: str) -> str | None:
    """Return the indented body of the Justfile recipe `name`, or None if there is none."""
    match = re.search(rf"^{re.escape(name)}(?:\s[^:\n]*)?:[^\n]*\n((?:[ \t]+[^\n]*\n?)*)", justfile, re.MULTILINE)
    return match.group(1) if match else None


def violations(dockerfile: str, rust_toolchain: str, justfile: str) -> list[str]:
    problems: list[str] = []

    channel = toolchain_channel(rust_toolchain)
    if channel is None or EXACT_VERSION.fullmatch(channel) is None:
        problems.append(f"rust-toolchain.toml must pin an exact x.y.z channel, not {channel!r}")

    builders = BUILDER.findall(dockerfile)
    builder = BUILDER.search(dockerfile)
    if len(builders) != 1 or builder is None:
        problems.append("the Dockerfile must have exactly one `FROM rust:<version>-slim@sha256:<digest> AS builder` stage")
    else:
        if builder.group("version") != channel:
            problems.append(
                f"the Dockerfile builder is rust:{builder.group('version')} but rust-toolchain.toml pins {channel}; "
                "the image would ship a binary from a compiler `just check` did not run (bump both together)"
            )
        if builder.group("digest") is None:
            problems.append("the Dockerfile builder image must be pinned by sha256 digest")
    if TOOLCHAIN_VERIFICATION not in dockerfile or "rustc --version" not in dockerfile:
        problems.append("the Dockerfile builder must verify its rustc against rust-toolchain.toml")

    build_version = BUILD_VERSION_ARG.findall(dockerfile)
    if len(build_version) != 1:
        problems.append("the Dockerfile must declare `ARG BUILD_VERSION` exactly once")
    elif build_version[0].strip():
        problems.append(
            f"`ARG BUILD_VERSION{build_version[0].rstrip()}` has a literal default that goes stale on release; "
            "declare it without one and pass Cargo.toml's version"
        )

    image = recipe_body(justfile, "image")
    if image is None:
        problems.append("the Justfile has no `image` recipe")
    elif IMAGE_VERSION_ARG not in image:
        problems.append(f"the `image` recipe must pass Cargo.toml's version: {IMAGE_VERSION_ARG}")

    return problems


def main(argv: list[str]) -> int:
    if argv == ["--cargo-version"]:
        print(cargo_version((ROOT / "Cargo.toml").read_text(encoding="utf-8")))
        return 0
    if argv:
        print("usage: check_image_build.py [--cargo-version]", file=sys.stderr)
        return 2
    problems = violations(
        (ROOT / "Dockerfile").read_text(encoding="utf-8"),
        (ROOT / "rust-toolchain.toml").read_text(encoding="utf-8"),
        (ROOT / "Justfile").read_text(encoding="utf-8"),
    )
    for problem in problems:
        print(f"image build: {problem}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
