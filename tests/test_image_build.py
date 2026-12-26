"""The image builds on the checked Rust toolchain and is labelled with Cargo.toml's version."""

from __future__ import annotations

import subprocess
import sys
import unittest
from pathlib import Path

from scripts import check_image_build


ROOT = Path(__file__).resolve().parents[1]
DIGEST = "391b75c3f92c9be38199a8c5b93a4e05394f1b33e288aac99f327706f918a578"
TOOLCHAIN = '[toolchain]\nchannel = "1.100.1"\ncomponents = ["rustfmt", "clippy", "llvm-tools-preview"]\n'
VERIFY = 'COPY rust-toolchain.toml /tmp/rust-toolchain.toml\nRUN have="$(rustc --version | cut -d " " -f 2)"\n'
JUSTFILE = (
    "build:\n    cargo build --release --locked\n\n"
    f"image:\n    docker build --pull {check_image_build.IMAGE_VERSION_ARG} --tag musicbrainz-ingestion:local .\n\n"
    "bump-preview:\n    true\n"
)


def dockerfile(builder: str = f"rust:1.100.1-slim@sha256:{DIGEST}", build_version: str = "ARG BUILD_VERSION") -> str:
    return f"FROM {builder} AS builder\n{VERIFY}\nFROM debian:13-slim@sha256:{'0' * 64}\n{build_version}\n"


class ImageBuildCheckTests(unittest.TestCase):
    def test_consistent_build_passes(self) -> None:
        self.assertEqual(check_image_build.violations(dockerfile(), TOOLCHAIN, JUSTFILE), [])

    def test_rejects_builder_on_another_rust(self) -> None:
        # The defect: the image compiled on 1.100 while the checks ran on 1.98.0.
        old_toolchain = TOOLCHAIN.replace("1.100.1", "1.98.0")
        problems = check_image_build.violations(dockerfile(f"rust:1.100-slim@sha256:{DIGEST}"), old_toolchain, JUSTFILE)
        self.assertEqual(len(problems), 1)
        self.assertIn("rust:1.100 but rust-toolchain.toml pins 1.98.0", problems[0])
        # A minor-only tag is a different version from an exact channel, even when it may resolve to it.
        self.assertTrue(check_image_build.violations(dockerfile(f"rust:1.100-slim@sha256:{DIGEST}"), TOOLCHAIN, JUSTFILE))

    def test_rejects_unpinned_builder_and_floating_channel(self) -> None:
        self.assertIn(
            "the Dockerfile builder image must be pinned by sha256 digest",
            check_image_build.violations(dockerfile("rust:1.100.1-slim"), TOOLCHAIN, JUSTFILE),
        )
        floating = TOOLCHAIN.replace('"1.100.1"', '"stable"')
        self.assertTrue(any("exact x.y.z channel" in p for p in check_image_build.violations(dockerfile(), floating, JUSTFILE)))

    def test_rejects_missing_in_build_compiler_verification(self) -> None:
        problems = check_image_build.violations(dockerfile().replace(VERIFY, ""), TOOLCHAIN, JUSTFILE)
        self.assertEqual(problems, ["the Dockerfile builder must verify its rustc against rust-toolchain.toml"])

    def test_rejects_literal_build_version_default(self) -> None:
        # The defect: `ARG BUILD_VERSION=0.1.0` labelled a 0.5.1 build as 0.1.0.
        problems = check_image_build.violations(dockerfile(build_version="ARG BUILD_VERSION=0.1.0"), TOOLCHAIN, JUSTFILE)
        self.assertEqual(len(problems), 1)
        self.assertIn("`ARG BUILD_VERSION=0.1.0` has a literal default", problems[0])

    def test_rejects_image_recipe_without_version(self) -> None:
        old_recipe = JUSTFILE.replace(f"{check_image_build.IMAGE_VERSION_ARG} ", "")
        problems = check_image_build.violations(dockerfile(), TOOLCHAIN, old_recipe)
        self.assertEqual(len(problems), 1)
        self.assertIn("the `image` recipe must pass Cargo.toml's version", problems[0])
        # The argument has to be in the image recipe itself, not elsewhere in the Justfile.
        elsewhere = old_recipe.replace("    true\n", f"    echo {check_image_build.IMAGE_VERSION_ARG}\n")
        self.assertTrue(check_image_build.violations(dockerfile(), TOOLCHAIN, elsewhere))

    def test_cargo_version_is_what_the_image_recipe_passes(self) -> None:
        printed = subprocess.run(
            [sys.executable, "-I", "-B", str(ROOT / "scripts" / "check_image_build.py"), "--cargo-version"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        cargo_toml = (ROOT / "Cargo.toml").read_text(encoding="utf-8")
        self.assertEqual(printed, check_image_build.cargo_version(cargo_toml))
        self.assertRegex(printed, r"^\d+\.\d+\.\d+")

    def test_repository_is_consistent(self) -> None:
        self.assertEqual(check_image_build.main([]), 0)


if __name__ == "__main__":
    unittest.main()
