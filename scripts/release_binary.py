#!/usr/bin/env python3
"""Print the path of the release binary, wherever cargo builds it.

`target/release/...` is wrong when `CARGO_TARGET_DIR`, `build.target-dir` or a workspace sets another
directory. `cargo metadata` reports the directory cargo actually uses, so recipes ask it.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BINARY = "musicbrainz-ingestion"


def target_directory() -> Path:
    out = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--no-deps"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return Path(json.loads(out)["target_directory"])


def main() -> int:
    print(target_directory() / "release" / BINARY)
    return 0


if __name__ == "__main__":
    sys.exit(main())
