#!/usr/bin/env python3
"""Verify that every groovemap-music/automation pin is the release its comment names.

A pin is exactly `uses: groovemap-music/automation/.github/workflows/<file>.yml@<40 lowercase hex> # vX.Y.Z`.
The parser fails closed: any line that names the repository in another shape, and any syntax that could hide a
reference from line matching (backslashes, carriage returns, tabs, quoted/flow/anchored/complex `uses`), is an error.

Online verification asks only automation's own tag refs (never the SHA, which would also resolve fork commits):
`git ls-remote <url> refs/tags/vX.Y.Z refs/tags/vX.Y.Z^{}`. An annotated tag is verified through its `^{}` line, a
lightweight tag through its direct line, and no output means the tag is missing.

Usage: verify_automation_pin.py [--workflows DIR] [--offline] [--only FILE.yml] [--print-sha]
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

REPOSITORY_URL = "https://github.com/groovemap-music/automation.git"
NAME = re.compile(r"groovemap-music/automation", re.IGNORECASE)
PIN = re.compile(
    r"^ *(?:- )?uses: groovemap-music/automation/\.github/workflows/([A-Za-z0-9_.-]+\.yml)"
    r"@([0-9a-f]{40}) # (v[0-9]+\.[0-9]+\.[0-9]+)$"
)
USES_KEY = re.compile(r"(?<![A-Za-z0-9_-])uses[\"']?[ \t]*:", re.IGNORECASE)
BLOCK_USES = re.compile(r"^ *(?:- )?uses: [^\"'\[\]{}&*!|>%@`,?#\t ]")
COMPLEX_KEY = re.compile(r"^[ \t]*(?:- )?\?")
SHA = re.compile(r"[0-9a-f]{40}")


class PinError(Exception):
    """A pin is malformed, hidden, or not the release it names."""


def scan_text(name: str, data: bytes) -> list[tuple[str, str, str]]:
    """Return (workflow file, sha, tag) for each automation pin in one workflow file, or raise PinError."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as error:
        raise PinError(f"{name}: not valid UTF-8") from error
    for character, label in (("\\", "backslash"), ("\r", "carriage return"), ("\t", "tab"), ("\x00", "NUL")):
        if character in text:
            raise PinError(f"{name}: {label} is not allowed in workflow files")
    pins = []
    for number, line in enumerate(text.split("\n"), start=1):
        where = f"{name}:{number}"
        if COMPLEX_KEY.match(line):
            raise PinError(f"{where}: complex mapping keys are not allowed")
        if USES_KEY.search(line) and not BLOCK_USES.match(line):
            raise PinError(f"{where}: `uses:` must be plain block syntax (no quoted, flow, anchored or tagged form)")
        if not NAME.search(line):
            continue
        match = PIN.match(line)
        if match is None:
            raise PinError(
                f"{where}: line naming groovemap-music/automation must be exactly "
                "`uses: groovemap-music/automation/.github/workflows/<file>.yml@<40 lowercase hex> # vX.Y.Z`"
            )
        pins.append((match.group(1), match.group(2), match.group(3)))
    return pins


def scan_workflows(directory: Path) -> list[tuple[str, str, str]]:
    """Return every automation pin under directory/*.yml and *.yaml, or raise PinError."""
    pins: list[tuple[str, str, str]] = []
    for path in sorted((*directory.glob("*.yml"), *directory.glob("*.yaml"))):
        for workflow, sha, tag in scan_text(path.name, path.read_bytes()):
            pins.append((f"{path.name}->{workflow}", sha, tag))
    return pins


def peeled_commit(tag: str, output: str) -> str:
    """Return the commit that `tag` peels to from recorded ls-remote output, or raise PinError."""
    direct = f"refs/tags/{tag}"
    refs: dict[str, str] = {}
    for line in output.splitlines():
        parts = line.split("\t")
        if len(parts) != 2 or not SHA.fullmatch(parts[0]) or parts[1] not in (direct, f"{direct}^{{}}"):
            raise PinError(f"unexpected ls-remote line for {tag}: {line!r}")
        if parts[1] in refs:
            raise PinError(f"duplicate ls-remote ref for {tag}: {parts[1]}")
        refs[parts[1]] = parts[0]
    if direct not in refs:
        raise PinError(f"tag {tag} does not exist in groovemap-music/automation")
    return refs.get(f"{direct}^{{}}", refs[direct])


def ls_remote(tag: str) -> str:
    result = subprocess.run(
        ["git", "ls-remote", REPOSITORY_URL, f"refs/tags/{tag}", f"refs/tags/{tag}^{{}}"],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise PinError(f"git ls-remote failed for {tag}: {result.stderr.strip()}")
    return result.stdout


def verify(pins: list[tuple[str, str, str]], remote=ls_remote) -> None:
    """Raise PinError unless each pinned SHA is the commit its tag peels to."""
    if not pins:
        raise PinError("no groovemap-music/automation pin found")
    for where, sha, tag in pins:
        peeled = peeled_commit(tag, remote(tag))
        if peeled != sha:
            raise PinError(f"{where}: pin {sha} is not {tag} (the tag peels to {peeled})")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--workflows", type=Path, default=Path(__file__).resolve().parents[1] / ".github" / "workflows")
    parser.add_argument("--offline", action="store_true", help="check pin syntax only; skip the tag lookup")
    parser.add_argument("--only", metavar="FILE.yml", help="restrict to pins of this reusable workflow, which must be unique")
    parser.add_argument("--print-sha", action="store_true", help="print the bare verified SHA (requires --only)")
    args = parser.parse_args(argv)
    try:
        pins = scan_workflows(args.workflows)
        if args.only:
            pins = [pin for pin in pins if pin[0].endswith(f"->{args.only}")]
            if len({(sha, tag) for _, sha, tag in pins}) != 1:
                raise PinError(f"{args.only} must be pinned to exactly one release")
        if not args.offline:
            verify(pins)
    except PinError as error:
        print(f"ERROR automation pin: {error}", file=sys.stderr)
        return 2
    if args.print_sha:
        if not args.only:
            print("ERROR automation pin: --print-sha requires --only", file=sys.stderr)
            return 2
        print(pins[0][1])
    else:
        for where, sha, tag in pins:
            print(f"{where} {sha} # {tag}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
