#!/usr/bin/env python3
"""Run the README's two Quick starts for real, against a local fixture dump.

The Quick start is the first thing a new operator runs, and a test that only read its text passed
while the Compose broker had no user and the bring-your-own-broker commands failed on RabbitMQ 4.
This script runs both, the way the README says, with a given producer image:

- compose: `docker compose up` with the shipped `compose.yaml`;
- byo: a plain broker of the version `compose.yaml` pins, set up with the README's
  `rabbitmqctl` lines (each prefixed with `docker exec -i <container>`, as the README says), then
  the README's `docker run` of the producer.

Each time it reads back what reached the bound queue: every record of every entity type, one
`file_complete` per type, and one `extraction_complete` on each of the four exchanges.

It contacts no live service. The dump is generated here and served on this machine; the producer
reaches it through `host.docker.internal`. The only changes to the documented commands are the
dump URL, that host alias for Compose, and the names of the containers and volumes: the smoke
stack runs under its own names, so cleaning up never touches a stack started from the README.

    python3 scripts/quickstart_smoke.py --image musicbrainz-ingestion:local

Exit status 0 means both documented starts ingested the whole fixture dump.
"""

from __future__ import annotations

import argparse
import base64
import functools
import hashlib
import io
import json
import lzma
import os
import platform
import re
import secrets
import shlex
import socket
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Iterable, Mapping
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COMPOSE_FILE = ROOT / "compose.yaml"
PROJECT = "musicbrainz-ingestion-smoke"
VERSION = "20260101-000001"
QUEUE = "musicbrainz-events"
EXCHANGE_PREFIX = "groovemap-musicbrainz"
# The credentials compose.yaml's broker defines (deploy/rabbitmq-compose-user.json) and the
# producer's defaults (src/config.rs). tests/test_quickstart_contract.py keeps the three equal.
BROKER_USER = "groovemap"
BROKER_PASSWORD = "groovemap"
HEALTH_URL = "http://127.0.0.1:8000/health"
BYO_MARKER = "**Bring your own broker.**"
MANAGEMENT_URL = "http://127.0.0.1:15672"
PUBLISHED_PORTS = (8000, 15672)

# Dump entity name (singular, as in the tarball names) -> data type (the exchange suffix).
# Each type gets a different number of records, so a record counted under the wrong type shows.
ENTITIES: dict[str, tuple[str, int]] = {
    "artist": ("artists", 3),
    "label": ("labels", 2),
    "release-group": ("release-groups", 4),
    "release": ("releases", 5),
}
MBID_PREFIX = {"artist": "00000000", "label": "11111111", "release-group": "22222222", "release": "33333333"}


class SmokeFailure(Exception):
    """The stack did not ingest the fixture dump the way the Quick start promises."""


def mbid(entity: str, n: int) -> str:
    return f"{MBID_PREFIX[entity]}-0000-4000-8000-{n:012d}"


def record(entity: str, n: int) -> dict[str, object]:
    """Record `n` of `entity`, shaped like a line of the MusicBrainz JSON dump."""
    if entity == "artist":
        return {
            "id": mbid(entity, n),
            "name": f"Artist {n}",
            "sort-name": f"{n}, Artist",
            "type": "Person",
            "gender": None,
            "life-span": {"begin": None, "end": None, "ended": False},
            "area": None,
            "begin-area": None,
            "end-area": None,
            "disambiguation": "",
            "aliases": [],
            "tags": [],
            "relations": [],
        }
    if entity == "label":
        return {"id": mbid(entity, n), "name": f"Label {n}", "type": "Original Production", "relations": []}
    if entity == "release-group":
        return {"id": mbid(entity, n), "title": f"Album {n}", "primary-type": "Album", "relations": []}
    if entity == "release":
        return {
            "id": mbid(entity, n),
            "title": f"Album {n}",
            "status": "Official",
            "release-group": {"id": mbid("release-group", n)},
            "media": [],
            "relations": [],
        }
    raise ValueError(f"unknown entity {entity!r}")


def tarball(entity: str, lines: Iterable[str]) -> bytes:
    """An upstream `{entity}.tar.xz`: a TIMESTAMP file, then the JSONL at `mbdump/{entity}`."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        for name, data in (
            ("TIMESTAMP", b"2026-01-01 00:00:01.000000+00\n"),
            (f"mbdump/{entity}", "".join(f"{line}\n" for line in lines).encode()),
        ):
            info = tarfile.TarInfo(name)
            info.size = len(data)
            info.mode = 0o644
            archive.addfile(info, io.BytesIO(data))
    return lzma.compress(buffer.getvalue(), preset=1)


def expected_ids() -> dict[str, set[str]]:
    """Record ids per data type that a complete ingestion of the fixture publishes."""
    return {data_type: {mbid(entity, n) for n in range(1, count + 1)} for entity, (data_type, count) in ENTITIES.items()}


def write_fixture_dump(directory: Path) -> None:
    """Write a dump index, one version directory with four tarballs and their SHA256SUMS."""
    version_dir = directory / VERSION
    version_dir.mkdir(parents=True)
    sums = []
    for entity, (_, count) in ENTITIES.items():
        data = tarball(entity, (json.dumps(record(entity, n), separators=(",", ":")) for n in range(1, count + 1)))
        (version_dir / f"{entity}.tar.xz").write_bytes(data)
        sums.append(f"{hashlib.sha256(data).hexdigest()} *{entity}.tar.xz\n")
    (version_dir / "SHA256SUMS").write_text("".join(sums), encoding="utf-8")
    (directory / "index.html").write_text(
        f'<html><body><a href="../">../</a>\n<a href="{VERSION}/">{VERSION}/</a>\n</body></html>\n', encoding="utf-8"
    )


def check_queue(messages: list[Mapping[str, object]]) -> list[str]:
    """Problems with what reached the queue, as sentences. Empty means a complete ingestion.

    `messages` are entries of the management API's queue `get`: each has the `exchange` it was
    published to and the JSON `payload`.
    """
    problems: list[str] = []
    want = expected_ids()
    data: dict[str, list[str]] = {data_type: [] for data_type in want}
    file_complete: dict[str, list[Mapping[str, object]]] = {data_type: [] for data_type in want}
    extraction_complete: dict[str, list[Mapping[str, object]]] = {data_type: [] for data_type in want}
    for message in messages:
        exchange = str(message.get("exchange", ""))
        data_type = exchange.removeprefix(f"{EXCHANGE_PREFIX}-")
        if data_type not in want or not exchange.startswith(f"{EXCHANGE_PREFIX}-"):
            problems.append(f"a message came from an unexpected exchange {exchange!r}")
            continue
        try:
            body = json.loads(str(message.get("payload", "")))
        except json.JSONDecodeError as error:
            problems.append(f"a message from {exchange} is not JSON: {error}")
            continue
        kind = body.get("type")
        if kind == "data":
            data[data_type].append(str(body.get("id")))
            if body.get("dump_version") != VERSION:
                problems.append(f"{data_type} record {body.get('id')} carries dump_version {body.get('dump_version')!r}, not {VERSION}")
        elif kind == "file_complete":
            file_complete[data_type].append(body)
        elif kind == "extraction_complete":
            extraction_complete[data_type].append(body)
        else:
            problems.append(f"a message from {exchange} has an unknown type {kind!r}")

    counts = {data_type: len(ids) for data_type, ids in want.items()}
    no_skips = dict.fromkeys(want, 0)
    for data_type, ids in want.items():
        got = data[data_type]
        if sorted(got) != sorted(ids):
            missing = sorted(ids - set(got))
            extra = sorted(set(got) - ids)
            duplicated = sorted({i for i in got if got.count(i) > 1})
            problems.append(f"{data_type}: {len(got)} records of {len(ids)}; missing {missing}, unexpected {extra}, duplicated {duplicated}")
        completes = file_complete[data_type]
        if len(completes) != 1:
            problems.append(f"{data_type}: {len(completes)} file_complete messages, not 1")
        for body in completes:
            if body.get("data_type") != data_type or body.get("total_processed") != len(ids) or body.get("skipped_lines") != 0:
                problems.append(f"{data_type}: file_complete says {body}, not {len(ids)} records with 0 skipped lines")
        finals = extraction_complete[data_type]
        if len(finals) != 1:
            problems.append(f"{data_type}: {len(finals)} extraction_complete messages, not 1")
        for body in finals:
            if body.get("version") != VERSION or body.get("record_counts") != counts or body.get("skipped_line_counts") != no_skips:
                problems.append(
                    f"{data_type}: extraction_complete has version {body.get('version')!r}, counts {body.get('record_counts')} and "
                    f"skipped lines {body.get('skipped_line_counts')}, not {VERSION}, {counts} and {no_skips}"
                )
    return problems


def expected_message_count() -> int:
    """Records, plus one file_complete and one extraction_complete per data type."""
    return sum(count for _, count in ENTITIES.values()) + 2 * len(ENTITIES)


class QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 - the base class's name
        sys.stderr.write(f"fixture server: {format % args}\n")


def serve(directory: Path, bind: str) -> tuple[ThreadingHTTPServer, int]:
    server = ThreadingHTTPServer((bind, 0), functools.partial(QuietHandler, directory=str(directory)))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, server.server_address[1]


def host_gateway_address(image: str) -> str:
    """The address on this machine that a container reaches as `host.docker.internal:host-gateway`.

    Docker Desktop and Colima forward it to the Mac's loopback. On Linux it is whatever the daemon
    resolves `host-gateway` to (the default bridge's gateway unless `host-gateway-ip` says
    otherwise), so the fixture server and the broker listen there, not on every interface. A
    throwaway container of the producer image, which is already here, reports it.
    """
    if platform.system() != "Linux":
        return "127.0.0.1"
    result = subprocess.run(  # noqa: S603 - fixed argv
        ["docker", "run", "--rm", "--add-host=host.docker.internal:host-gateway", "--entrypoint", "getent", image, "hosts", "host.docker.internal"],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.split()[0]


def port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        return probe.connect_ex(("127.0.0.1", port)) == 0


def get_json(url: str, *, auth: tuple[str, str], body: object | None = None) -> tuple[int, object]:
    request = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(), method="GET" if body is None else "POST")
    request.add_header("content-type", "application/json")
    request.add_header("authorization", "Basic " + base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode())
    try:
        with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310 - loopback URLs only
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"null")


def get_health() -> tuple[int, object]:
    try:
        with urllib.request.urlopen(HEALTH_URL, timeout=10) as response:  # noqa: S310 - loopback URL
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"null")


def wait_for_ingestion(deadline: float, auth: tuple[str, str]) -> list[Mapping[str, object]]:
    """Poll until the queue holds the whole fixture and the producer has settled; return the messages."""
    want = expected_message_count()
    queue_url = f"{MANAGEMENT_URL}/api/queues/%2F/{QUEUE}"
    last = "nothing yet"
    while time.monotonic() < deadline:
        time.sleep(3)
        try:
            health_code, health = get_health()
        except (OSError, ValueError) as error:
            last = f"/health not answering yet ({error})"
            continue
        if not isinstance(health, dict):
            last = f"/health answered {health_code} with {health!r}"
            continue
        status = health.get("extraction_status")
        if health_code == 503 or status == "failed":
            raise SmokeFailure(f"the producer reports a failed run: {json.dumps(health, indent=2)}")
        try:
            queue_code, queue = get_json(queue_url, auth=auth)
        except (OSError, ValueError) as error:
            last = f"management API not answering yet ({error})"
            continue
        if queue_code != 200 or not isinstance(queue, dict):
            last = f"management API answered {queue_code} for {QUEUE}: {queue!r}"
            continue
        ready = queue.get("messages_ready", queue.get("messages", 0))
        last = f"extraction_status {status!r}, {ready} of {want} messages in {QUEUE}"
        print(f"smoke: {last}", flush=True)
        if status in ("completed", "waiting") and ready >= want:
            body = {"count": want + 10, "ackmode": "ack_requeue_true", "encoding": "auto", "truncate": 1_000_000}
            code, messages = get_json(f"{queue_url}/get", auth=auth, body=body)
            if code != 200 or not isinstance(messages, list):
                raise SmokeFailure(f"could not read {QUEUE}: {code} {messages!r}")
            return messages
    raise SmokeFailure(f"the stack did not finish ingesting the fixture dump in time; last seen: {last}")


def verify(messages: list[Mapping[str, object]]) -> None:
    problems = check_queue(messages)
    if problems:
        raise SmokeFailure("the queue does not hold a complete ingestion:\n  " + "\n  ".join(problems))


def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
    return subprocess.run(command, cwd=ROOT, text=True, **kwargs)  # type: ignore[call-overload]  # noqa: S603


# --- "Easiest start: Compose" -------------------------------------------------------------------


def compose_command(override: Path, *args: str) -> list[str]:
    return ["docker", "compose", "--project-name", PROJECT, "-f", str(COMPOSE_FILE), "-f", str(override), *args]


def smoke_compose(image: str, dump_url: str, broker_image: str | None, scratch: Path, timeout: int, keep: bool) -> None:
    """`docker compose up` as the README documents it, with the dump URL pointed at the fixture."""
    services: dict[str, object] = {
        "extractor-musicbrainz": {
            "environment": {"MUSICBRAINZ_DUMP_URL": dump_url},
            "extra_hosts": ["host.docker.internal:host-gateway"],
        }
    }
    if broker_image:
        services["rabbitmq"] = {"image": broker_image}
    override = scratch / "compose.smoke.yaml"
    override.write_text(json.dumps({"services": services}), encoding="utf-8")
    env = {**os.environ, "MUSICBRAINZ_INGESTION_IMAGE": image}
    ok = False
    try:
        print(f"smoke[compose]: docker compose up with {image}", flush=True)
        run(compose_command(override, "up", "--detach", "--pull", "missing"), env=env, check=True)
        verify(wait_for_ingestion(time.monotonic() + timeout, (BROKER_USER, BROKER_PASSWORD)))
        ok = True
    finally:
        if not ok:
            run(compose_command(override, "logs", "--no-color", "--tail", "200"), env=env, check=False)
        if not keep:
            run(compose_command(override, "down", "--volumes", "--remove-orphans"), env=env, check=False)


# --- "Bring your own broker" ------------------------------------------------------------------


def readme_section(readme: str, marker: str) -> str:
    start = readme.index(marker)
    return readme[start : readme.index("\n## ", start)]


def bash_blocks(text: str) -> list[str]:
    return re.findall(r"```bash\n(.*?)```", text, re.DOTALL)


def readme_broker_setup(readme: str) -> list[str]:
    """The README's broker-setup commands, one per line, as a reader would type them."""
    block = bash_blocks(readme_section(readme, BYO_MARKER))[0]
    return [line.strip() for line in block.splitlines() if line.strip() and not line.strip().startswith("#")]


def readme_docker_run(readme: str) -> str:
    """The README's `docker run` of the producer against your own broker, as one line."""
    for block in bash_blocks(readme_section(readme, BYO_MARKER))[1:]:
        for command in block.replace("\\\n", " ").splitlines():
            if command.strip().startswith("docker run "):
                return " ".join(command.split())
    raise SmokeFailure("the README's bring-your-own-broker section has no `docker run` of the producer")


def compose_broker_image() -> str:
    match = re.search(r"^\s*image:\s*(rabbitmq:\S+)\s*$", COMPOSE_FILE.read_text(encoding="utf-8"), re.MULTILINE)
    if not match:
        raise SmokeFailure("compose.yaml pins no rabbitmq image")
    return match.group(1)


def wait_for_broker(name: str, auth: tuple[str, str], deadline: float) -> None:
    """Wait until the broker accepts AMQP connections, asking its management API from outside.

    Not with `docker exec rabbitmq-diagnostics`: a CLI run (as root) that beats the server to
    `.erlang.cookie` creates the file root-owned, and the server then fails to boot on `eacces`.
    """
    while time.monotonic() < deadline:
        state = run(["docker", "inspect", "--format", "{{.State.Status}}", name], capture_output=True, check=False).stdout.strip()
        if state != "running":
            raise SmokeFailure(f"the broker container is {state or 'gone'}")
        try:
            code, _ = get_json(f"{MANAGEMENT_URL}/api/health/checks/port-listener/5672", auth=auth)
        except (OSError, ValueError):
            code = 0
        if code == 200:
            return
        time.sleep(2)
    raise SmokeFailure("the broker did not start in time")


def smoke_byo(image: str, dump_url: str, broker_image: str | None, gateway: str, timeout: int, keep: bool) -> None:
    """A plain broker of the pinned version, set up with the README's commands, then the README's `docker run`."""
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    setup = readme_broker_setup(readme)
    docker_run = readme_docker_run(readme)
    broker, producer, volume = f"{PROJECT}-broker", f"{PROJECT}-producer", f"{PROJECT}-data"
    admin = ("smoke-admin", secrets.token_urlsafe(16))
    # The README asks the reader to choose the producer's password and export it.
    env = {**os.environ, "MUSICBRAINZ_INGESTION_IMAGE": image, "RABBITMQ_PASSWORD": secrets.token_urlsafe(16)}
    # Its own data volume, so a reader's real `musicbrainz-data` volume is never read or removed; and
    # the fixture dump instead of MetaBrainz. Nothing else in the README's command changes.
    if " -v musicbrainz-data:/musicbrainz-data " not in f" {docker_run} ":
        raise SmokeFailure(f"the README's docker run no longer mounts musicbrainz-data: {docker_run}")
    command = docker_run.replace(" -v musicbrainz-data:/musicbrainz-data ", f" -v {volume}:/musicbrainz-data ").replace(
        "docker run ", f"docker run --detach --name {producer} -e MUSICBRAINZ_DUMP_URL={shlex.quote(dump_url)} ", 1
    )
    ok = False
    try:
        print(f"smoke[byo]: a plain {broker_image or compose_broker_image()} broker", flush=True)
        run(
            [
                "docker", "run", "--detach", "--name", broker,
                "-e", f"RABBITMQ_DEFAULT_USER={admin[0]}", "-e", f"RABBITMQ_DEFAULT_PASS={admin[1]}",
                "-p", f"{gateway}:5672:5672", "-p", "127.0.0.1:15672:15672",
                broker_image or compose_broker_image(),
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )  # fmt: skip
        wait_for_broker(broker, admin, time.monotonic() + 120)
        for line in setup:
            # The README: "for a broker in a container, put `docker exec -i <container>` in front of each line".
            print(f"smoke[byo]: docker exec -i {broker} {line}", flush=True)
            run(["bash", "-c", f"docker exec -i {broker} {line}"], env=env, check=True, stdin=subprocess.DEVNULL)
        print(f"smoke[byo]: {command}", flush=True)
        run(["bash", "-c", command], env=env, check=True, stdout=subprocess.DEVNULL)
        verify(wait_for_ingestion(time.monotonic() + timeout, admin))
        ok = True
    finally:
        if not ok:
            for name in (broker, producer):
                print(f"--- docker logs {name}", flush=True)
                run(["docker", "logs", "--tail", "200", name], check=False)
        if not keep:
            run(["docker", "rm", "--force", "--volumes", producer, broker], check=False, capture_output=True)
            run(["docker", "volume", "rm", volume], check=False, capture_output=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--image", default=os.environ.get("MUSICBRAINZ_INGESTION_IMAGE"), help="producer image (default: $MUSICBRAINZ_INGESTION_IMAGE)")
    parser.add_argument("--path", choices=("compose", "byo", "both"), default="both", help="which documented start to run (default: both)")
    parser.add_argument("--timeout", type=int, default=600, help="seconds to wait for each ingestion (default: 600)")
    parser.add_argument(
        "--broker-image",
        help="run the broker from this image instead of the digest compose.yaml pins, on a machine that cannot pull it",
    )
    parser.add_argument("--keep", action="store_true", help="leave the containers running afterwards, for debugging")
    args = parser.parse_args(argv)
    if not args.image:
        parser.error("--image or MUSICBRAINZ_INGESTION_IMAGE is required (build one with `just image`)")
    gateway = host_gateway_address(args.image)
    busy = [port for port in (*PUBLISHED_PORTS, 5672) if port_in_use(port)]
    if busy:
        print(f"smoke: ports {busy} on 127.0.0.1 are taken; stop whatever uses them (a stack from the README?) first", file=sys.stderr)
        return 2

    with tempfile.TemporaryDirectory(prefix="musicbrainz-smoke-") as scratch_dir:
        scratch = Path(scratch_dir)
        write_fixture_dump(scratch / "dump")
        try:
            server, port = serve(scratch / "dump", gateway)
        except OSError as error:
            print(
                f"smoke: cannot listen on {gateway}, where containers reach host.docker.internal ({error}); "
                "on a Docker VM such as Colima's, run this on the machine host-gateway points at",
                file=sys.stderr,
            )
            return 2
        dump_url = f"http://host.docker.internal:{port}/"
        print(f"smoke: fixture dump {VERSION} served on {gateway}:{port}, {expected_message_count()} messages expected", flush=True)
        failures = []
        try:
            for path in ("compose", "byo") if args.path == "both" else (args.path,):
                try:
                    if path == "compose":
                        smoke_compose(args.image, dump_url, args.broker_image, scratch, args.timeout, args.keep)
                    else:
                        smoke_byo(args.image, dump_url, args.broker_image, gateway, args.timeout, args.keep)
                    print(f"smoke[{path}]: PASS, every record of the fixture dump and all completion events reached {QUEUE}", flush=True)
                except (SmokeFailure, subprocess.CalledProcessError) as error:
                    print(f"smoke[{path}]: FAIL: {error}", file=sys.stderr, flush=True)
                    failures.append(path)
                    if args.keep:
                        break
        finally:
            server.shutdown()
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
