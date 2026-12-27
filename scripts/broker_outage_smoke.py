#!/usr/bin/env python3
"""Stop the producer and restart its broker in the middle of a file, against a real RabbitMQ.

The unit tests drive the publisher with a fake broker. This script checks the same promises
with a real broker in a throwaway container and the real producer, on a fixture dump served on
this machine:

- restart: the broker is restarted part-way through the artist file. The run waits for it, sends
  the messages it had not confirmed again, and finishes the version: every record of the dump is
  in the queue, with one `file_complete` per type and the `extraction_complete`s.
- stop: one SIGTERM (`docker stop` with its default 10-second grace period, for an image) part-way
  through the artist file. The producer exits by itself within the grace period with status 143,
  logs that it was stopped, and leaves the file `in_progress` in its state marker with what the
  broker confirmed. A second start sends the file again from its first record and finishes.
- outage: the broker is stopped part-way through and stays down for longer than
  `RABBITMQ_OUTAGE_LIMIT_SECS`. The run fails with an error that names the setting, and exits 1.

It contacts no live service and pulls nothing but the broker image (pass `--broker-image` to use
one already on the machine). Every container, network and volume it creates is removed at the end.

    python3 scripts/broker_outage_smoke.py --binary "$(python3 scripts/release_binary.py)"
    python3 scripts/broker_outage_smoke.py --image musicbrainz-ingestion:local

Exit status 0 means all three scenarios behaved as described.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import importlib.util
import json
import os
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from collections import Counter
from collections.abc import Mapping
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "musicbrainz-ingestion-outage-smoke"
QUEUE = "outage-smoke-events"
EXCHANGE_PREFIX = "groovemap-musicbrainz"
DATA_TYPES = {"artist": "artists", "label": "labels", "release-group": "release-groups", "release": "releases"}
# A container runtime's default stop grace period: `docker stop` sends SIGTERM, then SIGKILL 10 s later.
STOP_GRACE_SECONDS = 10


def _load_quickstart() -> object:
    """The fixture-dump helpers of `quickstart_smoke.py`, so both smokes publish the same records."""
    spec = importlib.util.spec_from_file_location("quickstart_smoke", ROOT / "scripts" / "quickstart_smoke.py")
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load scripts/quickstart_smoke.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


quickstart = _load_quickstart()
VERSION: str = quickstart.VERSION  # type: ignore[attr-defined]


class SmokeFailure(Exception):
    """The producer did not stop or recover the way the README promises."""


def docker(*args: str, check: bool = True, capture: bool = True) -> str:
    result = subprocess.run(["docker", *args], text=True, capture_output=capture, check=False)  # noqa: S603, S607 - fixed argv
    if check and result.returncode != 0:
        raise SmokeFailure(f"docker {' '.join(args)} failed ({result.returncode}): {result.stderr.strip()}")
    return (result.stdout or "").strip()


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def write_dump(directory: Path, artists: int) -> dict[str, int]:
    """A dump index, one version with four tarballs and their SHA256SUMS. Returns records per entity."""
    counts = {"artist": artists, "label": 3, "release-group": 4, "release": 5}
    version_dir = directory / VERSION
    version_dir.mkdir(parents=True)
    sums = []
    for entity, count in counts.items():
        lines = (json.dumps(quickstart.record(entity, n), separators=(",", ":")) for n in range(1, count + 1))  # type: ignore[attr-defined]
        data = quickstart.tarball(entity, lines)  # type: ignore[attr-defined]
        (version_dir / f"{entity}.tar.xz").write_bytes(data)
        sums.append(f"{hashlib.sha256(data).hexdigest()} *{entity}.tar.xz\n")
    (version_dir / "SHA256SUMS").write_text("".join(sums), encoding="utf-8")
    (directory / "index.html").write_text(f'<html><body><a href="{VERSION}/">{VERSION}/</a></body></html>\n', encoding="utf-8")
    return counts


class Broker:
    """A throwaway RabbitMQ with one durable queue bound to the four MusicBrainz exchanges."""

    def __init__(self, image: str, network: str | None) -> None:
        self.name = f"{PROJECT}-broker"
        self.auth = ("smoke", secrets.token_urlsafe(16))
        self.amqp_port, self.http_port = free_port(), free_port()
        self.image, self.network = image, network

    def start(self) -> None:
        network = ["--network", self.network] if self.network else []
        docker(
            "run", "--detach", "--name", self.name, "--hostname", self.name, *network,
            "-e", f"RABBITMQ_DEFAULT_USER={self.auth[0]}", "-e", f"RABBITMQ_DEFAULT_PASS={self.auth[1]}",
            # The queue depth the scenarios wait on is sampled by the management API; every 5 s by default,
            # which is longer than the producer now needs to publish a small file.
            "-e", "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=-rabbit collect_statistics_interval 200",
            "-p", f"127.0.0.1:{self.amqp_port}:5672", "-p", f"127.0.0.1:{self.http_port}:15672",
            self.image,
        )  # fmt: skip
        self.wait_ready()
        for data_type in DATA_TYPES.values():
            exchange = f"{EXCHANGE_PREFIX}-{data_type}"
            self.api("PUT", f"/api/exchanges/%2F/{exchange}", {"type": "fanout", "durable": True})
        self.api("PUT", f"/api/queues/%2F/{QUEUE}", {"durable": True})
        for data_type in DATA_TYPES.values():
            self.api("POST", f"/api/bindings/%2F/e/{EXCHANGE_PREFIX}-{data_type}/q/{QUEUE}", {"routing_key": ""})

    def api(self, method: str, path: str, body: object | None = None) -> object:
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.http_port}{path}", data=None if body is None else json.dumps(body).encode(), method=method
        )
        request.add_header("content-type", "application/json")
        request.add_header("authorization", "Basic " + base64.b64encode(f"{self.auth[0]}:{self.auth[1]}".encode()).decode())
        with urllib.request.urlopen(request, timeout=120) as response:  # noqa: S310 - loopback URL
            payload = response.read()
        return json.loads(payload) if payload else None

    def wait_ready(self, timeout: float = 120) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                self.api("GET", "/api/health/checks/port-listener/5672")
                return
            except OSError:
                time.sleep(1)
        raise SmokeFailure("the broker did not start in time")

    def depth(self) -> int:
        """Messages in the queue, as the management API last sampled them (every few seconds)."""
        queue = self.api("GET", f"/api/queues/%2F/{QUEUE}")
        return int(queue.get("messages", 0)) if isinstance(queue, dict) else 0  # type: ignore[union-attr]

    def drain(self) -> list[Mapping[str, object]]:
        """Every message in the queue, removed from it."""
        messages: list[Mapping[str, object]] = []
        while True:
            batch = self.api(
                "POST", f"/api/queues/%2F/{QUEUE}/get", {"count": 1000, "ackmode": "ack_requeue_false", "encoding": "auto", "truncate": 1_000_000}
            )
            if not batch:
                return messages
            messages.extend(json.loads(m["payload"]) for m in batch)  # type: ignore[union-attr, index]

    def wait_empty(self, timeout: float = 60) -> None:
        """Until the sampled depth shows the queue empty, so a depth read later is this run's."""
        deadline = time.monotonic() + timeout
        while self.depth() and time.monotonic() < deadline:
            time.sleep(0.5)

    def stop(self) -> None:
        docker("stop", "--time", "30", self.name)

    def restart(self) -> None:
        docker("restart", "--time", "30", self.name)
        self.wait_ready()

    def remove(self) -> None:
        docker("rm", "--force", "--volumes", self.name, check=False)


class Producer:
    """The producer under test: the native binary, or the image in a container."""

    def __init__(self, scratch: Path, broker: Broker, dump_port: int, binary: str | None, image: str | None, gateway: str, log_dir: Path | None) -> None:
        self.scratch, self.broker, self.binary, self.image, self.log_dir = scratch, broker, binary, image, log_dir
        self.health_port = free_port()
        self.process: subprocess.Popen[bytes] | None = None
        self.name = f"{PROJECT}-producer"
        self.volume = f"{PROJECT}-data"
        self.dump_url = f"http://127.0.0.1:{dump_port}/" if binary else f"http://host.docker.internal:{dump_port}/"
        self.gateway = gateway
        self.runs = 0

    def env(self, extra: Mapping[str, str]) -> dict[str, str]:
        env = {
            "RABBITMQ_USERNAME": self.broker.auth[0],
            "RABBITMQ_PASSWORD": self.broker.auth[1],
            "MUSICBRAINZ_DUMP_URL": self.dump_url,
            "FAILURE_COOLDOWN_SECS": "0",
            "LOG_LEVEL": "INFO",
            **extra,
        }
        if self.binary:
            env |= {"RABBITMQ_HOST": "127.0.0.1", "RABBITMQ_PORT": str(self.broker.amqp_port), "HEALTH_PORT": str(self.health_port)}
            # The producer reads the bindings from the management API, which is published on its own port here.
            env["RABBITMQ_MANAGEMENT_PORT"] = str(self.broker.http_port)
            env |= {"MUSICBRAINZ_ROOT": str(self.scratch / "data"), "PATH": os.environ.get("PATH", "")}
        else:
            env |= {"RABBITMQ_HOST": self.broker.name, "RABBITMQ_PORT": "5672"}
        return env

    def start(self, extra: Mapping[str, str] | None = None, *, fresh: bool = True) -> None:
        """Start a run; `fresh` starts from an empty data directory, otherwise the last one is reused."""
        self.runs += 1
        env = self.env(extra or {})
        if self.binary:
            if fresh:
                subprocess.run(["rm", "-rf", str(self.scratch / "data")], check=True)  # noqa: S603, S607 - fixed argv
            log = (self.scratch / f"producer-{self.runs}.log").open("wb")
            self.log_path = log.name
            self.process = subprocess.Popen([self.binary], env=env, stdout=log, stderr=subprocess.STDOUT)  # noqa: S603 - the binary under test
            return
        if fresh:
            docker("rm", "--force", self.name, check=False)
            docker("volume", "rm", self.volume, check=False)
            settings = [arg for key, value in env.items() for arg in ("-e", f"{key}={value}")]
            docker(
                "run", "--detach", "--name", self.name, "--network", str(self.broker.network),
                "--add-host", "host.docker.internal:host-gateway", "-v", f"{self.volume}:/musicbrainz-data",
                "-p", f"127.0.0.1:{self.health_port}:8000", *settings, str(self.image),
            )  # fmt: skip
        else:
            docker("start", self.name)

    def log(self) -> str:
        if self.binary:
            return Path(self.log_path).read_text(encoding="utf-8", errors="replace")
        result = subprocess.run(["docker", "logs", self.name], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False)  # noqa: S603, S607
        return result.stdout

    def exit_code(self) -> int | None:
        if self.binary:
            assert self.process is not None
            return self.process.poll()
        state = json.loads(docker("inspect", "--format", "{{json .State}}", self.name))
        return None if state["Running"] else int(state["ExitCode"])

    def wait_exit(self, timeout: float) -> int | None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            code = self.exit_code()
            if code is not None:
                return code
            time.sleep(0.1)
        return None

    def stop(self) -> tuple[int | None, float]:
        """One SIGTERM, as a container stop sends; the exit status and how long the stop took."""
        started = time.monotonic()
        if self.binary:
            assert self.process is not None
            self.process.send_signal(signal.SIGTERM)
            code = self.wait_exit(STOP_GRACE_SECONDS)
            if code is None:
                self.process.kill()
                self.process.wait()
                return 137, time.monotonic() - started
            return code, time.monotonic() - started
        docker("stop", "--time", str(STOP_GRACE_SECONDS), self.name)
        return self.exit_code(), time.monotonic() - started

    def marker(self) -> dict[str, object]:
        relative = f"{VERSION}/.mb_extraction_status_{VERSION}.json"
        if self.binary:
            return json.loads((self.scratch / "data" / relative).read_text(encoding="utf-8"))
        target = self.scratch / "marker.json"
        docker("cp", f"{self.name}:/musicbrainz-data/{relative}", str(target))
        return json.loads(target.read_text(encoding="utf-8"))

    def health(self) -> dict[str, object] | None:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.health_port}/health", timeout=5) as response:  # noqa: S310
                return json.loads(response.read())
        except urllib.error.HTTPError as error:
            return json.loads(error.read() or b"null")
        except (OSError, ValueError):
            return None

    def wait_finished(self, timeout: float) -> None:
        """Until the run has announced the version and the service waits for its next check."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            code = self.exit_code()
            if code is not None:
                raise SmokeFailure(f"the producer exited with {code} instead of finishing the version:\n{self.log()[-4000:]}")
            health = self.health() or {}
            if health.get("extraction_status") == "waiting":
                return
            time.sleep(1)
        raise SmokeFailure(f"the run did not finish in time:\n{self.log()[-4000:]}")

    def save_log(self, label: str) -> None:
        if self.log_dir is not None:
            self.log_dir.mkdir(parents=True, exist_ok=True)
            (self.log_dir / f"{label}-{self.runs}.log").write_text(self.log(), encoding="utf-8")

    def remove(self) -> None:
        if self.process is not None and self.process.poll() is None:
            self.process.kill()
            self.process.wait()
        if self.image:
            docker("rm", "--force", self.name, check=False)
            docker("volume", "rm", self.volume, check=False)


def wait_for_depth(broker: Broker, producer: Producer, depth: int, timeout: float = 300) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        seen = broker.depth()
        if seen >= depth:
            return seen
        if producer.exit_code() is not None:
            raise SmokeFailure(f"the producer exited before publishing {depth} messages:\n{producer.log()[-4000:]}")
        time.sleep(0.2)
    raise SmokeFailure(f"fewer than {depth} messages reached {QUEUE} in time")


def check_complete(messages: list[Mapping[str, object]], counts: Mapping[str, int]) -> tuple[int, int]:
    """Every record of the dump, one file_complete per type, one extraction_complete per exchange.

    Returns the data messages and how many of them repeat a record already in the queue.
    """
    ids: dict[str, set[str]] = {data_type: set() for data_type in DATA_TYPES.values()}
    data = 0
    kinds: Counter[str] = Counter()
    for message in messages:
        kind = str(message.get("type"))
        kinds[kind] += 1
        if kind == "data":
            data += 1
            record_id = str(message.get("id"))
            for entity, data_type in DATA_TYPES.items():
                if record_id.startswith(quickstart.MBID_PREFIX[entity]):  # type: ignore[attr-defined]
                    ids[data_type].add(record_id)
    problems = []
    for entity, data_type in DATA_TYPES.items():
        want = {quickstart.mbid(entity, n) for n in range(1, counts[entity] + 1)}  # type: ignore[attr-defined]
        if ids[data_type] != want:
            problems.append(f"{data_type}: {len(want - ids[data_type])} record(s) missing, {len(ids[data_type] - want)} unexpected")
    if kinds["file_complete"] != len(DATA_TYPES) or kinds["extraction_complete"] != len(DATA_TYPES):
        problems.append(f"completion events: {dict(kinds)}")
    if problems:
        raise SmokeFailure("the queue does not hold the whole dump:\n  " + "\n  ".join(problems))
    return data, data - sum(counts.values())


def expect_in_log(producer: Producer, *needles: str) -> None:
    log = producer.log()
    missing = [needle for needle in needles if needle not in log]
    if missing:
        raise SmokeFailure(f"the log lacks {missing}:\n{log[-6000:]}")


def scenario_restart(broker: Broker, producer: Producer, counts: Mapping[str, int], timeout: float) -> str:
    producer.start()
    at = wait_for_depth(broker, producer, counts["artist"] // 10)
    broker.restart()
    producer.wait_finished(timeout)
    producer.save_log("restart")
    expect_in_log(producer, "The broker did not take", "Publishing again in", "The broker is taking messages again")
    data, repeated = check_complete(broker.drain(), counts)
    code, took = producer.stop()
    if code != 0:
        raise SmokeFailure(f"an idle service stopped with status {code}, not 0")
    return f"broker restarted at {at} messages; all {sum(counts.values())} records arrived ({data} data messages, {repeated} repeated); idle stop exit 0 in {took:.1f}s"


def scenario_stop(broker: Broker, producer: Producer, counts: Mapping[str, int], timeout: float) -> str:
    producer.start()
    at = wait_for_depth(broker, producer, counts["artist"] // 10)
    code, took = producer.stop()
    producer.save_log("stop")
    if code != 143 or took >= STOP_GRACE_SECONDS:
        raise SmokeFailure(f"one SIGTERM ended the producer with status {code} after {took:.1f}s, not by itself with 143:\n{producer.log()[-4000:]}")
    expect_in_log(producer, "Stopped MusicBrainz artists extraction by shutdown", "stopped by SIGTERM before the run finished")
    marker = producer.marker()
    artist = marker["processing_phase"]["progress_by_file"]["artist.jsonl.xz"]  # type: ignore[index]
    published = int(artist["messages_published"])  # type: ignore[index]
    first_run = broker.drain()
    in_queue = sum(1 for m in first_run if m.get("type") == "data")
    if artist["status"] != "in_progress" or not 0 < published <= in_queue:  # type: ignore[index]
        raise SmokeFailure(f"the marker does not hold the stopped file: {artist}, {in_queue} data messages in {QUEUE}")
    if published >= counts["artist"]:
        raise SmokeFailure("the file finished before the stop; use more --artists")
    phase_errors = [*marker["processing_phase"]["errors"], *marker["publishing_phase"]["errors"]]  # type: ignore[index]
    if phase_errors or marker["processing_phase"].get("refusals"):  # type: ignore[union-attr, index]
        raise SmokeFailure(f"a stop was recorded as an error or a refusal: {phase_errors} {marker['processing_phase'].get('refusals')}")  # type: ignore[union-attr, index]

    producer.start(fresh=False)
    producer.wait_finished(timeout)
    producer.save_log("stop-resumed")
    data, repeated = check_complete(first_run + broker.drain(), counts)
    producer.stop()
    return (
        f"SIGTERM at about {at} messages: exit 143 in {took:.1f}s, marker in_progress with {published} confirmed "
        f"({in_queue} in the queue); the next start finished the version, repeating {repeated} record(s)"
    )


def scenario_outage(broker: Broker, producer: Producer, counts: Mapping[str, int], limit: int) -> str:
    producer.start({"RABBITMQ_OUTAGE_LIMIT_SECS": str(limit)})
    wait_for_depth(broker, producer, counts["artist"] // 10)
    broker.stop()
    stopped = time.monotonic()
    code = producer.wait_exit(limit + 60)
    took = time.monotonic() - stopped
    producer.save_log("outage")
    if code != 1:
        raise SmokeFailure(f"a broker down for longer than the limit ended the producer with {code}, not 1:\n{producer.log()[-4000:]}")
    expect_in_log(producer, f"more than RABBITMQ_OUTAGE_LIMIT_SECS={limit}")
    return f"broker down past RABBITMQ_OUTAGE_LIMIT_SECS={limit}: the run failed after {took:.0f}s, exit 1, naming the setting"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--binary", help="the producer binary to run on this machine")
    target.add_argument("--image", help="the producer image to run in a container")
    parser.add_argument("--broker-image", help="broker image (default: the one compose.yaml pins)")
    parser.add_argument("--artists", type=int, default=300_000, help="artist records in the fixture dump (default: 300000; the producer publishes about 25,000 a second, so fewer end before a scenario acts)")
    parser.add_argument("--outage-limit", type=int, default=5, help="RABBITMQ_OUTAGE_LIMIT_SECS for the outage scenario (default: 5)")
    parser.add_argument("--timeout", type=int, default=600, help="seconds to wait for each run to finish (default: 600)")
    parser.add_argument("--log-dir", type=Path, help="keep each producer run's log here")
    parser.add_argument("--scenario", action="append", choices=("restart", "stop", "outage"), help="run only these (default: all)")
    args = parser.parse_args(argv)

    broker_image = args.broker_image or quickstart.compose_broker_image()  # type: ignore[attr-defined]
    gateway = "127.0.0.1" if args.binary else quickstart.host_gateway_address(args.image)  # type: ignore[attr-defined]
    network = None if args.binary else f"{PROJECT}-net"
    failures = []
    with tempfile.TemporaryDirectory(prefix="musicbrainz-outage-smoke-") as scratch_dir:
        scratch = Path(scratch_dir)
        counts = write_dump(scratch / "dump", args.artists)
        server, dump_port = quickstart.serve(scratch / "dump", gateway)  # type: ignore[attr-defined]
        if network:
            docker("network", "create", network)
        broker = Broker(broker_image, network)
        producer = Producer(scratch, broker, dump_port, args.binary, args.image, gateway, args.log_dir)
        try:
            broker.start()
            print(f"smoke: broker {broker_image}, fixture dump {VERSION} with {sum(counts.values())} records", flush=True)
            for name in args.scenario or ("restart", "stop", "outage"):
                broker.drain()
                broker.wait_empty()
                try:
                    if name == "restart":
                        summary = scenario_restart(broker, producer, counts, args.timeout)
                    elif name == "stop":
                        summary = scenario_stop(broker, producer, counts, args.timeout)
                    else:
                        summary = scenario_outage(broker, producer, counts, args.outage_limit)
                    print(f"smoke[{name}]: PASS: {summary}", flush=True)
                except SmokeFailure as error:
                    print(f"smoke[{name}]: FAIL: {error}", file=sys.stderr, flush=True)
                    failures.append(name)
                finally:
                    producer.remove()
                    if name == "outage":
                        docker("start", broker.name, check=False)
                        broker.wait_ready()
        finally:
            producer.remove()
            broker.remove()
            if network:
                docker("network", "rm", network, check=False)
            server.shutdown()
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
