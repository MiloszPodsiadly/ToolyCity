#!/usr/bin/env python3
"""Measure allocated bytes for the selected local Compose project."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess


ROOT = Path(__file__).resolve().parents[1]
LONG_MAX = (1 << 63) - 1
SCHEMA = "toolycity.storage-usage.v1"
VOLUMES = {
    "postgres_volume": ("postgres", "/var/lib/postgresql"),
    "kafka_volume": ("kafka", "/var/lib/kafka/data"),
}
LOG_SERVICES = ("postgres", "kafka", "redis", "backend", "migrate")
EXPECTED_SOURCES = tuple(VOLUMES) + tuple(f"{name}_logs" for name in LOG_SERVICES)


class SourceUnavailable(Exception):
    pass


class InvalidMeasurement(Exception):
    pass


def command(*args, input_text=None, timeout=15):
    return subprocess.run(
        args,
        cwd=ROOT,
        timeout=timeout,
        check=True,
        text=True,
        input=input_text,
        capture_output=True,
    ).stdout.strip()


def allocated_directory(compose, service, directory):
    result = command(*compose, "exec", "-T", service, "du", "-skx", directory)
    try:
        kibibytes = int(result.split()[0])
    except (IndexError, ValueError) as error:
        raise InvalidMeasurement("du returned a malformed size") from error
    if kibibytes < 0 or kibibytes > LONG_MAX // 1024:
        raise InvalidMeasurement("directory size is outside the supported range")
    return kibibytes * 1024


def container_ids(compose, service):
    result = command(*compose, "ps", "-aq", service)
    identifiers = result.split()
    if not identifiers:
        raise SourceUnavailable("no service container is available")
    return identifiers


def allocated_log_path(path, seen):
    if not path.is_file():
        raise SourceUnavailable("engine log path is inaccessible")

    total = 0
    candidates = (path, *sorted(path.parent.glob(f"{path.name}.*")))
    for candidate in candidates:
        try:
            details = candidate.stat()
        except OSError as error:
            raise SourceUnavailable("a rotated engine log is inaccessible") from error
        if not hasattr(details, "st_blocks"):
            raise SourceUnavailable("the host does not expose allocated file blocks")
        identity = (
            (details.st_dev, details.st_ino)
            if details.st_ino
            else candidate.resolve()
        )
        if identity in seen:
            continue
        if details.st_blocks < 0 or details.st_blocks > LONG_MAX // 512:
            raise InvalidMeasurement("engine log size is outside the supported range")
        total += details.st_blocks * 512
        if total > LONG_MAX:
            raise InvalidMeasurement("engine log total exceeds the supported range")
        seen.add(identity)
    return total


def allocated_logs(compose, service):
    seen = set()
    total = 0
    for container in container_ids(compose, service):
        raw_path = command("docker", "inspect", "--format", "{{.LogPath}}", container)
        if not raw_path:
            raise SourceUnavailable("the engine did not report a log path")
        total += allocated_log_path(Path(raw_path), seen)
        if total > LONG_MAX:
            raise InvalidMeasurement("service logs exceed the supported range")
    return total


def db_logical_bytes(compose):
    return int(command(
        *compose, "exec", "-T", "postgres", "sh", "-ec",
        'psql -XAt -U "$POSTGRES_USER" -d "$POSTGRES_DB" '
        "-c 'SELECT pg_database_size(current_database())'",
    ))


def redis_memory_bytes(compose):
    result = command(
        *compose, "exec", "-T", "redis", "sh", "-ec",
        'REDISCLI_AUTH="$(cat /run/secrets/redis_password)" redis-cli INFO memory',
    )
    return next(
        int(line.split(":", 1)[1])
        for line in result.splitlines()
        if line.startswith("used_memory:")
    )


def measure(readers):
    measured = {}
    unavailable = {}
    invalid = {}
    for name, read in readers.items():
        try:
            value = read()
            if not isinstance(value, int) or value < 0 or value > LONG_MAX:
                raise InvalidMeasurement("byte count is outside the supported range")
            measured[name] = value
        except InvalidMeasurement as error:
            invalid[name] = str(error)
        except (
            OSError,
            ValueError,
            IndexError,
            StopIteration,
            SourceUnavailable,
            subprocess.SubprocessError,
        ) as error:
            unavailable[name] = (
                str(error) if isinstance(error, SourceUnavailable)
                else type(error).__name__
            )

    return measured, unavailable, invalid


def measurement(readers):
    measured, unavailable, invalid = measure(readers)
    total = sum(measured.values()) if measured else None
    if total is not None and total > LONG_MAX:
        invalid["observed_allocated_bytes"] = "sum exceeds the supported range"
        total = None

    if invalid:
        completeness = "invalid"
    elif len(measured) == len(EXPECTED_SOURCES) and not unavailable:
        completeness = "complete"
    elif measured:
        completeness = "partial"
    else:
        completeness = "unavailable"

    return {
        "schema": SCHEMA,
        "sampled_at_utc": datetime.now(timezone.utc).isoformat(),
        "completeness": completeness,
        "observed_allocated_bytes": total,
        "allocated_bytes": measured,
        "unavailable_sources": unavailable,
        "invalid_sources": invalid,
    }


def diagnostics(compose):
    readers = {
        "postgres_database_logical": lambda: db_logical_bytes(compose),
        "redis_memory": lambda: redis_memory_bytes(compose),
    }
    measured, unavailable, invalid = measure(readers)
    return measured, unavailable, invalid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env")
    parser.add_argument("--project-name")
    parser.add_argument(
        "--classify",
        action="store_true",
        help="classify the measurement with the Scala CLI in the application image",
    )
    args = parser.parse_args()

    compose = [
        "docker", "compose",
        "--env-file", "infrastructure/docker/images.env",
        "--env-file", str(args.env_file.resolve()),
    ]
    if args.project_name:
        compose += ["--project-name", args.project_name]

    readers = {
        name: lambda service=service, directory=directory: allocated_directory(
            compose, service, directory
        )
        for name, (service, directory) in VOLUMES.items()
    }
    readers.update({
        f"{service}_logs": lambda service=service: allocated_logs(compose, service)
        for service in LOG_SERVICES
    })

    result = measurement(readers)
    diagnostic_bytes, diagnostic_unavailable, diagnostic_invalid = diagnostics(compose)
    result["diagnostic_bytes"] = diagnostic_bytes
    result["unavailable_diagnostics"] = diagnostic_unavailable
    result["invalid_diagnostics"] = diagnostic_invalid

    if args.classify:
        classified = subprocess.run(
            [
                "docker", "run", "--rm", "-i",
                f"{args.project_name or os.environ.get('COMPOSE_PROJECT_NAME') or ROOT.name.lower()}-app:local",
                "storage-status",
            ],
            cwd=ROOT,
            timeout=30,
            check=False,
            text=True,
            input=json.dumps(result),
            capture_output=True,
        )
        if classified.returncode != 0:
            raise SystemExit("runtime image storage classification failed")
        result["classification"] = classified.stdout.strip()

    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
