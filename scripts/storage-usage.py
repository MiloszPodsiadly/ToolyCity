#!/usr/bin/env python3
"""Report allocated bytes for the local Compose deployment."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess


ROOT = Path(__file__).resolve().parents[1]


def command(*args):
    return subprocess.run(
        args, cwd=ROOT, timeout=15, check=True, text=True, capture_output=True
    ).stdout.strip()


def allocated_directory(compose, service, directory):
    result = command(*compose, "exec", "-T", service, "du", "-skx", directory)
    return int(result.split()[0]) * 1024


def allocated_logs(compose, service):
    container = command(*compose, "ps", "-q", service)
    if not container:
        raise ValueError(f"{service} is not running")
    raw_path = command("docker", "inspect", "--format", "{{.LogPath}}", container)
    if not raw_path:
        raise ValueError("the engine did not report a log path")
    path = Path(raw_path)
    if not path.is_file():
        raise ValueError("the engine log path is not accessible from this host")
    total = 0
    seen = set()
    for candidate in (path, *path.parent.glob(f"{path.name}.*")):
        stat = candidate.stat()
        identity = (stat.st_dev, stat.st_ino)
        if identity not in seen:
            if not hasattr(stat, "st_blocks"):
                raise ValueError("the host does not expose allocated file blocks")
            total += stat.st_blocks * 512
            seen.add(identity)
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
        'REDISCLI_AUTH="$TOOLYCITY_REDIS_PASSWORD" redis-cli INFO memory',
    )
    return next(
        int(line.split(":", 1)[1])
        for line in result.splitlines()
        if line.startswith("used_memory:")
    )


def measure(readers):
    measurements = {}
    unavailable = {}
    for name, read in readers.items():
        try:
            measurements[name] = read()
        except (OSError, ValueError, IndexError, StopIteration, subprocess.SubprocessError) as error:
            unavailable[name] = str(error) if isinstance(error, ValueError) else type(error).__name__
    return measurements, unavailable


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env")
    parser.add_argument("--project-name")
    args = parser.parse_args()

    compose = ["docker", "compose", "--env-file", "infrastructure/docker/images.env",
               "--env-file", str(args.env_file.resolve())]
    if args.project_name:
        compose += ["--project-name", args.project_name]

    physical, missing = measure({
        "postgres_volume": lambda: allocated_directory(compose, "postgres", "/var/lib/postgresql"),
        "kafka_volume": lambda: allocated_directory(compose, "kafka", "/var/lib/kafka/data"),
        **{
            f"{service}_logs": lambda service=service: allocated_logs(compose, service)
            for service in ("postgres", "kafka", "redis")
        },
    })
    diagnostics, diagnostics_missing = measure({
        "postgres_database_logical": lambda: db_logical_bytes(compose),
        "redis_memory": lambda: redis_memory_bytes(compose),
    })
    result = {
        "sampled_at_utc": datetime.now(timezone.utc).isoformat(),
        "status": "unavailable" if not physical else ("partial" if missing else "complete"),
        "observed_allocated_bytes": sum(physical.values()) if physical else None,
        "allocated_bytes": physical,
        "unavailable_sources": missing,
        "diagnostic_bytes": diagnostics,
        "unavailable_diagnostics": diagnostics_missing,
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
