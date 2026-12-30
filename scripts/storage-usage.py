#!/usr/bin/env python3
"""Collect a bounded physical-storage snapshot for one local Compose project."""

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
import json
import ntpath
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
LONG_MAX = (1 << 63) - 1
MAX_SNAPSHOT_BYTES = 64 * 1024
MAX_SOURCES = 128
MAX_BIND_ENTRIES = 50_000
MAX_BIND_SCAN_SECONDS = 15
MAX_COLLECTION_SECONDS = 120
DEFAULT_REFRESH_SECONDS = 180
MIN_REFRESH_SECONDS = 150
MAX_REFRESH_SECONDS = 240
SCHEMA = "toolycity.storage-usage.v2"
SCHEMA_VERSION = 2
KNOWN_CONFIGURATION_BIND = (
    "postgres",
    "/docker-entrypoint-initdb.d/20-toolycity-roles.sh",
    ROOT / "infrastructure/docker/postgres/20-toolycity-roles.sh",
)


class SourceUnavailable(Exception):
    pass


class InvalidMeasurement(Exception):
    pass


class CollectionDeadlineExceeded(SourceUnavailable):
    pass


_collection_deadline = None


def collection_remaining():
    if _collection_deadline is None:
        return None
    remaining = _collection_deadline - time.monotonic()
    if remaining <= 0:
        raise CollectionDeadlineExceeded("storage collection exceeded its time limit")
    return remaining


def command(*args, input_text=None, timeout=15):
    remaining = collection_remaining()
    bounded_timeout = min(timeout, remaining) if remaining is not None else timeout
    try:
        return subprocess.run(
            args,
            cwd=ROOT,
            timeout=bounded_timeout,
            check=True,
            text=True,
            input=input_text,
            capture_output=True,
        ).stdout.strip()
    except subprocess.TimeoutExpired as error:
        if remaining is not None and remaining <= timeout:
            raise CollectionDeadlineExceeded(
                "storage collection exceeded its time limit"
            ) from error
        raise SourceUnavailable("storage source query exceeded its time limit") from None


def digest(value):
    return hashlib.sha256(value.encode("utf-8", errors="surrogatepass")).hexdigest()[:16]


def service_token(service):
    token = re.sub(r"[^a-z0-9]+", "_", service.lower()).strip("_")
    if not token:
        raise InvalidMeasurement("Compose contains an invalid service name")
    return token[:40]


def compose_configuration(compose):
    try:
        config = json.loads(command(*compose, "config", "--format", "json"))
    except (json.JSONDecodeError, subprocess.SubprocessError, OSError, ValueError) as error:
        raise SourceUnavailable("Compose configuration is unavailable") from error
    project = config.get("name")
    services = config.get("services")
    if (
        not isinstance(project, str)
        or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", project)
        or not isinstance(services, dict)
        or not services
        or len(services) > MAX_SOURCES // 2
    ):
        raise InvalidMeasurement("Compose project identity or inventory is invalid")
    return config, project


def compose_config_identity(config):
    encoded = json.dumps(config, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def inspect_containers(compose, project, services):
    try:
        identifiers = command(*compose, "ps", "-aq").split()
        if not identifiers:
            return []
        inspected = json.loads(command("docker", "inspect", "--size", *identifiers))
    except (json.JSONDecodeError, subprocess.SubprocessError, OSError, ValueError) as error:
        raise SourceUnavailable("Compose containers are unavailable for inspection") from error
    if not isinstance(inspected, list) or len(inspected) != len(identifiers):
        raise InvalidMeasurement("Compose container inventory is inconsistent")

    containers = []
    seen = set()
    for container in inspected:
        identifier = container.get("Id")
        config = container.get("Config") or {}
        labels = config.get("Labels") or {}
        service = labels.get("com.docker.compose.service")
        container_project = labels.get("com.docker.compose.project")
        if (
            not isinstance(identifier, str)
            or identifier in seen
            or container_project != project
            or service not in services
        ):
            raise InvalidMeasurement("Compose container identity is inconsistent")
        seen.add(identifier)
        containers.append(container)
    return containers


def resolved_volume_name(project, logical_name, definitions):
    definition = definitions.get(logical_name) or {}
    name = definition.get("name")
    if isinstance(name, str) and name:
        return name
    if definition.get("external"):
        return logical_name
    return f"{project}_{logical_name}"


def parse_size(value):
    if not isinstance(value, str):
        return None
    match = re.fullmatch(r"([0-9]+)([bBkKmMgG]?)", value.strip())
    if not match:
        return None
    amount = int(match.group(1))
    unit = match.group(2).lower()
    multiplier = {"": 1, "b": 1, "k": 1024, "m": 1024**2, "g": 1024**3}[unit]
    result = amount * multiplier
    return result if result <= LONG_MAX else None


def parse_tmpfs_entry(service, entry):
    if isinstance(entry, dict):
        target = entry.get("target")
        options = entry.get("options") or {}
        size = options.get("size") if isinstance(options, dict) else None
    elif isinstance(entry, str):
        target, separator, raw_options = entry.partition(":")
        size = None
        if separator:
            for option in raw_options.split(","):
                key, equals, value = option.partition("=")
                if key == "size" and equals:
                    size = value
    else:
        return None
    if not isinstance(target, str) or not target.startswith("/"):
        return None
    return {
        "service": service,
        "target": target,
        "limit_bytes": parse_size(size),
    }


def is_known_configuration_bind(service, target, source, read_only):
    known_service, known_target, known_source = KNOWN_CONFIGURATION_BIND
    try:
        same_source = normalized_host_path(source) == normalized_host_path(
            known_source
        )
    except (OSError, RuntimeError):
        same_source = False
    return (
        service == known_service
        and target == known_target
        and read_only
        and same_source
    )


def normalized_host_path(source):
    value = os.fspath(source).replace("\\", "/")
    desktop_path = re.fullmatch(
        r"/(?:run/desktop/mnt/host|host_mnt)/([A-Za-z])(?:/(.*))?",
        value,
    )
    if desktop_path:
        value = f"{desktop_path.group(1).upper()}:/{desktop_path.group(2) or ''}"

    if re.match(r"^[A-Za-z]:/", value):
        windows_path = value.replace("/", "\\")
        if os.name == "nt":
            return os.path.normcase(str(Path(windows_path).resolve()))
        return ntpath.normcase(ntpath.normpath(windows_path))
    return os.path.normcase(str(Path(value).resolve()))


def is_collector_storage_path(source):
    try:
        candidate = normalized_host_path(source)
        storage_root = normalized_host_path(ROOT / ".local")
        if re.match(r"^[a-z]:\\", candidate):
            return ntpath.commonpath((candidate, storage_root)) == storage_root
        candidate_path = Path(candidate)
        root_path = Path(storage_root)
        return candidate_path == root_path or candidate_path.is_relative_to(
            root_path
        )
    except (OSError, RuntimeError):
        return False


def allocated_directory(container_id, directory):
    result = command(
        "docker", "exec", container_id, "du", "-sx", "--block-size=1", directory
    )
    try:
        allocated_bytes = int(result.split()[0])
    except (IndexError, ValueError) as error:
        raise InvalidMeasurement("directory size is malformed") from error
    if allocated_bytes < 0 or allocated_bytes > LONG_MAX:
        raise InvalidMeasurement("directory size is outside the supported range")
    return allocated_bytes


def allocated_bind_path(path, seen):
    path = Path(path)
    if not path.exists():
        raise SourceUnavailable("a persistent bind mount is inaccessible")

    total = 0
    pending = [path]
    visited_directories = set()
    entry_count = 0
    started = time.monotonic()
    while pending:
        collection_remaining()
        entry_count += 1
        if entry_count > MAX_BIND_ENTRIES or time.monotonic() - started > MAX_BIND_SCAN_SECONDS:
            raise SourceUnavailable("bind mount scan exceeded its bounded scope")
        current = pending.pop()
        try:
            details = os.lstat(current)
        except OSError as error:
            raise SourceUnavailable("a persistent bind mount is inaccessible") from error
        if not hasattr(details, "st_blocks"):
            raise SourceUnavailable("the host does not expose allocated file blocks")
        identity = (details.st_dev, details.st_ino)
        if details.st_ino and identity in seen:
            continue
        if details.st_ino:
            seen.add(identity)
        if details.st_blocks < 0 or details.st_blocks > LONG_MAX // 512:
            raise InvalidMeasurement("bind mount size is outside the supported range")
        total += details.st_blocks * 512
        if total > LONG_MAX:
            raise InvalidMeasurement("bind mount total exceeds the supported range")

        if os.path.isdir(current) and not os.path.islink(current):
            if identity in visited_directories:
                continue
            visited_directories.add(identity)
            try:
                with os.scandir(current) as directory_entries:
                    pending.extend(Path(entry.path) for entry in directory_entries)
            except OSError as error:
                raise SourceUnavailable("a persistent bind mount is inaccessible") from error
    return total


def allocated_log_path(path, seen):
    if not path:
        raise SourceUnavailable("engine log path is inaccessible")

    log_path = Path(path)
    try:
        entries = _engine_log_entries(log_path)
    except PermissionError:
        entries = _privileged_engine_log_entries(log_path)

    total = 0
    identities = []
    for identity, blocks in entries:
        if identity in seen or identity in identities:
            continue
        if blocks < 0 or blocks > LONG_MAX // 512:
            raise InvalidMeasurement("engine log size is outside the supported range")
        total += blocks * 512
        if total > LONG_MAX:
            raise InvalidMeasurement("engine log total exceeds the supported range")
        identities.append(identity)
    seen.update(identities)
    return total


def _engine_log_entries(log_path):
    try:
        rotated = []
        with os.scandir(log_path.parent) as directory:
            for entry in directory:
                if entry.name.startswith(f"{log_path.name}."):
                    rotated.append(Path(entry.path))
                    if len(rotated) > 32:
                        raise SourceUnavailable(
                            "engine log rotation exceeds the measured bound"
                        )
        rotated.sort()
    except PermissionError:
        raise
    except OSError as error:
        raise SourceUnavailable("engine log path is inaccessible") from error
    entries = []
    for candidate in (log_path, *rotated):
        try:
            details = candidate.stat()
        except PermissionError:
            raise
        except OSError as error:
            raise SourceUnavailable("a rotated engine log is inaccessible") from error
        if not stat.S_ISREG(details.st_mode):
            raise SourceUnavailable("a rotated engine log is inaccessible")
        if not hasattr(details, "st_blocks"):
            raise SourceUnavailable("the host does not expose allocated file blocks")
        identity = (
            (details.st_dev, details.st_ino)
            if details.st_ino
            else candidate.resolve()
        )
        entries.append((identity, details.st_blocks))
    return entries


def _privileged_engine_log_entries(log_path):
    container_id = log_path.parent.name
    if (
        not log_path.is_absolute()
        or not re.fullmatch(r"[0-9a-f]{64}", container_id)
        or log_path.parent.parent.name != "containers"
        or log_path.name != f"{container_id}-json.log"
    ):
        raise SourceUnavailable("engine log metadata is inaccessible")

    try:
        output = command(
            "sudo", "-n", "find", str(log_path.parent), "-maxdepth", "1",
            "-type", "f", "(", "-name", log_path.name, "-o", "-name",
            f"{log_path.name}.*", ")", "-printf", "%f|%D|%i|%b",
        )
    except (OSError, subprocess.SubprocessError, SourceUnavailable):
        raise SourceUnavailable("engine log metadata is inaccessible") from None

    rows = output.splitlines()
    if not 1 <= len(rows) <= 33:
        raise SourceUnavailable("engine log metadata is malformed")
    entries = []
    for row in rows:
        fields = row.split("|")
        if len(fields) != 4:
            raise SourceUnavailable("engine log metadata is malformed")
        name, *numbers = fields
        if name != log_path.name and not name.startswith(f"{log_path.name}."):
            raise SourceUnavailable("engine log metadata is malformed")
        try:
            device, inode, blocks = (int(value) for value in numbers)
        except ValueError:
            raise SourceUnavailable("engine log metadata is malformed") from None
        if min(device, inode, blocks) < 0:
            raise SourceUnavailable("engine log metadata is malformed")
        identity = (device, inode) if inode else log_path.parent / name
        entries.append((identity, blocks))
    if not any(row.split("|", 1)[0] == log_path.name for row in rows):
        raise SourceUnavailable("engine log path is inaccessible")
    return entries


def allocated_logs(containers, seen):
    if not containers:
        raise SourceUnavailable("no service container is available")
    total = 0
    for container in containers:
        total += allocated_log_path(container.get("LogPath"), seen)
        if total > LONG_MAX:
            raise InvalidMeasurement("service logs exceed the supported range")
    return total


def inspect_volume(name):
    try:
        result = json.loads(command("docker", "volume", "inspect", name))
    except (json.JSONDecodeError, subprocess.SubprocessError, OSError, ValueError) as error:
        raise SourceUnavailable("a persistent volume is unavailable for inspection") from error
    if not isinstance(result, list) or len(result) != 1:
        raise InvalidMeasurement("persistent volume inventory is inconsistent")
    return result[0]


def mount_source_id(kind, identity):
    return f"{kind}_{digest(identity)}"


def build_plan(compose, config, project, containers):
    services = config["services"]
    volume_definitions = config.get("volumes") or {}
    by_service = defaultdict(list)
    for container in containers:
        service = container["Config"]["Labels"]["com.docker.compose.service"]
        by_service[service].append(container)

    expected = set()
    readers = {}
    issues = []
    mount_inventory = {
        "persistent": [],
        "ram_backed": [],
        "excluded": [],
        "unexpected_persistent": [],
    }
    volume_access = defaultdict(list)
    bind_paths = {}
    configured_mounts = {}
    volume_names = set()
    seen_log_files = set()

    for service, definition in services.items():
        token = service_token(service)
        for kind in ("logs", "writable"):
            source = f"{kind}_{token}"
            expected.add(source)
            service_containers = by_service.get(service, [])
            if kind == "logs":
                readers[source] = lambda cs=service_containers, seen=seen_log_files: allocated_logs(
                    cs, seen
                )
            else:
                def layer_size(cs=service_containers):
                    if not cs:
                        raise SourceUnavailable("no service container is available")
                    total = 0
                    for container in cs:
                        value = container.get("SizeRw")
                        if not isinstance(value, int) or value < 0:
                            raise SourceUnavailable("container writable layer size is unavailable")
                        total += value
                        if total > LONG_MAX:
                            raise InvalidMeasurement("writable layer total exceeds the supported range")
                    return total

                readers[source] = layer_size

        for mount in definition.get("volumes") or []:
            if not isinstance(mount, dict):
                issues.append("Compose contains an unclassified persistent mount")
                continue
            kind = mount.get("type")
            source = mount.get("source", "")
            target = mount.get("target", "")
            if not isinstance(target, str) or not target.startswith("/"):
                issues.append("Compose contains a mount without a valid target")
                continue
            configured_mounts[(service, target)] = mount
            if kind == "volume":
                if not isinstance(source, str) or not source:
                    issues.append("Compose contains a volume without an identity")
                    continue
                name = resolved_volume_name(project, source, volume_definitions)
                source_id = mount_source_id("volume", name)
                expected.add(source_id)
                volume_names.add(name)
                mount_inventory["persistent"].append({
                    "source": source_id,
                    "kind": "volume",
                    "service": service,
                    "target": target,
                })
            elif kind == "bind":
                host_source = mount.get("source")
                if not isinstance(host_source, str) or not host_source:
                    issues.append("Compose contains a bind mount without an identity")
                    continue
                read_only = bool(mount.get("read_only"))
                if is_known_configuration_bind(service, target, host_source, read_only):
                    mount_inventory["excluded"].append({
                        "kind": "read_only_configuration",
                        "service": service,
                        "target": target,
                    })
                    continue
                normalized_source = normalized_host_path(host_source)
                source_id = mount_source_id(
                    "bind", f"{service}\0{target}\0{normalized_source}"
                )
                expected.add(source_id)
                if is_collector_storage_path(host_source):
                    bind_paths[source_id] = host_source
                else:
                    issues.append("persistent bind mount is outside the collector storage scope")
                mount_inventory["persistent"].append({
                    "source": source_id,
                    "kind": "bind",
                    "service": service,
                    "target": target,
                })
            else:
                issues.append("Compose contains an unclassified persistent mount")

        for entry in definition.get("tmpfs") or []:
            parsed = parse_tmpfs_entry(service, entry)
            if parsed is None:
                issues.append("Compose contains an invalid tmpfs declaration")
                continue
            parsed["bounded"] = parsed["limit_bytes"] is not None
            mount_inventory["ram_backed"].append(parsed)
            if not parsed["bounded"]:
                issues.append("Compose contains an unbounded tmpfs mount")

    for container in containers:
        service = container["Config"]["Labels"]["com.docker.compose.service"]
        for mount in container.get("Mounts") or []:
            target = mount.get("Destination")
            kind = mount.get("Type")
            if not isinstance(target, str):
                issues.append("Container mount inventory is invalid")
                continue
            configured = configured_mounts.get((service, target))
            if kind == "tmpfs":
                if not any(
                    item["service"] == service and item["target"] == target
                    for item in mount_inventory["ram_backed"]
                ):
                    mount_inventory["ram_backed"].append({
                        "service": service,
                        "target": target,
                        "limit_bytes": None,
                        "bounded": False,
                    })
                    issues.append("Container has a tmpfs without a bounded Compose declaration")
            elif kind == "volume":
                name = mount.get("Name")
                if not isinstance(name, str) or not name:
                    issues.append("Container has a persistent volume without an identity")
                    continue
                source_id = mount_source_id("volume", name)
                expected.add(source_id)
                volume_names.add(name)
                volume_access[name].append((container, target, service))
                if configured is None:
                    unexpected_mount = {
                        "source": source_id,
                        "kind": "image_declared_volume",
                        "service": service,
                        "target": target,
                    }
                    mount_inventory["persistent"].append(unexpected_mount)
                    mount_inventory["unexpected_persistent"].append(unexpected_mount)
            elif kind == "bind":
                host_source = mount.get("Source")
                if not isinstance(host_source, str) or not host_source:
                    issues.append("Container has a bind mount without an identity")
                    continue
                read_only = not bool(mount.get("RW", True))
                if is_known_configuration_bind(service, target, host_source, read_only):
                    continue
                normalized_source = normalized_host_path(host_source)
                source_id = mount_source_id(
                    "bind", f"{service}\0{target}\0{normalized_source}"
                )
                expected.add(source_id)
                if is_collector_storage_path(host_source):
                    bind_paths.setdefault(source_id, host_source)
                else:
                    issues.append("persistent bind mount is outside the collector storage scope")
                if configured is None:
                    unexpected_mount = {
                        "source": source_id,
                        "kind": "container_bind",
                        "service": service,
                        "target": target,
                    }
                    mount_inventory["persistent"].append(unexpected_mount)
                    mount_inventory["unexpected_persistent"].append(unexpected_mount)
            elif kind not in (None, "tmpfs"):
                issues.append("Container has an unclassified persistent mount")

    try:
        project_volumes = command(
            "docker", "volume", "ls", "-q", "--filter",
            f"label=com.docker.compose.project={project}",
        ).split()
        volume_names.update(project_volumes)
    except (subprocess.SubprocessError, OSError, ValueError):
        issues.append("Project volume inventory is unavailable")

    volume_details = {}
    for name in sorted(volume_names):
        source_id = mount_source_id("volume", name)
        expected.add(source_id)
        try:
            details = inspect_volume(name)
            if not isinstance(details, dict) or details.get("Name") != name:
                raise InvalidMeasurement("persistent volume inventory is inconsistent")
            labels = details.get("Labels") or {}
            if not isinstance(labels, dict):
                raise InvalidMeasurement("persistent volume labels are inconsistent")
            owner = labels.get("com.docker.compose.project")
            if owner and owner != project:
                raise InvalidMeasurement("volume project identity is inconsistent")
            volume_details[name] = details
            if not any(item["source"] == source_id for item in mount_inventory["persistent"]):
                mount_inventory["persistent"].append({
                    "source": source_id,
                    "kind": "orphan_volume",
                    "service": "",
                    "target": "",
                })
                mount_inventory["unexpected_persistent"].append({
                    "source": source_id,
                    "kind": "orphan_volume",
                    "service": "",
                    "target": "",
                })
        except SourceUnavailable:
            volume_details[name] = None
            issues.append("A project volume could not be inspected")

    for name in sorted(volume_names):
        source_id = mount_source_id("volume", name)
        accesses = volume_access.get(name, [])
        running = [
            access for access in accesses
            if (access[0].get("State") or {}).get("Running") is True
        ]
        if running:
            container, target, _service = running[0]
            readers[source_id] = lambda cid=container["Id"], path=target: allocated_directory(
                cid, path
            )
            continue
        details = volume_details.get(name)
        mountpoint = (details or {}).get("Mountpoint")
        if mountpoint:
            readers[source_id] = lambda path=mountpoint: allocated_bind_path(path, set())
        else:
            readers[source_id] = lambda: (_ for _ in ()).throw(
                SourceUnavailable("persistent volume data is inaccessible")
            )

    bind_seen = set()
    for source_id, path in bind_paths.items():
        readers[source_id] = lambda path=path: allocated_bind_path(path, bind_seen)
    for source_id in expected:
        if source_id.startswith("bind_") and source_id not in bind_paths:
            readers[source_id] = lambda: (_ for _ in ()).throw(
                SourceUnavailable("persistent bind mount is outside the collector storage scope")
            )

    if issues:
        readers["compose_inventory"] = lambda: (_ for _ in ()).throw(
            SourceUnavailable("Compose mount inventory is incomplete")
        )
    expected = tuple(sorted(expected))
    if not expected or len(expected) > MAX_SOURCES:
        raise InvalidMeasurement("Compose storage inventory exceeds supported bounds")
    return (
        expected,
        readers,
        mount_inventory,
        sorted(set(issues)),
        sorted(volume_names),
        by_service,
        volume_access,
        volume_details,
    )


def persistent_inventory_identity(mount_inventory, volume_details):
    volumes = []
    for name in sorted(volume_details):
        details = volume_details[name]
        if details is None:
            raise SourceUnavailable("persistent volume identity is unavailable")
        if not isinstance(details, dict) or details.get("Name") != name:
            raise InvalidMeasurement("persistent volume identity is inconsistent")
        created_at = details.get("CreatedAt")
        driver = details.get("Driver")
        scope = details.get("Scope")
        mountpoint = details.get("Mountpoint")
        if not all(isinstance(value, str) and value for value in (
            created_at, driver, scope, mountpoint,
        )):
            raise SourceUnavailable("persistent volume identity is unavailable")
        options = details.get("Options")
        labels = details.get("Labels")
        if (options is not None and not isinstance(options, dict)) or (
            labels is not None and not isinstance(labels, dict)
        ):
            raise InvalidMeasurement("persistent volume metadata is inconsistent")
        volumes.append({
            "name": name,
            "created_at": created_at,
            "driver": driver,
            "scope": scope,
            "mountpoint": mountpoint,
            "options": options or {},
            "labels": labels or {},
        })

    payload = {
        "persistent_mounts": sorted(
            mount_inventory.get("persistent", []),
            key=lambda item: json.dumps(item, sort_keys=True),
        ),
        "volumes": volumes,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def available_space(volume_names, volume_access):
    by_filesystem = {}
    covered_volumes = 0
    errors = {}
    for name in sorted(volume_names):
        accesses = [
            access for access in volume_access.get(name, [])
            if (access[0].get("State") or {}).get("Running") is True
        ]
        if not accesses:
            errors[mount_source_id("volume", name)] = "no running volume owner"
            continue
        container, target, _service = accesses[0]
        try:
            output = command(
                "docker", "exec", container["Id"], "df", "-P", "-B1", target
            )
            lines = output.splitlines()
            fields = lines[-1].split()
            if len(fields) < 6:
                raise InvalidMeasurement("filesystem availability output is malformed")
            available = int(fields[3])
            if available < 0 or available > LONG_MAX:
                raise InvalidMeasurement("available filesystem bytes are outside the supported range")
            filesystem_id = fields[0]
            existing = by_filesystem.get(filesystem_id)
            by_filesystem[filesystem_id] = available if existing is None else min(existing, available)
            covered_volumes += 1
        except InvalidMeasurement as error:
            errors[mount_source_id("volume", name)] = str(error)
        except (IndexError, ValueError, subprocess.SubprocessError, OSError, SourceUnavailable):
            errors[mount_source_id("volume", name)] = "filesystem availability is unavailable"

    expected = len(volume_names)
    if covered_volumes == 0:
        status = "unavailable"
        available = None
    elif covered_volumes < expected:
        status = "partial"
        available = min(by_filesystem.values())
    else:
        status = "available"
        available = min(by_filesystem.values())
    return {
        "status": status,
        "bytes": available,
        "covered_volumes": covered_volumes,
        "expected_volumes": expected,
        "unavailable_sources": errors,
    }


def query_database_number(container, sql):
    script = (
        'psql -XAt -U "$POSTGRES_USER" -d "$POSTGRES_DB" '
        f"-c {shlex.quote(sql)}"
    )
    result = command("docker", "exec", container["Id"], "sh", "-ec", script)
    try:
        value = int(result)
    except ValueError as error:
        raise InvalidMeasurement("database diagnostic is malformed") from error
    if value < 0 or value > LONG_MAX:
        raise InvalidMeasurement("database diagnostic is outside the supported range")
    return value


def storage_measurement_baseline(container, project):
    sql = (
        "SELECT COALESCE(project_name, ''), database_incarnation_id::text, "
        "committed_growth_watermark::text "
        "FROM toolycity.read_storage_measurement_baseline()"
    )
    script = (
        'PGPASSWORD="$TOOLYCITY_DB_PASSWORD" exec psql -XAt -F ":" '
        '-h 127.0.0.1 -U toolycity_app -d "$POSTGRES_DB" -c '
        + shlex.quote(sql)
    )
    try:
        output = command(
            "docker", "exec", container["Id"], "sh", "-ec", script
        )
    except (subprocess.SubprocessError, OSError, SourceUnavailable) as error:
        raise SourceUnavailable("PostgreSQL storage baseline is unavailable") from error
    lines = output.splitlines()
    if len(lines) != 1:
        raise InvalidMeasurement("PostgreSQL storage baseline is malformed")
    fields = lines[0].split(":")
    if len(fields) != 3:
        raise InvalidMeasurement("PostgreSQL storage baseline is malformed")
    database_project, database_id, watermark_text = fields
    if database_project and database_project != project:
        raise InvalidMeasurement("PostgreSQL belongs to a different Compose project")
    if not re.fullmatch(
        r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}",
        database_id,
    ):
        raise InvalidMeasurement("PostgreSQL storage identity is malformed")
    try:
        watermark = int(watermark_text)
    except ValueError as error:
        raise InvalidMeasurement("PostgreSQL storage baseline is malformed") from error
    if watermark < 0 or watermark > LONG_MAX:
        raise InvalidMeasurement("PostgreSQL storage watermark is outside the supported range")
    return {
        "database_incarnation_id": database_id,
        "committed_growth_watermark": watermark,
    }


def postgres_wal_bytes(container):
    script = 'psql -XAt -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SHOW data_directory"'
    data_directory = command("docker", "exec", container["Id"], "sh", "-ec", script)
    if not data_directory.startswith("/var/lib/postgresql/") or "\n" in data_directory:
        raise InvalidMeasurement("PostgreSQL data directory is outside the measured volume")
    return allocated_directory(container["Id"], f"{data_directory}/pg_wal")


def postgres_temp_bytes(container):
    script = (
        "find /var/lib/postgresql -type f -path '*/pgsql_tmp/*' "
        "-exec du -sx --block-size=1 {} +"
    )
    output = command("docker", "exec", container["Id"], "sh", "-ec", script)
    total = 0
    for line in output.splitlines():
        try:
            allocated_bytes = int(line.split()[0])
        except (IndexError, ValueError) as error:
            raise InvalidMeasurement("PostgreSQL temporary-file diagnostic is malformed") from error
        total += allocated_bytes
        if allocated_bytes < 0 or total > LONG_MAX:
            raise InvalidMeasurement("PostgreSQL temporary-file diagnostic exceeds the supported range")
    return total


def redis_memory_bytes(container):
    result = command(
        "docker", "exec", container["Id"], "sh", "-ec",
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
            collection_remaining()
            value = read()
            if not isinstance(value, int) or value < 0 or value > LONG_MAX:
                raise InvalidMeasurement("byte count is outside the supported range")
            measured[name] = value
        except InvalidMeasurement as error:
            invalid[name] = str(error)
        except CollectionDeadlineExceeded:
            raise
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


def measurement(
    readers, expected_sources, project_name, storage_identity,
    inventory_issues, source_services=None, database_incarnation_id=None,
    persistent_inventory=None, covered_growth_watermark=None,
    legacy_identity_reconciliation=False,
):
    measured, unavailable, invalid = measure(readers)
    expected = set(expected_sources)
    unexpected = (
        set(measured) | set(unavailable) | set(invalid)
    ) - expected - {"compose_inventory"}
    if unexpected:
        unavailable.pop("compose_inventory", None)
        invalid["compose_inventory"] = "measurement sources do not match the project inventory"
    if inventory_issues and "compose_inventory" not in invalid:
        unavailable["compose_inventory"] = "persistent mount inventory is incomplete"

    total = sum(measured.values()) if measured else None
    if total is not None and total > LONG_MAX:
        invalid["observed_allocated_bytes"] = "sum exceeds the supported range"
        total = None

    if invalid:
        completeness = "invalid"
    elif len(measured) == len(expected) and not unavailable:
        completeness = "complete"
    elif measured:
        completeness = "partial"
    else:
        completeness = "unavailable"

    by_service = {}
    for source, services in (source_services or {}).items():
        if source not in measured:
            continue
        for service in services:
            current = by_service.get(service, 0) + measured[source]
            if current > LONG_MAX:
                invalid["observed_allocated_bytes"] = "service allocation exceeds the supported range"
                completeness = "invalid"
                by_service = {}
                break
            by_service[service] = current
        if invalid:
            break

    result = {
        "schema": SCHEMA,
        "schema_version": SCHEMA_VERSION,
        "sampled_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "project_name": project_name,
        "storage_identity": storage_identity,
        "host_wide_vhdx": {
            "status": "unavailable",
            "bytes": None,
            "reason": "host-wide Docker Desktop storage is outside project scope",
        },
        "completeness": completeness,
        "expected_sources": sorted(expected),
        "coverage": {
            "status": completeness,
            "measured_sources": len(measured),
            "expected_sources": len(expected),
            "inventory_status": "partial" if inventory_issues else "complete",
        },
        "observed_allocated_bytes": total,
        "allocated_bytes": dict(sorted(measured.items())),
        "allocated_bytes_by_service": dict(sorted(by_service.items())),
        "unavailable_sources": dict(sorted(unavailable.items())),
        "invalid_sources": dict(sorted(invalid.items())),
    }
    if database_incarnation_id is not None:
        result["database_incarnation_id"] = database_incarnation_id
    if persistent_inventory is not None:
        result["persistent_inventory_identity"] = persistent_inventory
    if completeness == "complete" and covered_growth_watermark is not None:
        result["covered_growth_watermark"] = covered_growth_watermark
        result["legacy_identity_reconciliation"] = bool(
            legacy_identity_reconciliation
        )
    return result


def diagnostics(by_service):
    measured = {}
    unavailable = {}
    invalid = {}

    postgres = by_service.get("postgres", [])
    if len(postgres) != 1 or (postgres[0].get("State") or {}).get("Running") is not True:
        postgres_readers = {}
        for name in (
            "postgres_database_logical",
            "postgres_user_relation_bytes",
            "postgres_wal_allocated",
            "postgres_temp_allocated",
        ):
            postgres_readers[name] = lambda: (_ for _ in ()).throw(
                SourceUnavailable("PostgreSQL diagnostics are unavailable")
            )
    else:
        container = postgres[0]
        postgres_readers = {
            "postgres_database_logical": lambda: query_database_number(
                container, "SELECT pg_database_size(current_database())"
            ),
            "postgres_user_relation_bytes": lambda: query_database_number(
                container,
                "SELECT COALESCE(sum(pg_total_relation_size(c.oid)), 0) "
                "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE c.relkind IN ('r', 'm') "
                "AND n.nspname NOT IN ('pg_catalog', 'information_schema') "
                "AND n.nspname !~ '^pg_toast'",
            ),
            "postgres_wal_allocated": lambda: postgres_wal_bytes(container),
            "postgres_temp_allocated": lambda: postgres_temp_bytes(container),
        }

    tuple_estimates = {}
    if len(postgres) == 1 and (postgres[0].get("State") or {}).get("Running") is True:
        def read_relation_counts():
            container = postgres[0]
            script = (
                'psql -XAt -F ":" -U "$POSTGRES_USER" -d "$POSTGRES_DB" '
                "-c 'SELECT COALESCE(sum(n_live_tup), 0)::bigint, "
                "COALESCE(sum(n_dead_tup), 0)::bigint FROM pg_stat_user_tables'"
            )
            fields = command("docker", "exec", container["Id"], "sh", "-ec", script).split(":")
            if len(fields) != 2:
                raise InvalidMeasurement("PostgreSQL tuple estimate is malformed")
            live, dead = (int(value) for value in fields)
            if min(live, dead) < 0 or max(live, dead) > LONG_MAX:
                raise InvalidMeasurement("PostgreSQL tuple estimate is outside the supported range")
            return live, dead

        try:
            live, dead = read_relation_counts()
            tuple_estimates["postgres_live_tuple_count"] = live
            tuple_estimates["postgres_dead_tuple_count"] = dead
        except InvalidMeasurement as error:
            invalid["postgres_tuple_estimates"] = str(error)
        except (OSError, ValueError, subprocess.SubprocessError, SourceUnavailable):
            unavailable["postgres_tuple_estimates"] = "PostgreSQL tuple estimates are unavailable"
    else:
        unavailable["postgres_tuple_estimates"] = "PostgreSQL tuple estimates are unavailable"

    values, missing, rejected = measure(postgres_readers)
    measured.update(values)
    unavailable.update(missing)
    invalid.update(rejected)
    redis = by_service.get("redis", [])
    if len(redis) == 1 and (redis[0].get("State") or {}).get("Running") is True:
        redis_values, redis_missing, redis_invalid = measure({
            "redis_used_memory_diagnostic": lambda: redis_memory_bytes(redis[0])
        })
        measured.update(redis_values)
        unavailable.update(redis_missing)
        invalid.update(redis_invalid)
    else:
        unavailable["redis_used_memory_diagnostic"] = "Redis memory diagnostic is unavailable"

    return {
        "bytes": dict(sorted(measured.items())),
        "unavailable": dict(sorted(unavailable.items())),
        "invalid": dict(sorted(invalid.items())),
        "estimates": {
            "postgres_live_tuple_count": tuple_estimates.get("postgres_live_tuple_count"),
            "postgres_dead_tuple_count": tuple_estimates.get("postgres_dead_tuple_count"),
            "postgres_dead_tuple_percent": (
                round(
                    tuple_estimates["postgres_dead_tuple_count"] * 100.0 /
                    max(
                        tuple_estimates["postgres_live_tuple_count"] +
                        tuple_estimates["postgres_dead_tuple_count"],
                        1,
                    ),
                    4,
                )
                if tuple_estimates
                else None
            ),
            "postgres_dead_tuple_method": "pg_stat_user_tables estimate",
        },
    }


def relation_growth(diagnostics_result, snapshot_path, identity, sampled_at):
    current = diagnostics_result["bytes"].get("postgres_user_relation_bytes")
    result = {"status": "baseline", "method": "sample-to-sample relation size"}
    if current is None:
        return {"status": "unavailable", "method": result["method"]}
    try:
        snapshot_path = Path(snapshot_path)
        details = snapshot_path.lstat()
        if not stat.S_ISREG(details.st_mode) or details.st_size > MAX_SNAPSHOT_BYTES:
            return result
        previous = json.loads(snapshot_path.read_text(encoding="utf-8"))
        if (
            previous.get("schema") != SCHEMA
            or previous.get("storage_identity") != identity
            or not isinstance(previous.get("sampled_at_utc"), str)
        ):
            return result
        previous_time = datetime.fromisoformat(
            previous["sampled_at_utc"].replace("Z", "+00:00")
        )
        current_time = datetime.fromisoformat(sampled_at.replace("Z", "+00:00"))
        previous_size = previous.get("diagnostics", {}).get("bytes", {}).get(
            "postgres_user_relation_bytes"
        )
        if (
            not isinstance(previous_size, int)
            or previous_size < 0
            or previous_time.tzinfo is None
            or current_time <= previous_time
        ):
            return result
        seconds = int((current_time - previous_time).total_seconds())
        if seconds <= 0 or seconds > 30 * 24 * 60 * 60:
            return result
        return {
            "status": "measured",
            "method": result["method"],
            "previous_sampled_at_utc": previous["sampled_at_utc"],
            "elapsed_seconds": seconds,
            "previous_bytes": previous_size,
            "current_bytes": current,
            "delta_bytes": current - previous_size,
        }
    except (OSError, UnicodeError, json.JSONDecodeError, TypeError, ValueError):
        return result


def docker_storage_identity(
    project, volume_names, expected_sources, database_incarnation_id,
    persistent_inventory,
):
    values = {
        "project": project,
        "volumes": sorted(volume_names),
        "expected_sources": sorted(expected_sources),
        "database_incarnation_id": database_incarnation_id,
        "persistent_inventory_identity": persistent_inventory,
    }
    encoded = json.dumps(values, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def docker_scan_identity(project, containers, expected_sources, persistent_inventory):
    try:
        engine_id = command("docker", "info", "--format", "{{.ID}}", timeout=15)
    except (subprocess.SubprocessError, OSError) as error:
        raise SourceUnavailable("Docker storage identity is unavailable") from error
    if not engine_id or len(engine_id) > 256:
        raise SourceUnavailable("Docker storage identity is unavailable")
    container_ids = [
        container.get("Id", "") for container in containers
    ]
    values = {
        "engine": engine_id,
        "project": project,
        "containers": sorted(container_ids),
        "expected_sources": sorted(expected_sources),
        "persistent_inventory_identity": persistent_inventory,
    }
    encoded = json.dumps(values, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def resolve_backend_image(compose, config, project, by_service):
    backend_config = config.get("services", {}).get("backend") or {}
    configured_image = backend_config.get("image")
    containers = by_service.get("backend", [])
    if not isinstance(configured_image, str) or not configured_image or not containers:
        raise SourceUnavailable("the configured backend container is unavailable")

    for container in containers:
        labels = (container.get("Config") or {}).get("Labels") or {}
        if (
            labels.get("com.docker.compose.project") != project
            or labels.get("com.docker.compose.service") != "backend"
            or (container.get("Config") or {}).get("Image") != configured_image
        ):
            raise InvalidMeasurement("backend container identity is inconsistent")

    try:
        image_ids = command(
            "docker", "image", "inspect", "--format", "{{.Id}}", configured_image
        ).splitlines()
    except (subprocess.SubprocessError, OSError) as error:
        raise SourceUnavailable("the configured backend image is unavailable locally") from error
    if len(image_ids) != 1 or not re.fullmatch(r"sha256:[0-9a-f]{64}", image_ids[0]):
        raise SourceUnavailable("the configured backend image is unavailable locally")
    image_id = image_ids[0]
    if any(container.get("Image") != image_id for container in containers):
        raise InvalidMeasurement("the backend container image is stale")
    return image_id


def classify_with_image(image_id, result):
    remaining = collection_remaining()
    timeout = min(30, remaining) if remaining is not None else 30
    try:
        classified = subprocess.run(
            [
                "docker", "run", "--pull=never", "--network", "none", "--rm", "-i",
                image_id, "storage-status",
            ],
            cwd=ROOT,
            timeout=timeout,
            check=False,
            text=True,
            input=json.dumps(result, separators=(",", ":")),
            capture_output=True,
        )
    except (OSError, subprocess.SubprocessError) as error:
        raise SourceUnavailable("runtime image storage classification failed") from error
    if classified.returncode != 0:
        raise SourceUnavailable("runtime image storage classification failed")
    output = classified.stdout.strip()
    if not output or len(output) > 512:
        raise InvalidMeasurement("runtime image storage classification is malformed")
    return output


def publish_snapshot(path, result):
    payload = json.dumps(result, indent=2, allow_nan=False).encode("utf-8") + b"\n"
    if len(payload) > MAX_SNAPSHOT_BYTES:
        raise InvalidMeasurement("storage snapshot exceeds the supported size")
    path = Path(path)
    stage = "prepare directory"
    temporary_name = None
    try:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
        stage = "inspect destination permissions"
        try:
            mode = stat.S_IMODE(path.stat().st_mode)
        except FileNotFoundError:
            mode = 0o644
        if os.name != "nt" and mode & stat.S_IWOTH:
            raise InvalidMeasurement(
                "storage snapshot destination is world-writable"
            )
        stage = "create temporary snapshot"
        with tempfile.NamedTemporaryFile(
            mode="wb", prefix=".measurement-", suffix=".tmp",
            dir=path.parent, delete=False,
        ) as temporary:
            temporary_name = temporary.name
            if hasattr(os, "fchmod"):
                os.fchmod(temporary.fileno(), mode)
            else:
                os.chmod(temporary.name, mode)
            stage = "write and sync snapshot"
            temporary.write(payload)
            temporary.flush()
            os.fsync(temporary.fileno())
        stage = "replace snapshot"
        os.replace(temporary_name, path)
    except InvalidMeasurement:
        raise
    except OSError as error:
        try:
            if temporary_name is not None:
                os.unlink(temporary_name)
        except OSError:
            pass
        errno = error.errno if error.errno is not None else "unknown"
        raise SourceUnavailable(
            f"storage snapshot publication failed at {stage} (errno={errno})"
        ) from None


def mark_inventory_unavailable(result, reason):
    invalid = result.setdefault("invalid_sources", {})
    unavailable = result.setdefault("unavailable_sources", {})
    if "compose_inventory" in invalid:
        unavailable.pop("compose_inventory", None)
    else:
        unavailable["compose_inventory"] = reason
    result["coverage"]["inventory_status"] = "partial"
    if invalid:
        result["completeness"] = "invalid"
    else:
        result["completeness"] = (
            "partial" if result["allocated_bytes"] else "unavailable"
        )
    result["coverage"]["status"] = result["completeness"]
    result.pop("covered_growth_watermark", None)
    result["legacy_identity_reconciliation"] = False


def mark_inventory_invalid(result, reason):
    unavailable = result.setdefault("unavailable_sources", {})
    unavailable.pop("compose_inventory", None)
    result["invalid_sources"]["compose_inventory"] = reason
    result["completeness"] = "invalid"
    result["coverage"]["status"] = "invalid"
    result["coverage"]["inventory_status"] = "partial"
    result.pop("covered_growth_watermark", None)
    result["legacy_identity_reconciliation"] = False


def snapshot_inventory(compose, project):
    config, actual_project = compose_configuration(compose)
    if actual_project != project:
        raise InvalidMeasurement("Compose project identity changed during scan")
    containers = inspect_containers(compose, project, config["services"])
    expected, _readers, mounts, issues, volume_names, by_service, volume_access, volume_details = build_plan(
        compose, config, project, containers
    )
    if issues:
        raise SourceUnavailable("Compose mount inventory is incomplete")
    persistent_identity = persistent_inventory_identity(mounts, volume_details)
    return {
        "config": config,
        "containers": containers,
        "expected": expected,
        "mounts": mounts,
        "issues": issues,
        "volume_names": volume_names,
        "by_service": by_service,
        "volume_access": volume_access,
        "volume_details": volume_details,
        "persistent_identity": persistent_identity,
    }


def collect_snapshot(args):
    def repository_path(path):
        candidate = Path(path)
        if not candidate.is_absolute():
            candidate = ROOT / candidate
        return candidate.resolve()

    compose = [
        "docker", "compose",
        "--file", str(ROOT / "compose.yaml"),
        "--env-file", str(ROOT / "infrastructure/docker/images.env"),
        "--env-file", str(repository_path(args.env_file)),
    ]
    for override in getattr(args, "compose_override", []):
        compose += ["--file", str(repository_path(override))]
    if args.project_name:
        compose += ["--project-name", args.project_name]

    try:
        config, project = compose_configuration(compose)
        if "name" not in config:
            raise InvalidMeasurement("Compose project identity is missing")
        try:
            containers = inspect_containers(compose, project, config["services"])
            inventory_failure = False
        except SourceUnavailable:
            containers = []
            inventory_failure = True

        expected, readers, mounts, issues, volume_names, by_service, volume_access, volume_details = build_plan(
            compose, config, project, containers
        )
        initial_plan_issues = list(issues)
        config_identity = compose_config_identity(config)
        if inventory_failure:
            issues.append("Compose containers could not be inspected")
            readers["compose_inventory"] = lambda: (_ for _ in ()).throw(
                SourceUnavailable("Compose container inventory is incomplete")
            )
        persistent_identity = None
        try:
            if issues:
                raise SourceUnavailable("Compose mount inventory is incomplete")
            persistent_identity = persistent_inventory_identity(mounts, volume_details)
        except SourceUnavailable:
            issues.append("Persistent storage identity is unavailable")

        postgres_containers = by_service.get("postgres", [])
        baseline = None
        if (
            len(postgres_containers) == 1
            and (postgres_containers[0].get("State") or {}).get("Running") is True
        ):
            try:
                baseline = storage_measurement_baseline(postgres_containers[0], project)
            except (InvalidMeasurement, SourceUnavailable):
                issues.append("PostgreSQL storage baseline is unavailable")
        else:
            issues.append("PostgreSQL storage baseline is unavailable")

        database_incarnation_id = (
            baseline["database_incarnation_id"] if baseline is not None else None
        )
        identity = docker_storage_identity(
            project,
            volume_names,
            expected,
            database_incarnation_id or "unavailable",
            persistent_identity or "unavailable",
        )
        try:
            scan_identity = docker_scan_identity(
                project, containers, expected, persistent_identity
            )
        except SourceUnavailable:
            scan_identity = None
            issues.append("Docker scan identity is unavailable")
        source_services = defaultdict(set)
        for service in config["services"]:
            token = service_token(service)
            source_services[f"logs_{token}"].add("logs")
            source_services[f"writable_{token}"].add(
                service if service in {"postgres", "kafka", "redis"} else "logs"
            )
        for mount in mounts.get("persistent", []):
            source = mount.get("source")
            service = mount.get("service")
            if source and service:
                category = service if service in {"postgres", "kafka", "redis"} else "logs"
                source_services[source].add(category)
        result = measurement(
            readers, expected, project, identity, issues,
            {name: sorted(values) for name, values in source_services.items()},
            database_incarnation_id=database_incarnation_id,
            persistent_inventory=persistent_identity,
            covered_growth_watermark=(
                baseline["committed_growth_watermark"]
                if baseline is not None
                else None
            ),
            legacy_identity_reconciliation=getattr(
                args, "reconcile_legacy_identity", False
            ),
        )
        result["mount_inventory"] = mounts
        result["available_space"] = available_space(volume_names, volume_access)
        result["diagnostics"] = diagnostics(by_service)
        result["diagnostics"]["relation_growth"] = relation_growth(
            result["diagnostics"], args.output, identity, result["sampled_at_utc"]
        )

        try:
            after = snapshot_inventory(compose, project)
            after_postgres = after["by_service"].get("postgres", [])
            if len(after_postgres) != 1 or (
                after_postgres[0].get("State") or {}
            ).get("Running") is not True:
                raise SourceUnavailable("PostgreSQL scan identity is unavailable")
            after_baseline = storage_measurement_baseline(after_postgres[0], project)
            after_scan_identity = docker_scan_identity(
                project,
                after["containers"],
                after["expected"],
                after["persistent_identity"],
            )
            before_container_ids = sorted(
                container.get("Id", "") for container in containers
            )
            after_container_ids = sorted(
                container.get("Id", "") for container in after["containers"]
            )
            if (
                scan_identity is None
                or baseline is None
                or database_incarnation_id is None
                or persistent_identity is None
            ):
                mark_inventory_unavailable(
                    result,
                    "Compose or database identity was temporarily unavailable during the scan",
                )
            else:
                changed = (
                    project != after["config"].get("name")
                or config_identity != compose_config_identity(after["config"])
                or expected != after["expected"]
                or before_container_ids != after_container_ids
                or persistent_identity != after["persistent_identity"]
                or scan_identity != after_scan_identity
                or database_incarnation_id
                != after_baseline["database_incarnation_id"]
                )
                if changed:
                    mark_inventory_invalid(
                        result,
                        "Compose or database identity changed during the scan",
                    )
                elif (
                    after_baseline["committed_growth_watermark"]
                    < baseline["committed_growth_watermark"]
                ):
                    mark_inventory_invalid(
                        result,
                        "PostgreSQL storage growth watermark regressed during the scan",
                    )
                elif initial_plan_issues != after["issues"]:
                    mark_inventory_unavailable(
                        result,
                        "Compose inventory coverage changed during the scan",
                    )
        except InvalidMeasurement as error:
            mark_inventory_invalid(
                result,
                str(error),
            )
        except (SourceUnavailable, OSError, subprocess.SubprocessError):
            mark_inventory_unavailable(
                result,
                "Compose or database identity could not be verified after the scan",
            )
        except (ValueError, KeyError) as error:
            mark_inventory_invalid(
                result,
                f"storage inventory scan was invalid ({type(error).__name__})",
            )

        if result["completeness"] != "complete":
            result.pop("covered_growth_watermark", None)
            result["legacy_identity_reconciliation"] = False
        if not result["allocated_bytes"]:
            raise SourceUnavailable("no trustworthy storage sources were measured")

        if args.classify:
            image_id = resolve_backend_image(compose, config, project, by_service)
            result["classification"] = classify_with_image(image_id, result)
        publish_snapshot(repository_path(args.output), result)
    except InvalidMeasurement as error:
        raise InvalidMeasurement(str(error)) from None
    except SourceUnavailable as error:
        raise SourceUnavailable(str(error)) from None
    except (OSError, subprocess.SubprocessError, ValueError, KeyError) as error:
        raise SourceUnavailable(type(error).__name__) from None

    return result


def collect_once(args):
    global _collection_deadline
    previous_deadline = _collection_deadline
    _collection_deadline = time.monotonic() + MAX_COLLECTION_SECONDS
    try:
        result = collect_snapshot(args)
        print(json.dumps(result, indent=2))
        if result["completeness"] != "complete":
            raise SourceUnavailable("storage collection produced non-admissible evidence")
        return result
    finally:
        _collection_deadline = previous_deadline


def _wait_for_refresh(seconds):
    time.sleep(seconds)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env")
    parser.add_argument("--project-name")
    parser.add_argument(
        "--compose-override",
        type=Path,
        action="append",
        default=[],
        help="additional Compose file used for an isolated project",
    )
    parser.add_argument(
        "--reconcile-legacy-identity",
        action="store_true",
        help="mark one complete scan for explicit legacy identity reconciliation",
    )
    parser.add_argument(
        "--output", type=Path,
        default=ROOT / ".local/storage/measurement.json",
        help="atomic snapshot path mounted read-only in the backend",
    )
    parser.add_argument(
        "--classify",
        action="store_true",
        help="classify the measurement with the image used by this Compose backend",
    )
    parser.add_argument(
        "--watch",
        action="store_true",
        help="refresh the storage snapshot in the foreground until stopped",
    )
    parser.add_argument(
        "--interval-seconds",
        type=int,
        default=DEFAULT_REFRESH_SECONDS,
        help="foreground refresh interval (150 to 240 seconds)",
    )
    args = parser.parse_args(argv)
    if args.watch and not MIN_REFRESH_SECONDS <= args.interval_seconds <= MAX_REFRESH_SECONDS:
        parser.error(
            f"--interval-seconds must be between {MIN_REFRESH_SECONDS} and {MAX_REFRESH_SECONDS}"
        )

    if not args.watch:
        try:
            collect_once(args)
            return 0
        except (InvalidMeasurement, SourceUnavailable) as error:
            print(f"storage collection failed: {error}", file=sys.stderr)
            return 1

    next_refresh = time.monotonic()
    try:
        while True:
            try:
                collect_once(args)
            except (InvalidMeasurement, SourceUnavailable) as error:
                print(f"storage collection failed: {error}", file=sys.stderr)
            next_refresh += args.interval_seconds
            now = time.monotonic()
            if next_refresh <= now:
                next_refresh = now + args.interval_seconds
            _wait_for_refresh(next_refresh - now)
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
