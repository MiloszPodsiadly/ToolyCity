# ToolyCity

ToolyCity is a real-time urban mobility platform for public transport data. Its backend foundation uses Scala 3, PostgreSQL 19 with PostGIS, Kafka and Redis. The first provider integration is being added for Kraków; normal application startup does not contact public feeds.

## Local runtime

Create `.env` once from the example. Do not replace an existing `.env` file.

```sh
cp .env.example .env
```

PowerShell:

```powershell
Copy-Item .env.example .env
```

Start the application:

```sh
docker compose --env-file infrastructure/docker/images.env --env-file .env up -d --build
```

Stop it while preserving project data:

```sh
docker compose --env-file infrastructure/docker/images.env --env-file .env down
```

`/health/live` reports whether the backend process is running. `/health/ready` reports dependency and migration readiness. `/metrics` exposes readiness, persistence, import, retention and storage admission metrics. Readiness alone does not permit storage-growing writes; those require a fresh, complete accepted host measurement and available capacity.

To check the latest storage evidence at `/metrics`, look for `toolycity_storage_evidence_state{state="accepted"} 1`, `toolycity_storage_last_accepted_measurement_fresh 1` and `toolycity_storage_observed_allocated_bytes_available 1`. A ready backend can still deny a write when its reservation or capacity check fails.

## Storage measurement

The host collector writes `.local/storage/measurement.json`, mounted read-only in the backend. Run one collection with Python 3 and Docker Compose access:

```sh
python scripts/storage-usage.py
```

To refresh in the foreground every three minutes, stop it with Ctrl+C:

```sh
python scripts/storage-usage.py --watch --interval-seconds 180
```

Each scan is bounded to 120 seconds. A successfully collected partial or invalid result may atomically replace the snapshot, but it cannot admit storage-growing operations. If publication fails or no trustworthy result can be produced, the existing file is not refreshed and expires normally. The collector needs the host account to inspect this Compose project and its storage paths through Docker. It does not grant extra permissions to the backend.

The 50 GB ceiling is a design limit with a 30 GB normal target: 16 GB for PostgreSQL, 8 GB for Kafka, 2 GB for Redis, 4 GB for logs and monitoring, and 20 GB reserved for WAL, staging and overhead. These allocations and service retention settings do not enforce a project-wide disk quota. On Windows with Docker Desktop, per-project physical quota enforcement and complete allocation coverage are **NOT VERIFIED**; Docker's shared virtual disk is not a ToolyCity quota. A physical quota test is not run on this host. The 50 GB acceptance gate remains open until a bounded test succeeds on a supported isolated filesystem.

For an opt-in small physical-limit check, use a disposable Linux VM and a dedicated Docker daemon whose data root is on a newly created fixed-size filesystem. Before starting the test, verify the daemon path with `docker info --format '{{.DockerRootDir}}'`, confirm its device with `findmnt`, and record capacity/free bytes with `df -B1`. Use a uniquely named temporary project with empty volumes and a bounded PostgreSQL write test: preserve a committed marker, reach real `ENOSPC` within fixed byte and time limits, verify the failed transaction leaves the marker intact, free only the test allocation, and verify database recovery. Remove only the test-created filesystem, mount and project. A single-volume result does not prove a project-wide cap: every database/WAL/temp path, Kafka/Redis data, container layer, log and diagnostic path must be shown on the capped device. Do not run this procedure on existing Docker data or the shared Docker Desktop disk.

## Kraków GTFS validation

Source: Zarząd Transportu Publicznego w Krakowie (https://gtfs.ztp.krakow.pl/) — CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/). Data processed by ToolyCity.

