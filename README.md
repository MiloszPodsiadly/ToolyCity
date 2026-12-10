# ToolyCity

ToolyCity is a real-time urban mobility platform for public transport data. Its goal is to bring together verified information from city transport providers and make it useful to passengers through a map, service information and a public API.

The project is currently building its backend foundation. The repository contains a Scala 3 service with health and readiness endpoints, PostgreSQL 19 with PostGIS, Kafka and Redis integrations, database migrations, and a local container environment.

The product is being developed around real provider data, bounded storage, clear service health, and integrations that can be added city by city. Transit-provider features and the passenger-facing web application are planned for later stages.

The local runtime uses Docker Compose for the Scala backend, database migrations, PostgreSQL with PostGIS, Apache Kafka and Redis.

## Storage measurement

The 50 GB planning allocation is 16 GB PostgreSQL, 8 GB Kafka, 2 GB Redis, 4 GB logs and monitoring, and 20 GB reserve; the normal target is 30 GB. At one Kafka partition and replica, broker retention starts at 64 MiB per partition, plus an active 8 MiB segment, indexes and deletion lag. KRaft metadata has 64 MiB/24-hour retention with 8 MiB segments; `__consumer_offsets` has one partition, one replica and 60-minute retention, while `__transaction_state` has one partition, one replica and 8 MiB segments. These retention settings, compacted internal logs, PostgreSQL `max_wal_size`/per-process `temp_file_limit`, and log rotation are soft limits, not a hard storage cap.

The host-side collector publishes a bounded snapshot to `.local/storage/measurement.json`; the backend receives that directory read-only. The snapshot reports per-project use separately from host-wide Docker Desktop VHDX size, which this collector does not measure. Collector output is trusted only when it is produced by a host account that controls Docker and the `.local/storage` directory; snapshot integrity alone does not establish collector provenance. Docker-host log paths that are inaccessible to the collector remain explicitly uncovered.
