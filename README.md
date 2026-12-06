# ToolyCity

ToolyCity is a real-time urban mobility platform for public transport data. Its goal is to bring together verified information from city transport providers and make it useful to passengers through a map, service information and a public API.

The project is currently building its backend foundation. The repository contains a Scala 3 service with health and readiness endpoints, PostgreSQL 19 with PostGIS, Kafka and Redis integrations, database migrations, and a local container environment.

The product is being developed around real provider data, bounded storage, clear service health, and integrations that can be added city by city. Transit-provider features and the passenger-facing web application are planned for later stages.

## Getting Started

ToolyCity runs entirely in Docker, including the Scala backend, database migrations, PostgreSQL with PostGIS, Apache Kafka and Redis.

### Prerequisites

- Docker Compose v2
- A configured `.env` file based on `.env.example`

Create the local environment file:

Linux:

    cp .env.example .env

### Start ToolyCity

    docker compose --env-file infrastructure/docker/images.env --env-file .env up -d --build

### Stop ToolyCity

    docker compose --env-file infrastructure/docker/images.env --env-file .env down

## Storage measurement

The 50 GB planning allocation is 16 GB PostgreSQL, 8 GB Kafka, 2 GB Redis, 4 GB logs and monitoring, and 20 GB reserve; the normal target is 30 GB. At one Kafka partition and replica, broker retention starts at 64 MiB per partition, plus an active 8 MiB segment, indexes and deletion lag. KRaft metadata has 64 MiB/24-hour retention with 8 MiB segments; `__consumer_offsets` has one partition, one replica and 60-minute retention, while `__transaction_state` has one partition, one replica and 8 MiB segments. These retention settings, compacted internal logs, PostgreSQL `max_wal_size`/per-process `temp_file_limit`, and log rotation are soft limits, not a hard storage cap.
