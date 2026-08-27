<h1 align="center">Sales Transactions Streaming Pipeline</h1>

<p align="center">
  Kafka → Apache Flink → PostgreSQL, orchestrated with Docker Compose.
</p>

<p align="center">
  <a href="https://github.com/EduardoRamilloLeite/ETL-Flink-Kafka-/actions/workflows/build.yml">
    <img src="https://github.com/EduardoRamilloLeite/ETL-Flink-Kafka-/actions/workflows/build.yml/badge.svg" alt="Build status">
  </a>
  <img src="https://img.shields.io/badge/Flink-1.18.1-e6526f" alt="Flink 1.18.1">
  <img src="https://img.shields.io/badge/Kafka-7.6.1-231f20" alt="Kafka 7.6.1">
  <img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT license">
</p>

## Overview

A synthetic sales-transaction producer publishes JSON events to Kafka. A Flink
streaming job consumes the topic, upserts every transaction into PostgreSQL,
and maintains a continuously updated aggregation of total sales per category.

```mermaid
flowchart LR
    A["Producer<br/>(Python + Faker)"] -->|"produces JSON"| K["Kafka<br/>sales-transactions"]

    ZK["ZooKeeper"] <-->|coordinates| K
    CLI["Kafka CLI"] <-->|"topics / consume"| K

    K -->|streams| F["Flink job<br/>(DataStream API)"]
    F -->|upsert| T[("transactions")]
    F -->|"keyBy category<br/>+ aggregate"| C[("category_summary")]

    subgraph PG["PostgreSQL"]
        T
        C
    end
```

## Stack

| Component  | Technology                                  |
|------------|----------------------------------------------|
| Messaging  | Apache Kafka 7.6.1 (Confluent), ZooKeeper     |
| Processing | Apache Flink 1.18.1 (DataStream API, Java 17) |
| Storage    | PostgreSQL 16                                 |
| Producer   | Python 3.12, `confluent-kafka`, `Faker`       |
| Runtime    | Docker Compose                                |

## Project layout

```
.
├── docker-compose.yml
├── .env.example
├── .github/workflows/build.yml
├── producer/
│   ├── producer.py
│   ├── requirements.txt
│   └── Dockerfile
└── flink-job/
    ├── pom.xml
    └── src/main/java/com/salesstream/
        ├── SalesTransactionJob.java
        ├── model/
        ├── serialization/
        └── function/
```

## Getting started

```bash
cp .env.example .env   # adjust credentials as needed
docker compose up -d zookeeper broker postgres jobmanager taskmanager
```

Wait until `zookeeper` and `broker` report `healthy`:

```bash
docker compose ps
```

### Build and submit the Flink job

```bash
cd flink-job
mvn package
```

The `target/` directory is mounted into `jobmanager`/`taskmanager` at
`/opt/flink/usrlib`, so the jar is available inside the cluster right after
the build.

```bash
docker exec jobmanager flink run -d /opt/flink/usrlib/sales-transactions-job.jar
docker exec jobmanager flink list
```

The job creates its target tables (`CREATE TABLE IF NOT EXISTS`) on startup,
so no manual schema step is required. Flink dashboard: http://localhost:8081

### Run the producer

```bash
cd producer
python -m venv .venv
./.venv/bin/pip install -r requirements.txt   # Windows: .venv\Scripts\pip
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 ./.venv/bin/python producer.py
```

Or containerized, using the internal `broker:29092` listener:

```bash
docker compose run --rm producer
```

`Ctrl+C` (or `docker stop` for the containerized variant) triggers a graceful
shutdown: pending messages are flushed before the process exits.

### Inspect the topic

```bash
docker exec broker kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic sales-transactions --from-beginning
```

### Query PostgreSQL

```bash
docker exec -it postgres psql -U flink -d salesdb -c "SELECT count(*) FROM transactions;"
docker exec -it postgres psql -U flink -d salesdb -c "SELECT * FROM category_summary ORDER BY total_amount DESC;"
```

## Configuration

All service versions and connection settings are centralized in `.env`
(see `.env.example`). Notable variables:

| Variable                            | Purpose                                             |
|--------------------------------------|------------------------------------------------------|
| `FLINK_VERSION`                     | Exact Flink image tag; must match `flink.version` in `pom.xml` |
| `KAFKA_BROKER_INTERNAL`             | Broker address used by containers on the compose network |
| `KAFKA_BROKER_HOST`                 | Broker address exposed to the host                  |
| `TASKMANAGER_NUMBER_OF_TASK_SLOTS`  | Task slots available per TaskManager                 |
| `POSTGRES_*`                        | Database name, credentials and exposed port          |

## Design notes

- **Version pinning.** The Flink image tag is fixed explicitly rather than
  defaulting to `latest`; it must match the `flink.version` used to compile
  the job, or the cluster raises `NoSuchMethodError` at runtime.
- **Dependency scope.** Libraries the Flink cluster provides at runtime
  (`flink-streaming-java`, `flink-clients`, `flink-connector-base`) are
  declared `provided`. Connectors and drivers the cluster does not ship
  (`flink-connector-kafka`, `flink-connector-jdbc`, the PostgreSQL driver)
  are `compile` scope and shaded into the job's fat jar.
- **Service discovery.** Inter-container communication uses Compose service
  names (`broker:29092`, `postgres:5432`), never container IPs.
- **Parallelism.** `taskmanager.numberOfTaskSlots` is set above 1 so the
  pipeline's two sink branches can run concurrently within a single
  TaskManager.
- **Signal handling.** The producer treats `KeyboardInterrupt` separately
  from generic exceptions and maps `SIGTERM` to the same clean-shutdown path,
  ensuring `docker stop` and `Ctrl+C` both flush pending messages before exit.

## Continuous integration

Every push and pull request to `main` runs `.github/workflows/build.yml`,
which:

- compiles and packages the Flink job with Maven, then runs
  `mvn dependency:tree` to catch any transitive dependency pulling in a
  Flink version different from the one declared in `pom.xml`;
- installs the producer's dependencies and byte-compiles `producer.py` as a
  fast syntax/import sanity check.

## License

MIT
