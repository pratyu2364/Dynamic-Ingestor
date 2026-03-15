# Dynamic Ingestor

A data pipeline that scrapes HTML tables from any webpage and ingests them into PostgreSQL using Apache Kafka — with automatic schema inference, duplicate detection, and retry/DLQ support.

## Architecture

```
HTML Webpage
     │
     ▼
  Producer  ──────────────►  Kafka (main_topic)
  (scrape + hash)                    │
                                     ▼
                               Consumer Group
                              /      │       \
                             ▼       ▼        ▼
                          Insert  Retry     DLQ
                         (Postgres) Topic   Topic
```

**Producer** — fetches a URL, parses the target HTML table, infers column types (INT / BIGINT / TEXT), hashes each row for deduplication, and publishes to Kafka.

**Consumer** — reads from Kafka, dynamically creates the PostgreSQL table if needed, inserts rows (skipping duplicates via `ON CONFLICT DO NOTHING`), and routes failures to a retry topic (up to 3 attempts) before sending to the dead-letter queue.

## Prerequisites

- [Go 1.21+](https://go.dev/dl/)
- [Docker & Docker Compose](https://docs.docker.com/get-docker/)

## Quick Start

### 1. Start infrastructure

```bash
docker-compose up -d
```

This starts:
- **Kafka** on `localhost:9092`
- **PostgreSQL** on `localhost:5433`
- **Kafka UI** at `http://localhost:8080`

### 2. Configure

Copy `sample.env` to `.env` and adjust values, or edit `config.yaml` directly:

```bash
cp sample.env .env
```

### 3. Build

```bash
go build -o bin/producer ./cmd/producer
go build -o bin/consumer ./cmd/consumer
```

### 4. Run the consumer

```bash
./bin/consumer
```

### 5. Ingest a table

```bash
# By table index (0-based)
./bin/producer -url "https://example.com/data" -table my_table -index 0

# By CSS selector
./bin/producer -url "https://example.com/data" -table my_table -selector "#main-table"
```

## Configuration

`config.yaml` (gitignored — copy from `sample.env` values):

```yaml
kafka:
  bootstrap_servers:
    - "localhost:9092"
  group_id: "table-consumer-group"
  main_topic: "html_table_rows"
  retry_topic: "html_table_retry"
  dlq_topic: "html_table_dlq"
  producer:
    required_acks: "all"
    max_retries: 5
    idempotent: true
    compression: "snappy"
  consumer:
    auto_offset_reset: "latest"
    enable_auto_commit: false

postgres:
  host: "localhost"
  port: 5433
  user: "kafkauser"
  password: "kafkapass"
  dbname: "kafkadb"

processing:
  max_retry: 3
```

## Project Structure

```
dynamic-ingestor/
├── cmd/
│   ├── producer/       # CLI entrypoint — scrape & publish
│   └── consumer/       # CLI entrypoint — consume & insert
├── internal/
│   ├── config/         # YAML config loader
│   ├── db/             # PostgreSQL connection, table creation, insert builder
│   ├── kafka/          # Sarama-based producer and consumer
│   ├── models/         # Shared message types
│   ├── parser/         # HTML table scraper (goquery)
│   ├── processor/      # Orchestrates table creation + row insertion
│   └── schema/         # Column type inference
├── docker-compose.yml
├── config.yaml         # (gitignored — contains credentials)
└── sample.env          # Template for environment/config values
```

## Key Features

| Feature | Details |
|---|---|
| Dynamic schema | Infers INT / BIGINT / TEXT per column from sampled data |
| Deduplication | SHA-256 row hash stored as primary key |
| Retry logic | Up to 3 retries via dedicated retry topic |
| Dead-letter queue | Unprocessable messages routed to DLQ topic |
| Idempotent producer | Kafka producer configured for exactly-once semantics |
| Docker infra | One-command setup for Kafka + PostgreSQL + Kafka UI |

## Dependencies

- [IBM/sarama](https://github.com/IBM/sarama) — Kafka client
- [PuerkitoBio/goquery](https://github.com/PuerkitoBio/goquery) — HTML parsing
- [lib/pq](https://github.com/lib/pq) — PostgreSQL driver
- [gopkg.in/yaml.v3](https://pkg.go.dev/gopkg.in/yaml.v3) — YAML config
