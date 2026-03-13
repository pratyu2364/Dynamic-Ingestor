# How to Run Dynamic Ingestor

## Prerequisites
- Docker and Docker Compose installed
- Go 1.26+ installed (for building binaries)

## Step 1: Start Infrastructure

Start Kafka and PostgreSQL using Docker Compose:

```bash
docker-compose up -d
```

This starts:
- **Kafka** on port 9092
- **PostgreSQL** on port 5432
- **Kafka UI** on port 8080 (http://localhost:8080)

## Step 2: Verify Services

Check if all containers are running:

```bash
docker-compose ps
```

You should see:
- kafka (running)
- postgres (running)
- kafka-ui (running)

## Step 3: Build the Binaries

If not already built:

```bash
go build -o bin/producer.exe ./cmd/producer
go build -o bin/consumer.exe ./cmd/consumer
```

## Step 4: Start the Consumer

The consumer reads from Kafka and writes to PostgreSQL:

```bash
./bin/consumer.exe
```

Leave this running in a terminal. You'll see logs as messages are processed.

## Step 5: Run the Producer

In a new terminal, run the producer to scrape an HTML table:

### Basic Usage (first table on page)
```bash
./bin/producer.exe https://example.com/page.html my_table_name
```

### Parse a specific table by index (0-based)
```bash
./bin/producer.exe -index 1 https://example.com/page.html my_table_name
```

### Parse a table by CSS selector
```bash
./bin/producer.exe -selector "table.data-table" https://example.com/page.html my_table_name
```

## Example: Scraping World Population Data

```bash
./bin/producer.exe https://www.worldometers.info/world-population/population-by-country/ countries_population
```

## Configuration

All settings are in `config.yaml`:

### Kafka Settings
- `bootstrap_servers`: List of Kafka brokers
- `group_id`: Consumer group name
- `main_topic`, `retry_topic`, `dlq_topic`: Topic names
- `producer`: Producer configurations (acks, retries, compression, idempotence)
- `consumer`: Consumer configurations (offset reset, session timeout, etc.)

### PostgreSQL Settings
- `host`, `port`, `user`, `password`, `dbname`: Database connection details

### Processing Settings
- `max_retry`: Maximum retry attempts before sending to DLQ

## Verify Data in PostgreSQL

Connect to PostgreSQL:

```bash
docker exec -it postgres psql -U kafkauser -d kafkadb
```

List tables:
```sql
\dt
```

Query your data:
```sql
SELECT * FROM your_table_name LIMIT 10;
```

## View Kafka Messages

Open Kafka UI in browser:
```
http://localhost:8080
```

You can see:
- Topics and their messages
- Consumer groups and lag
- Broker information

## Stopping Everything

Stop the consumer with Ctrl+C (it will gracefully shutdown).

Stop Docker services:
```bash
docker-compose down
```

To also remove volumes (delete all data):
```bash
docker-compose down -v
```

## Troubleshooting

### Producer fails to connect
- Check if Kafka is running: `docker-compose ps`
- Verify bootstrap_servers in config.yaml matches Docker setup

### Consumer not processing messages
- Check if consumer group is healthy in Kafka UI
- Verify PostgreSQL connection in config.yaml
- Check consumer logs for errors

### Table not created
- Consumer auto-creates tables based on inferred schema
- Check PostgreSQL logs: `docker-compose logs postgres`

### Messages going to DLQ
- Check max_retry setting in config.yaml
- Review consumer logs for processing errors
- Verify schema inference matches your data
