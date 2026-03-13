# Debug Steps

## 1. Check if Kafka is running
```bash
docker ps | grep kafka
```

## 2. Check if topics exist
```bash
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

## 3. Check if messages are in the topic
```bash
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic html_table_rows --from-beginning --max-messages 5
```

## 4. Check consumer group
```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group table-consumer-group
```

## 5. Manually produce a test message
```bash
docker exec -it kafka kafka-console-producer --bootstrap-server localhost:9092 --topic html_table_rows
```
Then type a message and press Enter.

## 6. Run consumer with logging
```bash
go run ./cmd/consumer
```

You should see:
- "Starting consumer for topics..."
- "Consumer goroutine started"
- "Consumer ready, waiting for messages..."
