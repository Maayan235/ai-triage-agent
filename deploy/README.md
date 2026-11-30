# deploy

Local infrastructure via docker compose. Later: Kubernetes (kind), Helm, Prometheus/Grafana.

| Service | Image | From the Mac | From containers | Memory limit |
|---|---|---|---|---|
| Kafka (KRaft, single broker) | `apache/kafka:4.3.2` | `localhost:9092` | `kafka:19092` | 768 MB |
| PostgreSQL + pgvector | `pgvector/pgvector:0.8.7-pg17-bookworm` | `localhost:5432` | `postgres:5432` | 512 MB |
| Kafka UI (optional) | `kafbat/kafka-ui:v1.5.1` | http://localhost:8080 | — | 512 MB |

Topics (created on startup by the one-off `kafka-init` container):
`raw-events` (3 partitions), `triage-jobs` (3), `dlq` (1).

Ports are bound to `127.0.0.1` only. Kafka uses PLAINTEXT with no auth — fine for local dev only.

## Start

All commands run from this `deploy/` folder.

```bash
cp .env.example .env          # first time only; then set a real POSTGRES_PASSWORD
docker compose up -d          # Kafka + Postgres
docker compose --profile ui up -d   # ...plus Kafka UI
```

On a 2-CPU qemu VM Kafka takes ~1 minute to become healthy.

## Stop

```bash
docker compose --profile ui down    # stops containers, KEEPS data
```

## Reset data

```bash
docker compose --profile ui down -v   # deletes the kafka-data and pg-data volumes
```

Postgres init scripts in `postgres/init/` only run on an empty volume, so reset after changing them.

## Verify

```bash
# 1. Everything up: kafka + postgres "healthy", kafka-init "Exited (0)", kafka-ui "Up"
docker compose --profile ui ps -a
docker stats --no-stream            # memory stays under each limit

# 2. Kafka: topics exist, and a message round-trips
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
echo '{"event_id":"test-1","type":"login"}' | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic raw-events
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic raw-events --from-beginning --max-messages 1 --timeout-ms 15000

# 3. Postgres: the vector extension is installed
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dx vector"'
docker compose exec postgres sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -c \"SELECT '[1,2,3]'::vector <-> '[1,2,4]' AS distance;\""
```

The test message stays in `raw-events`; reset data afterwards if you want a clean topic.
