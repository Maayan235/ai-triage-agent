# deploy

Local infrastructure via docker compose. Later: Kubernetes (kind), Helm, Prometheus/Grafana.

| Service | Image | From the Mac | From containers | Memory limit |
|---|---|---|---|---|
| Kafka (KRaft, single broker) | `apache/kafka:4.3.2` | `127.0.0.1:9092` | `kafka:19092` | 768 MB |
| PostgreSQL + pgvector | `pgvector/pgvector:0.8.7-pg17-bookworm` | `127.0.0.1:5432` | `postgres:5432` | 512 MB |
| Kafka UI (optional) | `kafbat/kafka-ui:v1.5.1` | http://localhost:8080 | — | 512 MB |

Topics (created on startup by the one-off `kafka-init` container):
`raw-events` (3 partitions), `triage-jobs` (3), `dlq` (1).

Ports are bound to `127.0.0.1` only. Kafka uses PLAINTEXT with no auth — fine for local dev only.
From the Mac, connect to Kafka at `127.0.0.1:9092` and Postgres at `127.0.0.1:5432`, not `localhost`:
on macOS `localhost` resolves to IPv6 `::1` first, which isn't published, so clients log
"connection refused" before falling back to IPv4.

All commands below run from this `deploy/` folder.

## 1. Start

**First time only** — create your `.env` and set a real `POSTGRES_PASSWORD` in it:

```bash
cp -n .env.example .env     # -n = never overwrite an existing .env
```

If `.env` already exists, `cp -n` silently does nothing (on macOS it exits with status 1, which is fine).

> ⚠️ Plain `cp .env.example .env` would **overwrite** an existing `.env` and replace your
> password with the placeholder. Skip this step if `.env` already exists.

Then, every time:

```bash
docker compose up -d --wait && docker compose wait kafka-init                    # Kafka + Postgres
docker compose --profile ui up -d --wait && docker compose wait kafka-init       # ...plus Kafka UI
```

- `--wait` blocks until Kafka and Postgres are healthy (about 1 minute on a 2-CPU qemu VM).
- `docker compose wait kafka-init` then blocks until the topics are created. `--wait` alone
  returns as soon as `kafka-init` has *started*, so the topics might not exist yet. It prints
  `exited with status code 0` on success.

## 2. Verify

The stack must be **running and healthy** first (step 1 finished without errors).

```bash
# a. Everything up: kafka + postgres "healthy", kafka-init "Exited (0)", kafka-ui "Up" (if started)
docker compose --profile ui ps -a
docker stats --no-stream            # memory stays under each limit

# b. Kafka: topics exist, and a message round-trips
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
echo '{"event_id":"test-1","type":"login"}' | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic raw-events
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic raw-events --from-beginning --max-messages 1 --timeout-ms 15000

# c. Postgres: the vector extension is installed
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dx vector"'
docker compose exec postgres sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -c \"SELECT '[1,2,3]'::vector <-> '[1,2,4]' AS distance;\""
```

The test message stays in `raw-events`. Use **Reset data** below if you want a clean topic.

## 3. Stop

```bash
docker compose --profile ui down    # removes containers, KEEPS data (volumes)
```

`--profile ui` makes sure Kafka UI is stopped too. It's harmless if the UI isn't running.

## 4. Reset data

```bash
docker compose --profile ui down -v   # removes containers AND the kafka-data / pg-data volumes
```

`down -v` already stops and removes the containers, so you don't need to run `down` first.
Afterwards, start again with step 1: topics and the `vector` extension are recreated.

Postgres init scripts in `postgres/init/` only run on an empty volume, so reset after changing them.
