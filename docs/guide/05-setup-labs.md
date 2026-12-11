# 17. Manual setup and configuration (step by step)

Everything here is **free** and runs on your laptop. Requirements: about 4 GB free RAM, Node.js 20+ (you have 24), Docker.

## Step 1: Install a Docker runtime (pick one)

**Option A: Docker Desktop** (simplest; includes `docker compose`). Install it from docker.com and start it.

**Option B: Colima** (free, open source, light). This machine already has it:

```bash
brew install colima docker docker-compose
```

```bash
colima start --cpu 2 --memory 4
```

Colima doesn't ship the `docker compose` plugin. After `brew install docker-compose`, either run `docker-compose` (with a hyphen), or register the plugin once:

```bash
mkdir -p ~/.docker && echo '{"cliPluginsExtraDirs":["/opt/homebrew/lib/docker/cli-plugins"]}' > ~/.docker/config.json
```

If `~/.docker/config.json` already exists, add the `cliPluginsExtraDirs` key to it rather than overwriting the file.

Check it works:

```bash
docker run --rm hello-world
```

## Step 2: Start Kafka

### Option A: Docker Compose (recommended)

```bash
cd kafka-shopstream/kafka
```

```bash
docker compose up -d
```

`docker-compose.yml` explained:

| Setting | Value | Why |
|---|---|---|
| `image` | `apache/kafka:3.9.1` | Official Apache image, KRaft mode |
| `CLUSTER_ID` | base64 UUID | Identifies the cluster; formats storage on first start |
| `KAFKA_PROCESS_ROLES` | `broker,controller` | Combined mode: one container does both (dev only) |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | `1@kafka:9093` | The Raft quorum (just node 1) |
| `KAFKA_LISTENERS` | `INTERNAL://:19092, EXTERNAL://:9092, CONTROLLER://:9093` | Ports the broker **binds** |
| `KAFKA_ADVERTISED_LISTENERS` | `INTERNAL://kafka:19092, EXTERNAL://localhost:9092` | Addresses **given to clients**. The number one source of "can't connect" bugs |
| `KAFKA_INTER_BROKER_LISTENER_NAME` | `INTERNAL` | Which listener brokers use among themselves |
| `*_REPLICATION_FACTOR: 1` | | Only 1 broker, so internal topics can have only 1 replica |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `false` | Typos must not silently create topics; you create them deliberately |
| `KAFKA_LOG_DIRS` + volume | `/var/lib/kafka/data` | Data survives container restarts |
| `kafka-ui` | `ghcr.io/kafbat/kafka-ui` on :8080 | Web UI, connects with `kafka:19092` (inside the Docker network) |

> **Advertised listeners, explained.** A client connects to the bootstrap address, then the broker replies "for partition 3 talk to me at `<advertised address>`". Your laptop must use `localhost:9092`; the Kafka UI container must use `kafka:19092`. Two audiences need two listeners.

### Option B: plain `docker run` (no compose needed)

```bash
docker network create kafka-net
```

```bash
docker run -d --name kafka --network kafka-net -p 9092:9092 \
  -e CLUSTER_ID=4L6g3nShT-eMCtK--X86sw -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENERS=INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=INTERNAL://kafka:19092,EXTERNAL://localhost:9092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false -e KAFKA_LOG_DIRS=/var/lib/kafka/data \
  -v kafka-data:/var/lib/kafka/data apache/kafka:3.9.1
```

```bash
docker run -d --name kafka-ui --network kafka-net -p 8080:8080 -e KAFKA_CLUSTERS_0_NAME=local -e KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=kafka:19092 ghcr.io/kafbat/kafka-ui:latest
```

### Option C: no Docker (binaries)

Install Java 17+, download Kafka from kafka.apache.org/downloads, then:

```bash
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties
bin/kafka-server-start.sh config/server.properties
```

(On 3.9 the file is `config/kraft/server.properties`; older versions don't need `--standalone`.)

## Step 3: Verify the broker

Create a shell helper so every CLI command runs **inside** the container. Put it in `~/.zshrc` to keep it:

```bash
kt() { docker exec -i kafka /opt/kafka/bin/"$@"; }
```

```bash
docker ps
```

```bash
kt kafka-broker-api-versions.sh --bootstrap-server localhost:9092 | head -1
```

```bash
kt kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

Then open **http://localhost:8080** (Kafka UI). You should see cluster `shopstream-local` with 1 broker.

> **zsh tip:** don't store a command in a variable (`K="docker exec kafka ..."; $K/...`). zsh doesn't split words, so it fails with "no such file or directory". Use a function like `kt`.

## Step 4: Create the topics manually

This is the key manual step. Type each command and read the flags:

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders.created --partitions 6 --replication-factor 1 --config retention.ms=604800000
```

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --create --topic payments.processed --partitions 3 --replication-factor 1
```

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --create --topic inventory.reserved --partitions 3 --replication-factor 1
```

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --create --topic order.status --partitions 3 --replication-factor 1
```

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders.created.dlq --partitions 1 --replication-factor 1 --config retention.ms=2592000000
```

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --create --topic user.activity --partitions 3 --replication-factor 1 --config retention.ms=86400000
```

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --create --topic product.stock --partitions 1 --replication-factor 1 --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.01 --config segment.ms=60000
```

Verify:

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --list
```

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders.created
```

The describe output shows, for each partition, `Leader: 1  Replicas: 1  Isr: 1`. Kafka prints a warning about topic names containing `.`. It's harmless; just don't mix `.` and `_` in the same names.

(Shortcut to recreate everything later: `cd backend && npm run topics`.)

## Step 5: Run the backend

```bash
cd kafka-shopstream/backend && npm install
```

```bash
npm run all
```

You should see `HTTP listening on :4001 / :4003 / :4004`, `joined group as LEADER; assigned partitions [0, 1, 2, 3, 4, 5]`, and `seeding initial stock` on the first run. For the labs, run services in **separate terminals** instead (`npm run order`, `npm run payment`, …) so you can stop and scale them individually.

Optional settings for experiments:

| Env var | Service | Default | Effect |
|---|---|---|---|
| `KAFKA_BROKERS` | all | `localhost:9092` | Comma-separated bootstrap list |
| `PAYMENT_TRANSIENT_FAILURE_RATE` | payment | `0.2` | Chance each attempt "times out" |
| `PAYMENT_DELAY_MS` | payment | `800` | Processing time (creates lag) |
| `SIMULATE_CRASH` | inventory | unset | `1` = abort 50% of transactions mid-way |
| `TRANSACTIONAL_ID` | inventory | `inventory-service-tx-1` | Must be unique per running instance |

## Step 6: Run the frontend

```bash
cd kafka-shopstream/frontend && cp .env.local.example .env.local && npm install
```

```bash
npm run dev
```

Open **http://localhost:3000**. Add items, place an order, open **Live orders** and **Kafka dashboard**, and watch the topics fill in Kafka UI.

## Step 7: Stop and clean up

```bash
docker compose down
```

`docker compose down` stops Kafka and keeps the data. `docker compose down -v` also **deletes all topics and data**. With Colima, `colima stop` frees the VM's memory.

### Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `Connection error: connect ECONNREFUSED 127.0.0.1:9092` | Kafka not running / not healthy yet. Check `docker ps`, `docker logs kafka` |
| `This server does not host this topic-partition` / `UNKNOWN_TOPIC_OR_PARTITION` | You didn't create the topics (auto-create is off on purpose). Do Step 4 |
| Kafka UI shows the cluster offline | UI must use `kafka:19092`, not `localhost:9092` |
| `The group coordinator is not available` at startup | Normal for a few seconds after the broker starts; the client retries |
| Consumers take ~30 s to get partitions after a restart | The previous instance was killed without `disconnect()`; the group waits for `session.timeout.ms` |
| `Port 9092 already in use` | Another Kafka is running: `docker ps`, then stop it |
| Next.js: `Module not found: net` / `tls` | kafkajs imported in a client component. Keep it in server files only |

<div class="pagebreak"></div>

# 18. Manual testing labs

Run the labs in order. Each one gives a goal, commands, what you should see, and the lesson. Keep Kafka UI open at http://localhost:8080. All commands assume the `kt` helper from Step 3.

> When a console consumer uses `--timeout-ms`, it ends with `ERROR ... TimeoutException`. That's expected: it just means no more messages arrived.

### Lab 1: your first producer and consumer

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --create --topic lab.hello --partitions 3 --replication-factor 1
```

Terminal 1 (consumer, keep it running):

```bash
kt kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic lab.hello --from-beginning
```

Terminal 2 (producer; type lines, then Ctrl+C):

```bash
kt kafka-console-producer.sh --bootstrap-server localhost:9092 --topic lab.hello
```

**Expect:** each line appears in terminal 1. Stop the consumer and start it again with `--from-beginning`: **all messages are still there**. **Lesson:** Kafka is a log; reading doesn't delete.

### Lab 2: keys decide partitions (ordering)

```bash
kt kafka-console-producer.sh --bootstrap-server localhost:9092 --topic lab.hello --property parse.key=true --property key.separator=:
```

Type: `user-1:login`, `user-2:login`, `user-1:click`, `user-1:logout`, `user-3:login`.

```bash
kt kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic lab.hello --from-beginning --property print.key=true --property print.partition=true --property print.offset=true --timeout-ms 5000
```

**Expect:** all `user-1` records are in the **same partition**, in the order typed. Records from different partitions may interleave. **Lesson:** ordering holds per partition, so key by the entity you need ordered.

### Lab 3: offsets and replay

```bash
kt kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic lab.hello
```

```bash
kt kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic lab.hello --partition 0 --offset 1 --timeout-ms 5000
```

**Expect:** the first command prints `topic:partition:end-offset`; the second reads partition 0 starting at offset 1. **Lesson:** a consumer can start from any offset. That's replay.

### Lab 4: producer throughput, acks and compression

```bash
kt kafka-producer-perf-test.sh --topic lab.hello --num-records 200000 --record-size 500 --throughput -1 --producer-props bootstrap.servers=localhost:9092 acks=0
```

Repeat with `acks=1`, `acks=all`, then `acks=all linger.ms=20 batch.size=131072 compression.type=lz4`.

**Expect:** records/sec and latency change. Batching and compression often **raise** throughput. (Reference on this machine: about 120k records/s at 200 B with `acks=all`.) **Lesson:** durability costs latency; batching buys throughput.

Consumer side:

```bash
kt kafka-consumer-perf-test.sh --bootstrap-server localhost:9092 --topic lab.hello --messages 200000
```

### Lab 5: consumer groups (work sharing vs. fan-out)

Open **three** terminals with the same group:

```bash
kt kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic lab.hello --group g1 --property print.partition=true
```

Open a fourth with a **different** group (`--group g2`). Produce with keys (Lab 2).

```bash
kt kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group g1
```

**Expect:** in g1 each consumer owns one of the 3 partitions; each message goes to exactly one g1 member. The g2 consumer receives **everything**. Start a 4th g1 consumer: it gets **no partition** (idle). **Lesson:** a group shares the work; separate groups each get everything; partitions cap parallelism.

### Lab 6: rebalancing with the real payment-service

Start the backend services in separate terminals. Then start a **second** payment-service:

```bash
cd backend && npm run payment
```

**Expect (logs):** instance A: `rebalancing...` then `assigned partitions [3, 4, 5]`; instance B: `assigned partitions [0, 1, 2]`. Press Ctrl+C on B: A goes back to `[0..5]` within seconds, thanks to graceful `disconnect()`. Now **kill -9** a payment process instead: it takes about `sessionTimeout` (30 s) before A gets the partitions.

```bash
kt kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group payment-service
```

**Lesson:** a graceful shutdown triggers an immediate rebalance; a crash waits for the session timeout.

### Lab 7: resetting offsets (reprocessing) and why idempotency must be durable

1. Stop **all** payment-service instances (the group must be empty to reset).
2. Preview, then execute:

```bash
kt kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group payment-service --topic orders.created --reset-offsets --to-earliest --dry-run
```

```bash
kt kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group payment-service --topic orders.created --reset-offsets --to-earliest --execute
```

3. Start payment-service again.

**Expect:** it **re-charges every order since the beginning**. The `processedEventIds` dedupe set lived in memory and was lost on restart. **Lesson:** replay is powerful but dangerous. A dedupe store must be **durable** (a DB unique key). Other reset options: `--to-latest`, `--shift-by -10`, `--to-offset 42`, `--to-datetime 2026-12-11T10:00:00.000`.

### Lab 8: consumer lag and scaling out

```bash
PAYMENT_DELAY_MS=3000 npm run payment
```

In another terminal:

```bash
COUNT=60 npm run load
```

**Expect:** the dashboard's lag table turns orange and grows for `payment-service`. Start a 2nd and a 3rd payment-service: lag drains faster. Start 7 instances: one stays idle (6 partitions). **Lesson:** lag is the scaling signal, and partitions are the ceiling.

### Lab 9: dead letter queue and replay

```bash
PAYMENT_TRANSIENT_FAILURE_RATE=0.9 PAYMENT_DELAY_MS=100 npm run payment
```

Place 5 orders in the UI (or `COUNT=5 npm run load`). Then inspect the DLQ:

```bash
kt kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders.created.dlq --from-beginning --property print.headers=true --property print.key=true --timeout-ms 5000
```

**Expect:** messages with `dlq.error`, `dlq.original.partition`, `dlq.original.offset` headers; orders show `SENT_TO_DLQ`. Now "fix the gateway": restart payment-service with the default rate, then:

```bash
npm run replay-dlq
```

**Expect:** the orders move on to `PAYMENT_SUCCESS → … → COMPLETED`. **Lesson:** DLQ + replay keeps partitions flowing and loses nothing.

### Lab 10: poison pill

```bash
echo 'this is not json' | kt kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders.created
```

**Expect:** payment-service logs `poison message at pX@Y -> DLQ`, and other orders keep flowing. **Lesson:** never let one bad record block a partition forever. (Note the `-i` in the `kt` helper: without it, `echo` can't reach the container's stdin.)

### Lab 11: transactions, read_committed vs. read_uncommitted

Restart inventory-service with crashes enabled:

```bash
SIMULATE_CRASH=1 npm run inventory
```

Place a few orders. Then compare:

```bash
kt kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order.status --from-beginning --isolation-level read_uncommitted --timeout-ms 5000 | grep -c INVENTORY_RESERVED
```

```bash
kt kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order.status --from-beginning --isolation-level read_committed --timeout-ms 5000 | grep -c INVENTORY_RESERVED
```

**Expect:** `read_uncommitted` counts **more** INVENTORY_RESERVED records: it includes writes from aborted transactions. `read_committed` shows exactly one per order. Look at the raw log with its commit and abort markers:

```bash
kt kafka-dump-log.sh --files /var/lib/kafka/data/product.stock-0/00000000000000000000.log --print-data-log | head -20
```

Look for `isControl: true` (markers) and notice that offsets skip by one. (If you used the plain `docker run` without `KAFKA_LOG_DIRS`, the path is `/tmp/kafka-logs/...`.) **Lesson:** exactly-once = atomic writes + offsets in one transaction + read_committed consumers.

### Lab 12: log compaction and tombstones

```bash
kt kafka-console-producer.sh --bootstrap-server localhost:9092 --topic product.stock --property parse.key=true --property key.separator=: --property null.marker=NULL
```

Type `p-900:10`, `p-900:9`, `p-900:8`, `p-901:5`, `p-901:NULL` (a tombstone). Wait about 70 s, type one more record (`p-902:1`) so the old segment rolls, then wait about 30 s.

```bash
kt kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic product.stock --from-beginning --property print.key=true --property print.offset=true --timeout-ms 5000
```

**Expect:** older `p-900` values disappear; only `p-900 8` remains (with its original offset). The tombstone is removed later (after `delete.retention.ms`). Restart inventory-service: it logs `restored stock from compacted topic`. **Lesson:** a compacted topic is a durable table.

### Lab 13: retention (time-based deletion)

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --create --topic lab.retention --partitions 1 --replication-factor 1 --config retention.ms=60000 --config segment.ms=10000
```

Produce a few messages, wait about 2–3 minutes (and produce one more message to roll the segment), then:

```bash
kt kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic lab.retention --time -2
```

**Expect:** the earliest offset (`--time -2`) moves forward, so the old records are gone. Change retention on the fly:

```bash
kt kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics --entity-name lab.retention --add-config retention.ms=3600000
```

**Lesson:** retention is per segment and per topic, and you can change it at runtime.

### Lab 14: replication, ISR and broker failure (3-broker cluster)

```bash
cd kafka && docker compose down && docker compose -f docker-compose.cluster.yml up -d
```

```bash
kt() { docker exec -i kafka-1 /opt/kafka/bin/"$@"; }
```

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --create --topic lab.ha --partitions 3 --replication-factor 3 --config min.insync.replicas=2
```

```bash
kt kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic lab.ha
```

Note the leaders and `Isr: 1,2,3`. Now kill a broker:

```bash
docker stop kafka-2
```

Describe again: partitions led by broker 2 got a **new leader**, and the ISR shrank to 2. Produce with `acks=all`:

```bash
kt kafka-console-producer.sh --bootstrap-server localhost:9092 --topic lab.ha --producer-property acks=all
```

It still works (2 ISR ≥ min.insync 2). Now stop `kafka-3` too and try again: with only 1 ISR the producer gets **`NOT_ENOUGH_REPLICAS`**. With `--producer-property acks=1` it succeeds, at the risk of losing data. Restart the brokers (`docker start kafka-2 kafka-3`) and watch the ISR grow back to 3.

**Lesson:** RF=3 + min.insync=2 + acks=all survives one broker failure with no data loss. Run the app on the cluster with `KAFKA_BROKERS=localhost:9092,localhost:9094,localhost:9096` and `REPLICATION_FACTOR=3 npm run topics`.

### Lab 15: explore everything in Kafka UI

At http://localhost:8080: **Topics**, then `orders.created`, then **Messages** (filter by key, see headers and partition/offset), **Consumers** (open `payment-service`: members, assignment, lag), **Settings** of `product.stock` (`cleanup.policy=compact`). In the UI, reset a group's offsets and produce a test message. **Lesson:** the UI is the friendliest way to debug, but know the CLI for servers without a UI.

### Lab 16: test the frontend integrations without a browser

```bash
curl -N http://localhost:4001/events
```

Leave it running and place an order in the UI: JSON lines appear live. That's SSE.

```bash
curl -s -XPOST localhost:3000/api/track -H 'content-type: application/json' -d '{"activity":"PRODUCT_CLICK","userId":"me","path":"/","productId":"p-300"}'
```

```bash
kt kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic user.activity --from-beginning --property print.key=true --timeout-ms 5000
```

**Expect:** the route returns `{"ok":true,"partition":N,"offset":"M"}` and the event appears in the topic, keyed by `me`. Send an invalid body: you get `400 invalid event`. **Lesson:** Next.js server produces; the browser only speaks HTTP.

### Manual test checklist (all verified while building this project)

| # | Test | Expected result |
|---|---|---|
| 1 | Order 2 × Keyboard | CREATED → PAYMENT_SUCCESS → INVENTORY_RESERVED → COMPLETED; stock −2 |
| 2 | Order 2 × Gaming Laptop ($2998) | PAYMENT_FAILED "Card declined" |
| 3 | Order 6 × Headphones (stock 5) | OUT_OF_STOCK "refund issued (saga compensation)" |
| 4 | Invalid POST body | HTTP 400, nothing produced |
| 5 | Failure rate 0.9 | Orders in DLQ with headers; replay completes them |
| 6 | Poison pill | DLQ, no partition blocking |
| 7 | 2 payment instances | Partitions split 3/3; rebalance on stop |
| 8 | Restart inventory | Stock restored from compacted topic |
| 9 | `/api/track` | Event in `user.activity`, counted on the dashboard |
| 10 | Lag | 0 for all groups when idle |

<div class="pagebreak"></div>
