# 19. Kafka in system design interviews

### How to bring Kafka into a design (a 5-step script)

1. **Name the events** (past tense facts): `RideRequested`, `LocationUpdated`, `PaymentCaptured`.
2. **Choose topics and keys**: one topic per event type (or per aggregate); key = the entity whose order matters.
3. **Estimate**: events/s at peak × size gives MB/s, which gives the partition count. Retention × RF gives storage.
4. **Name the consumers** and their groups; say which need ordering, which are idempotent, and what guarantee each needs.
5. **Cover failure**: replication (RF=3, min.insync=2, acks=all), DLQ, replay, lag monitoring, multi-AZ.

### Patterns you should be able to draw

| Pattern | One-line description | ShopStream |
|---|---|---|
| **Pub/Sub fan-out** | One event, many independent consumer groups | `order.status` → notification, order views |
| **Competing consumers** | One group, N workers share partitions | payment-service × N |
| **Saga (choreography)** | Distributed transaction as a chain of local steps + compensations | Order → Payment → Inventory → (refund) |
| **Saga (orchestration)** | A central orchestrator sends commands and listens for replies | (alternative design) |
| **Transactional outbox** | DB write + event in one local transaction, relayed by CDC | Extension 1 |
| **CQRS** | Separate write model and read model, synced by events | order-service read model |
| **Event sourcing** | State = fold over the event log | Order view rebuilt from log |
| **CDC** | Stream DB changes into Kafka (Debezium) | Search/cache sync |
| **Log compaction as KV store** | Latest value per key, rebuild state on start | `product.stock` |
| **Async request-reply** | 202 + id + status channel | `POST /orders` + SSE |
| **DLQ / retry topics** | Isolate failures without blocking | `orders.created.dlq` |
| **Lambda / Kappa architecture** | Batch + stream / stream-only with replay | Analytics |

### Mini case studies (practise on paper)

**1. Ride-hailing location tracking.** 1 M drivers send GPS every 4 s, which is 250k events/s. Topic `driver.locations`, key = `driverId` (per-driver order), around 100+ partitions, short retention (hours), `acks=1` (a lost point doesn't matter), lz4. Consumers: a matching service (geo index), an ETA service, an analytics sink to S3 via Connect. The rider's app gets updates over WebSocket from a location gateway, not from Kafka directly.

**2. Notification system.** `notification.requested` (key = userId). A router service applies user preferences and writes to `notification.email`, `.sms`, `.push`. Each channel has its own worker group, retries with backoff, and a DLQ per channel. Idempotency key = notificationId, so a user is never notified twice. Rate limiting per provider.

**3. Payments ledger.** Exactly-once matters. Use the outbox from the payments DB, idempotent consumers keyed by `paymentId`, RF=3, `min.insync.replicas=2`, `acks=all`, `unclean.leader.election=false`, compacted `account.balance` for current balances plus an infinite-retention `ledger.entries` topic for audit.

**4. Real-time analytics (views/likes counter).** `video.viewed` (key = videoId), Flink/Kafka Streams with 1-minute tumbling windows, sink to Cassandra/Redis. For a hot video (celebrity) key, aggregate locally first, or salt the key and merge.

### Interview one-liners

* "Kafka guarantees ordering **per partition**, so I key by `orderId`."
* "Consumers are **idempotent** because delivery is at-least-once."
* "Partition count = max(throughput needs, consumer parallelism), planned for growth, because adding partitions remaps keys."
* "I'd monitor **consumer lag** and under-replicated partitions."
* "To avoid the dual-write problem I'd use a **transactional outbox** with Debezium."
* "For non-blocking retries: **retry topics** + a **DLQ**, accepting loss of ordering for retried events."

<div class="pagebreak"></div>

# 20. Best practices and common pitfalls

### Do

* `acks=all` + idempotence for business data; RF=3; `min.insync.replicas=2`.
* Key by the entity whose ordering matters; review key skew.
* Make every consumer **idempotent**; commit **after** processing.
* Create a producer **once** per process; close clients on shutdown.
* Add `eventId`, `version`, `occurredAt` and a correlation id to every event; use a Schema Registry in teams.
* Disable `auto.create.topics.enable`; manage topics as code (Terraform, scripts, GitOps).
* Monitor lag, under-replicated partitions, DLQ size; alert on trends.
* Use a DLQ with diagnostic headers; build a replay tool.
* Use cooperative rebalancing / static membership (or the KIP-848 protocol) for smooth deploys.
* Size partitions for the future; test with the perf tools.

### Don't

* Don't use Kafka for synchronous request/response or as your only queryable database.
* Don't create a topic per user or per entity (millions of topics). Use keys.
* Don't put huge payloads (MBs) in messages; the default max is about 1 MB. Store blobs in S3 and send a reference (claim-check pattern).
* Don't block a partition retrying a poison message forever.
* Don't do long work without heartbeats / beyond `max.poll.interval.ms`.
* Don't rely on ordering across partitions or across topics (see `pendingStatus` in order-service).
* Don't expose brokers to browsers or the public internet; don't run PLAINTEXT in production.
* Don't decrease partitions (you can't), and don't increase them casually for keyed topics.
* Don't treat in-memory state as durable (Lab 7, the analytics counters).

<div class="pagebreak"></div>

# 21. CLI cheat sheet

```bash
# helper
kt() { docker exec -i kafka /opt/kafka/bin/"$@"; }
BS="--bootstrap-server localhost:9092"     # (type it out in zsh; shown here for brevity)

# topics
kt kafka-topics.sh $BS --list
kt kafka-topics.sh $BS --create --topic t --partitions 3 --replication-factor 1
kt kafka-topics.sh $BS --describe --topic t
kt kafka-topics.sh $BS --alter --topic t --partitions 6
kt kafka-topics.sh $BS --delete --topic t
kt kafka-configs.sh $BS --entity-type topics --entity-name t --describe
kt kafka-configs.sh $BS --entity-type topics --entity-name t --alter --add-config retention.ms=86400000

# produce
kt kafka-console-producer.sh $BS --topic t
kt kafka-console-producer.sh $BS --topic t --property parse.key=true --property key.separator=:
kt kafka-console-producer.sh $BS --topic t --producer-property acks=all

# consume
kt kafka-console-consumer.sh $BS --topic t --from-beginning
kt kafka-console-consumer.sh $BS --topic t --group g --property print.key=true \
   --property print.partition=true --property print.offset=true --property print.headers=true
kt kafka-console-consumer.sh $BS --topic t --partition 0 --offset 42
kt kafka-console-consumer.sh $BS --topic t --isolation-level read_committed

# offsets & groups
kt kafka-get-offsets.sh $BS --topic t                 # latest
kt kafka-get-offsets.sh $BS --topic t --time -2       # earliest
kt kafka-consumer-groups.sh $BS --list
kt kafka-consumer-groups.sh $BS --describe --group g  # CURRENT-OFFSET, LOG-END-OFFSET, LAG
kt kafka-consumer-groups.sh $BS --group g --topic t --reset-offsets --to-earliest --execute
kt kafka-consumer-groups.sh $BS --group g --topic t --reset-offsets --shift-by -10 --execute
kt kafka-consumer-groups.sh $BS --delete --group g

# cluster
kt kafka-metadata-quorum.sh $BS describe --status
kt kafka-broker-api-versions.sh $BS
kt kafka-leader-election.sh $BS --election-type preferred --all-topic-partitions
kt kafka-dump-log.sh --files /var/lib/kafka/data/t-0/00000000000000000000.log --print-data-log

# performance
kt kafka-producer-perf-test.sh --topic t --num-records 100000 --record-size 500 --throughput -1 \
   --producer-props bootstrap.servers=localhost:9092 acks=all linger.ms=10 compression.type=lz4
kt kafka-consumer-perf-test.sh $BS --topic t --messages 100000

# project scripts (backend/)
npm run topics | npm run all | npm run payment | COUNT=100 npm run load | npm run replay-dlq
```

<div class="pagebreak"></div>

# 22. Final exam: test your complete Kafka knowledge

**Rules:** no notes. Write your answers down, then check them against Chapter 23. Scoring: Section A 1 point each, B 2 points, C 3 points, D 5 points (60 questions, 130 points). **≥ 105: production-ready. 78–104: solid, review weak areas. < 78: redo the labs.**

## Section A: Fundamentals (multiple choice, 1 point each)

**A1.** What happens to a message in Kafka after a consumer reads it?
(a) It's deleted (b) It's moved to an archive topic (c) It stays until retention/compaction removes it (d) It's deleted once all groups have read it

**A2.** Kafka guarantees message ordering:
(a) Across the whole topic (b) Within a partition (c) Across all topics of a cluster (d) Never

**A3.** Which decides the partition of a record with a non-null key under the default partitioner?
(a) Round robin (b) murmur2(key) % numPartitions (c) The broker with least load (d) The timestamp

**A4.** A topic has 4 partitions. A consumer group has 6 consumers. How many consumers receive data?
(a) 6 (b) 4 (c) 2 (d) 1

**A5.** Where are committed consumer-group offsets stored (modern Kafka)?
(a) ZooKeeper (b) The consumer's disk (c) `__consumer_offsets` topic (d) `__cluster_metadata`

**A6.** What replaced ZooKeeper in Kafka?
(a) etcd (b) KRaft (c) Consul (d) Raft in ZooKeeper

**A7.** Which producer `acks` value gives the strongest durability?
(a) 0 (b) 1 (c) all (d) leader

**A8.** What does ISR stand for?
(a) Internal Sync Registry (b) In-Sync Replicas (c) Indexed Segment Range (d) Instant Sync Request

**A9.** `cleanup.policy=compact` keeps:
(a) The first value per key (b) At least the latest value per key (c) Only records younger than 7 days (d) Only tombstones

**A10.** A tombstone is:
(a) A deleted topic (b) A record with a null value used to delete a key in a compacted topic (c) A dead consumer (d) A corrupted segment

**A11.** Which consumer setting decides where a *new* group starts reading?
(a) `auto.offset.reset` (b) `enable.auto.commit` (c) `isolation.level` (d) `fetch.min.bytes`

**A12.** Consumer lag is:
(a) Network latency (b) Log-end offset minus committed offset (c) Time since last rebalance (d) Producer retries

**A13.** Which tool streams database changes into Kafka by reading the DB transaction log?
(a) MirrorMaker (b) Debezium (c) ksqlDB (d) Schema Registry

**A14.** Two consumer groups subscribe to the same topic. Each message is delivered to:
(a) One group only (b) Each group once (c) Every consumer in both groups (d) Random

**A15.** The default retention for a topic (`log.retention.hours`) is:
(a) 24 h (b) 72 h (c) 168 h (7 days) (d) Forever

**A16.** Which can you NOT do to an existing topic?
(a) Increase partitions (b) Decrease partitions (c) Change retention (d) Change cleanup policy

**A17.** In KafkaJS, `fromBeginning: true` is equivalent to:
(a) `auto.offset.reset=earliest` (b) Reset offsets of an existing group to 0 (c) `isolation.level=read_committed` (d) Disable commits

**A18.** Which isolation level hides records from aborted transactions?
(a) read_uncommitted (b) read_committed (c) serializable (d) snapshot

**A19.** Which compression is NOT supported by Kafka?
(a) lz4 (b) zstd (c) snappy (d) brotli

**A20.** Kafka's high performance comes mainly from:
(a) Random-access B-trees (b) Sequential I/O, page cache, zero-copy, batching (c) Storing data in RAM only (d) Using UDP

## Section B: Concepts (short answer, 2 points each)

**B1.** Explain the difference between a topic, a partition and an offset in one or two sentences each.

**B2.** Why are partitions called the "unit of parallelism"?

**B3.** What problem does the idempotent producer solve, and how (PID + sequence numbers)?

**B4.** What is the difference between eager and cooperative rebalancing?

**B5.** What is static membership and when is it useful?

**B6.** Explain `max.poll.interval.ms` and what happens when processing exceeds it.

**B7.** Describe at-most-once, at-least-once and exactly-once, and how commit timing creates each.

**B8.** Why must the committed offset be `lastProcessedOffset + 1`?

**B9.** What is the high watermark and why can't consumers read beyond it?

**B10.** What does `min.insync.replicas=2` do together with `acks=all`, on a topic with RF=3?

**B11.** Why do advertised listeners exist? Give the Docker example.

**B12.** What is a dead letter queue and why do we need one in Kafka specifically (think head-of-line blocking)?

**B13.** Why does adding partitions to a keyed topic break ordering guarantees?

**B14.** What does the Schema Registry do, and what does BACKWARD compatibility allow?

**B15.** What is the difference between a KStream and a KTable?

**B16.** Why does the browser never connect to Kafka directly? Name two ways a frontend sends to and receives from Kafka.

**B17.** What does `linger.ms` trade off?

**B18.** Why are consumer offsets for transactional topics sometimes "skipping" numbers?

**B19.** What is a hot partition and how can you fix it?

**B20.** When would you choose RabbitMQ or SQS instead of Kafka?

## Section C: ShopStream project questions (3 points each)

**C1.** Why does order-service return `202 Accepted` instead of `200 OK` with the final order status?

**C2.** Why is the key of `orders.created` the `orderId`? What would break if it were `null`?

**C3.** Payment-service instances share the group id `payment-service`, but order-service uses `order-view-<random>`. Explain why each choice is correct.

**C4.** In payment-service, why is `autoCommit: false`, and why is the commit placed **after** producing `payments.processed`?

**C5.** A card is declined. Why is that **not** sent to the DLQ?

**C6.** Explain exactly what inventory-service's transaction makes atomic, and what happens if the process crashes after `tx.send` but before `tx.commit()`.

**C7.** Why does inventory-service read `product.stock` from the beginning at startup, and why is that topic compacted?

**C8.** Why did the first version of `loadCompactedTopic` hang forever, and how was it fixed?

**C9.** Why does `order-service` keep a `pendingStatus` buffer?

**C10.** Why does the Next.js `/api/track` route use `acks: 1` while orders use `acks: -1`?

**C11.** Why is the Next.js Kafka producer cached on `globalThis`, and why does the route set `runtime = 'nodejs'`?

**C12.** After `--reset-offsets --to-earliest` on `payment-service`, customers get charged twice. Why, and how would you fix it permanently?

**C13.** What does `partitionsConsumedConcurrently: 3` change, and does it break ordering?

**C14.** The dashboard shows lag growing on `payment-service` during a sale. List three actions, in order of preference.

**C15.** notification-service consumes `order.status` and also produces to it. How does it avoid an infinite loop?

## Section D: System design scenarios (5 points each)

**D1.** Design the event flow for a food-delivery app (order placed → restaurant accepts → courier assigned → delivered). Topics, keys, partitions, consumers, failure handling.

**D2.** Your company has 30 microservices calling each other with REST and frequent cascading failures. Make the case for Kafka to your CTO: what changes, what new problems appear, and how you'd migrate step by step.

**D3.** Design an audit log for a bank that must never lose an event and must be replayable for 7 years. Cover configs, storage costs, and security.

**D4.** A product search page must reflect price changes from the Postgres catalog within 2 seconds. Design it with Kafka.

**D5.** A consumer group rebalances every few minutes in production, and lag spikes each time. List the likely causes and fixes.

<div class="pagebreak"></div>

# 23. Answer key

### Section A

| Q | A | Q | A | Q | A | Q | A |
|---|---|---|---|---|---|---|---|
| A1 | c | A6 | b | A11 | a | A16 | b |
| A2 | b | A7 | c | A12 | b | A17 | a |
| A3 | b | A8 | b | A13 | b | A18 | b |
| A4 | b | A9 | b | A14 | b | A19 | d |
| A5 | c | A10 | b | A15 | c | A20 | b |

A17 note: `fromBeginning` only matters for a group **with no committed offsets**. It does not reset an existing group.

### Section B (key points expected)

**B1.** Topic = named stream/category of events. Partition = ordered, append-only shard of a topic, stored on brokers; ordering is guaranteed inside it. Offset = sequential id of a record within a partition, also used as a consumer's position.

**B2.** Within a group each partition goes to one consumer, so max parallel consumers = number of partitions; partitions also spread writes across brokers and disks.

**B3.** Duplicates caused by producer retries (the write succeeded but the ack was lost). The broker tracks producer id + per-partition sequence number and discards a batch it has already written. It also keeps order during retries.

**B4.** Eager: every member revokes all partitions, then gets new ones (stop the world). Cooperative (incremental): only partitions that need to move are revoked; others keep processing.

**B5.** `group.instance.id` gives a consumer a stable identity; if it restarts within `session.timeout.ms` it gets the same partitions with no rebalance. Useful for rolling deploys and Kubernetes pods.

**B6.** The max allowed time between two polls. Exceed it and the consumer is considered stuck: it leaves the group, a rebalance happens, its uncommitted messages are reprocessed by another consumer, and its own later commit fails. Fixes: smaller `max.poll.records`, faster processing, a larger interval, async hand-off.

**B7.** At-most-once: commit before processing (a crash loses messages). At-least-once: process, then commit (a crash means redelivery and duplicates). Exactly-once: transactions (output + offsets atomic, read_committed) or at-least-once + idempotent processing.

**B8.** The committed offset means "the next record to read". Committing the last processed offset would make the consumer re-read that record after restart.

**B9.** The offset up to which all ISR replicas have the data. Reading beyond it could expose records that disappear if the leader fails before replication.

**B10.** A write succeeds only when at least 2 replicas (leader + 1 follower) have it. One broker can fail with no data loss and writes keep working; with 2 brokers down, producers get NOT_ENOUGH_REPLICAS (consistency over availability).

**B11.** Clients connect to the bootstrap server, then use the addresses the broker *advertises* in metadata. Containers reach the broker as `kafka:19092`, the host as `localhost:9092`, so you need two listeners advertising different addresses.

**B12.** A topic where messages that can't be processed are parked (with error headers) so the consumer can commit and continue. Kafka processes a partition in order, so one failing message retried forever blocks everything behind it (head-of-line blocking) and lag grows.

**B13.** Partition = hash(key) % N. Changing N sends the same key to a different partition, so old and new events for one key sit in different partitions with no ordering between them.

**B14.** It stores versioned schemas, gives each an id (put in each message), and enforces compatibility rules on new versions. BACKWARD: new schema can read old data, so you can delete fields and add optional fields (with defaults); upgrade consumers first.

**B15.** KStream = unbounded sequence of independent events (inserts). KTable = changelog interpreted as latest value per key (upserts); backed by a compacted topic.

**B16.** Browsers have no raw TCP sockets, and brokers and credentials must not be public. Send: REST API or a Next.js Route Handler / Server Action (BFF) that produces. Receive: a server consumer that pushes via SSE or WebSocket, or REST polling of a read model.

**B17.** Latency vs. throughput: waiting longer fills bigger batches (better compression, fewer requests) but adds up to `linger.ms` of delay.

**B18.** Transactions write commit/abort **control records** (markers) that occupy offsets but are never delivered to consumers.

**B19.** One partition receiving a big share of traffic because of key skew (a celebrity user). Fixes: a better key, salting/sub-keys when strict order isn't needed, pre-aggregation, a custom partitioner, splitting the heavy tenant into its own topic.

**B20.** Simple task queues with low volume, per-message acks/priorities/delays/complex routing (RabbitMQ), or zero-ops managed queues on AWS (SQS), when replay, high throughput and multi-consumer fan-out are not needed.

### Section C

**C1.** Processing (payment, inventory, email) is asynchronous and may take seconds. The API only guarantees the order is durably recorded in Kafka. 202 + orderId + an SSE stream/status endpoint is the async request-reply pattern; it keeps checkout fast and resilient even if payment is down.

**C2.** All events of one order hash to the same partition, so they are processed in order by a single consumer. With `null` keys, events are spread by the sticky partitioner; two events of one order could be handled out of order or in parallel by different instances.

**C3.** Payment is a work queue: each order must be charged by exactly **one** instance, so instances share the group. Each order-service instance needs **every** event to build its own full read model and serve its own SSE clients (broadcast), so each needs its own group.

**C4.** With auto-commit, an offset could be committed before the charge and outputs are done; a crash would then lose the payment (at-most-once). Committing after producing the results means a crash leads to redelivery and reprocessing (at-least-once), and the eventId check handles duplicates.

**C5.** It's a valid **business outcome**, not a processing failure. It's published as `PaymentProcessed{status: FAILED}` + `PAYMENT_FAILED` so downstream services (email, analytics) react. The DLQ is for messages that *can't be processed*.

**C6.** Writes to `inventory.reserved`, `product.stock`, `order.status` **and** the consumer offset for `payments.processed`, all or nothing. A crash before commit means the transaction is aborted (on restart the same `transactionalId` fences and aborts it, or the timeout does). read_committed consumers never see the partial writes, the offset wasn't committed, so the payment event is re-processed: exactly-once effect.

**C7.** To rebuild its in-memory stock levels after a restart without a database. Compaction keeps the latest stock value per productId, so the topic stays small and acts as a durable key-value table (like a KTable changelog).

**C8.** It waited for `lastMessageOffset + 1 == highWatermark`, but the topic is written transactionally, so the last offset is a commit marker that's never delivered. Fixed by listening to `END_BATCH_PROCESS` and treating `offsetLag === '0'` (computed including control records) as caught up.

**C9.** It consumes two different topics (`orders.created`, `order.status`). Kafka orders records only within one partition of one topic, so a status event can arrive before its OrderCreated event. It's buffered and applied once the order exists.

**C10.** Clickstream is high volume and a lost click is acceptable, so it optimizes latency and throughput. Orders are business-critical, so it waits for all in-sync replicas.

**C11.** One connection per server process, reused across requests, and protected from hot-reload duplication in dev. KafkaJS needs Node's `net`/`tls` modules, which the Edge runtime doesn't provide.

**C12.** The group re-reads all old orders; the dedupe set (`processedEventIds`) was in memory and lost on restart. Fix: store processed eventIds (or the payment itself, with a unique constraint on orderId) in a durable DB, in the same DB transaction as the payment record; also use the payment provider's idempotency keys.

**C13.** One instance processes up to 3 partitions in parallel (still one message at a time **per partition**), so per-partition ordering is preserved.

**C14.** (1) Scale out payment-service instances, up to the partition count (6). (2) Speed up processing: batching, async I/O, a lower `PAYMENT_DELAY_MS` equivalent, tuning fetch. (3) If more parallelism is needed than partitions, add partitions (understanding the key-remapping impact), or for strictly temporary spikes, accept the lag since Kafka buffers durably.

**C15.** It ignores events whose `source` is `notification-service`, and it only produces `COMPLETED` in reaction to `INVENTORY_RESERVED`, never in reaction to its own output.

### Section D (what a strong answer contains)

**D1.** Topics `orders.placed`, `restaurant.order-accepted/rejected`, `courier.assigned`, `courier.location` (key courierId, high volume, acks=1, short retention), `order.delivered`, `order.status`. Key = orderId for order events. Partitions sized from peak QPS (e.g. 12–24). Consumers: restaurant service, dispatch/courier matching, ETA, notification, analytics. A saga with compensations (restaurant rejects: refund; no courier: retry/escalate). Idempotent consumers, DLQ per service, outbox from each DB, live tracking via WebSocket gateway, lag and DLQ monitoring.

**D2.** Benefits: decoupling, buffering, no cascading failures, replay, easy new consumers. New problems: eventual consistency, duplicate handling, schema governance, ops cost, harder debugging (needs tracing with correlation ids). Migration: start with one high-value async flow (e.g. notifications) using the outbox; strangler pattern; add Schema Registry and topic conventions; managed Kafka to cut ops; keep synchronous calls where an immediate answer is required.

**D3.** RF=3 across 3 AZs, `min.insync.replicas=2`, `acks=all`, idempotent producer, `unclean.leader.election.enable=false`, `retention.ms=-1` with **tiered storage** to S3 (cheap long retention) or sink to an immutable object store via Connect. Storage: daily volume × 365 × 7 × RF (local only for recent data). Security: TLS, SASL/SCRAM or mTLS, ACLs, encryption at rest, separate admin credentials, audit of ACL changes. Schema Registry with FULL compatibility, key = accountId, regular restore/replay drills.

**D4.** Debezium Postgres connector (CDC on the WAL) to `catalog.products` (key productId, compacted), then a consumer or Kafka Connect Elasticsearch sink upserts documents (idempotent by productId). Latency typically sub-second. Handle deletes via tombstones; monitor connector lag; on reindex, replay from the compacted topic.

**D5.** Causes: processing longer than `max.poll.interval.ms`; heavy GC or blocking the event loop so heartbeats stop; `session.timeout.ms` too low; frequent deploys/autoscaling without static membership; eager assignor; network blips; consumers subscribing with different topic lists. Fixes: lower `max.poll.records` / move work async, tune the timeouts, cooperative-sticky assignor or the KIP-848 protocol, static membership (`group.instance.id`), graceful shutdown, check for pods crash-looping, monitor rebalance rate.

---

*You now know Kafka from the log segment up to the system-design whiteboard. Keep the project running, break it on purpose, and explain each failure out loud. That's how it sticks.*
