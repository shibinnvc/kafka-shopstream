# 5. Producers

### What happens inside `producer.send()`

```
 send(record)
   │
   ├─1─▶ Serializer        key/value -> bytes (JSON.stringify, Avro, Protobuf)
   ├─2─▶ Partitioner       explicit partition? else murmur2(key) % N? else sticky (null key)
   ├─3─▶ RecordAccumulator records are grouped into BATCHES per partition (RAM buffer)
   │         waits up to linger.ms or until batch.size is full
   ├─4─▶ Compression       per batch (lz4 / zstd / snappy / gzip)
   ├─5─▶ Sender thread     sends ProduceRequest to the partition LEADER broker
   │         up to max.in.flight.requests.per.connection unacknowledged requests
   └─6─▶ Broker            appends to the log, replicates to ISR, responds based on acks
            ├─ success -> RecordMetadata {topic, partition, offset}
            └─ retriable error (leader moved, timeout) -> retry until delivery.timeout.ms
```

### The most important producer settings (Java names; KafkaJS equivalents noted)

| Setting | Default (Kafka 3.x/4.x Java) | What it does | Guidance |
|---------|-----------------|--------------|----------|
| `acks` | `all` | `0` = don't wait, `1` = leader persisted, `all`/`-1` = all ISR persisted | `all` for business data, `1` for metrics/clicks |
| `enable.idempotence` | `true` | Broker de-duplicates retries using producer id + sequence number | Keep it on |
| `retries` | MAX_INT | Retries for retriable errors | Bounded by `delivery.timeout.ms` |
| `delivery.timeout.ms` | 120000 | Total time to deliver a record (including retries) | Upper bound of send latency |
| `max.in.flight.requests.per.connection` | 5 | Parallel unacked requests | With idempotence, ≤ 5 still keeps ordering |
| `linger.ms` | 5 (Kafka 4.0+; 0 before) | Wait to fill a batch | 5–50 ms gives much better throughput |
| `batch.size` | 16384 bytes | Max batch per partition | 64–256 KB for high throughput |
| `compression.type` | none | gzip, snappy, lz4, zstd | `lz4` or `zstd` in production |
| `buffer.memory` | 32 MB | Producer RAM for un-sent batches | `send()` blocks up to `max.block.ms` when full |
| `partitioner` | built-in | murmur2 on key, sticky for null key | Keep it unless you have a strong reason |
| `transactional.id` | null | Enables transactions (Ch. 7) | Stable per producer instance |

### acks in practice

| acks | Latency | Data-loss risk | Used in ShopStream for |
|------|---------|----------------|------------------------|
| `0` | Lowest | High: you never know if it arrived | Not used |
| `1` | Low | Leader dies before followers copy, so the record is lost | `user.activity` clickstream from Next.js |
| `all` (`-1`) + `min.insync.replicas=2` | Higher | None while ≥ 2 replicas are alive | `orders.created`, `payments.processed`, … |

### Idempotent producer: no duplicates from retries

Without idempotence, if the broker writes a batch but the acknowledgement is lost, the producer retries and the batch is **written twice**. With idempotence, each producer gets a **Producer ID (PID)** and every batch a **sequence number** per partition. The broker drops a batch whose sequence it has already seen. Idempotence also keeps ordering intact during retries.

**Scope:** idempotence de-duplicates *producer retries within one producer session*. It does **not** stop your *application* from calling `send()` twice for the same business event. For that you need idempotent consumers, or transactions.

### Partitioning and ordering

* **Same key, same partition, ordered.** ShopStream uses `key = orderId`, so `OrderCreated`, `PaymentSuccess`, `InventoryReserved` for one order are ordered within each topic.
* **Hot partitions**: if one key dominates (a celebrity user, a single huge tenant), its partition becomes the bottleneck. Fixes: a more granular key, adding a random suffix ("salting") when ordering isn't needed, or a custom partitioner.
* Changing the number of partitions changes `hash(key) % N`, so the same key may land elsewhere afterwards.

### Producer code in this project (KafkaJS)

`backend/src/shared/kafka.ts`:

```ts
const producer = kafka.producer({
  createPartitioner: Partitioners.DefaultPartitioner, // murmur2, Java-compatible
  idempotent: true,
  maxInFlightRequests: 1,          // KafkaJS needs 1 for idempotence
  allowAutoTopicCreation: false,
});
await producer.connect();          // connect ONCE at startup, reuse for every request
```

`backend/src/order-service/index.ts`:

```ts
const [meta] = await producer.send({
  topic: 'orders.created',
  acks: -1,                                     // all in-sync replicas
  messages: [{
    key: orderId,                               // ordering per order
    value: JSON.stringify(event),               // serialization = JSON
    headers: { eventType: 'OrderCreated', correlationId: orderId },
  }],
});
// meta = { topicName, partition, baseOffset }  <- shown in the UI
```

### Spring Boot equivalent (Java, the other "perfect match" for Kafka)

```java
// application.yml: spring.kafka.bootstrap-servers=localhost:9092, producer.acks=all
@Service
class OrderPublisher {
  private final KafkaTemplate<String, OrderCreated> kafka;
  OrderPublisher(KafkaTemplate<String, OrderCreated> kafka) { this.kafka = kafka; }
  CompletableFuture<SendResult<String, OrderCreated>> publish(OrderCreated e) {
    return kafka.send("orders.created", e.orderId(), e);
  }
}
@KafkaListener(topics = "orders.created", groupId = "payment-service", concurrency = "3")
void onOrder(OrderCreated e) { /* charge card */ }
```

Spring Boot is the most common enterprise pairing because the official Kafka client is Java and features land there first. For a React/Next.js developer, **Node.js + TypeScript** keeps one language end to end. Every concept in this guide carries over to Java unchanged.

<div class="pagebreak"></div>

# 6. Consumers and consumer groups

### The poll loop

```
 consumer.subscribe(topics)
 loop forever:
     records = poll()                 # fetch batches from partition leaders
     for record in records: process(record)
     commit offsets                   # "I'm done up to here"
```

KafkaJS hides the loop: you give it `eachMessage` or `eachBatch` and it polls for you.

### Consumer groups: work sharing and fan-out

```
 topic orders.created (6 partitions)

 Group "payment-service"  (work queue: partitions SPLIT between members)
   instance A ◀── P0 P1 P2
   instance B ◀── P3 P4 P5

 Group "analytics-service" (a different group: gets ALL partitions again)
   instance X ◀── P0 P1 P2 P3 P4 P5
```

* **Same group id: instances share partitions** (load balancing, work-queue semantics).
* **Different group ids: each group gets every message** (pub/sub, fan-out).
* **More consumers than partitions**: the extra consumers are idle. Partition count limits parallelism.
* ShopStream shows both: `payment-service` instances share one group id; every `order-service` instance uses a **unique** group id so each one builds a full read model (a broadcast).

### Rebalancing

When a consumer joins, leaves, crashes, or partitions are added, the group **rebalances**: partitions are reassigned.

1. Each consumer sends heartbeats to the **group coordinator** broker.
2. The coordinator picks a **group leader** (one consumer), which computes the assignment with the configured **assignor**.
3. Each member receives its partitions.

| Assignor | Behaviour |
|---|---|
| Range | Per topic, contiguous ranges (default first choice in Java) |
| RoundRobin | Even spread across all subscribed partitions |
| Sticky | Even spread, and keeps previous assignments where possible |
| **CooperativeSticky** | **Incremental** rebalance: only moved partitions stop; others keep consuming |

* **Eager** rebalance ("stop the world"): everyone gives up all partitions, then gets new ones.
* **Cooperative / incremental** rebalance: only the partitions that move are revoked.
* **Static membership** (`group.instance.id`): a restarting pod with the same id gets its partitions back with no rebalance, within `session.timeout.ms`. Great for Kubernetes rolling deploys.
* **New consumer rebalance protocol (KIP-848, GA in Kafka 4.0)**: assignment moves to the broker. It is incremental by design, faster, and avoids the "stop the world" problem. Enabled with `group.protocol=consumer` on Java clients.

**Lab 6** shows a rebalance live: start a second payment-service and watch partitions `[0..5]` split into `[0,1,2]` and `[3,4,5]`.

### Liveness timeouts (common source of "rebalance storms")

| Config | Default | Meaning |
|--------|---------|---------|
| `heartbeat.interval.ms` | 3000 | How often the background thread sends a heartbeat |
| `session.timeout.ms` | 45000 | No heartbeat for this long: member considered dead, rebalance |
| `max.poll.interval.ms` | 300000 | Max time between two `poll()` calls. Processing too slowly gets you kicked out |
| `max.poll.records` | 500 | Records returned per poll. Lower it if processing is slow |

If processing a batch takes longer than `max.poll.interval.ms`, the consumer is removed and its partitions are reassigned. The *same* messages then get processed again by someone else. That's a classic duplicate-processing bug. In KafkaJS, call `heartbeat()` during long work, as payment-service does while retrying.

### Offsets and commits

* The group's progress is stored in the compacted internal topic **`__consumer_offsets`** as `(group, topic, partition) → next offset to read`.
* **The committed offset is the *next* record to read**, so you commit `lastProcessedOffset + 1` (see payment-service).
* **`auto.offset.reset`**: where a group *with no committed offset* starts. `latest` (Java default), `earliest`, or `none` (throw). In KafkaJS: `fromBeginning: true` means earliest.

| Commit style | How | Risk |
|---|---|---|
| **Auto commit** (default) | Background every `auto.commit.interval.ms` (5 s) | Crash after commit but before processing loses messages; crash before commit duplicates them |
| **Manual, after processing** | `commitOffsets` after the work succeeds | **At-least-once**: duplicates possible, never loss |
| **Manual, before processing** | Commit, then process | **At-most-once**: loss possible, never duplicates |
| **In a transaction** | `sendOffsets` + `commit` | **Exactly-once** for Kafka-to-Kafka flows |

### Consumer lag: the number one health metric

```
lag(partition) = log-end-offset − committed-offset
```

* Steady near 0: healthy. **Growing**: consumers are too slow. Add instances (up to the partition count), speed up processing, or add partitions.
* ShopStream's dashboard calculates lag with the Admin API (`fetchOffsets` and `fetchTopicOffsets`), the same thing `kafka-consumer-groups.sh --describe` shows.

### Consumer code in this project (manual commit)

`backend/src/payment-service/index.ts` (simplified):

```ts
const consumer = kafka.consumer({ groupId: 'payment-service', sessionTimeout: 30000 });
await consumer.subscribe({ topic: 'orders.created', fromBeginning: true });
await consumer.run({
  autoCommit: false,
  partitionsConsumedConcurrently: 3,
  eachMessage: async ({ topic, partition, message, heartbeat }) => {
    const order = JSON.parse(message.value!.toString());
    if (processed.has(order.eventId)) return commit();       // idempotency
    await chargeCard(order);                                  // the work
    await producer.send({ topic: 'payments.processed', ... });
    await consumer.commitOffsets([{ topic, partition, offset: (Number(message.offset) + 1).toString() }]);
  },
});
```

<div class="pagebreak"></div>

# 7. Delivery semantics and transactions

| Semantics | Meaning | How |
|-----------|---------|-----|
| **At-most-once** | 0 or 1 time. May lose | Commit before processing; `acks=0` |
| **At-least-once** | 1 or more times. May duplicate | `acks=all`, retries, commit **after** processing |
| **Exactly-once (EOS)** | Effect happens once | Idempotent producer + transactions + `read_committed`, **or** at-least-once + idempotent consumer |

### The practical rule

> **Design for at-least-once delivery and make consumers idempotent.**

Ways to make a consumer idempotent:

* Store processed `eventId`s and skip repeats (payment-service does this in memory; in production use a DB table with a unique constraint, in the **same DB transaction** as the business write).
* Use natural idempotency: `UPSERT`, `SET status='PAID' WHERE id=?`, rather than `balance = balance + 10`.
* Carry a version or sequence number and ignore older versions.

### Kafka transactions: exactly-once for consume → transform → produce

A transaction lets a producer write to **several partitions/topics *and* commit consumer offsets atomically**:

```ts
// backend/src/inventory-service/index.ts
const tx = await txProducer.transaction();
try {
  await tx.send({ topic: 'inventory.reserved', messages: [...] });
  await tx.send({ topic: 'product.stock',      messages: [...] });
  await tx.send({ topic: 'order.status',       messages: [...] });
  await tx.sendOffsets({ consumerGroupId: 'inventory-service',
                         topics: [{ topic, partitions: [{ partition, offset: next }] }] });
  await tx.commit();       // ALL visible at once ...
} catch (e) {
  await tx.abort();        // ... or NONE (and the input message will be re-delivered)
}
```

How it works:

1. The producer registers its **`transactional.id`** with the **transaction coordinator**. It gets a PID and an **epoch**. A restarted instance with the same id bumps the epoch, and the old "zombie" instance is **fenced** (its writes are rejected).
2. Writes go to the partitions as normal, but are marked transactional.
3. On commit, the coordinator writes **commit markers** (control records) into every touched partition.
4. Consumers with **`isolation.level=read_committed`** only see records from committed transactions (aborted ones are filtered out).

> **Gotcha found while building this project:** commit markers **take up offsets**. In `product.stock` you will see offsets jump by 2 (15, 17, 19…). Code that says "I'm done when `lastOffset + 1 == highWatermark`" waits forever on transactional topics. See `loadCompactedTopic` in inventory-service for the fix.

**Limits of EOS:** it covers **Kafka-to-Kafka**. If you also write to a database or call a payment API, Kafka can't roll that back. For those, use the **outbox pattern** and idempotent consumers.

### The transactional outbox pattern (very common interview topic)

Problem: the service must **update its DB *and* publish an event**. If it does both separately, a crash in between leaves them inconsistent (the "dual write" problem).

```
 ┌──────────── one DB transaction ────────────┐
 │ INSERT INTO orders (...)                    │
 │ INSERT INTO outbox (event_type, payload)    │
 └─────────────────────────────────────────────┘
          │
   Debezium (CDC) or a poller reads the outbox ──▶ Kafka topic
```

The event is published **if and only if** the DB transaction committed. Consumers must still be idempotent (the relay is at-least-once). ShopStream keeps state in memory for simplicity. In a real system, order-service would write the order and an outbox row to Postgres.

<div class="pagebreak"></div>

# 8. Error handling: retries, DLQ, poison pills

### Kinds of failure

| Failure | Example | Strategy |
|---|---|---|
| **Transient** | Payment gateway timeout, DB deadlock | Retry with exponential backoff |
| **Permanent / poison pill** | Invalid JSON, schema mismatch, a bug for one input | Don't retry forever; send to the **DLQ** |
| **Business outcome** | Card declined, out of stock | **Not an error**: publish an event (`PAYMENT_FAILED`) |

### The partition-blocking problem

A consumer processes a partition **in order**. If one message keeps failing and you retry forever, **the whole partition stops** (head-of-line blocking) and lag grows. Hence:

1. Retry in place a few times (payment-service: 3 attempts, waiting 400 ms then 800 ms between them).
2. Then **publish to a DLQ** with headers explaining the failure, **commit**, and move on.
3. Alert on DLQ growth (notification-service "pages on-call").
4. After fixing the cause, **replay** the DLQ (`npm run replay-dlq`).

ShopStream DLQ headers:

```
dlq.error               failed after 3 attempts
dlq.original.topic      orders.created
dlq.original.partition  3
dlq.original.offset     118
dlq.failed.by           payment-ab12
dlq.failed.at           2026-12-11T13:33:20Z
```

### Retry topics (non-blocking retries)

For long backoffs (minutes), use tiered retry topics: `orders.retry.1m`, then `orders.retry.10m`, then `orders.dlq`. A retry consumer waits until the scheduled time, then processes. The main partition never blocks. **Trade-off: you lose ordering** for retried messages. Spring Kafka provides this as `@RetryableTopic`.

<div class="pagebreak"></div>
