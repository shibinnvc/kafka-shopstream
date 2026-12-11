<div class="cover" markdown="1">

# Apache Kafka — The Complete Study Guide

## Learn Kafka end-to-end by building **ShopStream**, a real event-driven e-commerce system

**Frontend:** React 19 + Next.js 16 (App Router) · **Backend:** Node.js 24 + TypeScript + Express + KafkaJS microservices · **Kafka:** Apache Kafka 3.9 (KRaft, no ZooKeeper) on Docker. Free and runs locally.

*Edition: December 2026*

</div>

<div class="pagebreak"></div>

## Table of contents

| # | Chapter | What you will be able to do |
|---|---------|------------------------------|
| 0 | How to use this guide (14-day plan) | Follow a study schedule |
| 1 | What Kafka is, and why it exists | Explain Kafka in one minute |
| 2 | When to use Kafka in real projects and system design | Decide *Kafka vs. a queue vs. a REST call* |
| 3 | Core architecture | Draw brokers, topics, partitions, replicas, ISR, controller |
| 4 | Storage internals | Explain segments, retention, compaction, why Kafka is fast |
| 5 | Producers | Tune acks, batching, compression, idempotence, partitioning |
| 6 | Consumers and consumer groups | Explain polling, rebalancing, offsets and lag |
| 7 | Delivery semantics and transactions | Get at-least-once and exactly-once right |
| 8 | Error handling: retries, DLQ, poison pills | Build resilient consumers |
| 9 | Data design: keys, partitions, schemas | Choose partition count, keys and schema strategy |
| 10 | The ecosystem: Connect, Streams, ksqlDB, Flink, CDC | Know which tool fits which job |
| 11 | Security | Configure TLS, SASL and ACLs |
| 12 | Operations, monitoring and tuning | Run Kafka in production |
| 13 | Free and simple ways to run Kafka | Pick a zero-cost setup |
| 14 | **The project: ShopStream architecture and workflow** | Trace an order through every service |
| 15 | **Kafka integration in the backend (Node.js)** | Read and explain every Kafka line in the code |
| 16 | **Kafka integration in the frontend (React + Next.js)** | Explain BFF, Route Handlers and SSE |
| 17 | **Manual setup and configuration (step by step)** | Set Kafka up yourself |
| 18 | **Manual testing labs (16 hands-on labs)** | Test every concept with the CLI and the UI |
| 19 | Kafka in system design interviews | Use patterns: outbox, saga, CQRS, event sourcing |
| 20 | Best practices and common pitfalls | Avoid production incidents |
| 21 | CLI cheat sheet | Find a command quickly |
| 22 | **Final exam: 60 questions** | Test yourself |
| 23 | Answer key | Check your answers |

<div class="pagebreak"></div>

# 0. How to use this guide

The AI already built the frontend and backend code. **You run Kafka by hand.** Each chapter teaches a concept, then points to the project file that uses it and a lab that proves it. Learn it, see it in code, break it on purpose.

### Recommended 14-day plan (about 1.5–2 hours a day)

| Day | Read | Do |
|-----|------|----|
| 1 | Ch. 1–2 | Write in your own words: "Why would ShopStream break without Kafka?" |
| 2 | Ch. 3 | Ch. 17: install Docker, start Kafka **manually**, open Kafka UI |
| 3 | Ch. 4 | Labs 1–3 (console producer/consumer, keys and partitions) |
| 4 | Ch. 5 | Lab 4 (acks and perf test), read `order-service/index.ts` |
| 5 | Ch. 6 | Labs 5–7 (consumer groups, rebalancing, offset reset) |
| 6 | Ch. 7 | Lab 11 (transactions), read `inventory-service/index.ts` |
| 7 | Ch. 8 | Labs 8–10 (lag, DLQ, poison pill, replay) |
| 8 | Ch. 14–16 | Run the full project, place orders, trace them in Kafka UI |
| 9 | Ch. 9 | Lab 12 (compaction), Lab 13 (retention) |
| 10 | Ch. 10–11 | Read up on Kafka Connect and Debezium; sketch a CDC pipeline for ShopStream |
| 11 | Ch. 12 | Lab 14 (3-broker cluster, kill a broker, watch ISR) |
| 12 | Ch. 19 | Design "Uber ride events" and "notification system" with Kafka on paper |
| 13 | Ch. 20–21 | Lab 15–16; extend the project (see "Extension ideas" in Ch. 14) |
| 14 | Ch. 22 | Take the exam **without notes**, then check Ch. 23. Re-read weak chapters |

> **Golden rule:** whenever you read a concept, ask *"where is this in ShopStream?"*. Every important Kafka feature is used somewhere in the project.

### Project folder map

```
kafka-shopstream/
├── kafka/
│   ├── docker-compose.yml          # 1 broker (KRaft) + Kafka UI   <- you start this manually
│   └── docker-compose.cluster.yml  # 3 brokers for replication / failover labs
├── backend/                        # Node.js + TypeScript + Express + KafkaJS
│   └── src/
│       ├── shared/kafka.ts         # client factory, safe producer config
│       ├── shared/topics.ts        # topic names + partition/retention/compaction specs
│       ├── shared/events.ts        # event contracts (schemas)
│       ├── order-service/          # REST API + PRODUCER + read-model CONSUMER + SSE
│       ├── payment-service/        # CONSUMER GROUP worker, manual commit, retry, DLQ
│       ├── inventory-service/      # TRANSACTIONS (exactly-once) + COMPACTED topic state
│       ├── notification-service/   # fan-out consumer, auto commit
│       ├── analytics-service/      # multi-topic consumer, eachBatch, LAG via Admin API
│       └── scripts/                # create-topics, load-test, replay-dlq
├── frontend/                       # Next.js 16 + React 19
│   ├── app/page.tsx                # shop (REST -> order-service; tracking -> /api/track)
│   ├── app/orders/page.tsx         # live order timeline via Server-Sent Events
│   ├── app/dashboard/page.tsx      # stats, consumer lag, DLQ
│   ├── app/api/track/route.ts      # Next.js server PRODUCES to Kafka (BFF pattern)
│   └── lib/kafka-producer.ts       # singleton producer for Next.js
└── docs/                           # this guide (Markdown + PDF)
```

<div class="pagebreak"></div>


# 1. What Kafka is, and why it exists

**Apache Kafka is a distributed, durable, append-only commit log that many applications can write to and read from at the same time, at very high throughput.** LinkedIn created it in 2010 and open-sourced it in 2011. It is now an Apache project used by most of the Fortune 100.

Three ideas make Kafka different from a classic message queue:

1. **It is a log, not a mailbox.** Messages are *not deleted when read*. They stay for a configured retention time (7 days by default) or forever. Any number of independent readers can read the same data, each at its own position.
2. **Consumers track their own position (the offset).** The broker does not track "who got what". It stores an offset per consumer group. That keeps brokers simple and fast, and it lets you **replay** history.
3. **It scales horizontally through partitions.** A topic is split into partitions spread across brokers. More partitions means more parallel producers and consumers.

### The problem Kafka solves: point-to-point spaghetti

Without Kafka, every service calls every other service directly:

```
 Order ──HTTP──▶ Payment ──HTTP──▶ Inventory ──HTTP──▶ Email
   │                                   ▲
   └──────────HTTP────────▶ Analytics ─┘      (N services => up to N² integrations)
```

* If Email is down, Inventory fails, then Payment fails, then the **user's checkout fails**. One failure spreads to every caller.
* To add a new consumer (Fraud detection), you must change the Order service.
* A traffic spike of 10× hits every service at the same time.

With Kafka, each service publishes **facts** ("OrderCreated") and does not care who listens:

```
             ┌──────────────── KAFKA ─────────────────┐
 Order ─────▶│ orders.created  │ payments.processed  │◀───── Payment
             │ order.status    │ inventory.reserved  │◀───── Inventory
             └────────────────────────────────────────┘
                  ▲          ▲            ▲
             Analytics   Notification   Fraud (added later, zero changes elsewhere)
```

* **Decoupling:** producers don't know consumers. Adding Fraud detection needs no change to Order.
* **Buffering:** a spike piles up in Kafka (as *lag*) and consumers catch up at their own pace.
* **Fault tolerance:** if Email is down for an hour, the events wait. Nothing is lost.
* **Replay:** a new Analytics service can process the last 7 days of orders from offset 0.

### Vocabulary in one table

| Term | Meaning | ShopStream example |
|------|---------|--------------------|
| **Event / record / message** | A fact: key, value, headers, timestamp | `OrderCreated {orderId, items, total}` |
| **Topic** | Named stream of events of one kind | `orders.created` |
| **Partition** | Ordered, append-only shard of a topic | `orders.created` has 6 |
| **Offset** | Position of a record inside a partition (0, 1, 2…) | `partition 2, offset 41` |
| **Broker** | One Kafka server | the `kafka` container |
| **Cluster** | Group of brokers | 1 broker (dev) or 3 (cluster lab) |
| **Producer** | App that writes | order-service, Next.js `/api/track` |
| **Consumer** | App that reads | payment-service |
| **Consumer group** | Consumers sharing the work of reading a topic | `payment-service` |
| **Replica / leader / follower** | Copies of a partition; one leads, others copy it | RF=3 in cluster lab |
| **ISR** | In-Sync Replicas: replicas fully caught up with the leader | `Isr: 1,2,3` |
| **Controller** | Broker (or KRaft node) managing metadata and leader election | KRaft controller on node 1 |
| **Lag** | How far a consumer group is behind the end of the log | dashboard "Consumer lag" |

<div class="pagebreak"></div>

# 2. When to use Kafka in real projects and system design

### Choose Kafka when you need one or more of these

| Need | Why Kafka fits | Real-world example |
|------|----------------|--------------------|
| **Many consumers of the same data** (fan-out) | Each consumer group reads independently | Order event read by payment, email, analytics, fraud, search indexer |
| **High throughput** (≥ 10k–millions msgs/s) | Sequential disk I/O, batching, zero-copy, partitions | Clickstream, IoT telemetry, logs, ad impressions |
| **Replay / reprocessing** | Retention-based log; reset offsets | Fix a bug in analytics and recompute the last week |
| **Ordering per entity** | Ordering guaranteed **within a partition**; key = entity id | All events for `order-42` processed in order |
| **Decoupling microservices** (event-driven architecture) | Producers don't know consumers | Saga between Order/Payment/Inventory |
| **Buffer between fast producers and slow consumers** | Durable backlog absorbs spikes | Black Friday traffic |
| **Stream processing / real-time analytics** | Kafka Streams, Flink, ksqlDB | Live dashboards, fraud scoring in < 1 s |
| **Data integration / CDC** | Kafka Connect + Debezium | Stream MySQL changes into Elasticsearch, S3, a warehouse |
| **Event sourcing / audit log** | Immutable, ordered history | Banking ledger, "who changed what" |
| **Log and metrics aggregation** | Central pipeline from thousands of hosts | Logs into Kafka, then into Elasticsearch or S3 |

### Do **not** choose Kafka when

* **You need a synchronous answer** ("is this username free?"). Use a REST/gRPC call.
* **Low volume and simple background jobs** (send 50 emails/day). Use a simple queue (SQS, RabbitMQ, BullMQ on Redis). Kafka has real operational cost.
* **Per-message routing, priorities, delays, or per-message acknowledgement and redelivery** is the core need. RabbitMQ handles these natively. (Kafka 4.x adds *share groups*, "Queues for Kafka", KIP-932, but classic Kafka works per partition, not per message.)
* **Tiny team, no ops capacity, no managed option.** The complexity may not pay off.
* **You want a database.** Kafka can be a source of truth, but you can't query it by arbitrary fields. Materialize it into a DB.

### Kafka vs. alternatives

| | **Kafka** | **RabbitMQ** | **AWS SQS** | **Redis Streams** | **Pulsar** |
|---|---|---|---|---|---|
| Model | Distributed log | Smart broker, queues and exchanges | Managed queue | In-memory log | Log + queue, storage separated |
| Messages after read | Kept (retention) | Deleted on ack | Deleted on ack | Kept (trim) | Kept |
| Replay | Yes | No (except streams) | No | Yes | Yes |
| Throughput | Very high | Medium–high | High (managed) | High (RAM-bound) | Very high |
| Ordering | Per partition | Per queue | FIFO queues only | Per stream | Per partition |
| Routing | By topic/key | Rich (topic, header, fanout) | None | None | Topic based |
| Ops effort | Medium–high | Medium | None | Low | High |
| Best for | Event streaming, pipelines, EDA | Task queues, complex routing | Simple cloud queues | Light streaming | Multi-tenant geo streaming |

### System design decision checklist

Ask these in any design interview or architecture review:

1. **Do several independent systems need the same events?** If yes, Kafka is a strong fit.
2. **Is the volume high or bursty?** If yes, Kafka is a strong fit.
3. **Do we need history or replay?** If yes, Kafka is a strong fit.
4. **Do we need ordering? Per what entity?** That entity's id becomes the partition key.
5. **Can the caller live with an asynchronous result?** If not, use a synchronous call, or async with a status endpoint, SSE or WebSocket.
6. **What delivery guarantee is needed?** At-least-once plus idempotent consumers covers 95% of cases.
7. **Do we have the ops capacity?** If not, use a managed service (Confluent Cloud, Amazon MSK, Aiven, Redpanda Cloud).

### Where Kafka appears in typical system-design problems

| Design problem | Kafka's job |
|---|---|
| E-commerce checkout (this project) | Order → payment → inventory → notification saga; analytics |
| Uber / ride hailing | Driver GPS location stream (key = driverId), trip events, surge pricing stream processing |
| Notification system | `notifications.requested` fanned out to email/SMS/push workers, with retries and DLQ |
| News feed / Twitter timeline | Post events fanned out to timeline builders (fan-out on write) |
| Metrics / logging platform | Agents push to Kafka, then to stream processors, then to time-series DB |
| Payment ledger | Event-sourced, exactly-once transactions, audit |
| Search indexing | CDC from DB through Kafka to Elasticsearch, so the index stays fresh |
| Chat / WhatsApp | Message persistence pipeline, delivery receipts, analytics. Live delivery itself usually goes over WebSockets |
| YouTube view counter | Views into Kafka, aggregated by Flink or Kafka Streams into the counter DB |
| Fraud detection | Transactions stream scored in real time by stream processors |

<div class="pagebreak"></div>

# 3. Core architecture

```
                         KAFKA CLUSTER (KRaft mode)
   ┌───────────────────────────────────────────────────────────────────────┐
   │  Controller quorum (Raft): stores metadata = topics, partitions,       │
   │  leaders, ISR, configs, ACLs  in the __cluster_metadata log            │
   │                                                                       │
   │   Broker 1                 Broker 2                 Broker 3          │
   │  ┌───────────────┐       ┌───────────────┐       ┌───────────────┐    │
   │  │orders.created │       │orders.created │       │orders.created │    │
   │  │ P0 (LEADER)   │──────▶│ P0 (follower) │       │ P0 (follower) │◀┐  │
   │  │ P1 (follower) │◀──────│ P1 (LEADER)   │──────▶│ P1 (follower) │ │  │
   │  │ P2 (follower) │       │ P2 (follower) │◀──────│ P2 (LEADER)   │─┘  │
   │  └───────────────┘       └───────────────┘       └───────────────┘    │
   └───────────────────────────────────────────────────────────────────────┘
        ▲ produce to leader                      ▲ fetch from leader (or nearest
        │                                        │ follower with rack awareness)
   Producers                                  Consumers
```

### Topics and partitions

* A **topic** is a logical name. Physically it is N **partitions**.
* Each partition is an **ordered, immutable, append-only log**. New records get the next **offset**.
* **Ordering is guaranteed only inside one partition**, never across partitions.
* Partitions are the **unit of parallelism**: in one consumer group, **one partition is read by exactly one consumer**. With 6 partitions, at most 6 consumers in a group do useful work; a 7th sits idle.
* You can **increase** partitions later, never decrease. Increasing **changes key-to-partition mapping** (`hash(key) % N`), which breaks per-key ordering for existing keys. Choose carefully up front.

### Records

```
Record = { key: bytes | null, value: bytes | null, headers: [(k, v)], timestamp, (offset assigned by broker) }
```

* **Key** decides the partition (`murmur2(key) % numPartitions`) and is used by compaction.
* **Value** is the payload. Kafka only stores bytes; serialization (JSON/Avro/Protobuf) is up to you.
* **Headers** carry metadata (trace id, event type, DLQ reason) without touching the payload.
* **Null key**: the producer spreads records across partitions with the *sticky partitioner* (it fills a batch for one partition, then switches).

### Brokers and replication

* **Replication factor (RF)**: how many copies of each partition exist. Production standard is **RF = 3**.
* One replica is the **leader**: all writes go to it, and by default all reads too. The others are **followers** that fetch from the leader.
* **ISR (In-Sync Replicas)**: replicas that are caught up within `replica.lag.time.max.ms` (30 s default). Only ISR members can become leader (unless `unclean.leader.election.enable=true`, which can lose data).
* **`min.insync.replicas`** (topic/broker config) together with **`acks=all`** (producer) defines durability. RF=3, min.insync=2, acks=all means a write succeeds only if at least 2 replicas have it. You can lose 1 broker with **no data loss and no downtime**.
* **High watermark (HW)**: the highest offset replicated to all ISR members. Consumers only see records up to the HW, so they never read data that could disappear in a failover.
* **Rack awareness** (`broker.rack`) spreads replicas across availability zones.

### Controller, KRaft and ZooKeeper

* Kafka used to store metadata in **ZooKeeper**, a separate system you had to run.
* **KRaft** (Kafka Raft, KIP-500) moves metadata into Kafka itself: a quorum of **controller** nodes replicates the `__cluster_metadata` log with the Raft consensus algorithm. Production-ready since 3.3. **Kafka 4.0 (2025) removed ZooKeeper entirely.**
* Benefits: one system to run, faster failover, millions of partitions, simpler security.
* Roles (`process.roles`): `broker`, `controller`, or both (combined mode, fine for dev, as in our compose file). In production, use 3 or 5 dedicated controllers.

### Internal topics you will see

| Topic | Purpose |
|-------|---------|
| `__consumer_offsets` | Committed offsets of every consumer group (compacted) |
| `__transaction_state` | Transaction coordinator state |
| `__cluster_metadata` | KRaft metadata log (not visible as a normal topic) |

<div class="pagebreak"></div>

# 4. Storage internals: why Kafka is so fast

### On-disk layout

```
/var/lib/kafka/data/
└── orders.created-0/                       # one directory per partition
    ├── 00000000000000000000.log            # segment: the actual records
    ├── 00000000000000000000.index          # offset  -> byte position (sparse)
    ├── 00000000000000000000.timeindex      # timestamp -> offset
    ├── 00000000000000004821.log            # next segment starts at offset 4821
    ├── ...                                 # the newest one is the ACTIVE segment
    └── leader-epoch-checkpoint
```

* A partition is a series of **segments** (default `segment.bytes` = 1 GB or `segment.ms` = 7 days). Only the **active** segment receives writes.
* Retention and compaction work on **closed segments only**. That's why our `product.stock` topic sets `segment.ms=60000`, so compaction can run quickly in the lab.

### Why it is fast

1. **Sequential I/O**: append-only writes and sequential reads. Even HDDs do 100s of MB/s sequentially.
2. **OS page cache**: Kafka writes to the file system and lets the OS cache it. Fresh data is usually read from RAM.
3. **Zero-copy** (`sendfile`): data goes from page cache to the network socket without being copied into the JVM.
4. **Batching** at every layer: producer batches, compressed record batches stored as-is, consumers fetch batches.
5. **Compression** (gzip, snappy, lz4, zstd) is applied per batch by the producer, stored compressed, and decompressed by the consumer.
6. **Partitioning** spreads load across disks and brokers.

### Retention: deleting old data (`cleanup.policy=delete`, the default)

| Config | Default | Meaning |
|--------|---------|---------|
| `retention.ms` | 604800000 (7 days) | Delete segments older than this |
| `retention.bytes` | -1 (unlimited) | Max size **per partition** before deleting oldest segments |
| `segment.bytes` / `segment.ms` | 1 GB / 7 days | When to roll to a new segment |

Retention happens **per segment**: a segment is deleted when its *newest* record is older than `retention.ms`. Data can therefore live a bit longer than the configured time.

### Log compaction (`cleanup.policy=compact`)

Compaction keeps **at least the latest value for each key** and removes older values. The topic becomes a durable **key-value table**.

```
Before:  off0 p-100=25 | off1 p-200=50 | off2 p-100=23 | off3 p-100=22 | off4 p-200=null (tombstone)
After:   off3 p-100=22 | (p-200 deleted after delete.retention.ms)
```

* Offsets never change; compaction only removes records, leaving gaps.
* A **tombstone** (key with `null` value) means "delete this key". It is kept for `delete.retention.ms` (1 day) so consumers can see the delete.
* Uses: `__consumer_offsets`, CDC "current state" topics, KTable changelogs, config and caches. **ShopStream uses it for `product.stock`**: inventory-service rebuilds its stock from that topic at start-up.
* `cleanup.policy=compact,delete` = compaction **plus** time-based deletion.

### Tiered storage (KIP-405, GA in Kafka 3.9)

Old segments can be moved to object storage (S3, GCS), so brokers keep only recent data on local disk. This gives very cheap long retention.

<div class="pagebreak"></div>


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


# 9. Data design: keys, partitions and schemas

### Choosing the key

| Need | Key | Example |
|---|---|---|
| Order of events per entity | Entity id | `orderId`, `userId`, `accountId`, `deviceId` |
| Compaction ("latest per X") | X | `productId` in `product.stock` |
| No ordering needed, max spread | `null` | Logs, metrics |
| Co-partitioned joins (Kafka Streams) | Same key **and** same partition count in both topics | `customerId` in orders and customers |

### How many partitions?

Rule of thumb:

```
partitions ≥ max( target_throughput / per_partition_producer_throughput,
                  target_throughput / per_partition_consumer_throughput,
                  max consumer instances you will ever want in one group )
```

* One partition typically handles roughly 5–50 MB/s depending on hardware and message size. Measure with `kafka-producer-perf-test.sh` (Lab 4).
* Plan for **2–3 years of growth**, because increasing later breaks key mapping.
* **Not too many**: each partition costs file handles, memory, replication traffic and recovery time. KRaft handles far more partitions than ZooKeeper did, but thousands per *topic* is rarely needed.
* ShopStream: `orders.created` has 6 partitions, enough for up to 6 payment workers.

### Event design

* Name topics `<domain>.<event-in-past-tense>`: `orders.created`, `payments.processed`.
* Include `eventId` (dedupe), `eventType`, `version` (schema evolution), `occurredAt`, and a correlation id (often in headers).
* **Event notification** (thin: "order 42 changed", consumers call back for details) vs. **event-carried state transfer** (fat: the whole order in the event, so consumers need no callback). ShopStream uses the fat style, which removes runtime coupling.
* One topic per event type is simplest. Several related types in one topic (e.g. all `Order*` events) **keeps ordering between them**, at the cost of consumers filtering by type.

### Schemas and the Schema Registry

Kafka stores bytes. If a producer renames `total` to `amount`, every consumer breaks. That's why production systems use a **Schema Registry** (Confluent, Apicurio, AWS Glue):

1. The producer registers the schema (Avro, Protobuf or JSON Schema) and gets a **schema id**.
2. Each message carries `magic byte + schemaId + payload`. Messages stay small, with no field names repeated.
3. The consumer fetches the schema by id and deserializes.
4. The registry **rejects incompatible changes** according to a compatibility mode:

| Mode | Allowed change | Upgrade order |
|---|---|---|
| BACKWARD (default) | Delete fields, add **optional** fields | Consumers first |
| FORWARD | Add fields, delete optional fields | Producers first |
| FULL | Add/delete optional fields only | Any order |
| NONE | Anything | You are on your own |

ShopStream uses TypeScript types plus a `version` field (`shared/events.ts`). Adding a Schema Registry is a good extension exercise.

<div class="pagebreak"></div>

# 10. The ecosystem

| Tool | What it is | Use it for |
|---|---|---|
| **Kafka Connect** | Framework and runtime for **source** (DB → Kafka) and **sink** (Kafka → DB/S3/ES) connectors, configured with JSON, no code | Data integration |
| **Debezium** | Source connectors doing **CDC** (change data capture) by reading DB transaction logs (MySQL binlog, Postgres WAL) | Outbox relay, syncing search indexes and caches |
| **Kafka Streams** | Java library for stream processing inside your app: filter, map, join, windowed aggregations, state stores (backed by compacted changelog topics), exactly-once | Microservice-embedded real-time logic |
| **ksqlDB** | SQL on streams: `CREATE STREAM`, `CREATE TABLE … GROUP BY` | Quick stream analytics without Java |
| **Apache Flink** | Distributed stream processing engine, large state, event-time windows | Large-scale real-time analytics and ETL |
| **MirrorMaker 2** | Replicates topics between clusters (it is built on Connect) | Multi-region, DR, migrations |
| **Schema Registry** | Schema storage and compatibility checks | Data contracts |
| **Kafka REST Proxy** | HTTP API to produce/consume | Clients that can't use the native protocol |
| **Kafka UI** (kafbat) / AKHQ / Conduktor / Redpanda Console | Web UIs | Browse topics, messages, groups, lag |

### Streams vs. tables (the duality)

* A **stream** (KStream) is the history of changes: `p-100=25, p-100=23, p-100=22`.
* A **table** (KTable) is the latest value per key: `p-100=22`.
* Aggregate a stream and you get a table; record every change to a table and you get a stream (its changelog). A **compacted topic is a table stored as a stream.** ShopStream's `product.stock` is exactly this.

### Example: what ShopStream's analytics would look like in ksqlDB

```sql
CREATE STREAM payments (orderId VARCHAR KEY, amount DOUBLE, status VARCHAR)
  WITH (KAFKA_TOPIC='payments.processed', VALUE_FORMAT='JSON');

CREATE TABLE revenue_per_minute AS
  SELECT 'all' AS k, SUM(amount) AS revenue, COUNT(*) AS orders
  FROM payments WINDOW TUMBLING (SIZE 1 MINUTE)
  WHERE status = 'SUCCESS' GROUP BY 'all' EMIT CHANGES;
```

Our `analytics-service` keeps its counters **in memory**. If you restart it, it resumes from its committed offset and the old totals are gone (you'll notice the numbers reset). Kafka Streams and Flink fix exactly this with **fault-tolerant state stores**. That's the main reason those tools exist.

<div class="pagebreak"></div>

# 11. Security

By default (as in our dev setup) Kafka uses **PLAINTEXT**: no encryption, no authentication. **Never use it in production.**

| Layer | Mechanism | Notes |
|---|---|---|
| **Encryption in transit** | TLS (`SSL` / `SASL_SSL` listeners) | Client ↔ broker and broker ↔ broker |
| **Authentication** | **SASL/SCRAM-SHA-512** (username/password stored hashed), **SASL/OAUTHBEARER** (OIDC tokens), **mTLS** (client certificates), SASL/PLAIN (only over TLS), Kerberos (GSSAPI) | Managed clouds usually issue API key + secret over SASL_SSL |
| **Authorization** | **ACLs** (`kafka-acls.sh`): principal + operation (READ/WRITE/CREATE…) + resource (topic/group/cluster) | Least privilege: payment-service may READ `orders.created`, WRITE `payments.processed` |
| **Encryption at rest** | Disk/volume encryption, or client-side field encryption | Kafka has no built-in at-rest encryption |
| **Quotas** | Produce/fetch byte-rate and request quotas per client or user | Stop a noisy neighbour |

KafkaJS client with SASL/SCRAM over TLS (how you would connect to a managed cluster):

```ts
new Kafka({
  clientId: 'payment-service',
  brokers: ['broker-1.example.com:9093'],
  ssl: true,
  sasl: { mechanism: 'scram-sha-512', username: process.env.KAFKA_USER!, password: process.env.KAFKA_PASS! },
});
```

ACL example:

```bash
kafka-acls.sh --bootstrap-server localhost:9092 --add \
  --allow-principal User:payment-service --operation Read --topic orders.created --group payment-service
```

<div class="pagebreak"></div>

# 12. Operations, monitoring and tuning

### Metrics to watch

| Metric | Why |
|---|---|
| **Consumer lag** per group/partition | Consumers falling behind. **Alert on a growing trend**, not a single value |
| `UnderReplicatedPartitions` | > 0 means a replica is behind or a broker is down |
| `UnderMinIsrPartitionCount` / `OfflinePartitionsCount` | Producers with `acks=all` will fail / partitions unavailable |
| `ActiveControllerCount` | Exactly 1 in the cluster |
| Request latency (`TotalTimeMs` produce/fetch) | Broker health |
| Bytes in/out, messages in per sec | Capacity planning |
| Disk usage, network, CPU, page-cache hit ratio | Resources |
| Producer `record-error-rate`, `request-latency-avg` | Client health |
| Rebalance rate | A rebalance storm means timeouts are misconfigured |

Tools: JMX → Prometheus (JMX exporter) → Grafana; Burrow / Kafka Lag Exporter for lag; Kafka UI for exploration; Cruise Control for auto-balancing.

### Common operations

| Task | How |
|---|---|
| Add partitions | `kafka-topics.sh --alter --topic t --partitions 12` (note: key mapping changes) |
| Change topic config | `kafka-configs.sh --alter --entity-type topics --entity-name t --add-config retention.ms=...` |
| Move partitions / add brokers | `kafka-reassign-partitions.sh` (or Cruise Control). New brokers get **no** existing partitions automatically |
| Preferred leader election | `kafka-leader-election.sh --election-type preferred` |
| Rolling restart / upgrade | One broker at a time; wait until under-replicated = 0 before the next |
| Reset a group's offsets | `kafka-consumer-groups.sh --reset-offsets` (group must be stopped) |

### Tuning cheat sheet

| Goal | Producer | Consumer | Topic/broker |
|---|---|---|---|
| **Throughput** | `linger.ms` 10–100, `batch.size` 128 KB+, `compression.type=lz4/zstd` | `fetch.min.bytes` larger, `max.poll.records` larger, batch processing | More partitions |
| **Latency** | `linger.ms=0`, smaller batches | `fetch.max.wait.ms` small | Fast disks, fewer hops |
| **Durability** | `acks=all`, idempotence on | Commit after processing | RF=3, `min.insync.replicas=2`, `unclean.leader.election.enable=false` |
| **Availability** | Retries, `delivery.timeout.ms` | Static membership, cooperative rebalance | RF=3 across racks/AZs |

### Sizing back-of-the-envelope (interview style)

> 1 M orders/day × 2 KB ≈ 2 GB/day. Peak 10× average: 1M/86400 ≈ 12 msg/s on average, 120 msg/s at peak. **Tiny for Kafka.**
> Clickstream: 50 M events/day × 1 KB = 50 GB/day; ×7 days retention ×3 replicas ≈ **1 TB of disk**.

<div class="pagebreak"></div>

# 13. Free and simple ways to run Kafka

| Option | Cost | Effort | Notes |
|---|---|---|---|
| **Docker + `apache/kafka` image (recommended, used here)** | **Free** | 5 min | Official image, KRaft, no ZooKeeper. Works on macOS, Windows, Linux |
| Docker Desktop | Free for personal use, education, small businesses | Easy | Includes `docker compose` |
| **Colima** (macOS) + Docker CLI | Free, open source | Easy | Lightweight Docker runtime. Install compose with `brew install docker-compose` |
| Kafka binaries (Java 17+) | Free | 10 min | `bin/kafka-server-start.sh` directly, no Docker |
| Redpanda (Kafka-API-compatible, single binary) | Free community edition | 2 min | Not Apache Kafka, but the same protocol. Fine for dev |
| Confluent Cloud | Free trial credits for new accounts; pay-as-you-go after | 5 min | Fully managed; check current offer and limits before you rely on it |
| Aiven / Redpanda Cloud / AWS MSK Serverless | Trials or free tiers vary over time | 10 min | Check current pricing pages |

> **Recommendation:** use local Docker (this guide). It's 100% free, works offline, you control every config, and you can break things on purpose. Cloud free tiers change often and some providers have discontinued them, so check the current terms before relying on one.

**Version note:** the compose file pins **Apache Kafka 3.9.1**, the final 3.x release (KRaft, tiered storage GA). The Node client **KafkaJS** is widely used and simple to learn, but it is **no longer actively maintained** and is tested against 3.x. For production Node.js on Kafka 4.x, use **`@confluentinc/kafka-javascript`**, Confluent's official client. It has a KafkaJS-compatible API, so this code ports with small changes. Everything you learn here applies to 4.x, plus 4.x extras: ZooKeeper gone, the KIP-848 consumer protocol, and share groups.

<div class="pagebreak"></div>


# 14. The project: ShopStream architecture and complete workflow

### What ShopStream does

A customer adds products to a cart and places an order. The order is **accepted in milliseconds**. Payment, stock reservation and the confirmation email happen **asynchronously** through Kafka, and the browser shows each step **live**. An operator dashboard shows throughput, partitions, consumer lag and the dead letter queue.

### Architecture

```
┌──────────────────────────── BROWSER (React 19) ─────────────────────────────┐
│  Shop page            Live orders page                 Dashboard page        │
│   │ POST /orders        ▲ EventSource (SSE)              │ GET /stats /lag /dlq│
│   │ sendBeacon /api/track                                │                     │
└───┼──────┬──────────────┼─────────────────────────────────┼────────────────────┘
    │      │              │                                 │
    │      ▼              │                                 │
    │  ┌───────────────── Next.js 16 server (BFF) ──────┐    │
    │  │ app/api/track/route.ts  ──produce──┐           │    │
    │  └────────────────────────────────────┼───────────┘    │
    ▼                                       │                ▼
┌────────────────┐                          │        ┌──────────────────┐
│ order-service  │ :4001                    │        │analytics-service │ :4004
│ REST + SSE     │                          │        │ multi-topic group│
└──┬──────────▲──┘                          │        └────────▲─────────┘
   │produce   │consume (read model)         │                 │consume
   ▼          │                             ▼                 │
╔══════════════════════════════ APACHE KAFKA (KRaft) ═══════════════════════════╗
║ orders.created(6)  payments.processed(3)  inventory.reserved(3)  order.status(3)║
║ orders.created.dlq(1)   user.activity(3)   product.stock(1, COMPACTED)         ║
╚════════════════════════════════════════════════════════════════════════════════╝
   │consume            ▲ produce      │consume        ▲ tx produce   │consume
   ▼                   │              ▼               │              ▼
┌────────────────────────┐   ┌──────────────────────────────┐  ┌──────────────────────┐
│ payment-service (xN)   │   │ inventory-service :4003      │  │ notification-service │
│ group: payment-service │   │ group: inventory-service     │  │ group: notification- │
│ manual commit, retry,  │   │ TRANSACTIONS (exactly-once), │  │ service, auto commit │
│ DLQ, idempotency       │   │ state from compacted topic   │  │ emits COMPLETED      │
└────────────────────────┘   └──────────────────────────────┘  └──────────────────────┘
```

### Topics

| Topic | Partitions | Key | Producer(s) | Consumer group(s) | Special config |
|---|---|---|---|---|---|
| `orders.created` | 6 | orderId | order-service, replay-dlq | payment-service, analytics-service, order-view-* | retention 7 d |
| `payments.processed` | 3 | orderId | payment-service | inventory-service, analytics-service | |
| `inventory.reserved` | 3 | orderId | inventory-service (tx) | (shipping, future) | transactional |
| `order.status` | 3 | orderId | all services | notification-service, order-view-* | |
| `orders.created.dlq` | 1 | orderId | payment-service | analytics-service, dlq-replayer | retention 30 d |
| `user.activity` | 3 | userId | **Next.js server** | analytics-service | retention 1 d, acks=1 |
| `product.stock` | 1 | productId | inventory-service (tx) | inventory-service (at startup) | **cleanup.policy=compact** |

### Happy path: step by step

```
Browser          Next.js       order-svc        KAFKA            payment-svc    inventory-svc   notification
  │ click "Place order"            │               │                  │              │              │
  │──POST /orders─────────────────▶│               │                  │              │              │
  │                                │─produce──────▶│ orders.created   │              │              │
  │                                │─produce──────▶│ order.status=CREATED            │              │
  │◀──202 {orderId,partition,offset}               │                  │              │              │
  │                                │               │──deliver────────▶│ charge card  │              │
  │                                │               │◀─produce payments.processed     │              │
  │                                │               │◀─produce order.status=PAYMENT_SUCCESS          │
  │                                │               │  (commit offset) │              │              │
  │                                │               │──deliver──────────────────────▶│ BEGIN TX     │
  │                                │               │◀─ inventory.reserved, product.stock,           │
  │                                │               │   order.status=INVENTORY_RESERVED,             │
  │                                │               │   sendOffsets ─ COMMIT TX ──────│              │
  │                                │               │──deliver order.status──────────────────────────▶│ "email"
  │                                │               │◀─produce order.status=COMPLETED─────────────────│
  │                                │◀─consume order.status (read model)              │              │
  │◀══SSE "order-updated"══════════│  (each step is pushed to the browser as it happens)            │
```

1. **Browser → order-service** `POST /orders`. The service validates, builds an `OrderCreated` event, and produces it with `key=orderId`, `acks=all`, idempotent.
2. It answers **`202 Accepted`** with the Kafka coordinates (`partition`, `offset`) right away. The user does **not** wait for payment.
3. **payment-service** (consumer group, manual commit) charges the card, retrying transient errors. It produces `PaymentProcessed` and a status event, **then** commits its offset (at-least-once).
4. **inventory-service** reads `payments.processed`. In **one Kafka transaction** it reserves stock, writes `inventory.reserved`, updates the compacted `product.stock`, writes a status event, and commits its consumer offset (exactly-once).
5. **notification-service** (a separate group on `order.status`) "emails" the customer and emits `COMPLETED`.
6. **order-service** consumes `orders.created` + `order.status` to maintain its **read model** (CQRS) and pushes every change to browsers over **SSE**.
7. **analytics-service** aggregates everything; the dashboard polls it.

### Failure paths (try them!)

| Scenario | How to trigger | What happens |
|---|---|---|
| Card declined (business failure) | Order 2 × Gaming Laptop (> $2000) | `PAYMENT_FAILED` event, failure email. **Not** an error, no DLQ |
| Out of stock (saga compensation) | Order more Headphones than are in stock (and < $2000) | `OUT_OF_STOCK` + "refund issued" |
| Gateway down (transient) | `PAYMENT_TRANSIENT_FAILURE_RATE=0.9` | 3 retries, then DLQ + `SENT_TO_DLQ` status; replay later |
| Poison pill | Produce `not json` with the console producer | Straight to DLQ, the partition keeps flowing |
| Consumer crash | Ctrl+C a payment-service instance | Rebalance; survivors take over its partitions |
| Crash mid-transaction | `SIMULATE_CRASH=1` on inventory-service | Transaction aborted; `read_committed` consumers never see the partial writes |
| Slow consumers | `PAYMENT_DELAY_MS=3000` + load test | Lag grows on the dashboard; scale out to drain it |

### Patterns used (useful vocabulary for interviews)

* **Event-driven microservices** and **choreography-based saga** (no central orchestrator; each service reacts to events; compensation = refund on `OUT_OF_STOCK`).
* **CQRS**: writes go through events; reads come from a materialized view (order-service).
* **Event sourcing light**: the order view can be rebuilt from the log at any time.
* **BFF (Backend-for-Frontend)**: Next.js server produces tracking events.
* **Competing consumers** (payment workers) vs. **publish/subscribe** (many groups on `order.status`).
* **DLQ + replay**, **idempotent consumer**, **transactional consume-transform-produce**, **compacted topic as a table**.

### Extension ideas (practice)

1. Persist orders in Postgres and publish through a **transactional outbox** with Debezium.
2. Add **Schema Registry** + Avro for `orders.created`.
3. Replace analytics-service with a **ksqlDB** query or a **Kafka Streams** app (fault-tolerant state).
4. Add a `shipping-service` consuming `inventory.reserved`.
5. Make the payment dedupe store durable (Redis or a DB table) and repeat Lab 7.
6. Add **WebSockets** instead of SSE and a "cancel order" flow (another compensation).
7. Secure the cluster with SASL/SCRAM + ACLs per service.

<div class="pagebreak"></div>

# 15. Kafka integration in the backend (Node.js + TypeScript)

**Why Node.js + Express + KafkaJS?** It's the same language as your React/Next.js frontend, the code is small, and KafkaJS exposes the Kafka concepts (groups, offsets, transactions, admin) plainly instead of hiding them behind annotations. That makes it ideal for learning. (Spring Boot equivalent: Ch. 5.)

### Integration map: every Kafka feature and where it lives

| Kafka feature | File | Look for |
|---|---|---|
| Client config, bootstrap servers | `shared/kafka.ts` | `createKafka` |
| Idempotent producer, partitioner | `shared/kafka.ts` | `createProducer` |
| Graceful shutdown (LeaveGroup) | `shared/kafka.ts` | `onShutdown` |
| Topic creation via Admin API | `scripts/create-topics.ts` | `admin.createTopics` |
| Producing with key, headers, acks | `order-service/index.ts` | `producer.send` |
| Replaying a log into a read model | `order-service/index.ts` | `viewConsumer`, `fromBeginning: true` |
| Cross-topic ordering gotcha | `order-service/index.ts` | `pendingStatus` |
| Kafka → browser bridge (SSE) | `order-service/index.ts` | `app.get('/events')`, `broadcast` |
| Consumer group, rebalance events | `payment-service/index.ts` | `GROUP_JOIN`, `REBALANCING` |
| Manual offset commit (+1) | `payment-service/index.ts` | `commitOffsets` |
| Idempotent consumer | `payment-service/index.ts` | `processedEventIds` |
| Retry with backoff + heartbeat | `payment-service/index.ts` | `for (attempt…)`, `heartbeat()` |
| DLQ with headers | `payment-service/index.ts` | `sendToDlq` |
| Parallelism inside one instance | `payment-service/index.ts` | `partitionsConsumedConcurrently` |
| Transactions / exactly-once | `inventory-service/index.ts` | `transaction()`, `sendOffsets`, `abort` |
| `read_committed` isolation | `inventory-service/index.ts` | `readUncommitted: false` |
| Compacted topic as state store | `inventory-service/index.ts` | `loadCompactedTopic`, tombstones |
| Zombie fencing | `inventory-service/index.ts` | `transactionalId` |
| Auto commit configuration | `notification-service/index.ts` | `autoCommitInterval` |
| Fan-out, avoiding feedback loops | `notification-service/index.ts` | `source === 'notification-service'` |
| Multi-topic subscribe, `eachBatch` | `analytics-service/index.ts` | `subscribe({ topics: [...] })` |
| Consumer lag via Admin API | `analytics-service/index.ts` | `computeLag` |
| DLQ replay tool | `scripts/replay-dlq.ts` | — |
| Load generation | `scripts/load-test.ts` | — |

### Lifecycle every Kafka service follows

```ts
const kafka    = createKafka('my-service');                 // 1. config (no network yet)
const producer = await createProducer(kafka);               // 2. connect ONCE at startup
const consumer = kafka.consumer({ groupId: 'my-service' });
await consumer.connect();
await consumer.subscribe({ topics: ['x'], fromBeginning: true });  // 3. subscribe BEFORE run
await consumer.run({ eachMessage: async (...) => { ... } });       // 4. start the loop
onShutdown(async () => { await consumer.disconnect(); await producer.disconnect(); }); // 5. leave cleanly
```

Mistakes to avoid: connecting a producer **per HTTP request**; forgetting `disconnect()` (the group then waits a full `session.timeout.ms` before rebalancing); doing heavy synchronous work inside `eachMessage` without heartbeats.

### Why the HTTP layer returns 202, not 200

`POST /orders` finishes when the event is **durably in Kafka**, not when the order is fully processed. `202 Accepted` + an id + a way to follow progress (SSE, polling `GET /orders/:id`, or a webhook) is the standard **asynchronous request-reply** pattern.

<div class="pagebreak"></div>

# 16. Kafka integration in the frontend (React + Next.js)

### Rule number one: **the browser never talks to Kafka**

* Browsers cannot open raw TCP sockets, and Kafka speaks a binary TCP protocol.
* Exposing brokers to the internet would expose your data and credentials, and invite abuse.
* So the frontend talks **HTTP** to a server, and the **server** talks Kafka.

ShopStream shows the three integration patterns you will meet in real projects:

| # | Pattern | Direction | ShopStream code |
|---|---|---|---|
| 1 | **Browser → REST API → producer** | Write | `app/page.tsx` → `POST :4001/orders` → order-service produces |
| 2 | **Browser → Next.js Route Handler (BFF) → producer** | Write | `lib/track.ts` → `app/api/track/route.ts` → produces `user.activity` |
| 3 | **Consumer → SSE/WebSocket → Browser** | Read (push) | order-service consumes `order.status` → `/events` → `EventSource` in `app/orders/page.tsx` |
| (4) | REST read of state built from Kafka | Read (pull) | `/stock` (compacted topic), `/stats`, `/lag` |

### Pattern 2 in detail: producing from Next.js

`frontend/lib/kafka-producer.ts`: one producer per server process, cached on `globalThis` so hot reload doesn't leak connections. `import 'server-only'` makes the build **fail** if a client component imports it.

`frontend/app/api/track/route.ts`:

```ts
export const runtime = 'nodejs';      // kafkajs needs Node APIs; the Edge runtime has no TCP sockets
export async function POST(req: Request) {
  const body = await req.json();       // 1. validate, never trust the browser
  const event = { ..., userAgent: req.headers.get('user-agent') }; // 2. enrich on the server
  const producer = await getProducer(); // 3. reuse the singleton
  await producer.send({ topic: 'user.activity', acks: 1,
                        messages: [{ key: event.userId, value: JSON.stringify(event) }] });
  return NextResponse.json({ ok: true });
}
```

`next.config.ts` sets `serverExternalPackages: ['kafkajs']` so the bundler leaves the Node library alone.

On the client, `lib/track.ts` uses `navigator.sendBeacon`, which survives page navigation, the right tool for analytics. **Tracking must never break checkout**: the route returns 202 even if Kafka is down.

The same `getProducer()` works inside a **Server Action** (`'use server'`), for example to place an order straight from a form.

**Serverless caveat** (Vercel/Lambda): each function instance keeps its own connection while warm, and cold starts reconnect. For high volume from serverless, put an HTTP-native ingestion service in front of Kafka: your own API, Kafka REST Proxy, or a managed HTTP ingestion endpoint.

### Pattern 3 in detail: live updates with Server-Sent Events

Server (order-service):

```ts
app.get('/events', (req, res) => {
  res.set({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
  sseClients.add(res);                                   // keep the response open
});
// inside the Kafka consumer:
for (const res of sseClients) res.write(`data: ${JSON.stringify({ type: 'order-updated', order })}\n\n`);
```

Client (`app/orders/page.tsx`):

```ts
useEffect(() => {
  fetch(`${ORDER_API}/orders`).then(r => r.json()).then(setInitial);  // 1. snapshot
  const es = new EventSource(`${ORDER_API}/events`);                   // 2. live stream
  es.onmessage = (m) => applyUpdate(JSON.parse(m.data));
  return () => es.close();
}, []);
```

**Snapshot + stream** is the standard way to avoid missing updates between page load and subscription.

**Scaling note:** if you run three order-service instances behind a load balancer, a browser is connected to only one. That's why each instance uses its **own consumer group** (`order-view-<random>`): every instance sees every status event and can push it to whichever browsers are connected to it. In big systems this bridge is often a dedicated "realtime gateway" (WebSockets) fed by Kafka, sometimes with Redis pub/sub in between.

### Environment variables

| Variable | Where used | Exposed to browser? |
|---|---|---|
| `KAFKA_BROKERS` | Next.js server (`lib/kafka-producer.ts`) | **No**: no `NEXT_PUBLIC_` prefix |
| `NEXT_PUBLIC_ORDER_API` / `_INVENTORY_API` / `_ANALYTICS_API` | Browser fetch/EventSource | Yes (they are public URLs) |

<div class="pagebreak"></div>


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
