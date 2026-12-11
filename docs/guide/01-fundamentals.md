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
