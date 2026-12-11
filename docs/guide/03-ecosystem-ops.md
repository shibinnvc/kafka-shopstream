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
