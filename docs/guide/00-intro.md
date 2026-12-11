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
