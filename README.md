# ShopStream: learn Apache Kafka by building a real event-driven app

An e-commerce order pipeline built to teach Kafka end to end.

* **Frontend:** Next.js 16 + React 19: shop, live order timeline (SSE), Kafka dashboard (lag, partitions, DLQ). Its server produces clickstream events to Kafka.
* **Backend:** Node.js + TypeScript + Express + KafkaJS microservices: order, payment, inventory, notification, analytics.
* **Kafka:** Apache Kafka 3.9 in KRaft mode on Docker, plus Kafka UI. Free and local. **You set it up by hand** (see the guide, Chapter 17).

📘 **Study guide:** [`Kafka-Complete-Study-Guide.pdf`](Kafka-Complete-Study-Guide.pdf) (Markdown: [`KAFKA_STUDY_GUIDE.md`](KAFKA_STUDY_GUIDE.md); chapter sources in `docs/guide/`): 23 chapters, 16 hands-on labs, and a 60-question exam with an answer key.

## Quick start

```bash
# 1. Kafka (needs Docker Desktop, or Colima + docker-compose)
cd kafka && docker compose up -d                 # Kafka on localhost:9092, UI on http://localhost:8080

# 2. Topics (do it manually with kafka-topics.sh, guide Step 4; or the shortcut:)
cd ../backend && npm install && npm run topics

# 3. Backend: 5 services (ports 4001 order, 4003 inventory, 4004 analytics)
npm run all

# 4. Frontend
cd ../frontend && cp .env.local.example .env.local && npm install && npm run dev   # http://localhost:3000
```

## What each part teaches

| Component | Kafka concepts |
|---|---|
| `order-service` | Producer, keys, headers, acks=all, idempotence, replaying a log into a read model, SSE bridge |
| `payment-service` | Consumer groups, rebalancing, manual commit, idempotent consumer, retries, DLQ |
| `inventory-service` | Transactions / exactly-once, read_committed, compacted topic as state store |
| `notification-service` | Fan-out (pub/sub), auto-commit, avoiding feedback loops |
| `analytics-service` | Multi-topic consumer, eachBatch, consumer lag via Admin API |
| `frontend/app/api/track` | Producing from Next.js (BFF pattern, singleton producer) |
| `scripts/` | Admin API topic creation, load testing, DLQ replay |

## Rebuild the PDF

```bash
pip install markdown && python3 docs/build-pdf.py   # uses Google Chrome headless
```
