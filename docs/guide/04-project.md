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
