/**
 * ORDER SERVICE  (port 4001)
 * ---------------------------------------------------------------
 * Role in Kafka:  PRODUCER of `orders.created` + `order.status`
 *                 CONSUMER of `orders.created` + `order.status` (to build a read model)
 *
 * HTTP API used by the Next.js frontend:
 *   POST /orders        -> validates, publishes OrderCreated, returns 202 Accepted immediately
 *   GET  /orders        -> list of orders with their status timeline (read model)
 *   GET  /orders/:id    -> one order
 *   GET  /events        -> Server-Sent Events stream: pushes every status change live to the browser
 *
 * KEY IDEAS DEMONSTRATED
 *  1. Async request handling: the HTTP call returns 202 before payment/inventory happen.
 *  2. Message KEY = orderId  -> all events for one order go to the same partition => ordered.
 *  3. Headers carry metadata (eventType, correlation id) without touching the payload.
 *  4. Read model / materialized view rebuilt by REPLAYING the log (fromBeginning) on startup.
 *  5. Bridging Kafka -> browser with SSE (browsers cannot speak the Kafka protocol).
 */
import express, { type Response } from 'express';
import cors from 'cors';
import { randomUUID } from 'node:crypto';
import { createKafka, createProducer, onShutdown, log as mkLog } from '../shared/kafka.js';
import { TOPICS } from '../shared/topics.js';
import { PRODUCT_BY_ID } from '../shared/products.js';
import {
  newEventBase,
  statusEvent,
  type OrderCreatedEvent,
  type OrderItem,
  type OrderStatusEvent,
} from '../shared/events.js';

const PORT = Number(process.env.PORT ?? 4001);
const log = mkLog('order-service');

const kafka = createKafka('order-service');
const producer = await createProducer(kafka);

// ---------------------------------------------------------------- read model (in memory)
interface OrderView {
  orderId: string;
  customerId: string;
  items: OrderItem[];
  total: number;
  status: string;
  createdAt: string;
  kafka?: { partition: number; offset: string };
  history: { status: string; source: string; message: string; at: string }[];
}
const orders = new Map<string, OrderView>();
const sseClients = new Set<Response>();

function broadcast(data: unknown) {
  const payload = `data: ${JSON.stringify(data)}\n\n`;
  for (const res of sseClients) res.write(payload);
}

// ---------------------------------------------------------------- consumer (read model)
// A *unique* group id per process + fromBeginning: every instance reads the full log
// and rebuilds its own in-memory view. (Broadcast pattern — every instance gets every event.)
// Compare with payment-service, where instances SHARE a group id (work-queue pattern).
const pendingStatus = new Map<string, OrderStatusEvent[]>();

function applyStatus(evt: OrderStatusEvent) {
  const order = orders.get(evt.orderId)!;
  if (order.history.some((h) => h.at === evt.occurredAt && h.status === evt.status)) return; // dedupe
  order.status = evt.status;
  order.history.push({ status: evt.status, source: evt.source, message: evt.message, at: evt.occurredAt });
  broadcast({ type: 'order-updated', order });
}

const viewConsumer = kafka.consumer({ groupId: `order-view-${randomUUID().slice(0, 8)}` });
await viewConsumer.connect();
await viewConsumer.subscribe({ topics: [TOPICS.ORDERS_CREATED, TOPICS.ORDER_STATUS], fromBeginning: true });

await viewConsumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    const value = message.value?.toString();
    if (!value) return;
    let evt: OrderCreatedEvent | OrderStatusEvent;
    try {
      evt = JSON.parse(value);
    } catch {
      return; // ignore garbage in the read model (payment-service will DLQ it)
    }

    if (topic === TOPICS.ORDERS_CREATED && evt.eventType === 'OrderCreated') {
      if (!orders.has(evt.orderId)) {
        orders.set(evt.orderId, {
          orderId: evt.orderId,
          customerId: evt.customerId,
          items: evt.items,
          total: evt.total,
          status: 'CREATED',
          createdAt: evt.occurredAt,
          kafka: { partition, offset: message.offset },
          history: [],
        });
        // Ordering is guaranteed only WITHIN a partition of ONE topic. A status event (other topic)
        // may have arrived first — apply anything we parked for this order.
        for (const s of pendingStatus.get(evt.orderId) ?? []) applyStatus(s);
        pendingStatus.delete(evt.orderId);
      }
      return;
    }

    if (topic === TOPICS.ORDER_STATUS && evt.eventType === 'OrderStatusChanged') {
      if (!orders.has(evt.orderId)) {
        pendingStatus.set(evt.orderId, [...(pendingStatus.get(evt.orderId) ?? []), evt]);
        return;
      }
      applyStatus(evt);
    }
  },
});

// ---------------------------------------------------------------- HTTP API
const app = express();
app.use(cors());
app.use(express.json());

app.post('/orders', async (req, res) => {
  const { customerId, items } = req.body as { customerId?: string; items?: { productId: string; qty: number }[] };
  if (!customerId || !Array.isArray(items) || items.length === 0) {
    return res.status(400).json({ error: 'customerId and at least one item are required' });
  }

  const lineItems: OrderItem[] = [];
  for (const i of items) {
    const p = PRODUCT_BY_ID.get(i.productId);
    if (!p || !Number.isInteger(i.qty) || i.qty < 1) {
      return res.status(400).json({ error: `invalid item ${JSON.stringify(i)}` });
    }
    lineItems.push({ productId: p.productId, name: p.name, qty: i.qty, price: p.price });
  }

  const orderId = `ord-${randomUUID().slice(0, 8)}`;
  const event: OrderCreatedEvent = {
    ...newEventBase(),
    eventType: 'OrderCreated',
    orderId,
    customerId,
    items: lineItems,
    total: lineItems.reduce((sum, i) => sum + i.qty * i.price, 0),
  };

  try {
    // ONE send() call can write to several topics. acks: -1 == "all" in-sync replicas must persist it.
    const [meta] = await producer.send({
      topic: TOPICS.ORDERS_CREATED,
      acks: -1,
      compression: 0, // CompressionTypes.None; try GZIP (1) and compare segment sizes!
      messages: [
        {
          key: orderId, // <- partition is chosen by murmur2(key) % numPartitions
          value: JSON.stringify(event),
          headers: { eventType: 'OrderCreated', correlationId: orderId, source: 'order-service' },
        },
      ],
    });
    await producer.send({
      topic: TOPICS.ORDER_STATUS,
      acks: -1,
      messages: [
        {
          key: orderId,
          value: JSON.stringify(statusEvent(orderId, 'CREATED', 'order-service', 'Order received, awaiting payment')),
        },
      ],
    });

    log(`published ${orderId} total=$${event.total} -> ${TOPICS.ORDERS_CREATED} partition=${meta.partition} offset=${meta.baseOffset}`);
    // 202 Accepted: "we got it, processing happens asynchronously"
    res.status(202).json({ orderId, status: 'CREATED', kafka: { topic: meta.topicName, partition: meta.partition, offset: meta.baseOffset } });
  } catch (err) {
    log('failed to publish', err);
    res.status(503).json({ error: 'Kafka unavailable, please retry' });
  }
});

app.get('/orders', (_req, res) => {
  res.json([...orders.values()].sort((a, b) => b.createdAt.localeCompare(a.createdAt)));
});

app.get('/orders/:id', (req, res) => {
  const order = orders.get(req.params.id);
  return order ? res.json(order) : res.status(404).json({ error: 'not found' });
});

// Server-Sent Events: a long-lived HTTP response the browser reads with `new EventSource(url)`.
app.get('/events', (req, res) => {
  res.set({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
  res.flushHeaders();
  res.write(`data: ${JSON.stringify({ type: 'connected', orders: orders.size })}\n\n`);
  sseClients.add(res);
  const heartbeat = setInterval(() => res.write(': ping\n\n'), 15000);
  req.on('close', () => {
    clearInterval(heartbeat);
    sseClients.delete(res);
  });
});

app.get('/health', (_req, res) => res.json({ ok: true, orders: orders.size, sseClients: sseClients.size }));

const server = app.listen(PORT, () => log(`HTTP listening on http://localhost:${PORT}`));

onShutdown(async () => {
  server.close();
  for (const r of sseClients) r.end();
  await viewConsumer.disconnect();
  await producer.disconnect();
});
