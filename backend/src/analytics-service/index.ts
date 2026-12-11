/**
 * ANALYTICS SERVICE  (port 4004)
 * ---------------------------------------------------------------
 * Role in Kafka:  CONSUMER of several topics in ONE group ("analytics-service")
 *                 ADMIN client to measure CONSUMER LAG of every group
 *
 * KEY IDEAS DEMONSTRATED
 *  1. One consumer subscribed to many topics (orders, payments, clickstream, DLQ).
 *  2. Real-time aggregation (a tiny "stream processing" job — the role Kafka Streams/Flink play).
 *  3. eachBatch: processing messages in batches for throughput.
 *  4. CONSUMER LAG = log-end-offset - committed-offset  (THE #1 Kafka health metric).
 *
 * HTTP:  GET /stats  -> aggregates for the dashboard
 *        GET /lag    -> lag per consumer group / partition
 *        GET /dlq    -> recent dead-lettered messages
 */
import express from 'express';
import cors from 'cors';
import { createKafka, onShutdown, log as mkLog } from '../shared/kafka.js';
import { TOPICS } from '../shared/topics.js';
import type { OrderCreatedEvent, PaymentProcessedEvent, UserActivityEvent } from '../shared/events.js';

const PORT = Number(process.env.PORT ?? 4004);
const log = mkLog('analytics-service');
const kafka = createKafka('analytics-service');
const admin = kafka.admin();
await admin.connect();

const stats = {
  ordersCreated: 0,
  revenue: 0,
  paymentsSucceeded: 0,
  paymentsFailed: 0,
  ordersPerPartition: {} as Record<string, number>,
  activity: { PAGE_VIEW: 0, PRODUCT_CLICK: 0, ADD_TO_CART: 0 } as Record<string, number>,
  productClicks: {} as Record<string, number>,
  messagesPerTopic: {} as Record<string, number>,
  startedAt: new Date().toISOString(),
};
const dlq: { key: string | null; value: string; headers: Record<string, string>; offset: string }[] = [];

const consumer = kafka.consumer({ groupId: 'analytics-service' });
await consumer.connect();
await consumer.subscribe({
  topics: [TOPICS.ORDERS_CREATED, TOPICS.PAYMENTS_PROCESSED, TOPICS.USER_ACTIVITY, TOPICS.ORDERS_DLQ],
  fromBeginning: true,
});

await consumer.run({
  // eachBatch gives you the whole fetched batch for one partition -> fewer function calls, more throughput.
  eachBatch: async ({ batch, resolveOffset, heartbeat }) => {
    const { topic, partition } = batch;
    for (const message of batch.messages) {
      stats.messagesPerTopic[topic] = (stats.messagesPerTopic[topic] ?? 0) + 1;
      const value = message.value?.toString() ?? '';
      try {
        if (topic === TOPICS.ORDERS_CREATED) {
          const e: OrderCreatedEvent = JSON.parse(value);
          stats.ordersCreated++;
          stats.ordersPerPartition[`p${partition}`] = (stats.ordersPerPartition[`p${partition}`] ?? 0) + 1;
          void e;
        } else if (topic === TOPICS.PAYMENTS_PROCESSED) {
          const e: PaymentProcessedEvent = JSON.parse(value);
          if (e.status === 'SUCCESS') {
            stats.paymentsSucceeded++;
            stats.revenue += e.amount;
          } else stats.paymentsFailed++;
        } else if (topic === TOPICS.USER_ACTIVITY) {
          const e: UserActivityEvent = JSON.parse(value);
          stats.activity[e.activity] = (stats.activity[e.activity] ?? 0) + 1;
          if (e.productId && e.activity === 'PRODUCT_CLICK') stats.productClicks[e.productId] = (stats.productClicks[e.productId] ?? 0) + 1;
        } else if (topic === TOPICS.ORDERS_DLQ) {
          const headers = Object.fromEntries(Object.entries(message.headers ?? {}).map(([k, v]) => [k, v?.toString() ?? '']));
          dlq.unshift({ key: message.key?.toString() ?? null, value, headers, offset: message.offset });
          dlq.length = Math.min(dlq.length, 50);
        }
      } catch {
        // analytics must never block on a bad message — just skip it
      }
      resolveOffset(message.offset); // mark as processed (committed by auto-commit)
    }
    await heartbeat();
  },
});

// ---------------------------------------------------------------- lag calculation
const GROUPS: Record<string, string[]> = {
  'payment-service': [TOPICS.ORDERS_CREATED],
  'inventory-service': [TOPICS.PAYMENTS_PROCESSED],
  'notification-service': [TOPICS.ORDER_STATUS],
  'analytics-service': [TOPICS.ORDERS_CREATED, TOPICS.PAYMENTS_PROCESSED, TOPICS.USER_ACTIVITY, TOPICS.ORDERS_DLQ],
};

async function computeLag() {
  const result = [];
  for (const [groupId, topics] of Object.entries(GROUPS)) {
    const committed = await admin.fetchOffsets({ groupId, topics });
    let total = 0;
    const partitions = [];
    for (const t of committed) {
      const ends = await admin.fetchTopicOffsets(t.topic);
      for (const p of t.partitions) {
        const end = Number(ends.find((e) => e.partition === p.partition)?.high ?? 0);
        const done = Number(p.offset) < 0 ? 0 : Number(p.offset); // -1 = nothing committed yet
        const lag = Math.max(0, end - done);
        total += lag;
        partitions.push({ topic: t.topic, partition: p.partition, committed: done, logEnd: end, lag });
      }
    }
    result.push({ groupId, totalLag: total, partitions });
  }
  return result;
}

const app = express();
app.use(cors());
app.get('/stats', (_req, res) => res.json(stats));
app.get('/dlq', (_req, res) => res.json(dlq));
app.get('/lag', async (_req, res) => {
  try {
    res.json(await computeLag());
  } catch (err) {
    res.status(500).json({ error: (err as Error).message });
  }
});
const server = app.listen(PORT, () => log(`HTTP listening on http://localhost:${PORT}`));

onShutdown(async () => {
  server.close();
  await consumer.disconnect();
  await admin.disconnect();
});
