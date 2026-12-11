/**
 * INVENTORY SERVICE  (port 4003)
 * ---------------------------------------------------------------
 * Role in Kafka:  CONSUMER of `payments.processed`    (consumer group: "inventory-service")
 *                 TRANSACTIONAL PRODUCER of `inventory.reserved`, `order.status`, `product.stock`
 *
 * KEY IDEAS DEMONSTRATED
 *  1. EXACTLY-ONCE "consume -> transform -> produce" with Kafka TRANSACTIONS:
 *     output messages + the consumer offset commit are written atomically.
 *     Either all of them become visible, or none (crash in the middle => abort).
 *  2. LOG COMPACTION: `product.stock` keeps only the latest stock per productId.
 *     On startup this service rebuilds its state by reading that topic from the beginning
 *     (Kafka used as a durable key-value "table").
 *  3. SAGA compensation: if stock is missing, emit OUT_OF_STOCK so payment can be refunded.
 *
 * HTTP:  GET /stock  -> current stock levels (used by the Next.js shop page)
 */
import express from 'express';
import cors from 'cors';
import { randomUUID } from 'node:crypto';
import type { Kafka } from 'kafkajs';
import { createKafka, createProducer, onShutdown, log as mkLog } from '../shared/kafka.js';
import { TOPICS } from '../shared/topics.js';
import { PRODUCTS } from '../shared/products.js';
import { newEventBase, statusEvent, type InventoryReservedEvent, type PaymentProcessedEvent } from '../shared/events.js';

const PORT = Number(process.env.PORT ?? 4003);
const GROUP_ID = 'inventory-service';
const log = mkLog('inventory-service');
const kafka = createKafka('inventory-service');

// ------------------------------------------------------------------ 1. rebuild state from compacted topic
async function loadCompactedTopic(k: Kafka, topic: string): Promise<Map<string, number>> {
  const admin = k.admin();
  await admin.connect();
  const ends = await admin.fetchTopicOffsets(topic); // high watermark per partition
  await admin.disconnect();

  const state = new Map<string, number>();
  const pending = new Set(ends.filter((p) => p.high !== p.low).map((p) => p.partition));
  if (pending.size === 0) return state; // empty topic

  // Throw-away group id: we just want to read everything once, not to commit progress.
  const reader = k.consumer({ groupId: `stock-loader-${randomUUID().slice(0, 8)}` });
  await reader.connect();
  await reader.subscribe({ topic, fromBeginning: true });
  await new Promise<void>((resolve) => {
    // GOTCHA: we can NOT stop at "last message offset + 1 == high watermark".
    // Transactional writes end with a COMMIT MARKER (a control record) that occupies an offset
    // but is never delivered to consumers. So we watch the batch events instead: offsetLag "0"
    // means the batch (control records included) reached the end of the partition.
    reader.on(reader.events.END_BATCH_PROCESS, ({ payload }) => {
      if (payload.offsetLag === '0') pending.delete(payload.partition);
      if (pending.size === 0) resolve();
    });
    reader.run({
      eachMessage: async ({ message }) => {
        const key = message.key?.toString();
        if (!key) return;
        if (message.value === null) state.delete(key); // TOMBSTONE (null value) = delete the key
        else state.set(key, Number(message.value.toString()));
      },
    });
  });
  await reader.disconnect();
  return state;
}

const stock = await loadCompactedTopic(kafka, TOPICS.PRODUCT_STOCK);

// Transactional producer: transactionalId must be STABLE across restarts of the same instance,
// so the broker can "fence" a zombie (an old instance that is still alive after a restart).
const txProducer = await createProducer(kafka, {
  transactionalId: process.env.TRANSACTIONAL_ID ?? 'inventory-service-tx-1',
});

if (stock.size === 0) {
  log('product.stock is empty -> seeding initial stock');
  for (const p of PRODUCTS) stock.set(p.productId, p.initialStock);
  // A transactional producer may only write inside a transaction.
  const seedTx = await txProducer.transaction();
  await seedTx.send({
    topic: TOPICS.PRODUCT_STOCK,
    messages: PRODUCTS.map((p) => ({ key: p.productId, value: String(p.initialStock) })),
  });
  await seedTx.commit();
} else {
  log(`restored stock from compacted topic: ${JSON.stringify(Object.fromEntries(stock))}`);
}

// ------------------------------------------------------------------ 2. consume-transform-produce with EOS
const consumer = kafka.consumer({
  groupId: GROUP_ID,
  readUncommitted: false, // isolation.level=read_committed: never see aborted transactional writes
});
await consumer.connect();
await consumer.subscribe({ topic: TOPICS.PAYMENTS_PROCESSED, fromBeginning: true });

await consumer.run({
  autoCommit: false, // offsets are committed INSIDE the transaction instead
  eachMessage: async ({ topic, partition, message }) => {
    const payment: PaymentProcessedEvent = JSON.parse(message.value!.toString());
    const nextOffset = (Number(message.offset) + 1).toString();

    const tx = await txProducer.transaction();
    try {
      if (payment.status === 'SUCCESS') {
        const missing = payment.items.filter((i) => (stock.get(i.productId) ?? 0) < i.qty);
        const reserved = missing.length === 0;

        const evt: InventoryReservedEvent = {
          ...newEventBase(),
          eventType: 'InventoryReserved',
          orderId: payment.orderId,
          status: reserved ? 'RESERVED' : 'OUT_OF_STOCK',
          items: payment.items,
        };
        await tx.send({ topic: TOPICS.INVENTORY_RESERVED, messages: [{ key: payment.orderId, value: JSON.stringify(evt) }] });

        if (reserved) {
          const updates = payment.items.map((i) => {
            const left = (stock.get(i.productId) ?? 0) - i.qty;
            return { key: i.productId, value: String(left) };
          });
          await tx.send({ topic: TOPICS.PRODUCT_STOCK, messages: updates });
          await tx.send({
            topic: TOPICS.ORDER_STATUS,
            messages: [{ key: payment.orderId, value: JSON.stringify(statusEvent(payment.orderId, 'INVENTORY_RESERVED', 'inventory-service', 'Items reserved in warehouse')) }],
          });
          // Optional chaos test: SIMULATE_CRASH=1 aborts here, AFTER sending -> nothing above becomes visible.
          if (process.env.SIMULATE_CRASH === '1' && Math.random() < 0.5) throw new Error('simulated crash mid-transaction');
          // Update local state only after the writes are queued in the transaction.
          for (const u of updates) stock.set(u.key, Number(u.value));
        } else {
          await tx.send({
            topic: TOPICS.ORDER_STATUS,
            messages: [{
              key: payment.orderId,
              value: JSON.stringify(statusEvent(payment.orderId, 'OUT_OF_STOCK', 'inventory-service',
                `Not enough stock for ${missing.map((m) => m.name).join(', ')} — refund issued (saga compensation)`)),
            }],
          });
        }
        log(`${payment.orderId}: ${reserved ? 'RESERVED' : 'OUT_OF_STOCK'}`);
      }

      // The magic line: commit the consumer offset as part of the SAME transaction.
      await tx.sendOffsets({ consumerGroupId: GROUP_ID, topics: [{ topic, partitions: [{ partition, offset: nextOffset }] }] });
      await tx.commit();
    } catch (err) {
      log(`transaction ABORTED for ${payment.orderId}: ${(err as Error).message}`);
      await tx.abort();
      throw err; // KafkaJS will re-deliver the same message (offset was not committed)
    }
  },
});

// ------------------------------------------------------------------ 3. HTTP
const app = express();
app.use(cors());
app.get('/stock', (_req, res) => {
  res.json(PRODUCTS.map((p) => ({ ...p, stock: stock.get(p.productId) ?? 0 })));
});
const server = app.listen(PORT, () => log(`HTTP listening on http://localhost:${PORT}`));

onShutdown(async () => {
  server.close();
  await consumer.disconnect();
  await txProducer.disconnect();
});
