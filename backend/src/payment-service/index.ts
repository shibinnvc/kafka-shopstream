/**
 * PAYMENT SERVICE  (no HTTP — a pure Kafka worker)
 * ---------------------------------------------------------------
 * Role in Kafka:  CONSUMER of `orders.created`   (consumer group: "payment-service")
 *                 PRODUCER of `payments.processed`, `order.status`, `orders.created.dlq`
 *
 * KEY IDEAS DEMONSTRATED
 *  1. Consumer GROUP as a work queue: run this file 2-3 times -> partitions are split between
 *     instances. Kill one -> REBALANCE -> survivors take over its partitions.
 *  2. MANUAL offset commit (autoCommit: false): we commit only AFTER the work is done
 *     => at-least-once delivery (never lose a payment, may see a duplicate).
 *  3. IDEMPOTENT consumer: duplicates are detected by eventId and skipped.
 *  4. RETRY with exponential backoff for transient errors.
 *  5. DEAD LETTER QUEUE (DLQ) for poison messages / errors that still fail after retries.
 *  6. Business failure (card declined) is NOT an error — it is just another event.
 *
 * Env:
 *   PAYMENT_TRANSIENT_FAILURE_RATE=0.2   chance that "the payment gateway times out" on an attempt
 *   PAYMENT_DELAY_MS=800                 simulated processing time (raise it to create consumer LAG)
 */
import { randomUUID } from 'node:crypto';
import { createKafka, createProducer, onShutdown, log as mkLog } from '../shared/kafka.js';
import { TOPICS } from '../shared/topics.js';
import { newEventBase, statusEvent, type OrderCreatedEvent, type PaymentProcessedEvent } from '../shared/events.js';

const INSTANCE = `payment-${randomUUID().slice(0, 4)}`;
const log = mkLog(INSTANCE);
const TRANSIENT_FAILURE_RATE = Number(process.env.PAYMENT_TRANSIENT_FAILURE_RATE ?? 0.2);
const DELAY_MS = Number(process.env.PAYMENT_DELAY_MS ?? 800);
const MAX_ATTEMPTS = 3;
const DECLINE_ABOVE = 2000; // orders above $2000 are "declined by the bank"

const kafka = createKafka('payment-service');
const producer = await createProducer(kafka);
const consumer = kafka.consumer({
  groupId: 'payment-service', // SAME group id in every instance => they share the work
  sessionTimeout: 30000, // no heartbeat for 30s => broker declares this member dead -> rebalance
  heartbeatInterval: 3000,
});

// In production this would be a DB table with a unique constraint on eventId.
const processedEventIds = new Set<string>();

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

class TransientError extends Error {}

async function chargeCard(order: OrderCreatedEvent): Promise<PaymentProcessedEvent> {
  await sleep(DELAY_MS);
  if (Math.random() < TRANSIENT_FAILURE_RATE) throw new TransientError('payment gateway timeout');
  const declined = order.total > DECLINE_ABOVE;
  return {
    ...newEventBase(),
    eventType: 'PaymentProcessed',
    orderId: order.orderId,
    customerId: order.customerId,
    items: order.items,
    amount: order.total,
    status: declined ? 'FAILED' : 'SUCCESS',
    reason: declined ? `Card declined: amount above $${DECLINE_ABOVE}` : undefined,
  };
}

async function sendToDlq(raw: string | undefined, key: string | null, err: unknown, origin: { partition: number; offset: string }) {
  await producer.send({
    topic: TOPICS.ORDERS_DLQ,
    acks: -1,
    messages: [
      {
        key,
        value: raw ?? '',
        // Headers explain WHY it failed and WHERE it came from, so it can be inspected and replayed.
        headers: {
          'dlq.error': String(err instanceof Error ? err.message : err),
          'dlq.original.topic': TOPICS.ORDERS_CREATED,
          'dlq.original.partition': String(origin.partition),
          'dlq.original.offset': origin.offset,
          'dlq.failed.by': INSTANCE,
          'dlq.failed.at': new Date().toISOString(),
        },
      },
    ],
  });
}

await consumer.connect();
await consumer.subscribe({ topic: TOPICS.ORDERS_CREATED, fromBeginning: true });

// Observe the consumer-group protocol in action.
consumer.on(consumer.events.GROUP_JOIN, (e) => {
  const assigned = e.payload.memberAssignment[TOPICS.ORDERS_CREATED] ?? [];
  log(`joined group as ${e.payload.isLeader ? 'LEADER' : 'member'}; assigned partitions [${assigned.join(', ')}]`);
});
consumer.on(consumer.events.REBALANCING, () => log('rebalancing... (a member joined or left)'));

await consumer.run({
  autoCommit: false, // we decide when an offset is "done"
  partitionsConsumedConcurrently: 3, // process up to 3 partitions in parallel inside this instance
  eachMessage: async ({ topic, partition, message, heartbeat }) => {
    const raw = message.value?.toString();
    const key = message.key?.toString() ?? null;
    const commit = () =>
      consumer.commitOffsets([{ topic, partition, offset: (Number(message.offset) + 1).toString() }]);
    // ^ The committed offset is the NEXT offset to read, hence +1.

    // ---- 1. Poison pill: cannot even parse -> straight to DLQ, then move on.
    let order: OrderCreatedEvent;
    try {
      order = JSON.parse(raw ?? '');
      if (order.eventType !== 'OrderCreated' || !order.orderId) throw new Error('not an OrderCreated event');
    } catch (err) {
      log(`poison message at p${partition}@${message.offset} -> DLQ`);
      await sendToDlq(raw, key, err, { partition, offset: message.offset });
      await commit();
      return;
    }

    // ---- 2. Idempotency: already handled this event (e.g. redelivered after a crash)?
    if (processedEventIds.has(order.eventId)) {
      log(`duplicate ${order.orderId} (eventId ${order.eventId.slice(0, 8)}) skipped`);
      await commit();
      return;
    }

    // ---- 3. Do the work with retries.
    for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
      try {
        const payment = await chargeCard(order);
        await producer.send({
          topic: TOPICS.PAYMENTS_PROCESSED,
          acks: -1,
          messages: [{ key: order.orderId, value: JSON.stringify(payment), headers: { eventType: 'PaymentProcessed' } }],
        });
        await producer.send({
          topic: TOPICS.ORDER_STATUS,
          acks: -1,
          messages: [
            {
              key: order.orderId,
              value: JSON.stringify(
                payment.status === 'SUCCESS'
                  ? statusEvent(order.orderId, 'PAYMENT_SUCCESS', INSTANCE, `Charged $${order.total} (attempt ${attempt})`)
                  : statusEvent(order.orderId, 'PAYMENT_FAILED', INSTANCE, payment.reason ?? 'declined'),
              ),
            },
          ],
        });
        processedEventIds.add(order.eventId);
        await commit(); // <- ONLY now is the message considered done
        log(`${order.orderId} p${partition}@${message.offset} payment ${payment.status} (attempt ${attempt})`);
        return;
      } catch (err) {
        const backoff = 200 * 2 ** attempt;
        log(`${order.orderId} attempt ${attempt}/${MAX_ATTEMPTS} failed: ${(err as Error).message}; retry in ${backoff}ms`);
        await heartbeat(); // tell the group coordinator we are alive while retrying
        if (attempt < MAX_ATTEMPTS) await sleep(backoff);
      }
    }

    // ---- 4. Still failing -> park it in the DLQ so the partition is not blocked forever.
    await sendToDlq(raw, key, new Error(`failed after ${MAX_ATTEMPTS} attempts`), { partition, offset: message.offset });
    await producer.send({
      topic: TOPICS.ORDER_STATUS,
      messages: [{ key: order.orderId, value: JSON.stringify(statusEvent(order.orderId, 'SENT_TO_DLQ', INSTANCE, 'Payment gateway unavailable; parked in DLQ')) }],
    });
    await commit();
  },
});

log(`started. Transient failure rate=${TRANSIENT_FAILURE_RATE}, delay=${DELAY_MS}ms`);

onShutdown(async () => {
  await consumer.disconnect(); // sends LeaveGroup -> immediate rebalance instead of waiting for session timeout
  await producer.disconnect();
});
