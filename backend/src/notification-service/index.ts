/**
 * NOTIFICATION SERVICE  (no HTTP — a pure Kafka worker)
 * ---------------------------------------------------------------
 * Role in Kafka:  CONSUMER of `order.status`  (consumer group: "notification-service")
 *                 PRODUCER of `order.status`  (emits COMPLETED)
 *
 * KEY IDEAS DEMONSTRATED
 *  1. FAN-OUT / pub-sub: `order.status` is read by order-service AND this service AND others,
 *     each with its own consumer group, each at its own pace. Adding a consumer needs
 *     ZERO changes in the producers  (loose coupling).
 *  2. AUTO COMMIT (the default): offsets are committed periodically in the background.
 *     Simple, but a crash between commits causes re-delivery => at-least-once.
 *  3. Avoiding feedback loops: we ignore the events we produce ourselves.
 */
import { createKafka, createProducer, onShutdown, log as mkLog } from '../shared/kafka.js';
import { TOPICS } from '../shared/topics.js';
import { statusEvent, type OrderStatusEvent } from '../shared/events.js';

const log = mkLog('notification-service');
const kafka = createKafka('notification-service');
const producer = await createProducer(kafka);
const consumer = kafka.consumer({ groupId: 'notification-service' });

await consumer.connect();
// fromBeginning: false -> a brand-new group starts at the END (auto.offset.reset=latest):
// we don't want to email customers about orders from last week.
await consumer.subscribe({ topic: TOPICS.ORDER_STATUS, fromBeginning: false });

await consumer.run({
  autoCommit: true,
  autoCommitInterval: 5000, // commit every 5s ...
  autoCommitThreshold: 100, // ... or every 100 messages, whichever first
  eachMessage: async ({ message }) => {
    const evt: OrderStatusEvent = JSON.parse(message.value!.toString());
    if (evt.source === 'notification-service') return; // our own event — ignore

    switch (evt.status) {
      case 'INVENTORY_RESERVED':
        log(`📧 EMAIL -> order ${evt.orderId}: "Your order is confirmed and will ship soon!"`);
        await producer.send({
          topic: TOPICS.ORDER_STATUS,
          acks: -1,
          messages: [{ key: evt.orderId, value: JSON.stringify(statusEvent(evt.orderId, 'COMPLETED', 'notification-service', 'Confirmation email sent')) }],
        });
        break;
      case 'PAYMENT_FAILED':
        log(`📧 EMAIL -> order ${evt.orderId}: "Payment failed: ${evt.message}"`);
        break;
      case 'OUT_OF_STOCK':
        log(`📧 EMAIL -> order ${evt.orderId}: "Sorry, out of stock. You have been refunded."`);
        break;
      case 'SENT_TO_DLQ':
        log(`🚨 PAGER -> on-call: order ${evt.orderId} is in the DLQ`);
        break;
    }
  },
});

log('started, listening for order status changes');
onShutdown(async () => {
  await consumer.disconnect();
  await producer.disconnect();
});
