/**
 * DLQ replay tool: reads every message parked in `orders.created.dlq` and re-publishes
 * the valid ones back to `orders.created` (e.g. after the payment gateway is fixed).
 *
 *   npm run replay-dlq
 *
 * Uses its own consumer group "dlq-replayer", so each DLQ message is replayed only once
 * (the committed offset remembers how far we got).
 */
import { createKafka, createProducer } from '../shared/kafka.js';
import { TOPICS } from '../shared/topics.js';

const kafka = createKafka('dlq-replayer');
const admin = kafka.admin();
await admin.connect();
const [end] = await admin.fetchTopicOffsets(TOPICS.ORDERS_DLQ);
const committed = await admin.fetchOffsets({ groupId: 'dlq-replayer', topics: [TOPICS.ORDERS_DLQ] });
await admin.disconnect();

const from = Math.max(0, Number(committed[0]?.partitions[0]?.offset ?? -1));
const high = Number(end.high);
if (from >= high) {
  console.log('DLQ has nothing new to replay.');
  process.exit(0);
}

const producer = await createProducer(kafka);
const consumer = kafka.consumer({ groupId: 'dlq-replayer' });
await consumer.connect();
await consumer.subscribe({ topic: TOPICS.ORDERS_DLQ, fromBeginning: true });

let replayed = 0;
let skipped = 0;
await new Promise<void>((resolve) => {
  consumer.run({
    eachMessage: async ({ message }) => {
      const value = message.value?.toString() ?? '';
      try {
        JSON.parse(value);
        await producer.send({
          topic: TOPICS.ORDERS_CREATED,
          messages: [{ key: message.key, value, headers: { replayedFromDlq: 'true' } }],
        });
        replayed++;
      } catch {
        skipped++; // real poison pill (invalid JSON) — needs a human, don't loop it forever
      }
      if (Number(message.offset) + 1 >= high) resolve();
    },
  });
});

console.log(`Replayed ${replayed} message(s) to ${TOPICS.ORDERS_CREATED}; skipped ${skipped} unparseable.`);
await consumer.disconnect();
await producer.disconnect();
