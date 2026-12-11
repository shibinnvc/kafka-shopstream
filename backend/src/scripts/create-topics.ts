/**
 * OPTIONAL helper: creates all topics with the Admin API.
 *
 * The study guide asks you to create topics MANUALLY with `kafka-topics.sh` first
 * (that is the point of learning!). Use this script only to reset quickly.
 *
 *   npm run topics                     # replication factor 1 (single broker)
 *   REPLICATION_FACTOR=3 npm run topics # on the 3-broker cluster
 */
import { createKafka } from '../shared/kafka.js';
import { TOPIC_SPECS } from '../shared/topics.js';

const replicationFactor = Number(process.env.REPLICATION_FACTOR ?? 1);

const kafka = createKafka('topic-admin');
const admin = kafka.admin();
await admin.connect();

const existing = new Set(await admin.listTopics());
const toCreate = TOPIC_SPECS.filter((t) => !existing.has(t.topic));

if (toCreate.length) {
  await admin.createTopics({
    waitForLeaders: true,
    topics: toCreate.map((t) => ({
      topic: t.topic,
      numPartitions: t.numPartitions,
      replicationFactor,
      configEntries: t.configs,
    })),
  });
}

for (const t of TOPIC_SPECS) {
  console.log(`${existing.has(t.topic) ? 'exists ' : 'created'}  ${t.topic.padEnd(22)} partitions=${t.numPartitions}  — ${t.why}`);
}

const meta = await admin.fetchTopicMetadata({ topics: TOPIC_SPECS.map((t) => t.topic) });
console.log('\nPartition leaders:');
for (const t of meta.topics) {
  console.log(`  ${t.name}: ` + t.partitions.map((p) => `p${p.partitionId}->broker${p.leader}`).join(', '));
}
await admin.disconnect();
