/**
 * SERVER-ONLY Kafka producer for Next.js (used by Route Handlers / Server Actions).
 *
 * Why a singleton on globalThis?
 *  - Opening a Kafka connection is expensive (TCP + metadata fetch). Do it once per server
 *    process and reuse it for every request — never connect/disconnect per request.
 *  - In `next dev`, modules are hot-reloaded; caching on globalThis prevents leaking
 *    a new producer on every file save.
 *
 * Serverless note: on Vercel/Lambda, each function instance keeps its own producer while warm.
 * For very spiky traffic prefer an HTTP proxy (Kafka REST Proxy) or a queue in front of Kafka.
 */
import 'server-only';
import { Kafka, Partitioners, logLevel, type Producer } from 'kafkajs';

const globalForKafka = globalThis as unknown as { kafkaProducer?: Promise<Producer> };

async function connect(): Promise<Producer> {
  const kafka = new Kafka({
    clientId: 'nextjs-web',
    brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
    logLevel: logLevel.WARN,
  });
  const producer = kafka.producer({
    createPartitioner: Partitioners.DefaultPartitioner,
    allowAutoTopicCreation: false,
  });
  await producer.connect();
  return producer;
}

export function getProducer(): Promise<Producer> {
  if (!globalForKafka.kafkaProducer) {
    globalForKafka.kafkaProducer = connect().catch((err) => {
      globalForKafka.kafkaProducer = undefined; // allow a retry on the next request
      throw err;
    });
  }
  return globalForKafka.kafkaProducer;
}
