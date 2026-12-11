/**
 * Shared Kafka client factory.
 *
 * Every service creates ONE Kafka client (a lightweight object holding config)
 * and then creates producers / consumers / admin clients from it.
 *
 * KAFKA CONCEPT: "bootstrap servers" — you only need to list ONE reachable broker.
 * The client asks it for cluster metadata and discovers every other broker,
 * which partitions exist and who leads each partition.
 */
import { Kafka, logLevel, Partitioners, type Producer, type ProducerConfig } from 'kafkajs';

export const KAFKA_BROKERS = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');

export function createKafka(clientId: string): Kafka {
  return new Kafka({
    clientId, // shows up in broker logs, quotas and metrics — name it after the service
    brokers: KAFKA_BROKERS,
    logLevel: logLevel.WARN,
    // Client-side retries for *network/broker* errors (leader moved, broker restarting...).
    // We only tune the backoff: an idempotent producer must keep its default of "retry forever".
    retry: { initialRetryTime: 300 },
  });
}

/**
 * Create a "safe" producer:
 *  - idempotent: true  -> broker de-duplicates retries (no duplicates from network retries)
 *  - acks = -1 (all)   -> set per send(); leader waits for all in-sync replicas
 *  - DefaultPartitioner -> murmur2 hash of the key, same as the Java client,
 *                          so key "order-42" always lands on the same partition.
 */
export async function createProducer(kafka: Kafka, extra: Partial<ProducerConfig> = {}): Promise<Producer> {
  const producer = kafka.producer({
    createPartitioner: Partitioners.DefaultPartitioner,
    idempotent: true,
    maxInFlightRequests: 1, // KafkaJS requires 1 for idempotence (Java allows up to 5)
    allowAutoTopicCreation: false, // topics are created deliberately (see docs / create-topics script)
    ...extra,
  });
  await producer.connect();
  return producer;
}

/** Close Kafka clients cleanly on Ctrl+C so the consumer group rebalances immediately. */
export function onShutdown(fn: () => Promise<void>): void {
  let closing = false;
  for (const sig of ['SIGINT', 'SIGTERM'] as const) {
    process.on(sig, async () => {
      if (closing) return;
      closing = true;
      console.log(`\n[${sig}] shutting down gracefully...`);
      try {
        await fn();
      } finally {
        process.exit(0);
      }
    });
  }
}

export const log = (service: string) => (...args: unknown[]) =>
  console.log(new Date().toISOString().slice(11, 23), `[${service}]`, ...args);
