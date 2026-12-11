/**
 * Single source of truth for topic names and their configuration.
 *
 * Naming convention: <domain>.<event-in-past-tense>   (events are FACTS that already happened)
 */
export const TOPICS = {
  ORDERS_CREATED: 'orders.created', // OrderCreated events           (producer: order-service)
  PAYMENTS_PROCESSED: 'payments.processed', // PaymentProcessed events (producer: payment-service)
  INVENTORY_RESERVED: 'inventory.reserved', // InventoryReserved events (producer: inventory-service)
  ORDER_STATUS: 'order.status', // status timeline of every order    (producer: all services)
  ORDERS_DLQ: 'orders.created.dlq', // Dead Letter Queue for orders we could not process
  USER_ACTIVITY: 'user.activity', // clickstream from the Next.js server (high volume)
  PRODUCT_STOCK: 'product.stock', // COMPACTED: latest stock level per productId
} as const;

export interface TopicSpec {
  topic: string;
  numPartitions: number;
  configs?: { name: string; value: string }[];
  why: string;
}

export const TOPIC_SPECS: TopicSpec[] = [
  {
    topic: TOPICS.ORDERS_CREATED,
    numPartitions: 6,
    configs: [{ name: 'retention.ms', value: String(7 * 24 * 60 * 60 * 1000) }], // 7 days
    why: '6 partitions => up to 6 payment-service instances can work in parallel',
  },
  { topic: TOPICS.PAYMENTS_PROCESSED, numPartitions: 3, why: 'inventory-service consumes this' },
  { topic: TOPICS.INVENTORY_RESERVED, numPartitions: 3, why: 'downstream fulfilment / shipping' },
  { topic: TOPICS.ORDER_STATUS, numPartitions: 3, why: 'drives the live order timeline in the UI' },
  {
    topic: TOPICS.ORDERS_DLQ,
    numPartitions: 1,
    configs: [{ name: 'retention.ms', value: String(30 * 24 * 60 * 60 * 1000) }], // keep 30 days
    why: 'poison / failed messages parked for inspection and replay',
  },
  {
    topic: TOPICS.USER_ACTIVITY,
    numPartitions: 3,
    configs: [
      { name: 'retention.ms', value: String(24 * 60 * 60 * 1000) }, // 1 day — clickstream is cheap
      { name: 'compression.type', value: 'producer' },
    ],
    why: 'high-volume clickstream produced directly by the Next.js server',
  },
  {
    topic: TOPICS.PRODUCT_STOCK,
    numPartitions: 1,
    configs: [
      { name: 'cleanup.policy', value: 'compact' }, // keep only the LATEST value per key
      { name: 'min.cleanable.dirty.ratio', value: '0.01' }, // compact aggressively (demo)
      { name: 'segment.ms', value: '60000' }, // roll segments every minute so compaction can run
    ],
    why: 'compacted "table": key=productId, value=current stock',
  },
];
