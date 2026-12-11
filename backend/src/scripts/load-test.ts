/**
 * Load generator: creates many orders through the order-service HTTP API.
 * Use it to watch partitions fill up, consumer lag grow, and rebalancing happen.
 *
 *   npm run load            # 50 orders
 *   COUNT=500 npm run load
 */
import { PRODUCTS } from '../shared/products.js';

const COUNT = Number(process.env.COUNT ?? 50);
const API = process.env.ORDER_API ?? 'http://localhost:4001';

const pick = <T>(arr: T[]) => arr[Math.floor(Math.random() * arr.length)];
const partitions: Record<number, number> = {};

for (let i = 0; i < COUNT; i++) {
  const items = [{ productId: pick(PRODUCTS.slice(0, 5)).productId, qty: 1 }];
  const res = await fetch(`${API}/orders`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ customerId: `cust-${1 + Math.floor(Math.random() * 20)}`, items }),
  });
  const body = (await res.json()) as { kafka?: { partition: number } };
  if (body.kafka) partitions[body.kafka.partition] = (partitions[body.kafka.partition] ?? 0) + 1;
}

console.log(`Sent ${COUNT} orders. Distribution across orders.created partitions (key = orderId):`);
console.table(partitions);
