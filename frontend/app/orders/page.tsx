'use client';
/**
 * LIVE ORDERS PAGE — Kafka events pushed to the browser in real time.
 *
 *  Kafka topic `order.status` ──▶ order-service consumer ──▶ SSE (/events) ──▶ EventSource here
 *
 * The browser keeps ONE HTTP connection open; the server writes `data: {...}` lines whenever
 * a status event is consumed from Kafka. (WebSockets work too; SSE is simpler for one-way push.)
 */
import { useEffect, useState } from 'react';
import { ORDER_API, type OrderView } from '@/lib/config';

const STATUS_CLASS: Record<string, string> = {
  CREATED: 'st-blue', PAYMENT_SUCCESS: 'st-blue', INVENTORY_RESERVED: 'st-blue',
  COMPLETED: 'st-green', PAYMENT_FAILED: 'st-red', OUT_OF_STOCK: 'st-red', SENT_TO_DLQ: 'st-amber',
};

export default function OrdersPage() {
  const [orders, setOrders] = useState<Record<string, OrderView>>({});
  const [connected, setConnected] = useState(false);

  useEffect(() => {
    // 1. initial snapshot over REST
    fetch(`${ORDER_API}/orders`)
      .then((r) => r.json())
      .then((list: OrderView[]) => setOrders(Object.fromEntries(list.map((o) => [o.orderId, o]))))
      .catch(() => {});

    // 2. live updates over SSE (EventSource reconnects automatically if the server restarts)
    const es = new EventSource(`${ORDER_API}/events`);
    es.onopen = () => setConnected(true);
    es.onerror = () => setConnected(false);
    es.onmessage = (msg) => {
      const data = JSON.parse(msg.data);
      if (data.type === 'order-updated') {
        setOrders((prev) => ({ ...prev, [data.order.orderId]: data.order }));
      }
    };
    return () => es.close();
  }, []);

  const list = Object.values(orders).sort((a, b) => b.createdAt.localeCompare(a.createdAt));

  return (
    <section>
      <h1>Live orders <span className={connected ? 'pill live' : 'pill'}>{connected ? '● streaming' : '○ disconnected'}</span></h1>
      <p className="muted">Each row is rebuilt from the Kafka log. Restart order-service and it replays <code>orders.created</code> + <code>order.status</code> from offset 0.</p>
      {list.length === 0 && <p>No orders yet — place one in the shop.</p>}
      <div className="orders">
        {list.map((o) => (
          <article key={o.orderId} className="card order">
            <header>
              <strong>{o.orderId}</strong>
              <span className={`badge ${STATUS_CLASS[o.status] ?? ''}`}>{o.status}</span>
            </header>
            <div className="muted small">
              {o.customerId} · ${o.total} · {o.items.map((i) => `${i.qty}× ${i.name}`).join(', ')}
              {o.kafka && <> · <code>p{o.kafka.partition}@{o.kafka.offset}</code></>}
            </div>
            <ol className="timeline">
              {o.history.map((h, i) => (
                <li key={i}>
                  <span className={`badge ${STATUS_CLASS[h.status] ?? ''}`}>{h.status}</span>
                  <span>{h.message}</span>
                  <span className="muted small">{h.source} · {new Date(h.at).toLocaleTimeString()}</span>
                </li>
              ))}
            </ol>
          </article>
        ))}
      </div>
    </section>
  );
}
