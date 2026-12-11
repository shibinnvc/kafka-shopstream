'use client';
/**
 * SHOP PAGE
 *  - GET  inventory-service /stock     (REST read; stock is maintained from Kafka events)
 *  - POST order-service /orders        (REST write; order-service PRODUCES `orders.created`)
 *  - POST /api/track (Next.js server)  (Next.js server PRODUCES `user.activity`)
 */
import { useEffect, useState } from 'react';
import Link from 'next/link';
import { INVENTORY_API, ORDER_API } from '@/lib/config';
import { getUserId, track } from '@/lib/track';

interface Product { productId: string; name: string; price: number; stock: number }
interface Placed { orderId: string; kafka: { topic: string; partition: number; offset: string } }

export default function ShopPage() {
  const [products, setProducts] = useState<Product[]>([]);
  const [cart, setCart] = useState<Record<string, number>>({});
  const [placed, setPlaced] = useState<Placed[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  async function loadStock() {
    try {
      const res = await fetch(`${INVENTORY_API}/stock`);
      setProducts(await res.json());
      setError(null);
    } catch {
      setError('Cannot reach inventory-service on :4003 — is the backend running?');
    }
  }

  useEffect(() => {
    track('PAGE_VIEW');
    loadStock();
    const t = setInterval(loadStock, 3000);
    return () => clearInterval(t);
  }, []);

  const add = (p: Product) => {
    track('ADD_TO_CART', { productId: p.productId });
    setCart((c) => ({ ...c, [p.productId]: (c[p.productId] ?? 0) + 1 }));
  };

  const total = products.reduce((s, p) => s + (cart[p.productId] ?? 0) * p.price, 0);

  async function placeOrder() {
    setBusy(true);
    try {
      const res = await fetch(`${ORDER_API}/orders`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          customerId: getUserId(),
          items: Object.entries(cart).map(([productId, qty]) => ({ productId, qty })),
        }),
      });
      const body = await res.json();
      if (!res.ok) throw new Error(body.error ?? res.statusText);
      setPlaced((p) => [body, ...p].slice(0, 5));
      setCart({});
      setError(null);
    } catch (e) {
      setError(`Order failed: ${(e as Error).message}`);
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="grid-2">
      <section>
        <h1>Products</h1>
        <p className="muted">Stock levels come from the compacted <code>product.stock</code> topic, via inventory-service.</p>
        {error && <div className="alert">{error}</div>}
        <div className="products">
          {products.map((p) => (
            <article key={p.productId} className="card product" onClick={() => track('PRODUCT_CLICK', { productId: p.productId })}>
              <div className="pid">{p.productId}</div>
              <h3>{p.name}</h3>
              <div className="price">${p.price}</div>
              <div className={p.stock > 0 ? 'stock' : 'stock out'}>{p.stock > 0 ? `${p.stock} in stock` : 'Out of stock'}</div>
              <button onClick={(e) => { e.stopPropagation(); add(p); }}>Add to cart</button>
            </article>
          ))}
        </div>
      </section>

      <aside>
        <div className="card">
          <h2>Cart</h2>
          {Object.keys(cart).length === 0 && <p className="muted">Empty. Tip: 2 × Gaming Laptop (&gt; $2000) gets declined by the bank.</p>}
          {Object.entries(cart).map(([id, qty]) => {
            const p = products.find((x) => x.productId === id);
            return <div key={id} className="row"><span>{qty} × {p?.name}</span><span>${(p?.price ?? 0) * qty}</span></div>;
          })}
          <div className="row total"><span>Total</span><span>${total}</span></div>
          <button className="primary" disabled={!total || busy} onClick={placeOrder}>
            {busy ? 'Publishing…' : 'Place order'}
          </button>
        </div>

        {placed.length > 0 && (
          <div className="card">
            <h2>Just published</h2>
            <p className="muted">The API answered <b>202 Accepted</b> right after writing to Kafka. Payment and inventory happen asynchronously.</p>
            {placed.map((o) => (
              <div key={o.orderId} className="published">
                <Link href="/orders">{o.orderId}</Link>
                <code>{o.kafka.topic} · partition {o.kafka.partition} · offset {o.kafka.offset}</code>
              </div>
            ))}
          </div>
        )}
      </aside>
    </div>
  );
}
