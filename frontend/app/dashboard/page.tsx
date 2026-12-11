'use client';
/**
 * KAFKA DASHBOARD — what an operator watches.
 *  - /stats : aggregates computed by analytics-service (a stream-processing consumer)
 *  - /lag   : consumer lag per group & partition (Admin API: log-end-offset − committed offset)
 *  - /dlq   : dead-lettered messages with their failure headers
 */
import { useEffect, useState } from 'react';
import { ANALYTICS_API } from '@/lib/config';

interface Stats {
  ordersCreated: number; revenue: number; paymentsSucceeded: number; paymentsFailed: number;
  ordersPerPartition: Record<string, number>; activity: Record<string, number>;
  productClicks: Record<string, number>; messagesPerTopic: Record<string, number>;
}
interface Lag { groupId: string; totalLag: number; partitions: { topic: string; partition: number; committed: number; logEnd: number; lag: number }[] }
interface Dlq { key: string | null; value: string; headers: Record<string, string>; offset: string }

export default function Dashboard() {
  const [stats, setStats] = useState<Stats | null>(null);
  const [lag, setLag] = useState<Lag[]>([]);
  const [dlq, setDlq] = useState<Dlq[]>([]);
  const [err, setErr] = useState<string | null>(null);

  useEffect(() => {
    const load = async () => {
      try {
        const [s, l, d] = await Promise.all(['stats', 'lag', 'dlq'].map((p) => fetch(`${ANALYTICS_API}/${p}`).then((r) => r.json())));
        setStats(s); setLag(Array.isArray(l) ? l : []); setDlq(d); setErr(null);
      } catch {
        setErr('Cannot reach analytics-service on :4004');
      }
    };
    load();
    const t = setInterval(load, 2000);
    return () => clearInterval(t);
  }, []);

  const maxPart = Math.max(1, ...Object.values(stats?.ordersPerPartition ?? {}));

  return (
    <section>
      <h1>Kafka dashboard</h1>
      {err && <div className="alert">{err}</div>}
      {stats && (
        <>
          <div className="kpis">
            <div className="card kpi"><span>Orders</span><b>{stats.ordersCreated}</b></div>
            <div className="card kpi"><span>Revenue</span><b>${stats.revenue.toLocaleString()}</b></div>
            <div className="card kpi"><span>Payments OK / failed</span><b>{stats.paymentsSucceeded} / {stats.paymentsFailed}</b></div>
            <div className="card kpi"><span>Page views</span><b>{stats.activity.PAGE_VIEW ?? 0}</b></div>
            <div className="card kpi"><span>DLQ messages</span><b>{dlq.length}</b></div>
          </div>

          <div className="grid-2">
            <div className="card">
              <h2>orders.created — messages per partition</h2>
              <p className="muted small">Key = orderId, hashed with murmur2 → roughly even spread.</p>
              {Object.entries(stats.ordersPerPartition).sort().map(([p, n]) => (
                <div key={p} className="bar"><span>{p}</span><div style={{ width: `${(n / maxPart) * 100}%` }} /><b>{n}</b></div>
              ))}
            </div>
            <div className="card">
              <h2>Messages consumed per topic</h2>
              {Object.entries(stats.messagesPerTopic).map(([t, n]) => (
                <div key={t} className="row"><code>{t}</code><b>{n}</b></div>
              ))}
              <h2 style={{ marginTop: 16 }}>Clickstream (user.activity)</h2>
              {Object.entries(stats.activity).map(([a, n]) => <div key={a} className="row"><span>{a}</span><b>{n}</b></div>)}
            </div>
          </div>
        </>
      )}

      <div className="card">
        <h2>Consumer lag</h2>
        <p className="muted small">Lag = log-end offset − committed offset. Growing lag ⇒ consumers can&apos;t keep up ⇒ add instances (up to #partitions).</p>
        <table>
          <thead><tr><th>Group</th><th>Topic</th><th>Partition</th><th>Committed</th><th>Log end</th><th>Lag</th></tr></thead>
          <tbody>
            {lag.flatMap((g) => g.partitions.map((p) => (
              <tr key={`${g.groupId}-${p.topic}-${p.partition}`} className={p.lag > 0 ? 'lagging' : ''}>
                <td>{g.groupId}</td><td><code>{p.topic}</code></td><td>{p.partition}</td><td>{p.committed}</td><td>{p.logEnd}</td><td><b>{p.lag}</b></td>
              </tr>
            )))}
          </tbody>
        </table>
      </div>

      <div className="card">
        <h2>Dead Letter Queue (orders.created.dlq)</h2>
        {dlq.length === 0 ? <p className="muted">Empty. Set PAYMENT_TRANSIENT_FAILURE_RATE=0.9 to fill it, then run <code>npm run replay-dlq</code>.</p> : (
          <table>
            <thead><tr><th>Offset</th><th>Key</th><th>Error</th><th>Origin</th></tr></thead>
            <tbody>
              {dlq.map((m) => (
                <tr key={m.offset}><td>{m.offset}</td><td>{m.key}</td><td>{m.headers['dlq.error']}</td>
                  <td><code>p{m.headers['dlq.original.partition']}@{m.headers['dlq.original.offset']}</code></td></tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </section>
  );
}
