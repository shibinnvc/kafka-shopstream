/**
 * POST /api/track   — Next.js Route Handler that PRODUCES to Kafka.
 *
 *  Browser ──fetch/sendBeacon──▶ Next.js server (this file) ──Kafka protocol──▶ topic `user.activity`
 *
 * This is the "Backend-for-Frontend" (BFF) pattern: the browser never talks to Kafka directly
 * (no TCP sockets in browsers, and you must never expose brokers/credentials publicly).
 * The Next.js server validates the input, enriches it, and produces the event.
 */
import { NextResponse } from 'next/server';
import { randomUUID } from 'node:crypto';
import { getProducer } from '@/lib/kafka-producer';

export const runtime = 'nodejs'; // kafkajs needs Node.js APIs (net/tls) — NOT the Edge runtime

const ALLOWED = new Set(['PAGE_VIEW', 'PRODUCT_CLICK', 'ADD_TO_CART']);

export async function POST(req: Request) {
  const body = await req.json().catch(() => null);
  if (!body || !ALLOWED.has(body.activity) || typeof body.userId !== 'string') {
    return NextResponse.json({ error: 'invalid event' }, { status: 400 });
  }

  const event = {
    eventId: randomUUID(),
    version: 1,
    occurredAt: new Date().toISOString(),
    eventType: 'UserActivity',
    activity: body.activity,
    userId: body.userId,
    path: String(body.path ?? '/'),
    productId: body.productId ? String(body.productId) : undefined,
    userAgent: req.headers.get('user-agent') ?? undefined, // server-side enrichment
  };

  try {
    const producer = await getProducer();
    // acks: 1 -> only the leader must persist. Fast; losing a rare click is acceptable.
    // Compare with orders, which use acks: -1 (all). Choose durability per use case!
    const [meta] = await producer.send({
      topic: 'user.activity',
      acks: 1,
      messages: [{ key: event.userId, value: JSON.stringify(event) }], // key=userId => per-user ordering
    });
    return NextResponse.json({ ok: true, partition: meta.partition, offset: meta.baseOffset });
  } catch (err) {
    console.error('[api/track] Kafka produce failed', err);
    // Tracking must never break the shopping experience -> 202, fire-and-forget semantics.
    return NextResponse.json({ ok: false }, { status: 202 });
  }
}
