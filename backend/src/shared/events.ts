/**
 * Event contracts (the "schema" of each topic).
 *
 * In production you would register these as Avro / Protobuf / JSON Schema in a
 * Schema Registry so producers can't break consumers. Here we keep TypeScript types
 * and add a `version` field so consumers can handle schema evolution.
 */
import { randomUUID } from 'node:crypto';

export interface OrderItem {
  productId: string;
  name: string;
  qty: number;
  price: number;
}

interface BaseEvent {
  eventId: string; // unique per event -> used for idempotent consumers (dedupe)
  version: 1;
  occurredAt: string;
}

export interface OrderCreatedEvent extends BaseEvent {
  eventType: 'OrderCreated';
  orderId: string;
  customerId: string;
  items: OrderItem[];
  total: number;
}

export interface PaymentProcessedEvent extends BaseEvent {
  eventType: 'PaymentProcessed';
  orderId: string;
  customerId: string;
  items: OrderItem[];
  amount: number;
  status: 'SUCCESS' | 'FAILED';
  reason?: string;
}

export interface InventoryReservedEvent extends BaseEvent {
  eventType: 'InventoryReserved';
  orderId: string;
  status: 'RESERVED' | 'OUT_OF_STOCK';
  items: OrderItem[];
}

export type OrderStatus =
  | 'CREATED'
  | 'PAYMENT_SUCCESS'
  | 'PAYMENT_FAILED'
  | 'INVENTORY_RESERVED'
  | 'OUT_OF_STOCK'
  | 'COMPLETED'
  | 'SENT_TO_DLQ';

export interface OrderStatusEvent extends BaseEvent {
  eventType: 'OrderStatusChanged';
  orderId: string;
  status: OrderStatus;
  source: string; // which service emitted it
  message: string;
}

export interface UserActivityEvent extends BaseEvent {
  eventType: 'UserActivity';
  activity: 'PAGE_VIEW' | 'PRODUCT_CLICK' | 'ADD_TO_CART';
  userId: string;
  path: string;
  productId?: string;
}

export const newEventBase = () => ({
  eventId: randomUUID(),
  version: 1 as const,
  occurredAt: new Date().toISOString(),
});

export function statusEvent(orderId: string, status: OrderStatus, source: string, message: string): OrderStatusEvent {
  return { ...newEventBase(), eventType: 'OrderStatusChanged', orderId, status, source, message };
}
