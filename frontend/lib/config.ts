export const ORDER_API = process.env.NEXT_PUBLIC_ORDER_API ?? 'http://localhost:4001';
export const INVENTORY_API = process.env.NEXT_PUBLIC_INVENTORY_API ?? 'http://localhost:4003';
export const ANALYTICS_API = process.env.NEXT_PUBLIC_ANALYTICS_API ?? 'http://localhost:4004';

export interface OrderView {
  orderId: string;
  customerId: string;
  items: { productId: string; name: string; qty: number; price: number }[];
  total: number;
  status: string;
  createdAt: string;
  kafka?: { partition: number; offset: string };
  history: { status: string; source: string; message: string; at: string }[];
}
