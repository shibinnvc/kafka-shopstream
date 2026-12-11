'use client';
/**
 * Browser-side tracking helper. It calls OUR Next.js route (/api/track), never Kafka.
 * navigator.sendBeacon survives page navigation/unload — ideal for analytics events.
 */
export function getUserId(): string {
  let id = localStorage.getItem('shopstream-user');
  if (!id) {
    id = `user-${Math.random().toString(36).slice(2, 8)}`;
    localStorage.setItem('shopstream-user', id);
  }
  return id;
}

export function track(activity: 'PAGE_VIEW' | 'PRODUCT_CLICK' | 'ADD_TO_CART', extra: { productId?: string } = {}) {
  const payload = JSON.stringify({ activity, userId: getUserId(), path: location.pathname, ...extra });
  const blob = new Blob([payload], { type: 'application/json' });
  if (!navigator.sendBeacon?.('/api/track', blob)) {
    fetch('/api/track', { method: 'POST', body: payload, headers: { 'content-type': 'application/json' }, keepalive: true });
  }
}
