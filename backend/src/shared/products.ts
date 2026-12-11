/** Static product catalog (a real app would keep this in a database). */
export const PRODUCTS = [
  { productId: 'p-100', name: 'Mechanical Keyboard', price: 89, initialStock: 25 },
  { productId: 'p-200', name: 'Wireless Mouse', price: 29, initialStock: 50 },
  { productId: 'p-300', name: '27" 4K Monitor', price: 349, initialStock: 10 },
  { productId: 'p-400', name: 'USB-C Dock', price: 129, initialStock: 15 },
  { productId: 'p-500', name: 'Noise-Cancelling Headphones', price: 249, initialStock: 5 },
  { productId: 'p-600', name: 'Gaming Laptop', price: 1499, initialStock: 3 },
];

export const PRODUCT_BY_ID = new Map(PRODUCTS.map((p) => [p.productId, p]));
