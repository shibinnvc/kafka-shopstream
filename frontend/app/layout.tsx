import type { Metadata } from 'next';
import Link from 'next/link';
import './globals.css';

export const metadata: Metadata = {
  title: 'ShopStream — learn Kafka by building',
  description: 'Event-driven e-commerce demo: Next.js + Node.js microservices + Apache Kafka',
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>
        <header className="topbar">
          <span className="brand">ShopStream<span className="dot">.</span></span>
          <nav>
            <Link href="/">Shop</Link>
            <Link href="/orders">Live orders</Link>
            <Link href="/dashboard">Kafka dashboard</Link>
          </nav>
        </header>
        <main>{children}</main>
      </body>
    </html>
  );
}
