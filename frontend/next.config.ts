import type { NextConfig } from 'next';

const nextConfig: NextConfig = {
  // kafkajs is a Node.js library (raw TCP sockets). Keep it out of the bundler and
  // load it with plain `require` on the server. It can NEVER run in the browser.
  serverExternalPackages: ['kafkajs'],
};

export default nextConfig;
