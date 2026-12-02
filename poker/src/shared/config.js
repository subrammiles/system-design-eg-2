import { networkInterfaces } from 'node:os';

const ownIp = () => Object.values(networkInterfaces()).flat().find((i) => i.family === 'IPv4' && !i.internal)?.address ?? '127.0.0.1';
const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  port: num('PORT', 3000),
  authSecret: env('AUTH_SECRET', 'dev-only-auth-secret'),
  internalSecret: env('INTERNAL_SECRET', 'dev-only-internal-secret'), // gateway -> game server
  databaseUrl: env('DATABASE_URL', 'postgres://poker:poker@localhost:5432/poker'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  // a game server registers its IP address, not a host name: resolving the name of a server that just died can
  // hang for seconds (and Node's few DNS threads then block the lookups for the healthy servers too)
  server: { id: env('SERVER_ID', 'game-local'), url: env('SERVER_URL', `http://${ownIp()}:${num('PORT', 3000)}`) },
  timing: {
    turnMs: num('TURN_MS', 20_000),        // per decision; then auto-check / auto-fold
    graceMs: num('GRACE_MS', 30_000),      // disconnected player keeps the seat this long
    nextHandMs: num('NEXT_HAND_MS', 3_000),
    leaseMs: num('LEASE_MS', 3_000),       // table ownership lease (a crashed server loses its tables after this)
  },
  snapshotEvery: num('SNAPSHOT_EVERY', 50),
  stakes: {
    '5/10': { sb: 5, bb: 10, minBuyIn: 200, maxBuyIn: 2000, maxSeats: 6 },
    '25/50': { sb: 25, bb: 50, minBuyIn: 1000, maxBuyIn: 10000, maxSeats: 6 },
    '50/100': { sb: 50, bb: 100, minBuyIn: 1000, maxBuyIn: 20000, maxSeats: 2 },
  },
  matchmaking: { ratingWindow: 200 },
  startingChips: 10_000,
  chat: { perWindow: 3, windowMs: 2000, banned: ['idiot', 'scam', 'cheat'] },
  fraud: { dumpFoldShare: 0.25, dumpHands: 3 },
};
