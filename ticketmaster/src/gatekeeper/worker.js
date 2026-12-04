// Waiting-room gatekeeper: lets users out of each live event's queue at a fixed rate.
//
//   queue:{event}     ZSET user -> score. Joined BEFORE the sale: random score in [0, 1), so
//                     arriving early (or with 1,000 bots refreshing at 9:59:59) gives no edge.
//                     Joined AFTER: 1 + arrival number, i.e. first come, first served, behind them.
//   admitted:{event}  SET of users allowed in; they pick up a signed access token from the API.
//
// The admission rate is what protects the booking system: it sees at most ADMIT_PER_SEC new
// shoppers per second, however many millions are waiting.
import { config, createPg, createRedis, retry } from '../shared/clients.js';

const pg = createPg(2);
const redis = createRedis();
await retry('postgres', () => pg.query('SELECT 1'));

const TICK_MS = 250;
const perTick = Math.max(1, Math.round((config.admitPerSec * TICK_MS) / 1000));

for (;;) {
  try {
    const { rows } = await pg.query('SELECT id FROM events WHERE queue_enabled AND sale_starts_at <= now()');
    for (const { id } of rows) {
      const popped = await redis.zpopmin(`queue:{${id}}`, perTick); // [member, score, member, score ...]
      const users = popped.filter((_, i) => i % 2 === 0);
      if (users.length) await redis.sadd(`admitted:{${id}}`, ...users);
    }
  } catch (err) {
    console.error('[gatekeeper]', err.message);
  }
  await new Promise((r) => setTimeout(r, TICK_MS));
}
