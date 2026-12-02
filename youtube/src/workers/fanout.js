// Subscription feeds: hybrid fan-out.
//   small channel (<= FANOUT_LIMIT subscribers)  fan-out on WRITE: one INSERT ... SELECT puts the new
//                                                video in every subscriber's inbox (cheap reads later)
//   big channel                                  fan-out on READ: nothing written; the feed query pulls
//                                                its recent uploads when a subscriber opens the feed
// (Writing 50 M inbox rows for one celebrity upload is the classic failure this avoids.)
import { config } from '../shared/config.js';
import { consume, createPg, retry } from '../shared/clients.js';

const pool = createPg(3);
await retry('postgres', () => pool.query('SELECT 1 FROM feed_inbox LIMIT 1'));
await consume('fanout', [config.topics.catalog], async (e) => {
  if (!['VIDEO_PUBLISHED', 'LIVE_STARTED'].includes(e.type)) return;
  const v = (await pool.query('SELECT v.video_id, v.channel_id, v.published_at, v.created_at, u.subscriber_count, u.handle FROM videos v JOIN users u ON u.user_id = v.channel_id WHERE v.video_id = $1', [e.video_id])).rows[0];
  if (!v || v.duplicate_of) return;
  if (v.subscriber_count > config.feed.fanoutLimit) {
    console.log(`[fanout] @${v.handle} has ${v.subscriber_count} subscribers -> fan-out on read`);
    return;
  }
  const r = await pool.query(`INSERT INTO feed_inbox (user_id, video_id, channel_id, published_at)
    SELECT subscriber_id, $1, $2, $3 FROM subscriptions WHERE channel_id = $2 ON CONFLICT DO NOTHING`, [v.video_id, v.channel_id, v.published_at ?? v.created_at]);
  console.log(`[fanout] @${v.handle}: ${v.video_id} written to ${r.rowCount} inboxes`);
});
console.log('[fanout] consuming', config.topics.catalog);
