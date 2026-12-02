// End-to-end scenario against the running stack. Every step asserts.
//   node scripts/demo.js      (API :8300; PostgreSQL :5450 and Redis :6400 for verification / the counter benchmark)
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import Redis from 'ioredis';
import pg from 'pg';
import WebSocket from 'ws';
import { cmpId, decodeSnowflake } from '../src/shared/rules.js';

const API = process.env.API ?? 'http://localhost:8300';
const TAG = randomBytes(2).toString('hex');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const info = (t) => console.log(`    ${t}`);
let checks = 0;
const check = (c, m) => { assert.ok(c, m); checks++; console.log(`  \x1b[32m✔\x1b[0m ${m}`); };
async function api(method, path, { token, body, raw } = {}) {
  const r = await fetch(`${API}${path}`, { method, headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }) }, body: body && JSON.stringify(body) });
  const json = await r.json().catch(() => null);
  if (raw) return { status: r.status, json };
  if (!r.ok) throw new Error(`${method} ${path} -> ${r.status} ${JSON.stringify(json)}`);
  return json;
}
async function waitFor(what, fn, ms = 15_000, every = 200) {
  const t0 = Date.now();
  for (;;) { const v = await fn(); if (v) return v; if (Date.now() - t0 > ms) throw new Error(`timed out: ${what}`); await sleep(every); }
}
const user = (h) => api('POST', '/users', { body: { handle: `${h}_${TAG}` } });
const follow = (who, whom) => api('POST', `/users/${whom.user_id}/follow`, { token: who.token });
const tweet = (who, text, extra = {}) => api('POST', '/tweets', { token: who.token, body: { text, ...extra } });
const timeline = (who, q = '') => api('GET', `/timeline?${q}`, { token: who.token });
const pool = (n, fn) => Promise.all(Array.from({ length: n }, (_, i) => fn(i)));
const stats = () => api('GET', '/admin/stats');

async function main() {
  const db = new pg.Pool({ connectionString: process.env.PG ?? 'postgres://tw:tw@localhost:5450/twitter', max: 64 });
  const redis = new Redis(process.env.REDIS ?? 'redis://localhost:6400');
  try {
    // ================================================================ push fan-out
    step('Fan-out on write: a normal user\'s tweet is pushed into each active follower\'s timeline');
    const [alice, bob, cat, dan, eve] = await Promise.all(['alice', 'bob', 'cat', 'dan', 'eve'].map(user));
    for (const u of [bob, cat, dan, eve]) await follow(u, alice);
    for (const u of [bob, cat, dan]) await timeline(u); // active users: their home timeline is materialised
    const s0 = (await stats()).fanout;
    const t1 = await tweet(alice, `Designing feeds today #systemdesign ${TAG}`);
    const d = decodeSnowflake(t1.tweet_id);
    check(d.machine === 1 && Math.abs(d.ms - Date.now()) < 5000, `tweet id ${t1.tweet_id} is a Snowflake: created ${new Date(d.ms).toISOString().slice(11, 23)} on machine ${d.machine} (ids sort by time, no coordination)`);
    for (const u of [bob, cat, dan]) await waitFor('pushed', async () => (await timeline(u)).tweets[0]?.tweet_id === t1.tweet_id, 10_000);
    const s1 = (await stats()).fanout;
    check(Number(s1.pushed_writes) - Number(s0.pushed_writes ?? 0) === 3 && Number(s1.inactive_skipped) - Number(s0.inactive_skipped ?? 0) === 1,
      'pushed to 3 active followers (3 timeline writes); eve, who never opened the app, was skipped');
    const eveTl = await timeline(eve);
    check(eveTl.rebuilt?.rebuilt >= 1 && eveTl.tweets[0].tweet_id === t1.tweet_id, `eve opens the app: no cached timeline -> rebuilt by PULLING her followees' last ${3} days (${eveTl.rebuilt.rebuilt} tweet)`);

    // ================================================================ celebrity
    step('Celebrities: fan-out on read (pull) - and a user switches strategy as they grow');
    const star = await user('star');
    const fans = await pool(55, (i) => user(`fan${i}`));
    for (const f of fans) await follow(f, star);
    await follow(bob, star);
    check((await api('GET', `/users/star_${TAG}`)).strategy.startsWith('pull'), 'star (56 followers, threshold 50) is served by the PULL model');
    const sp0 = (await stats()).fanout;
    const st = await tweet(star, `Big announcement ${TAG} #launch`);
    await sleep(1500);
    const sp1 = (await stats()).fanout;
    const bt = await waitFor('pulled', async () => { const t = await timeline(bob); return t.tweets.some((x) => x.tweet_id === st.tweet_id) && t; });
    check(Number(sp1.pull_skipped_writes) - Number(sp0.pull_skipped_writes ?? 0) === 56 && Number(sp1.pushed_writes) === Number(sp0.pushed_writes),
      `star tweets: 0 timeline writes (56 avoided); bob still sees it - merged in at read time from ${bt.pulled_from_celebrities} celebrity he follows`);
    const rising = await user('rising');
    const rf = await pool(49, (i) => user(`rf${i}`));
    for (const f of rf) await follow(f, rising);
    await timeline(rf[0]);
    const r1 = await tweet(rising, `just ${TAG} things`);
    await waitFor('rising pushed', async () => (await timeline(rf[0])).tweets[0]?.tweet_id === r1.tweet_id);
    const s2 = (await stats()).fanout;
    await follow(cat, rising); // the 50th follower
    const r2 = await tweet(rising, `now famous ${TAG}`);
    await sleep(1500);
    const s3 = (await stats()).fanout;
    check(Number(s3.pull_skipped_writes) - Number(s2.pull_skipped_writes) === 50 && (await timeline(rf[0])).tweets[0]?.tweet_id === r2.tweet_id,
      'rising (49 followers) was PUSHED; the 50th follower flips them to PULL - their next tweet writes nothing, followers still see it');

    // ================================================================ pagination
    step('Cursor pagination: stable while new tweets keep arriving');
    const writer = await user('writer');
    const reader = await user('reader');
    await follow(reader, writer);
    await timeline(reader);
    const posted = [];
    for (let i = 0; i < 45; i++) posted.push((await tweet(writer, `post ${i} ${TAG}`)).tweet_id);
    await waitFor('45 pushed', async () => (await redis.zcard(`tl:${reader.user_id}`)) >= 45);
    const seen = [];
    let cursor = '';
    for (let page = 0; page < 5; page++) {
      const p = await timeline(reader, cursor ? `cursor=${cursor}` : '');
      seen.push(...p.tweets.map((t) => t.tweet_id));
      for (let i = 0; i < 3; i++) await tweet(writer, `breaking ${page}.${i} ${TAG}`); // new tweets while scrolling
      if (!p.next_cursor) break;
      cursor = p.next_cursor;
    }
    const mine = seen.filter((x) => posted.includes(x));
    check(new Set(seen).size === seen.length && mine.length === 45 && seen.every((x, i) => i === 0 || cmpId(seen[i - 1], x) > 0),
      `scrolled ${seen.length} tweets in pages of 20 while 15 new ones arrived: no duplicates, no gaps, strictly newest-first (the cursor is the last Snowflake id)`);

    // ================================================================ feed gap
    step('Feed gap: a cached timeline is evicted (user away for days) -> rebuilt with a pull');
    await redis.del(`tl:${bob.user_id}`, `tlbuilt:${bob.user_id}`);
    const back = await timeline(bob);
    check(back.rebuilt?.rebuilt >= 1 && back.tweets.some((t) => t.tweet_id === t1.tweet_id) && back.tweets.some((t) => t.tweet_id === st.tweet_id),
      `cache miss -> rebuilt from followees' recent tweets (${back.rebuilt.rebuilt}) + celebrity tweets pulled live`);

    // ================================================================ retweets, replies, delete
    step('Retweets are pointers; replies form a thread; deleting the original');
    const rt = await api('POST', `/tweets/${t1.tweet_id}/retweet`, { token: cat.token });
    const again = await api('POST', `/tweets/${t1.tweet_id}/retweet`, { token: cat.token, raw: true });
    const rtv = await api('GET', `/tweets/${rt.tweet_id}`);
    check(rtv.kind === 'RETWEET' && rtv.text === null && rtv.original.text.includes('Designing feeds') && again.status === 409,
      'a retweet stores only a pointer (text null) and renders the original; retweeting twice -> 409');
    await tweet(bob, 'Great thread!', { reply_to: t1.tweet_id });
    await tweet(dan, 'Agree with @' + `bob_${TAG}`, { reply_to: t1.tweet_id });
    const thread = await api('GET', `/tweets/${t1.tweet_id}`);
    check(thread.thread.length === 2 && thread.replies === 2 && thread.retweets === 1, 'two replies in the thread; counts: 2 replies, 1 retweet');
    const doomed = await tweet(alice, `delete me ${TAG}`);
    const rt2 = await api('POST', `/tweets/${doomed.tweet_id}/retweet`, { token: dan.token });
    await api('DELETE', `/tweets/${doomed.tweet_id}`, { token: alice.token });
    const gone = await api('GET', `/tweets/${rt2.tweet_id}`);
    check(gone.original.unavailable === true, 'original deleted -> every retweet shows "This post is unavailable" (nothing was copied)');

    // ================================================================ viral likes
    step('Viral tweet: 300 people like it at once - sharded counter');
    const likers = await pool(300, (i) => user(`liker${i}`));
    await pool(300, (i) => api('POST', `/tweets/${t1.tweet_id}/like`, { token: likers[i].token }));
    const dup = await api('POST', `/tweets/${t1.tweet_id}/like`, { token: likers[0].token });
    const shards = (await db.query('SELECT count(*)::int AS n FROM like_counter WHERE tweet_id = $1', [t1.tweet_id])).rows[0].n;
    const viral = await api('GET', `/tweets/${t1.tweet_id}`);
    check(viral.likes === 300 && !dup.changed && shards >= 10, `300 likes counted exactly (a second like by the same user is ignored), spread over ${shards} counter rows`);
    // Benchmark the same idea directly on PostgreSQL: one hot row vs 16 rows, 2000 concurrent increments.
    await db.query(`INSERT INTO like_counter (tweet_id, shard, n) VALUES ('bench1-${TAG}', 0, 0)`);
    const bench = async (shardsN, id) => {
      const t0 = Date.now();
      await pool(2000, () => db.query(`INSERT INTO like_counter (tweet_id, shard, n) VALUES ($1, $2, 1) ON CONFLICT (tweet_id, shard) DO UPDATE SET n = like_counter.n + 1`,
        [id, Math.floor(Math.random() * shardsN)]));
      return Date.now() - t0;
    };
    const single = await bench(1, `bench1-${TAG}`);
    const sharded = await bench(16, `bench16-${TAG}`);
    const total = (await db.query(`SELECT sum(n)::int AS n FROM like_counter WHERE tweet_id = $1`, [`bench16-${TAG}`])).rows[0].n;
    check(total === 2000 && sharded < single, `2000 concurrent increments: one hot row ${single} ms vs 16 shards ${sharded} ms (${(single / sharded).toFixed(1)}x faster - no queue on one row lock)`);

    // ================================================================ ranking
    step('"Following" is chronological; "For You" ranks (engagement, affinity, recency)');
    for (const t of posted.slice(0, 5)) await api('POST', `/tweets/${t}/like`, { token: bob.token }); // bob engages with writer a lot
    await follow(bob, writer);
    await follow(bob, dan);
    await sleep(500);
    const fresh = await tweet(dan, `my lunch was fine ${TAG}`);
    await waitFor('dan pushed', async () => (await timeline(bob)).tweets.some((t) => t.tweet_id === fresh.tweet_id));
    const following = await timeline(bob);
    const foryou = await timeline(bob, 'mode=foryou');
    const pos = (list, id) => { const i = list.findIndex((t) => t.tweet_id === id || t.original?.tweet_id === id); return i < 0 ? Infinity : i; }; // not on page 1 = ranked lower
    info(`Following: ${following.tweets.slice(0, 3).map((t) => (t.text ?? 'RT').slice(0, 22)).join(' | ')}`);
    info(`For You (${foryou.candidates} candidates): ${foryou.tweets.slice(0, 3).map((t) => `${(t.text ?? `RT ${t.original?.text}`).slice(0, 22)} [${t.score}]`).join(' | ')}`);
    check(pos(following.tweets, fresh.tweet_id) < pos(following.tweets, t1.tweet_id) && pos(foryou.tweets, t1.tweet_id) < pos(foryou.tweets, fresh.tweet_id),
      'Following: dan\'s newest low-engagement tweet is on top and alice\'s viral one is not even on page 1; For You puts the viral one first (300 likes + retweet + bob\'s affinity beat recency)');

    step('Unfollow removes the followee\'s tweets from the timeline');
    await waitFor('dan in bob', async () => (await timeline(bob)).tweets.some((t) => t.user_id === dan.user_id));
    await api('DELETE', `/users/${dan.user_id}/follow`, { token: bob.token });
    await waitFor('dan gone', async () => !(await timeline(bob)).tweets.some((t) => t.user_id === dan.user_id && t.kind === 'TWEET'));
    check(true, 'bob unfollowed dan -> dan\'s tweets were removed from bob\'s timeline');

    // ================================================================ notifications
    step('Notifications: high priority immediately, low priority batched into a digest');
    const ws = new WebSocket(`${API.replace('http', 'ws')}/ws?token=${alice.token}`);
    const pushed = [];
    ws.on('message', (m) => pushed.push(JSON.parse(m)));
    await new Promise((r) => ws.once('open', r));
    const newbie = await user('newbie');
    const t0 = Date.now();
    await follow(newbie, alice);
    const fol = await waitFor('follow push', () => pushed.find((n) => n.kind === 'FOLLOW' && n.text.startsWith('newbie')), 5000, 50);
    check(fol.priority === 'high', `"${fol.text}" pushed to alice's open socket ${Date.now() - t0} ms later (high priority: immediate)`);
    // likes may straddle a digest window: wait until the digests account for all 300 likers
    const actors = (n) => { const m = n.text.match(/and (\d+) others?/); return 1 + (m ? Number(m[1]) : 0); };
    const likeNotes = await waitFor('digests', async () => {
      const ns = (await api('GET', '/notifications', { token: alice.token })).filter((n) => n.kind === 'LIKE' && n.tweet_id === t1.tweet_id);
      return ns.reduce((x, n) => x + actors(n), 0) === 300 && ns;
    }, 20_000, 500);
    check(likeNotes.length <= 2 && likeNotes.every((n) => n.priority === 'low'),
      `300 likes -> ${likeNotes.length} notification(s), not 300: ${likeNotes.map((n) => `"${n.text}"`).join(' + ')} (low priority: batched per 5 s window)`);
    ws.close();

    // ================================================================ search & trends
    step('Search (Elasticsearch) and trending hashtags');
    for (let i = 0; i < 4; i++) await tweet(fans[i], `Hot take ${i} about #${TAG}trend and feeds`);
    const s = await waitFor('search', async () => { const r = await api('GET', `/search?q=%23${TAG}trend`); return r.total >= 4 && r; });
    check(s.total === 4, `#${TAG}trend -> ${s.total} tweets`);
    const kw = await api('GET', `/search?q=${encodeURIComponent(`desinging feeds ${TAG}`)}`);
    check(kw.tweets.some((t) => t.tweet_id === t1.tweet_id), 'typo "desinging feeds" still finds alice\'s tweet (fuzzy match)');
    const tr = await api('GET', '/trends');
    check(tr.some((x) => x.hashtag === `#${TAG}trend` && x.tweets === 4), `trending (last 15 min): ${tr.slice(0, 3).map((x) => `${x.hashtag} ${x.tweets}`).join(', ')}`);

    console.log(`\n\x1b[32mAll ${checks} checks passed.\x1b[0m`);
  } finally {
    await db.end();
    redis.disconnect();
  }
}
main().then(() => process.exit(0), (e) => { console.error(`\n\x1b[31m✘ ${e.stack}\x1b[0m`); process.exit(1); });
