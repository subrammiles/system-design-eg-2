// Search documents (Elasticsearch), projected from PostgreSQL by the CDC indexer.
import { es } from './clients.js';

export const INDEX = 'videos';
export const INDEX_DEFINITION = {
  settings: { number_of_shards: 1, number_of_replicas: 0, refresh_interval: '1s' },
  mappings: {
    properties: {
      video_id: { type: 'keyword' },
      title: { type: 'search_as_you_type' },
      description: { type: 'text' },
      tags: { type: 'keyword', fields: { text: { type: 'text' } } },
      channel: { type: 'text', fields: { raw: { type: 'keyword' } } },
      channel_id: { type: 'keyword' },
      kind: { type: 'keyword' },
      live: { type: 'boolean' },
      views: { type: 'long' },
      likes: { type: 'long' },
      published_at: { type: 'date' },
    },
  },
};

/** Index a playable video (READY or LIVE); anything else is removed from search. Duplicates are not indexed twice. */
export async function project(db, videoId) {
  const v = (await db.query(`SELECT v.*, u.handle, u.name AS channel_name FROM videos v JOIN users u ON u.user_id = v.channel_id WHERE v.video_id = $1`, [videoId])).rows[0];
  // Content-ID duplicates stay playable by link but are not surfaced in search (the original is).
  if (!v || !['READY', 'LIVE'].includes(v.status) || v.duplicate_of) {
    await es('DELETE', `/${INDEX}/_doc/${encodeURIComponent(videoId)}`).catch((e) => { if (e.status !== 404) throw e; });
    return false;
  }
  await es('PUT', `/${INDEX}/_doc/${encodeURIComponent(videoId)}`, {
    video_id: v.video_id, title: v.title, description: v.description, tags: v.tags, channel: `${v.channel_name} @${v.handle}`, channel_id: v.channel_id,
    kind: v.kind, live: v.status === 'LIVE', views: Number(v.views), likes: Number(v.likes), published_at: v.published_at ?? v.created_at,
  });
  return true;
}

/** Relevance x log(views) x recency (gaussian decay over ~a month). */
export function searchBody({ q, size = 20, from = 0 }) {
  return {
    size, from, _source: ['video_id', 'title', 'channel', 'views', 'published_at', 'live', 'kind'],
    query: {
      function_score: {
        query: q ? { multi_match: { query: q, fields: ['title^3', 'title._2gram^2', 'tags.text^2', 'channel^2', 'description'], fuzziness: 'AUTO', prefix_length: 1 } } : { match_all: {} },
        functions: [
          { field_value_factor: { field: 'views', modifier: 'log2p', factor: 1 } },
          { gauss: { published_at: { origin: 'now', offset: '1d', scale: '30d', decay: 0.5 } } },
        ],
        score_mode: 'multiply', boost_mode: 'multiply',
      },
    },
  };
}
export function suggestBody(prefix) {
  return { size: 8, _source: ['title'], query: { multi_match: { query: prefix, type: 'bool_prefix', fields: ['title', 'title._2gram', 'title._3gram'] } }, sort: ['_score', { views: 'desc' }] };
}
