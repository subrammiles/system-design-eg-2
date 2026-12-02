// Catalog read models: Elasticsearch search documents, projected from PostgreSQL.
import { MATURITY } from './config.js';
import { es } from './clients.js';
import { isAvailable } from './rules.js';

export const INDEX = 'titles';
export const INDEX_DEFINITION = {
  settings: { number_of_shards: 1, number_of_replicas: 0, refresh_interval: '1s' },
  mappings: {
    properties: {
      video_id: { type: 'keyword' },
      title: { type: 'search_as_you_type' },          // autocomplete: "stra" -> "Strange Orbit"
      synopsis: { type: 'text' },
      genres: { type: 'keyword' },
      tags: { type: 'keyword' },
      language: { type: 'keyword' },
      audio_languages: { type: 'keyword' },
      subtitle_languages: { type: 'keyword' },
      maturity: { type: 'keyword' },
      release_year: { type: 'integer' },
      popularity: { type: 'float' },
      countries: { type: 'keyword' },                 // licensed RIGHT NOW (re-projected as windows open/close)
      duration_s: { type: 'float' },
    },
  },
};

export async function loadVideo(db, videoId) {
  const v = (await db.query(
    `SELECT v.*, m.status AS media_status, m.duration_s, m.audio_tracks, m.subtitle_langs, m.renditions
       FROM videos v LEFT JOIN media m USING (media_id) WHERE v.video_id = $1`, [videoId])).rows[0];
  if (!v) return null;
  v.windows = (await db.query('SELECT country, available_from, available_to FROM content_availability WHERE video_id = $1', [videoId])).rows;
  return v;
}

export function toDocument(v, now = Date.now()) {
  return {
    video_id: v.video_id, title: v.title, synopsis: v.synopsis, genres: v.genres, tags: v.tags, language: v.language,
    audio_languages: (v.audio_tracks ?? []).map((a) => a.lang), subtitle_languages: v.subtitle_langs ?? [], maturity: v.maturity,
    release_year: v.release_year, popularity: Number(v.popularity), duration_s: Number(v.duration_s ?? 0),
    countries: [...new Set(v.windows.filter((w) => isAvailable([w], w.country, now)).map((w) => w.country))],
  };
}

/** Index a READY title (external version = videos.version: replays can't overwrite newer docs). Others are removed. */
export async function project(db, videoId) {
  const v = await loadVideo(db, videoId);
  if (!v || v.media_status !== 'READY') {
    await es('DELETE', `/${INDEX}/_doc/${encodeURIComponent(videoId)}`).catch((e) => { if (e.status !== 404) throw e; });
    return false;
  }
  await es('PUT', `/${INDEX}/_doc/${encodeURIComponent(videoId)}?version=${v.version}&version_type=external_gte`, toDocument(v))
    .catch((e) => { if (e.status !== 409) throw e; });
  return true;
}

const allowedMaturity = (m) => MATURITY.slice(0, MATURITY.indexOf(m) + 1);

/** Full-text search: fuzzy title/synopsis/genres, licensed in the country, maturity-filtered, ranked by relevance x popularity (+ taste). */
export function searchBody({ q, country, maturity, language, genre, tasteGenres = [], size = 20, from = 0 }) {
  const filter = [{ term: { countries: country } }, { terms: { maturity: allowedMaturity(maturity) } }];
  if (language) filter.push({ term: { language } });
  if (genre) filter.push({ term: { genres: genre } });
  const must = q ? [{ multi_match: { query: q, fields: ['title^3', 'title._2gram^2', 'synopsis', 'genres^2', 'tags^2'], fuzziness: 'AUTO', prefix_length: 1 } }] : [{ match_all: {} }];
  return {
    size, from,
    query: {
      function_score: {
        query: { bool: { must, filter } },
        functions: [
          { field_value_factor: { field: 'popularity', modifier: 'log1p', factor: 10 } },
          ...(tasteGenres.length ? [{ filter: { terms: { genres: tasteGenres } }, weight: 1.5 }] : []), // personalization
        ],
        score_mode: 'multiply', boost_mode: 'multiply',
      },
    },
    _source: ['video_id', 'title', 'genres', 'language', 'maturity', 'release_year', 'popularity'],
  };
}

export function suggestBody({ prefix, country, maturity }) {
  return {
    size: 8,
    query: { bool: {
      must: [{ multi_match: { query: prefix, type: 'bool_prefix', fields: ['title', 'title._2gram', 'title._3gram'] } }],
      filter: [{ term: { countries: country } }, { terms: { maturity: allowedMaturity(maturity) } }],
    } },
    sort: ['_score', { popularity: 'desc' }],
    _source: ['video_id', 'title'],
  };
}
