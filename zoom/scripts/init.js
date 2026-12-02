// One-shot setup: PostgreSQL schema.
import { readFile } from 'node:fs/promises';
import pg from 'pg';
import { config } from '../src/shared/config.js';

const pool = new pg.Pool({ connectionString: config.databaseUrl });
for (let i = 0; ; i++) {
  try { await pool.query('SELECT 1'); break; } catch (e) { if (i > 60) throw e; await new Promise((r) => setTimeout(r, 1000)); }
}
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
console.log('postgres: schema ready');
await pool.end();
