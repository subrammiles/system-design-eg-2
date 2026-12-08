// One-shot setup (idempotent): create the tables.
import { readFile } from 'node:fs/promises';
import pg from 'pg';
import { config, retry } from '../src/shared/clients.js';

const client = await retry('postgres', async () => {
  const c = new pg.Client({ connectionString: config.databaseUrl }); // a pg Client connects once: new one per try
  try { await c.connect(); return c; } catch (err) { await c.end().catch(() => {}); throw err; }
});
await client.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
await client.end();
console.log('schema ready');
