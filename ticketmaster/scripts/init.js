// Schema (idempotent). Events and their seats are created through POST /admin/events.
import { readFile } from 'node:fs/promises';
import { createPg, retry } from '../src/shared/clients.js';

const pool = createPg(1);
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
console.log('schema ready');
await pool.end();
