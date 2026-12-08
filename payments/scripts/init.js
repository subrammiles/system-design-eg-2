// One-shot setup (idempotent): roles and schemas as admin, then each schema's tables as its owner.
import { readFile } from 'node:fs/promises';
import pg from 'pg';
import { retry } from '../src/shared/clients.js';

const sql = (f) => readFile(new URL(f, import.meta.url), 'utf8');
const url = process.env.ADMIN_DATABASE_URL ?? 'postgres://admin:admin@localhost:5462/payments';
// A pg Client can only connect once, so each retry gets a fresh one.
const admin = await retry('postgres', async () => {
  const c = new pg.Client({ connectionString: url });
  try { await c.connect(); return c; } catch (err) { await c.end().catch(() => {}); throw err; }
});
await admin.query(await sql('./roles.sql'));
await admin.query('SET ROLE vault_svc');
await admin.query(await sql('./vault.sql'));
await admin.query('SET ROLE api_svc; SET search_path = pay');
await admin.query(await sql('./schema.sql'));
await admin.end();
console.log('roles, schemas and tables ready');
