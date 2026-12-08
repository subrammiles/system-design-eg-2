import pg from 'pg';

const num = (name, def) => Number(process.env[name] ?? def);

export const config = {
  port: num('PORT', 3000),
  apiDatabaseUrl: process.env.API_DATABASE_URL ?? 'postgres://api_svc:api_svc@localhost:5462/payments',
  vaultDatabaseUrl: process.env.VAULT_DATABASE_URL ?? 'postgres://vault_svc:vault_svc@localhost:5462/payments',
  vaultUrl: process.env.VAULT_URL ?? 'http://localhost:8381',
  acquirerUrl: process.env.ACQUIRER_URL ?? 'http://localhost:8382',
  internalToken: process.env.INTERNAL_TOKEN ?? 'dev-only-internal-token',
  vaultMasterKey: process.env.VAULT_MASTER_KEY ?? '6d61737465722d6b65792d33322d62797465732d6c6f6e672d64656d6f2d2121',
  acquirerTimeoutMs: num('ACQUIRER_TIMEOUT_MS', 2000),
  settleDelayMs: num('SETTLE_DELAY_MS', 3000),
};

export const createPg = (url, max = 20) => new pg.Pool({ connectionString: url, max });

export async function retry(what, fn, attempts = 60) {
  for (let i = 1; ; i++) {
    try { return await fn(); } catch (err) {
      if (i >= attempts) throw err;
      console.log(`waiting for ${what} (${err.message})...`);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
