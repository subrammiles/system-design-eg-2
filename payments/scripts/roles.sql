-- Run as the database admin. Two services, two roles, two schemas: the API's role has NO access
-- to the vault schema, so card numbers stay out of reach even if the API is fully compromised.
-- That isolation is what shrinks "PCI scope" to the vault alone.
DO $$ BEGIN CREATE ROLE api_svc LOGIN PASSWORD 'api_svc'; EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DO $$ BEGIN CREATE ROLE vault_svc LOGIN PASSWORD 'vault_svc'; EXCEPTION WHEN duplicate_object THEN NULL; END $$;
CREATE SCHEMA IF NOT EXISTS pay AUTHORIZATION api_svc;
CREATE SCHEMA IF NOT EXISTS vault AUTHORIZATION vault_svc;
REVOKE ALL ON SCHEMA vault FROM PUBLIC;
REVOKE ALL ON SCHEMA pay FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
ALTER ROLE api_svc SET search_path = pay;
ALTER ROLE vault_svc SET search_path = vault;
