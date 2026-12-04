-- A namespace is a root that syncs as a unit: a user's home folder, or a shared folder.
CREATE TABLE IF NOT EXISTS namespaces (
  id         text PRIMARY KEY,
  name       text NOT NULL,
  owner      text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS members (
  ns_id   text NOT NULL REFERENCES namespaces (id),
  user_id text NOT NULL,
  role    text NOT NULL CHECK (role IN ('owner', 'editor', 'viewer')),
  PRIMARY KEY (ns_id, user_id)
);

-- Every block ever stored, by content hash. The row is written AFTER the bytes are in S3,
-- so "the row exists" means "the block is durably stored".
CREATE TABLE IF NOT EXISTS blocks (
  hash       text PRIMARY KEY,   -- sha256 hex
  size       int NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

-- The journal: every change to every file, in commit order. Its id is the sync CURSOR:
-- "give me everything after 1234". Each row is also a version of the file (history, restore).
CREATE TABLE IF NOT EXISTS journal (
  id         bigserial PRIMARY KEY,
  ns_id      text NOT NULL REFERENCES namespaces (id),
  path       text NOT NULL,
  rev        int NOT NULL,
  deleted    boolean NOT NULL DEFAULT false,
  blocks     text[] NOT NULL DEFAULT '{}',  -- the file = these blocks, concatenated
  size       bigint NOT NULL DEFAULT 0,
  user_id    text NOT NULL,
  device     text,
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (ns_id, path, rev)
);
CREATE INDEX IF NOT EXISTS journal_ns ON journal (ns_id, id);
CREATE INDEX IF NOT EXISTS journal_blocks ON journal USING gin (blocks);  -- "may this user read this block?"

-- Latest state of each path (what a new device downloads first).
CREATE TABLE IF NOT EXISTS files (
  ns_id      text NOT NULL REFERENCES namespaces (id),
  path       text NOT NULL,
  rev        int NOT NULL,
  deleted    boolean NOT NULL,
  journal_id bigint NOT NULL,
  PRIMARY KEY (ns_id, path)
);
