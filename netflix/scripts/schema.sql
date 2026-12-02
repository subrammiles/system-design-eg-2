-- Control-plane metadata (PostgreSQL). Video bytes live in object storage; viewing state in Cassandra.
CREATE TABLE IF NOT EXISTS accounts (
  account_id    TEXT PRIMARY KEY,
  email         TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  plan          TEXT NOT NULL CHECK (plan IN ('BASIC', 'STANDARD', 'PREMIUM')),
  country       TEXT NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS profiles (
  profile_id  TEXT PRIMARY KEY,
  account_id  TEXT NOT NULL REFERENCES accounts,
  name        TEXT NOT NULL,
  maturity    TEXT NOT NULL DEFAULT 'ADULT' CHECK (maturity IN ('KIDS', 'TEEN', 'ADULT')),
  languages   TEXT[] NOT NULL DEFAULT '{en}',   -- audio/subtitle preference order
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS profiles_account ON profiles (account_id);

-- One encoded asset (what the pipeline produces). Titles point at a media asset.
CREATE TABLE IF NOT EXISTS media (
  media_id       TEXT PRIMARY KEY,
  status         TEXT NOT NULL CHECK (status IN ('UPLOADING', 'UPLOADED', 'PROCESSING', 'READY', 'FAILED')),
  source_key     TEXT,                    -- mezzanine object key
  duration_s     NUMERIC(8,3),
  source_height  INT,
  audio_tracks   JSONB NOT NULL DEFAULT '[]',   -- [{index, lang}]
  subtitle_langs TEXT[] NOT NULL DEFAULT '{}',
  renditions     JSONB NOT NULL DEFAULT '[]',   -- ladder rungs actually produced
  chunks         JSONB NOT NULL DEFAULT '[]',   -- [{n, start, duration}]
  key_id         TEXT,
  error          TEXT,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  processing_started_at TIMESTAMPTZ,
  ready_at       TIMESTAMPTZ
);

-- The encoding DAG: one row per unit of work. Encoders lease tasks; expired leases are re-queued.
CREATE TABLE IF NOT EXISTS encode_tasks (
  task_id      TEXT PRIMARY KEY,
  media_id     TEXT NOT NULL REFERENCES media,
  kind         TEXT NOT NULL CHECK (kind IN ('VIDEO', 'AUDIO', 'THUMBS')),
  chunk        INT,
  rendition    TEXT,
  lang         TEXT,
  status       TEXT NOT NULL CHECK (status IN ('PENDING', 'RUNNING', 'DONE', 'FAILED')),
  attempts     INT NOT NULL DEFAULT 0,
  lease_until  TIMESTAMPTZ,
  worker       TEXT,
  output       JSONB,
  error        TEXT,
  encode_ms    INT,
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS encode_tasks_media ON encode_tasks (media_id, status);

CREATE TABLE IF NOT EXISTS media_segments (
  media_id  TEXT NOT NULL,
  track     TEXT NOT NULL,             -- 'v:720p' | 'a:en'
  seq       INT NOT NULL,
  duration  NUMERIC(7,3) NOT NULL,
  path      TEXT NOT NULL,             -- object key in the media bucket
  bytes     INT NOT NULL,
  PRIMARY KEY (media_id, track, seq)
);

CREATE TABLE IF NOT EXISTS content_keys (
  key_id   TEXT PRIMARY KEY,
  wrapped  BYTEA NOT NULL,             -- AES-256-GCM(KEK, content key)
  iv       BYTEA NOT NULL
);

-- Titles (what users browse). Netflix-style: metadata separate from the encoded asset.
CREATE TABLE IF NOT EXISTS videos (
  video_id     TEXT PRIMARY KEY,
  title        TEXT NOT NULL,
  synopsis     TEXT NOT NULL DEFAULT '',
  genres       TEXT[] NOT NULL DEFAULT '{}',
  tags         TEXT[] NOT NULL DEFAULT '{}',
  language     TEXT NOT NULL DEFAULT 'en',
  maturity     TEXT NOT NULL DEFAULT 'TEEN' CHECK (maturity IN ('KIDS', 'TEEN', 'ADULT')),
  release_year INT,
  media_id     TEXT REFERENCES media,
  popularity   REAL NOT NULL DEFAULT 0.1,
  prefill      BOOLEAN NOT NULL DEFAULT false,  -- push to the edges ahead of launch (Open Connect fill)
  version      BIGINT NOT NULL DEFAULT 1,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS videos_media ON videos (media_id);

CREATE TABLE IF NOT EXISTS content_availability (   -- licensing windows per country
  video_id       TEXT NOT NULL REFERENCES videos,
  country        TEXT NOT NULL,
  available_from TIMESTAMPTZ,
  available_to   TIMESTAMPTZ,
  PRIMARY KEY (video_id, country)
);

CREATE TABLE IF NOT EXISTS uploads (       -- resumable multipart uploads
  upload_id    TEXT PRIMARY KEY,
  media_id     TEXT NOT NULL REFERENCES media,
  s3_upload_id TEXT NOT NULL,
  object_key   TEXT NOT NULL,
  size         BIGINT NOT NULL,
  part_size    INT NOT NULL,
  parts        JSONB NOT NULL DEFAULT '{}',   -- {partNumber: etag}
  meta         JSONB NOT NULL DEFAULT '{}',
  status       TEXT NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'COMPLETE')),
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox (
  id BIGSERIAL PRIMARY KEY, topic TEXT NOT NULL, key TEXT NOT NULL, payload JSONB NOT NULL, trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE OR REPLACE FUNCTION outbox_notify() RETURNS trigger AS $$ BEGIN PERFORM pg_notify('outbox', ''); RETURN NULL; END $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS outbox_notify ON outbox;
CREATE TRIGGER outbox_notify AFTER INSERT ON outbox FOR EACH STATEMENT EXECUTE FUNCTION outbox_notify();
