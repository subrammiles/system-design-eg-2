CREATE TABLE IF NOT EXISTS users (                -- every user is also a channel
  user_id          TEXT PRIMARY KEY,
  handle           TEXT NOT NULL UNIQUE,
  name             TEXT NOT NULL,
  subscriber_count INT NOT NULL DEFAULT 0,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS subscriptions (
  subscriber_id TEXT NOT NULL REFERENCES users,
  channel_id    TEXT NOT NULL REFERENCES users,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (subscriber_id, channel_id)
);
CREATE INDEX IF NOT EXISTS subscriptions_channel ON subscriptions (channel_id);

-- An encoded asset. Many videos can point at one asset (exact or perceptual duplicates).
CREATE TABLE IF NOT EXISTS assets (
  asset_id     TEXT PRIMARY KEY,
  sha256       TEXT NOT NULL UNIQUE,
  fingerprint  JSONB NOT NULL,        -- dHash per sampled frame
  duration_s   NUMERIC(9,3) NOT NULL,
  height       INT NOT NULL,
  source_key   TEXT NOT NULL,
  status       TEXT NOT NULL CHECK (status IN ('PROCESSING', 'READY', 'FAILED')),
  renditions   JSONB NOT NULL DEFAULT '[]',
  storyboard   JSONB,
  error        TEXT,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  ready_at     TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS assets_duration ON assets (duration_s);

CREATE TABLE IF NOT EXISTS videos (
  video_id       TEXT PRIMARY KEY,
  channel_id     TEXT NOT NULL REFERENCES users,
  title          TEXT NOT NULL,
  description    TEXT NOT NULL DEFAULT '',
  tags           TEXT[] NOT NULL DEFAULT '{}',
  kind           TEXT NOT NULL DEFAULT 'VOD' CHECK (kind IN ('VOD', 'LIVE')),
  status         TEXT NOT NULL CHECK (status IN ('UPLOADING', 'PROCESSING', 'READY', 'FAILED', 'LIVE_PENDING', 'LIVE', 'ENDED')),
  asset_id       TEXT REFERENCES assets,
  manifest_path  TEXT,                -- object key of the master playlist (VOD asset or live stream)
  duplicate_of   TEXT,                -- dedup: the original video whose encodes were reused
  dedup          JSONB,
  views          BIGINT NOT NULL DEFAULT 0,   -- batch-updated by the counter aggregator
  likes          BIGINT NOT NULL DEFAULT 0,
  comment_count  BIGINT NOT NULL DEFAULT 0,
  hot            BOOLEAN NOT NULL DEFAULT false,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at   TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS videos_channel ON videos (channel_id, published_at DESC);
CREATE INDEX IF NOT EXISTS videos_asset ON videos (asset_id);

CREATE TABLE IF NOT EXISTS uploads (
  upload_id   TEXT PRIMARY KEY,
  video_id    TEXT NOT NULL REFERENCES videos,
  object_key  TEXT NOT NULL UNIQUE,
  expires_at  TIMESTAMPTZ NOT NULL,
  received_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS encode_tasks (
  task_id     TEXT PRIMARY KEY,
  asset_id    TEXT NOT NULL REFERENCES assets,
  kind        TEXT NOT NULL CHECK (kind IN ('RENDITION', 'STORYBOARD')),
  rendition   TEXT,
  status      TEXT NOT NULL CHECK (status IN ('PENDING', 'RUNNING', 'DONE', 'FAILED')),
  attempts    INT NOT NULL DEFAULT 0,
  lease_until TIMESTAMPTZ,
  worker      TEXT,
  output      JSONB,
  error       TEXT,
  encode_ms   INT,
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS encode_tasks_asset ON encode_tasks (asset_id, status);

CREATE TABLE IF NOT EXISTS likes (
  user_id TEXT NOT NULL, video_id TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (video_id, user_id)
);

CREATE TABLE IF NOT EXISTS comments (
  comment_id BIGSERIAL PRIMARY KEY,
  video_id   TEXT NOT NULL REFERENCES videos,
  user_id    TEXT NOT NULL REFERENCES users,
  parent_id  BIGINT REFERENCES comments,
  text       TEXT NOT NULL CHECK (length(text) BETWEEN 1 AND 2000),
  reply_count INT NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS comments_video ON comments (video_id, parent_id, comment_id DESC);

CREATE TABLE IF NOT EXISTS feed_inbox (           -- fan-out-on-write targets (small channels)
  user_id TEXT NOT NULL, video_id TEXT NOT NULL, channel_id TEXT NOT NULL, published_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (user_id, video_id)
);
CREATE INDEX IF NOT EXISTS feed_inbox_user ON feed_inbox (user_id, published_at DESC);

CREATE TABLE IF NOT EXISTS live_streams (
  stream_id   TEXT PRIMARY KEY,
  video_id    TEXT NOT NULL REFERENCES videos,
  channel_id  TEXT NOT NULL REFERENCES users,
  stream_key  TEXT NOT NULL,
  port        INT NOT NULL,
  status      TEXT NOT NULL CHECK (status IN ('CREATED', 'WAITING', 'LIVE', 'ENDED')),
  segments    INT NOT NULL DEFAULT 0,
  rejected_publishers INT NOT NULL DEFAULT 0,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  started_at  TIMESTAMPTZ,
  ended_at    TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS live_port_in_use ON live_streams (port) WHERE status IN ('CREATED', 'WAITING', 'LIVE');

CREATE TABLE IF NOT EXISTS outbox (
  id BIGSERIAL PRIMARY KEY, topic TEXT NOT NULL, key TEXT NOT NULL, payload JSONB NOT NULL, trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE OR REPLACE FUNCTION outbox_notify() RETURNS trigger AS $$ BEGIN PERFORM pg_notify('outbox', ''); RETURN NULL; END $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS outbox_notify ON outbox;
CREATE TRIGGER outbox_notify AFTER INSERT ON outbox FOR EACH STATEMENT EXECUTE FUNCTION outbox_notify();
