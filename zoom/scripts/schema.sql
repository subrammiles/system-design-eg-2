CREATE TABLE IF NOT EXISTS meetings (
  meeting_id    TEXT PRIMARY KEY,               -- 9-digit meeting number
  topic         TEXT NOT NULL,
  host_name     TEXT NOT NULL,
  passcode_hash TEXT NOT NULL,                  -- scrypt(salt, passcode)
  e2ee          BOOLEAN NOT NULL DEFAULT false,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS participants (
  meeting_id TEXT NOT NULL REFERENCES meetings, pid TEXT NOT NULL, name TEXT NOT NULL, role TEXT NOT NULL,
  region TEXT, sfu TEXT, joined_at TIMESTAMPTZ NOT NULL DEFAULT now(), left_at TIMESTAMPTZ,
  PRIMARY KEY (meeting_id, pid)
);
CREATE TABLE IF NOT EXISTS chat_messages (
  id BIGSERIAL PRIMARY KEY, meeting_id TEXT NOT NULL REFERENCES meetings, pid TEXT NOT NULL, name TEXT NOT NULL,
  text TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS chat_meeting ON chat_messages (meeting_id, id);
CREATE TABLE IF NOT EXISTS recordings (
  meeting_id TEXT NOT NULL, pid TEXT NOT NULL, name TEXT NOT NULL, file TEXT NOT NULL, bytes BIGINT, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
