CREATE TABLE IF NOT EXISTS users (
  user_id TEXT PRIMARY KEY, handle TEXT NOT NULL UNIQUE, name TEXT NOT NULL, headline TEXT NOT NULL DEFAULT '',
  company TEXT, school TEXT, industry TEXT, location TEXT, years INT NOT NULL DEFAULT 0,
  skills TEXT[] NOT NULL DEFAULT '{}', created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS users_skills ON users USING gin (skills);
CREATE INDEX IF NOT EXISTS users_company ON users (company);
CREATE INDEX IF NOT EXISTS users_school ON users (school);

-- One row per UNORDERED pair (user_lo < user_hi): A->B and B->A can't both exist, so two people can
-- never end up with two connections, whatever order or timing the clicks arrive in.
CREATE TABLE IF NOT EXISTS connections (
  user_lo TEXT NOT NULL REFERENCES users, user_hi TEXT NOT NULL REFERENCES users,
  status TEXT NOT NULL CHECK (status IN ('PENDING', 'ACCEPTED', 'REJECTED', 'BLOCKED')),
  requester TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (user_lo, user_hi), CHECK (user_lo < user_hi)
);
CREATE INDEX IF NOT EXISTS connections_hi ON connections (user_hi, status);
CREATE INDEX IF NOT EXISTS connections_lo ON connections (user_lo, status);

CREATE TABLE IF NOT EXISTS posts (post_id BIGSERIAL PRIMARY KEY, user_id TEXT NOT NULL REFERENCES users, text TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS posts_user ON posts (user_id, created_at DESC);
CREATE TABLE IF NOT EXISTS reactions (post_id BIGINT NOT NULL REFERENCES posts, user_id TEXT NOT NULL, kind TEXT NOT NULL DEFAULT 'LIKE', created_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (post_id, user_id));
CREATE INDEX IF NOT EXISTS reactions_user ON reactions (user_id, created_at DESC);
CREATE TABLE IF NOT EXISTS comments (id BIGSERIAL PRIMARY KEY, post_id BIGINT NOT NULL REFERENCES posts, user_id TEXT NOT NULL, text TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS comments_post ON comments (post_id);
CREATE INDEX IF NOT EXISTS comments_user ON comments (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS companies (company_id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, industry TEXT);
CREATE TABLE IF NOT EXISTS jobs (
  job_id TEXT PRIMARY KEY, company_id TEXT NOT NULL REFERENCES companies, title TEXT NOT NULL, description TEXT NOT NULL DEFAULT '',
  skills TEXT[] NOT NULL DEFAULT '{}', min_years INT NOT NULL DEFAULT 0, location TEXT, remote BOOLEAN NOT NULL DEFAULT false, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS applications (job_id TEXT NOT NULL REFERENCES jobs, user_id TEXT NOT NULL REFERENCES users, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (job_id, user_id));

-- Messaging: per-conversation sequence numbers; each member tracks what was delivered and read.
CREATE TABLE IF NOT EXISTS conversations (conv_id TEXT PRIMARY KEY, kind TEXT NOT NULL CHECK (kind IN ('DIRECT', 'GROUP')), title TEXT, direct_key TEXT UNIQUE, last_seq BIGINT NOT NULL DEFAULT 0, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS members (conv_id TEXT NOT NULL REFERENCES conversations, user_id TEXT NOT NULL REFERENCES users, delivered_seq BIGINT NOT NULL DEFAULT 0, read_seq BIGINT NOT NULL DEFAULT 0, PRIMARY KEY (conv_id, user_id));
CREATE INDEX IF NOT EXISTS members_user ON members (user_id);
CREATE TABLE IF NOT EXISTS messages (
  conv_id TEXT NOT NULL REFERENCES conversations, seq BIGINT NOT NULL, sender_id TEXT NOT NULL, client_msg_id TEXT NOT NULL, text TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (conv_id, seq), UNIQUE (conv_id, sender_id, client_msg_id)
);
CREATE TABLE IF NOT EXISTS notifications (id BIGSERIAL PRIMARY KEY, user_id TEXT NOT NULL, kind TEXT NOT NULL, priority TEXT NOT NULL, text TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS notifications_user ON notifications (user_id, id DESC);
