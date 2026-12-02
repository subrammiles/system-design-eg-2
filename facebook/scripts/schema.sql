-- TAO-style data model: everything is an OBJECT (user, post, comment, page) or a typed, directed
-- ASSOCIATION between two objects (id1 -[atype]-> id2, with a time). Inverse edges are written in the
-- same transaction (FRIEND<->FRIEND, AUTHORED<->AUTHORED_BY, LIKES<->LIKED_BY ...).
CREATE TABLE IF NOT EXISTS objects (
  id TEXT PRIMARY KEY, otype TEXT NOT NULL, data JSONB NOT NULL DEFAULT '{}', created_at TIMESTAMPTZ NOT NULL DEFAULT now(), deleted BOOLEAN NOT NULL DEFAULT false
);
CREATE TABLE IF NOT EXISTS assocs (
  id1 TEXT NOT NULL, atype TEXT NOT NULL, id2 TEXT NOT NULL, time TIMESTAMPTZ NOT NULL DEFAULT now(), data JSONB NOT NULL DEFAULT '{}',
  PRIMARY KEY (id1, atype, id2)
);
CREATE INDEX IF NOT EXISTS assocs_range ON assocs (id1, atype, time DESC);
-- association counts; hot ones (likes on a viral post) are sharded across rows
CREATE TABLE IF NOT EXISTS assoc_counts (id1 TEXT NOT NULL, atype TEXT NOT NULL, shard INT NOT NULL, n BIGINT NOT NULL DEFAULT 0, PRIMARY KEY (id1, atype, shard));

-- the friend-request state machine (one row per unordered pair); ACCEPTED also writes FRIEND edges
CREATE TABLE IF NOT EXISTS friendships (
  user_lo TEXT NOT NULL, user_hi TEXT NOT NULL, status TEXT NOT NULL CHECK (status IN ('PENDING', 'ACCEPTED', 'REJECTED', 'BLOCKED')),
  requester TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (user_lo, user_hi), CHECK (user_lo < user_hi)
);
CREATE INDEX IF NOT EXISTS friendships_hi ON friendships (user_hi);
-- contact upload: hashed phone numbers only
CREATE TABLE IF NOT EXISTS phones (phone_hash TEXT PRIMARY KEY, user_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS contacts (user_id TEXT NOT NULL, phone_hash TEXT NOT NULL, PRIMARY KEY (user_id, phone_hash));
CREATE TABLE IF NOT EXISTS notifications (id BIGSERIAL PRIMARY KEY, user_id TEXT NOT NULL, kind TEXT NOT NULL, priority TEXT NOT NULL, text TEXT NOT NULL, queued_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS notifications_user ON notifications (user_id, id DESC);
