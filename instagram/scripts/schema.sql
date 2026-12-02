CREATE TABLE IF NOT EXISTS users (
  user_id TEXT PRIMARY KEY, handle TEXT NOT NULL UNIQUE, name TEXT NOT NULL,
  followers_count BIGINT NOT NULL DEFAULT 0, following_count BIGINT NOT NULL DEFAULT 0, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Directed graph: A follows B says nothing about B -> A. Both directions indexed.
CREATE TABLE IF NOT EXISTS follows (follower_id TEXT NOT NULL REFERENCES users, followee_id TEXT NOT NULL REFERENCES users, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (follower_id, followee_id));
CREATE INDEX IF NOT EXISTS follows_followers ON follows (followee_id, follower_id);
CREATE TABLE IF NOT EXISTS close_friends (user_id TEXT NOT NULL, friend_id TEXT NOT NULL, PRIMARY KEY (user_id, friend_id));

CREATE TABLE IF NOT EXISTS media (
  media_id TEXT PRIMARY KEY, owner_id TEXT NOT NULL REFERENCES users, kind TEXT NOT NULL CHECK (kind IN ('PHOTO', 'VIDEO')),
  status TEXT NOT NULL CHECK (status IN ('PROCESSING', 'READY', 'FAILED')), original_key TEXT NOT NULL, bytes INT,
  variants JSONB, blurhash TEXT, width INT, height INT, error TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), ready_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS posts (
  post_id TEXT PRIMARY KEY, user_id TEXT NOT NULL REFERENCES users, media_id TEXT NOT NULL REFERENCES media, kind TEXT NOT NULL,
  caption TEXT NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS posts_user ON posts (user_id, created_at DESC);
CREATE TABLE IF NOT EXISTS likes (post_id TEXT NOT NULL, user_id TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (post_id, user_id));
CREATE TABLE IF NOT EXISTS comments (id BIGSERIAL PRIMARY KEY, post_id TEXT NOT NULL REFERENCES posts, user_id TEXT NOT NULL, text TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS comments_post ON comments (post_id, id);
