-- PostgreSQL: users, the follow graph (adjacency lists BOTH ways), likes, notifications.
-- Tweets themselves live in Cassandra (write-heavy, partitioned by user / id).
CREATE TABLE IF NOT EXISTS users (
  user_id         TEXT PRIMARY KEY,           -- snowflake
  handle          TEXT NOT NULL UNIQUE,
  name            TEXT NOT NULL,
  followers_count BIGINT NOT NULL DEFAULT 0,
  following_count BIGINT NOT NULL DEFAULT 0,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS follows (
  follower_id TEXT NOT NULL REFERENCES users,
  followee_id TEXT NOT NULL REFERENCES users,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (follower_id, followee_id)       -- "following" list of a user
);
CREATE INDEX IF NOT EXISTS follows_followers ON follows (followee_id, follower_id);  -- "followers" list, paged by keyset

CREATE TABLE IF NOT EXISTS likes (
  tweet_id TEXT NOT NULL, user_id TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tweet_id, user_id)               -- one like per user per tweet
);
-- Sharded counter: a viral tweet's likes are spread over N rows, so concurrent likes don't queue on one row lock.
CREATE TABLE IF NOT EXISTS like_counter (tweet_id TEXT NOT NULL, shard INT NOT NULL, n BIGINT NOT NULL DEFAULT 0, PRIMARY KEY (tweet_id, shard));
CREATE TABLE IF NOT EXISTS retweets (tweet_id TEXT NOT NULL, user_id TEXT NOT NULL, retweet_id TEXT NOT NULL, PRIMARY KEY (tweet_id, user_id));

CREATE TABLE IF NOT EXISTS notifications (
  id BIGSERIAL PRIMARY KEY, user_id TEXT NOT NULL, kind TEXT NOT NULL, priority TEXT NOT NULL, text TEXT NOT NULL,
  tweet_id TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS notifications_user ON notifications (user_id, id DESC);
