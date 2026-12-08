CREATE TABLE IF NOT EXISTS users (
  id           text PRIMARY KEY,
  tier         text NOT NULL CHECK (tier IN ('free', 'paid')),
  daily_tokens bigint NOT NULL            -- quota: prompt + completion tokens per day
);

CREATE TABLE IF NOT EXISTS conversations (
  id           text PRIMARY KEY,
  user_id      text NOT NULL REFERENCES users(id),
  title        text,
  current_leaf text,                      -- the branch being shown
  created_at   timestamptz NOT NULL DEFAULT now()
);

-- A tree: editing a message or regenerating an answer adds a sibling (same parent).
CREATE TABLE IF NOT EXISTS messages (
  id              text PRIMARY KEY,
  seq             bigserial,              -- creation order (sibling order)
  conversation_id text NOT NULL REFERENCES conversations(id),
  parent_id       text REFERENCES messages(id),
  role            text NOT NULL CHECK (role IN ('user', 'assistant')),
  content         text NOT NULL DEFAULT '',
  status          text NOT NULL DEFAULT 'complete'
                  CHECK (status IN ('queued', 'streaming', 'complete', 'stopped', 'failed', 'refused')),
  worker          text,
  prompt_tokens   int,
  cached_tokens   int,                    -- prompt tokens served from the KV cache (no prefill)
  completion_tokens int,
  dropped_messages int,                   -- history left out of the context window (summarized)
  ttft_ms         int,                    -- time to first token, from enqueue
  queue_ms        int,
  resumed_from    int,                    -- set if a worker died and another continued from this token
  created_at      timestamptz NOT NULL DEFAULT now(),
  started_at      timestamptz,
  finished_at     timestamptz
);
CREATE INDEX IF NOT EXISTS messages_conv ON messages (conversation_id, seq);

-- Billing record, one per answer. The primary key makes metering idempotent.
CREATE TABLE IF NOT EXISTS usage (
  message_id        text PRIMARY KEY REFERENCES messages(id),
  user_id           text NOT NULL,
  day               date NOT NULL,
  prompt_tokens     int NOT NULL,
  completion_tokens int NOT NULL
);
