// Optional real model: MODEL_BACKEND=claude makes a worker stream answers from Claude instead of
// the mock. Credentials: `ant auth login` (or set ANTHROPIC_API_KEY) where the worker runs.
//
// The worker owns scheduling, quotas, streaming to clients and crash recovery exactly as with the
// mock; only the token source changes. Two differences from the mock:
//   - there is no GPU slot or KV cache of ours: Anthropic's servers do that (and prompt caching);
//   - an answer can't be resumed from token N after a worker crash, so a retry restarts it and
//     tells clients to discard what they showed (a `reset` event).
import Anthropic from '@anthropic-ai/sdk';

const client = new Anthropic();
const MODEL = process.env.CLAUDE_MODEL ?? 'claude-opus-5-5';

/**
 * Yields { text } pieces as they arrive, then { done, stopReason, usage }.
 * messages: [{ role: 'system' | 'user' | 'assistant', content }] as built by buildContext.
 */
export async function* claudeStream(messages, { maxTokens, signal }) {
  const system = messages.filter((m) => m.role === 'system').map((m) => m.content).join('\n\n');
  const turns = messages.filter((m) => m.role !== 'system').map(({ role, content }) => ({ role, content }));
  const stream = client.beta.messages.stream({
    model: MODEL,
    max_tokens: maxTokens,
    system,
    messages: turns,
    // If a safety classifier declines the request, the API re-runs it on Anthropic's recommended
    // fallback model inside the same call, instead of returning a refusal.
    betas: ['server-side-fallback-2026-07-01'],
    fallbacks: 'default',
  }, { signal });
  for await (const event of stream) {
    if (event.type === 'content_block_delta' && event.delta.type === 'text_delta') yield { text: event.delta.text };
  }
  const final = await stream.finalMessage();
  // stop_reason "refusal" means the whole chain declined: the worker marks the answer refused and
  // tells clients to discard any partial text.
  yield { done: true, stopReason: final.stop_reason, usage: final.usage };
}
