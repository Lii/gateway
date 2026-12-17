import assert from "node:assert/strict";
import { test } from "node:test";
import { Cache, CircuitBreaker, TokenBucket } from "../src/limits";
import { AnthropicStream, fromAnthropic, GatewayError, readEvents, textOf, toAnthropic, validateChat } from "../src/translate";

test("OpenAI requests become valid Anthropic requests", () => {
  const out = toAnthropic(
    {
      model: "fast",
      messages: [
        { role: "system", content: "Be brief." },
        { role: "developer", content: "Answer in French." },
        { role: "user", content: "Hi" },
        { role: "user", content: [{ type: "text", text: "Still there?" }] },
        { role: "assistant", content: "Oui." },
        { role: "user", content: "Bye" },
      ],
      temperature: 1.6,
      stop: "END",
      max_completion_tokens: 50,
    },
    "claude-test",
  );
  assert.deepEqual(out, {
    model: "claude-test",
    max_tokens: 50,
    system: "Be brief.\n\nAnswer in French.",
    messages: [
      { role: "user", content: "Hi\n\nStill there?" },
      { role: "assistant", content: "Oui." },
      { role: "user", content: "Bye" },
    ],
    temperature: 1,
    stop_sequences: ["END"],
  });
  const assistantFirst = toAnthropic({ model: "m", messages: [{ role: "assistant", content: "Hello!" }, { role: "user", content: "Hi" }] }, "x");
  assert.equal(assistantFirst.messages[0].role, "user", "Anthropic conversations must start with the user");
  assert.equal(assistantFirst.max_tokens, 1024, "max_tokens is required by Anthropic, so it gets a default");
  assert.throws(() => toAnthropic({ model: "m", messages: [{ role: "system", content: "only a system prompt" }] }, "x"), /user message/);
});

test("Anthropic answers come back in OpenAI's shape", () => {
  const out = fromAnthropic(
    { id: "msg_1", content: [{ type: "text", text: "Hello" }, { type: "text", text: " there" }], stop_reason: "max_tokens", usage: { input_tokens: 9, output_tokens: 4 } },
    "fast",
    Date.UTC(2026, 0, 1),
  );
  assert.deepEqual(out, {
    id: "chatcmpl-msg_1",
    object: "chat.completion",
    created: Date.UTC(2026, 0, 1) / 1000,
    model: "fast",
    choices: [{ index: 0, message: { role: "assistant", content: "Hello there" }, finish_reason: "length" }],
    usage: { prompt_tokens: 9, completion_tokens: 4, total_tokens: 13 },
  });
});

test("an Anthropic stream becomes OpenAI chunks, with usage only when asked for", () => {
  const events: [string, unknown][] = [
    ["message_start", { message: { usage: { input_tokens: 12, output_tokens: 1 } } }],
    ["content_block_start", { index: 0 }],
    ["ping", {}],
    ["content_block_delta", { delta: { type: "text_delta", text: "Hi" } }],
    ["content_block_delta", { delta: { type: "text_delta", text: " there" } }],
    ["content_block_stop", {}],
    ["message_delta", { delta: { stop_reason: "end_turn" }, usage: { output_tokens: 6 } }],
    ["message_stop", {}],
  ];
  const run = (includeUsage: boolean) => {
    const s = new AnthropicStream("id1", "smart", includeUsage, 1000);
    const out = events.flatMap(([e, d]) => s.push(e, JSON.stringify(d)));
    return { out, usage: s.usage() };
  };
  const { out, usage } = run(false);
  assert.equal(out.at(-1), "[DONE]");
  const chunks = out.slice(0, -1).map((c) => JSON.parse(c));
  assert.deepEqual(chunks.map((c) => c.choices[0].delta), [{ role: "assistant", content: "" }, { content: "Hi" }, { content: " there" }, {}]);
  assert.equal(chunks.at(-1).choices[0].finish_reason, "stop");
  assert.deepEqual(usage, { prompt_tokens: 12, completion_tokens: 6, total_tokens: 18 });
  const withUsage = run(true).out;
  assert.deepEqual(JSON.parse(withUsage.at(-2)!).usage, usage);
});

test("requests are validated", () => {
  const bad = (body: unknown, message: RegExp) => assert.throws(() => validateChat(body), (e: unknown) => e instanceof GatewayError && e.status === 400 && message.test(e.message));
  bad([], /JSON object/);
  bad({ messages: [{ role: "user", content: "hi" }] }, /model/);
  bad({ model: "m", messages: [] }, /non-empty/);
  bad({ model: "m", messages: [{ role: "tool", content: "x" }] }, /role/);
  bad({ model: "m", messages: [{ role: "user", content: [{ type: "image_url", image_url: {} }] }] }, /only text/);
  bad({ model: "m", messages: [{ role: "user", content: "hi" }], max_tokens: 0 }, /max_tokens/);
  bad({ model: "m", messages: [{ role: "user", content: "hi" }], temperature: 3 }, /temperature/);
  assert.equal(textOf([{ type: "text", text: "a" }, { type: "text", text: "b" }]), "ab");
});

test("server-sent events are parsed across chunk boundaries and line endings", async () => {
  const parts = ["event: a\r\ndata: {\"x\"", ":1}\r\n\r\n: comment\n\nda", "ta: [DONE]\n\n"];
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      for (const p of parts) controller.enqueue(new TextEncoder().encode(p));
      controller.close();
    },
  });
  const seen = [];
  for await (const e of readEvents(body)) seen.push(e);
  assert.deepEqual(seen, [{ event: "a", data: '{"x":1}' }, { event: "message", data: "[DONE]" }]);
});

test("token bucket, circuit breaker and cache", () => {
  let now = 0;
  const bucket = new TokenBucket(2, 60, () => now);
  assert.ok(bucket.take().ok && bucket.take().ok);
  const refused = bucket.take();
  assert.deepEqual(refused, { ok: false, retryAfterMs: 1000 });
  now += 1000;
  assert.ok(bucket.take().ok);

  const breaker = new CircuitBreaker(2, 10_000, () => now);
  breaker.failure();
  assert.equal(breaker.state(), "closed");
  breaker.failure();
  assert.equal(breaker.state(), "open");
  assert.equal(breaker.allow(), false);
  now += 10_000;
  assert.equal(breaker.state(), "half-open");
  assert.equal(breaker.allow(), true, "one trial request");
  assert.equal(breaker.allow(), false, "and only one");
  breaker.failure();
  assert.equal(breaker.state(), "open", "a failed trial opens it again straight away");
  now += 10_000;
  breaker.allow();
  breaker.success();
  assert.equal(breaker.state(), "closed");

  const cache = new Cache<number>(2, 100, () => now);
  cache.set("a", 1);
  cache.set("b", 2);
  cache.get("a");
  cache.set("c", 3);
  assert.equal(cache.get("b"), undefined, "the least recently used entry is evicted");
  assert.equal(cache.get("a"), 1);
  now += 100;
  assert.equal(cache.get("a"), undefined, "entries expire");
});
