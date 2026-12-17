import assert from "node:assert/strict";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { after, before, beforeEach, test } from "node:test";
import { validateConfig, type Config } from "../src/config";
import { Gateway } from "../src/gateway";
import { createApp } from "../src/server";
import { UsageStore } from "../src/store";

// Two fake providers. Each test can queue behaviours ("fail with 503",
// "hang"); otherwise they answer like the real APIs do.
type Behaviour = (req: IncomingMessage, body: any, res: ServerResponse) => void;

class MockProvider {
  server!: Server;
  url = "";
  requests: any[] = [];
  queue: Behaviour[] = [];

  constructor(private readonly normal: Behaviour) {}

  async start() {
    this.server = createServer(async (req, res) => {
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(c as Buffer);
      const body = JSON.parse(Buffer.concat(chunks).toString());
      this.requests.push({ headers: req.headers, body, path: req.url });
      (this.queue.shift() ?? this.normal)(req, body, res);
    });
    await new Promise<void>((r) => this.server.listen(0, r));
    this.url = `http://localhost:${(this.server.address() as AddressInfo).port}`;
  }
}

const status = (code: number): Behaviour => (_req, _body, res) => {
  res.writeHead(code, { "content-type": "application/json" });
  res.end(JSON.stringify({ error: { message: `mock ${code}` } }));
};
const hang: Behaviour = () => {};
const sse = (res: ServerResponse, events: [string | null, unknown][]) => {
  res.writeHead(200, { "content-type": "text/event-stream" });
  for (const [event, data] of events) res.write(`${event ? `event: ${event}\n` : ""}data: ${typeof data === "string" ? data : JSON.stringify(data)}\n\n`);
  res.end();
};

const openai = new MockProvider((_req, body, res) => {
  if (body.stream) {
    const chunk = (delta: object, finish: string | null = null) => ({ id: "c1", object: "chat.completion.chunk", model: body.model, choices: [{ index: 0, delta, finish_reason: finish }] });
    const events: [null, unknown][] = [[null, chunk({ role: "assistant", content: "" })], [null, chunk({ content: "Hel" })], [null, chunk({ content: "lo" })], [null, chunk({}, "stop")]];
    if (body.stream_options?.include_usage) events.push([null, { id: "c1", object: "chat.completion.chunk", model: body.model, choices: [], usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 } }]);
    events.push([null, "[DONE]"]);
    return sse(res, events);
  }
  res.writeHead(200, { "content-type": "application/json" });
  res.end(JSON.stringify({ id: "chatcmpl-1", object: "chat.completion", created: 1, model: body.model, choices: [{ index: 0, message: { role: "assistant", content: "hello from openai" }, finish_reason: "stop" }], usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 } }));
});

const anthropic = new MockProvider((_req, body, res) => {
  if (body.stream) {
    return sse(res, [
      ["message_start", { message: { usage: { input_tokens: 12, output_tokens: 1 } } }],
      ["content_block_delta", { delta: { type: "text_delta", text: "Hi" } }],
      ["content_block_delta", { delta: { type: "text_delta", text: " there" } }],
      ["message_delta", { delta: { stop_reason: "end_turn" }, usage: { output_tokens: 6 } }],
      ["message_stop", {}],
    ]);
  }
  res.writeHead(200, { "content-type": "application/json" });
  res.end(JSON.stringify({ id: "msg_1", type: "message", content: [{ type: "text", text: "hello from anthropic" }], stop_reason: "end_turn", usage: { input_tokens: 12, output_tokens: 6 } }));
});

let clock = Date.UTC(2026, 4, 10);
let store: UsageStore;
let app: Server;
let base = "";
const KEY = "test-key-0123456789";
const LIMITED = "limited-key-0123456789";
const BROKE = "broke-key-0123456789";

function config(): Config {
  return validateConfig({
    providers: {
      openai: { kind: "openai", baseUrl: openai.url, apiKey: "sk-openai", timeoutMs: 300 },
      anthropic: { kind: "anthropic", baseUrl: anthropic.url, apiKey: "sk-ant", timeoutMs: 300 },
    },
    keys: [
      { name: "app", key: KEY },
      { name: "limited", key: LIMITED, requestsPerMinute: 2 },
      { name: "broke", key: BROKE, monthlyBudgetUsd: 0.0001 },
    ],
    adminKey: "admin-key-0123456789",
    routes: {
      fast: [{ provider: "openai", model: "gpt-test" }, { provider: "anthropic", model: "claude-test" }],
      smart: [{ provider: "anthropic", model: "claude-test" }],
    },
    prices: { "gpt-test": { input: 2, output: 8 }, "claude-test": { input: 3, output: 15 } },
    circuit: { failures: 3, cooldownSeconds: 30 },
  });
}

before(async () => {
  await openai.start();
  await anthropic.start();
});
beforeEach(async () => {
  app?.close();
  store = new UsageStore();
  app = createApp(new Gateway(config(), store, { now: () => clock }), store);
  await new Promise<void>((r) => app.listen(0, r));
  base = `http://localhost:${(app.address() as AddressInfo).port}`;
  openai.requests = [];
  anthropic.requests = [];
  openai.queue = [];
  anthropic.queue = [];
});
after(() => {
  app.close();
  openai.server.closeAllConnections();
  anthropic.server.closeAllConnections();
  openai.server.close();
  anthropic.server.close();
});

async function chat(body: object, key = KEY) {
  const res = await fetch(`${base}/v1/chat/completions`, { method: "POST", headers: { authorization: `Bearer ${key}` }, body: JSON.stringify({ model: "fast", messages: [{ role: "user", content: "Hi" }], ...body }) });
  const text = await res.text();
  return { status: res.status, headers: res.headers, text, json: res.headers.get("content-type")?.includes("json") ? JSON.parse(text) : null };
}
const events = (text: string) => text.split("\n\n").filter(Boolean).map((block) => block.replace(/^data: /, ""));

test("clients need a key, and can list the models", async () => {
  const res = await chat({}, "wrong-key");
  assert.equal(res.status, 401);
  assert.equal(res.json.error.code, "invalid_api_key");
  const models = (await (await fetch(`${base}/v1/models`, { headers: { authorization: `Bearer ${KEY}` } })).json()) as { data: { id: string }[] };
  assert.deepEqual(models.data.map((m) => m.id), ["fast", "smart"]);
  assert.equal((await chat({ model: "nope" })).status, 404);
});

test("a normal request goes to the first provider and is logged with its cost", async () => {
  const res = await chat({});
  assert.equal(res.status, 200);
  assert.equal(res.json.model, "fast", "clients see the name they asked for");
  assert.equal(res.json.choices[0].message.content, "hello from openai");
  assert.equal(res.headers.get("x-gateway-provider"), "openai");
  assert.equal(openai.requests[0].body.model, "gpt-test");
  assert.equal(openai.requests[0].headers.authorization, "Bearer sk-openai", "the provider key, never the client's");
  const usage = store.report();
  assert.equal(usage.totals.requests, 1);
  assert.equal(usage.totals.costUsd, (10 * 2 + 5 * 8) / 1e6);
});

test("when a provider fails, the next one answers, translated to the same format", async () => {
  openai.queue.push(status(503));
  const res = await chat({ messages: [{ role: "system", content: "Be brief." }, { role: "user", content: "Hi" }], stop: ["END"] });
  assert.equal(res.status, 200);
  assert.equal(res.json.choices[0].message.content, "hello from anthropic");
  assert.equal(res.json.model, "fast");
  assert.equal(res.headers.get("x-gateway-attempts"), "2");
  const sent = anthropic.requests[0];
  assert.equal(sent.path, "/v1/messages");
  assert.equal(sent.headers["x-api-key"], "sk-ant");
  assert.deepEqual(sent.body, { model: "claude-test", max_tokens: 1024, system: "Be brief.", messages: [{ role: "user", content: "Hi" }], stop_sequences: ["END"] });
});

test("a provider that hangs is timed out and skipped", async () => {
  openai.queue.push(hang);
  const started = Date.now();
  const res = await chat({});
  assert.equal(res.status, 200);
  assert.equal(res.headers.get("x-gateway-provider"), "anthropic");
  assert.ok(Date.now() - started < 2000);
});

test("a request the provider rejects is not retried elsewhere", async () => {
  openai.queue.push(status(400));
  const res = await chat({});
  assert.equal(res.status, 400);
  assert.match(res.json.error.message, /openai: mock 400/);
  assert.equal(anthropic.requests.length, 0, "a bad request would be bad everywhere");
});

test("the circuit breaker stops sending traffic to a failing provider, then tests it again", async () => {
  for (let i = 0; i < 3; i++) openai.queue.push(status(500));
  for (let i = 0; i < 3; i++) assert.equal((await chat({})).headers.get("x-gateway-provider"), "anthropic");
  assert.equal(openai.requests.length, 3);
  await chat({});
  assert.equal(openai.requests.length, 3, "while open, openai is not even tried");
  const health = await (await fetch(`${base}/admin/health`, { headers: { authorization: "Bearer admin-key-0123456789" } })).json();
  assert.deepEqual(health, { openai: "open", anthropic: "closed" });

  clock += 30_000;
  const trial = await chat({});
  assert.equal(trial.headers.get("x-gateway-provider"), "openai", "after the cooldown one trial goes through, and succeeds");
  assert.equal((await chat({})).headers.get("x-gateway-provider"), "openai", "so the circuit is closed again");
});

test("when every provider is down the client gets a clear error", async () => {
  openai.queue.push(status(502));
  anthropic.queue.push(status(529));
  const res = await chat({});
  assert.equal(res.status, 502);
  assert.equal(res.json.error.message, "no provider could answer: openai: 502; anthropic: 529");
});

test("streaming from OpenAI passes through; usage is billed but only shown if asked for", async () => {
  const res = await chat({ stream: true });
  assert.match(res.headers.get("content-type")!, /event-stream/);
  const out = events(res.text);
  assert.equal(out.at(-1), "[DONE]");
  const chunks = out.slice(0, -1).map((e) => JSON.parse(e));
  assert.equal(chunks.map((c) => c.choices[0]?.delta?.content ?? "").join(""), "Hello");
  assert.ok(chunks.every((c) => c.model === "fast" && c.choices.length === 1), "no usage-only chunk the client did not ask for");
  assert.equal(openai.requests[0].body.stream_options.include_usage, true, "but the gateway always asks, so it can bill");
  assert.equal(store.report().totals.inputTokens, 10);

  const withUsage = events((await chat({ stream: true, stream_options: { include_usage: true } })).text);
  assert.deepEqual(JSON.parse(withUsage.at(-2)!).usage, { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 });
});

test("streaming from Anthropic is translated chunk by chunk", async () => {
  const res = await chat({ model: "smart", stream: true, stream_options: { include_usage: true } });
  const out = events(res.text);
  const chunks = out.slice(0, -1).map((e) => JSON.parse(e));
  assert.equal(chunks.map((c) => c.choices[0]?.delta?.content ?? "").join(""), "Hi there");
  assert.equal(chunks.at(-2).choices[0].finish_reason, "stop");
  assert.deepEqual(chunks.at(-1).usage, { prompt_tokens: 12, completion_tokens: 6, total_tokens: 18 });
  const [row] = store.report().byModel;
  assert.equal(row.costUsd, (12 * 3 + 6 * 15) / 1e6);
});

test("rate limits answer 429 with Retry-After, then recover", async () => {
  assert.equal((await chat({}, LIMITED)).status, 200);
  assert.equal((await chat({}, LIMITED)).status, 200);
  const limited = await chat({}, LIMITED);
  assert.equal(limited.status, 429);
  assert.equal(limited.headers.get("retry-after"), "30");
  assert.equal((await chat({}, KEY)).status, 200, "other keys are unaffected");
  clock += 30_000;
  assert.equal((await chat({}, LIMITED)).status, 200);
});

test("a key that has used its monthly budget is refused until next month", async () => {
  assert.equal((await chat({}, BROKE)).status, 200); // costs $0.00006
  assert.equal((await chat({}, BROKE)).status, 200); // $0.00012 now, over the $0.0001 budget
  const refused = await chat({}, BROKE);
  assert.equal(refused.status, 429);
  assert.equal(refused.json.error.code, "insufficient_quota");
  clock = Date.UTC(2026, 5, 1);
  assert.equal((await chat({}, BROKE)).status, 200, "a new month, a new budget");
});

test("deterministic requests are cached", async () => {
  const first = await chat({ temperature: 0 });
  const second = await chat({ temperature: 0 });
  assert.equal(first.headers.get("x-gateway-cache"), "miss");
  assert.equal(second.headers.get("x-gateway-cache"), "hit");
  assert.deepEqual(second.json, first.json);
  assert.equal(openai.requests.length, 1);
  assert.equal((await chat({ temperature: 0.7 })).headers.get("x-gateway-cache"), "bypass", "sampled answers are never cached");
  const report = store.report();
  assert.equal(report.totals.cached, 1);
  assert.equal(report.totals.costUsd, (2 * (10 * 2 + 5 * 8)) / 1e6, "a cache hit costs nothing");
});

test("usage reports need the admin key", async () => {
  await chat({});
  assert.equal((await fetch(`${base}/admin/usage`, { headers: { authorization: `Bearer ${KEY}` } })).status, 401);
  const report = (await (await fetch(`${base}/admin/usage`, { headers: { authorization: "Bearer admin-key-0123456789" } })).json()) as { byKey: { key: string; requests: number }[] };
  assert.deepEqual(report.byKey.map((r) => [r.key, r.requests]), [["app", 1]]);
});

test("configuration mistakes are caught at start-up", () => {
  const good = { providers: { p: { kind: "openai", baseUrl: "http://x", apiKey: "k" } }, keys: [{ name: "a", key: "a".repeat(16) }], routes: { m: [{ provider: "p", model: "x" }] }, prices: { x: { input: 1, output: 1 } } };
  assert.doesNotThrow(() => validateConfig(structuredClone(good)));
  assert.throws(() => validateConfig({ ...structuredClone(good), routes: { m: [{ provider: "q", model: "x" }] } }), /unknown provider q/);
  assert.throws(() => validateConfig({ ...structuredClone(good), prices: {} }), /no price for model x/);
  assert.throws(() => validateConfig({ ...structuredClone(good), keys: [{ name: "a", key: "short" }] }), /at least 16/);
  assert.throws(() => validateConfig({ ...structuredClone(good), providers: { p: { kind: "openai", baseUrl: "http://x", apiKey: "env:NOPE_KEY" } } }, {}), /NOPE_KEY is not set/);
});
