# gateway

[![CI](https://github.com/Lii/gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/Lii/gateway/actions/workflows/ci.yml)

One OpenAI-compatible endpoint in front of OpenAI and Anthropic. Point any OpenAI SDK at it and you get provider fallback, circuit breakers, per-key rate limits and monthly budgets, response caching, and a log of every request's tokens and cost, without changing application code. TypeScript on Node's built-in SQLite, with no runtime dependencies.

```ts
import OpenAI from "openai";

const client = new OpenAI({ baseURL: "http://localhost:8787/v1", apiKey: process.env.GATEWAY_KEY });
const answer = await client.chat.completions.create({
  model: "fast", // a route: OpenAI first, Anthropic if OpenAI is down
  messages: [{ role: "user", content: "Summarise this ticket" }],
});
```

## Why

Every team that ships an LLM feature ends up writing the same layer: retry when the provider is overloaded, fall back to another one, stop a runaway script from spending the month's budget overnight, and answer "what is this costing us, and who is spending it?". This is that layer, small enough to read in one sitting.

## What it does

- **Routes with fallback.** Clients ask for a route name (`fast`, `smart`), and each route lists providers and models to try in order. A 429, a 5xx, Anthropic's 529, a refused connection or a provider that sends nothing before its timeout moves on to the next one. A request the provider rejects as invalid (a 400) is returned as is, because it would fail everywhere.
- **Translation.** Requests in OpenAI's format are rewritten for Anthropic's Messages API (system prompts gathered up, repeated roles merged, `max_tokens` defaulted, `stop` mapped to `stop_sequences`, temperature clamped to Anthropic's range), and answers are rewritten back, including **streams**: Anthropic's `message_start`, `content_block_delta`, `message_delta` and `message_stop` events become OpenAI chunks as they arrive.
- **Circuit breakers.** After three failures in a row a provider is skipped entirely for 30 seconds, so a struggling provider is not hit with every request and users do not each wait for its timeout. Then one trial request is let through: success closes the circuit, failure opens it again.
- **Rate limits.** A token bucket per client key, answering 429 with a `Retry-After` header when it is empty.
- **Budgets.** Each key can have a monthly budget in dollars. Spend is the sum of logged costs since the first of the month (UTC), and a key that has used its budget gets OpenAI's `insufficient_quota` error until the month turns over.
- **Caching.** Requests with `temperature: 0` are deterministic, so identical ones are answered from an LRU cache with a TTL. Cache hits are logged at zero cost, and responses say `x-gateway-cache: hit`, `miss` or `bypass`.
- **Cost tracking.** Every request is logged with its key, route, provider, model, status, latency, tokens and cost. Costs are stored in millionths of a dollar so sums are exact. For streams, the gateway always asks OpenAI for usage so it can bill, but only passes the usage chunk on to clients that asked for it. Prompts and answers are never stored.
- **Security.** Client keys and the admin key are compared as SHA-256 digests in constant time; provider keys stay on the server and can be read from the environment (`"apiKey": "env:OPENAI_API_KEY"`).

## How it is tested

The tests start two fake providers that speak the real OpenAI and Anthropic wire formats, streaming included, and can be told to fail, return an error or hang. Against those they check that:

- a 503 from the first provider falls back to the second, and the request Anthropic receives is exactly right;
- a hanging provider is timed out and skipped, and a 400 is not retried elsewhere;
- after three failures the failing provider is not contacted at all, the health endpoint reports it open, and after the cooldown a single successful trial closes it again;
- OpenAI streams pass through with the model renamed, Anthropic streams are translated chunk by chunk, and both are billed correctly;
- the third request in a minute from a key limited to two gets 429 with `Retry-After: 30`, and is allowed again 30 seconds later;
- a key over budget is refused until the next month;
- a repeated deterministic request is served from cache, costs nothing and never reaches the provider.

A fake clock drives rate limits, circuit cooldowns and budget months, so none of the tests sleep.

## Run it

```sh
npm install
cp gateway.example.json gateway.json      # set your routes, keys and prices
OPENAI_API_KEY=... ANTHROPIC_API_KEY=... npm start   # http://localhost:8787
npm test
```

The prices in the example are for illustration; check each provider's current price list.

| Method | Path | Notes |
| --- | --- | --- |
| `POST` | `/v1/chat/completions` | OpenAI-compatible, `stream: true` supported |
| `GET` | `/v1/models` | The route names |
| `GET` | `/admin/usage?since=2026-05-01` | Requests, tokens and cost in total, by key and by model |
| `GET` | `/admin/health` | Each provider's circuit: `closed`, `open` or `half-open` |

## Layout

```
src/translate.ts   OpenAI <-> Anthropic: requests, responses and streams
src/gateway.ts     the request path: auth, limits, cache, fallback, streaming, logging
src/limits.ts      token bucket, circuit breaker, LRU cache
src/store.ts       the request log, monthly spend and usage reports
src/config.ts      configuration and its validation
src/server.ts      the HTTP endpoints
```

## Limits

Text chat only: images, audio and tool calls are refused with a clear error rather than silently dropped. Rate limits and circuit breakers live in one process; running several gateway instances would need them in a shared store such as Redis. A timeout covers the wait for a provider to start answering, not a stream that stalls halfway.
