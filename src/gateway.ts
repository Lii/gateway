// The request path: authenticate, rate limit, check the budget, serve from
// cache if possible, then try each provider in the route until one answers,
// skipping any whose circuit is open. Streaming answers are passed through
// (or translated) as they arrive, and every request is logged with its cost.

import { createHash, timingSafeEqual } from "node:crypto";
import type { ServerResponse } from "node:http";
import type { ClientKey, Config, Target } from "./config";
import { Cache, CircuitBreaker, TokenBucket, type CircuitState } from "./limits";
import type { LogEntry, UsageStore } from "./store";
import {
  AnthropicStream,
  fromAnthropic,
  GatewayError,
  readEvents,
  toAnthropic,
  validateChat,
  type AnthropicResponse,
  type ChatRequest,
  type ChatResponse,
  type Usage,
} from "./translate";

/** Statuses that mean "try somewhere else": rate limited, overloaded or broken. */
const RETRYABLE = new Set([408, 409, 429, 500, 502, 503, 504, 529]);

export interface GatewayOptions {
  now?: () => number;
  fetch?: typeof fetch;
}

const digest = (s: string) => createHash("sha256").update(s).digest();

export class Gateway {
  private readonly buckets = new Map<string, TokenBucket>();
  private readonly breakers = new Map<string, CircuitBreaker>();
  private readonly cache: Cache<ChatResponse>;
  private readonly now: () => number;
  private readonly fetch: typeof fetch;
  private readonly keyDigests: [Buffer, ClientKey][];

  constructor(private readonly config: Config, private readonly store: UsageStore, options: GatewayOptions = {}) {
    this.now = options.now ?? Date.now;
    this.fetch = options.fetch ?? fetch;
    this.cache = new Cache(config.cache?.maxEntries ?? 1000, (config.cache?.ttlSeconds ?? 3600) * 1000, this.now);
    this.keyDigests = config.keys.map((k) => [digest(k.key), k]);
    for (const name of Object.keys(config.providers)) {
      this.breakers.set(name, new CircuitBreaker(config.circuit?.failures ?? 3, (config.circuit?.cooldownSeconds ?? 30) * 1000, this.now));
    }
  }

  /** Finds the client key, comparing digests in constant time so timing reveals nothing. */
  authenticate(header: string | undefined): ClientKey {
    const given = digest((header ?? "").replace(/^Bearer\s+/i, ""));
    let found: ClientKey | undefined;
    for (const [d, key] of this.keyDigests) if (timingSafeEqual(d, given)) found = key;
    if (!found) throw new GatewayError(401, "invalid API key", "invalid_api_key");
    return found;
  }

  isAdmin(header: string | undefined): boolean {
    if (!this.config.adminKey) return false;
    return timingSafeEqual(digest((header ?? "").replace(/^Bearer\s+/i, "")), digest(this.config.adminKey));
  }

  models() {
    return { object: "list", data: Object.keys(this.config.routes).map((id) => ({ id, object: "model", owned_by: "gateway" })) };
  }

  health(): Record<string, CircuitState> {
    return Object.fromEntries([...this.breakers].map(([name, b]) => [name, b.state()]));
  }

  costMicros(model: string, usage: Usage): number {
    const price = this.config.prices[model];
    return price ? Math.round(usage.prompt_tokens * price.input + usage.completion_tokens * price.output) : 0;
  }

  async chat(authorization: string | undefined, body: unknown, res: ServerResponse, clientSignal: AbortSignal): Promise<void> {
    const started = this.now();
    const entry: LogEntry = {
      at: started, key: "?", alias: "?", provider: null, model: null, status: 200, latencyMs: 0,
      inputTokens: 0, outputTokens: 0, costMicros: 0, cached: false, attempts: 0, error: null,
    };
    try {
      const client = this.authenticate(authorization);
      entry.key = client.name;
      this.checkLimits(client);
      const chat = validateChat(body);
      entry.alias = chat.model;
      const route = this.config.routes[chat.model];
      if (!route) throw new GatewayError(404, `model ${chat.model} does not exist; see GET /v1/models`, "model_not_found");

      const cacheKey = !chat.stream && chat.temperature === 0 ? this.cacheKey(chat) : null;
      const hit = cacheKey ? this.cache.get(cacheKey) : undefined;
      if (hit) {
        entry.cached = true;
        send(res, 200, hit, { "x-gateway-cache": "hit" });
        return;
      }

      const failures: string[] = [];
      for (const target of route) {
        const breaker = this.breakers.get(target.provider)!;
        if (!breaker.allow()) {
          failures.push(`${target.provider}: circuit open`);
          continue;
        }
        entry.attempts++;
        let upstream: Response;
        try {
          upstream = await this.send(target, chat, clientSignal);
        } catch (error) {
          if (clientSignal.aborted) throw error;
          breaker.failure();
          failures.push(`${target.provider}: ${(error as Error).name === "TimeoutError" ? "timed out" : "unreachable"}`);
          continue;
        }
        if (RETRYABLE.has(upstream.status)) {
          breaker.failure();
          failures.push(`${target.provider}: ${upstream.status}`);
          await upstream.body?.cancel();
          continue;
        }
        // The provider answered, so it is healthy, even if it refused this request.
        breaker.success();
        entry.provider = target.provider;
        entry.model = target.model;
        if (!upstream.ok) {
          throw new GatewayError(upstream.status, `${target.provider}: ${errorMessage(await upstream.text())}`, "upstream_error");
        }
        const headers = { "x-gateway-provider": target.provider, "x-gateway-model": target.model, "x-gateway-attempts": String(entry.attempts) };
        const usage = chat.stream ? await this.stream(target, chat, upstream, res, headers) : await this.complete(target, chat, upstream, res, headers, cacheKey);
        entry.inputTokens = usage.prompt_tokens;
        entry.outputTokens = usage.completion_tokens;
        entry.costMicros = this.costMicros(target.model, usage);
        return;
      }
      const allOpen = failures.length > 0 && failures.every((f) => f.endsWith("circuit open"));
      throw new GatewayError(allOpen ? 503 : 502, `no provider could answer: ${failures.join("; ")}`, "upstream_unavailable", allOpen ? 30 : undefined);
    } catch (error) {
      const e = error instanceof GatewayError ? error : new GatewayError(clientSignal.aborted ? 499 : 500, clientSignal.aborted ? "client closed the request" : "internal error", "api_error");
      if (!(error instanceof GatewayError) && !clientSignal.aborted) console.error(error);
      entry.status = e.status;
      entry.error = e.message;
      if (!res.headersSent) {
        send(res, e.status, { error: { message: e.message, type: e.code, code: e.code } }, e.retryAfterSeconds ? { "retry-after": String(e.retryAfterSeconds) } : {});
      } else if (!res.writableEnded) {
        res.end();
      }
    } finally {
      entry.latencyMs = this.now() - started;
      if (entry.key !== "?") this.store.log(entry);
    }
  }

  private checkLimits(client: ClientKey): void {
    if (client.requestsPerMinute) {
      let bucket = this.buckets.get(client.name);
      if (!bucket) this.buckets.set(client.name, (bucket = new TokenBucket(client.requestsPerMinute, client.requestsPerMinute, this.now)));
      const taken = bucket.take();
      if (!taken.ok) throw new GatewayError(429, `rate limit of ${client.requestsPerMinute} requests per minute reached`, "rate_limit_exceeded", Math.ceil(taken.retryAfterMs / 1000));
    }
    if (client.monthlyBudgetUsd !== undefined) {
      const spent = this.store.spentThisMonth(client.name, this.now());
      if (spent >= client.monthlyBudgetUsd * 1e6) {
        throw new GatewayError(429, `monthly budget of $${client.monthlyBudgetUsd} is used up ($${(spent / 1e6).toFixed(2)} spent)`, "insufficient_quota");
      }
    }
  }

  private cacheKey(chat: ChatRequest): string {
    const { model, messages, max_tokens, max_completion_tokens, temperature, top_p, stop } = chat;
    return createHash("sha256").update(JSON.stringify([model, messages, max_tokens, max_completion_tokens, temperature, top_p, stop])).digest("hex");
  }

  /** Sends the request in the provider's own format. Times out if no response headers arrive in time. */
  private async send(target: Target, chat: ChatRequest, clientSignal: AbortSignal): Promise<Response> {
    const provider = this.config.providers[target.provider];
    const timeout = new AbortController();
    const timer = setTimeout(() => timeout.abort(new DOMException("timed out", "TimeoutError")), provider.timeoutMs ?? 30_000);
    const signal = AbortSignal.any([clientSignal, timeout.signal]);
    const base = provider.baseUrl.replace(/\/$/, "");
    try {
      if (provider.kind === "anthropic") {
        return await this.fetch(`${base}/v1/messages`, {
          method: "POST",
          headers: { "content-type": "application/json", "x-api-key": provider.apiKey, "anthropic-version": "2023-06-01" },
          body: JSON.stringify(toAnthropic(chat, target.model)),
          signal,
        });
      }
      const body = { ...chat, model: target.model, ...(chat.stream ? { stream_options: { include_usage: true } } : {}) };
      return await this.fetch(`${base}/v1/chat/completions`, {
        method: "POST",
        headers: { "content-type": "application/json", authorization: `Bearer ${provider.apiKey}` },
        body: JSON.stringify(body),
        signal,
      });
    } catch (error) {
      if (timeout.signal.aborted) throw timeout.signal.reason;
      throw error;
    } finally {
      clearTimeout(timer);
    }
  }

  private async complete(target: Target, chat: ChatRequest, upstream: Response, res: ServerResponse, headers: Record<string, string>, cacheKey: string | null): Promise<Usage> {
    const kind = this.config.providers[target.provider].kind;
    const raw = await upstream.json();
    const answer: ChatResponse = kind === "anthropic" ? fromAnthropic(raw as AnthropicResponse, chat.model, this.now()) : { ...(raw as ChatResponse), model: chat.model };
    if (cacheKey) this.cache.set(cacheKey, answer);
    send(res, 200, answer, { ...headers, "x-gateway-cache": cacheKey ? "miss" : "bypass" });
    return answer.usage ?? { prompt_tokens: 0, completion_tokens: 0, total_tokens: 0 };
  }

  private async stream(target: Target, chat: ChatRequest, upstream: Response, res: ServerResponse, headers: Record<string, string>): Promise<Usage> {
    res.writeHead(200, { "content-type": "text/event-stream; charset=utf-8", "cache-control": "no-cache", connection: "keep-alive", ...headers });
    const wantsUsage = chat.stream_options?.include_usage === true;
    const write = (data: string) => res.write(`data: ${data}\n\n`);
    if (this.config.providers[target.provider].kind === "anthropic") {
      const translator = new AnthropicStream(`chatcmpl-${Date.now().toString(36)}`, chat.model, wantsUsage);
      for await (const { event, data } of readEvents(upstream.body!)) translator.push(event, data).forEach(write);
      res.end();
      return translator.usage();
    }
    let usage: Usage = { prompt_tokens: 0, completion_tokens: 0, total_tokens: 0 };
    for await (const { data } of readEvents(upstream.body!)) {
      if (data === "[DONE]") {
        write(data);
        break;
      }
      const chunk = JSON.parse(data);
      if (chunk.usage) usage = chunk.usage;
      // The gateway always asks for usage so it can bill; only pass that chunk on if the client asked too.
      if (chunk.usage && Array.isArray(chunk.choices) && chunk.choices.length === 0 && !wantsUsage) continue;
      write(JSON.stringify({ ...chunk, model: chat.model }));
    }
    res.end();
    return usage;
  }
}

function errorMessage(text: string): string {
  try {
    const body = JSON.parse(text);
    return body?.error?.message ?? text.slice(0, 300);
  } catch {
    return text.slice(0, 300);
  }
}

export function send(res: ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}): void {
  res.writeHead(status, { "content-type": "application/json; charset=utf-8", ...headers });
  res.end(JSON.stringify(body));
}
