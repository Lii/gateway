// Every request is logged with its tokens and cost, which is what budgets,
// usage reports and "why is our AI bill so high" questions are answered from.
// Prompts and answers are not stored.

import { DatabaseSync } from "node:sqlite";

export interface LogEntry {
  at: number;
  key: string;
  alias: string;
  provider: string | null;
  model: string | null;
  status: number;
  latencyMs: number;
  inputTokens: number;
  outputTokens: number;
  /** Millionths of a dollar, so sums are exact. */
  costMicros: number;
  cached: boolean;
  attempts: number;
  error: string | null;
}

export interface Report {
  totals: { requests: number; cached: number; errors: number; inputTokens: number; outputTokens: number; costUsd: number; avgLatencyMs: number };
  byKey: { key: string; requests: number; tokens: number; costUsd: number }[];
  byModel: { provider: string; model: string; requests: number; inputTokens: number; outputTokens: number; costUsd: number }[];
}

export class UsageStore {
  private readonly db: DatabaseSync;

  constructor(path = ":memory:") {
    this.db = new DatabaseSync(path);
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA busy_timeout = 5000;
      CREATE TABLE IF NOT EXISTS requests (
        id INTEGER PRIMARY KEY,
        at INTEGER NOT NULL, key TEXT NOT NULL, alias TEXT NOT NULL,
        provider TEXT, model TEXT, status INTEGER NOT NULL, latency_ms INTEGER NOT NULL,
        input_tokens INTEGER NOT NULL, output_tokens INTEGER NOT NULL, cost_micros INTEGER NOT NULL,
        cached INTEGER NOT NULL, attempts INTEGER NOT NULL, error TEXT
      );
      CREATE INDEX IF NOT EXISTS requests_by_key ON requests (key, at);
    `);
  }

  log(e: LogEntry): void {
    this.db
      .prepare("INSERT INTO requests (at, key, alias, provider, model, status, latency_ms, input_tokens, output_tokens, cost_micros, cached, attempts, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
      .run(e.at, e.key, e.alias, e.provider, e.model, e.status, Math.round(e.latencyMs), e.inputTokens, e.outputTokens, e.costMicros, e.cached ? 1 : 0, e.attempts, e.error);
  }

  /** What a key has spent since the start of the current calendar month (UTC), in micro-dollars. */
  spentThisMonth(key: string, now = Date.now()): number {
    const d = new Date(now);
    const start = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1);
    return Number(this.db.prepare("SELECT COALESCE(SUM(cost_micros), 0) AS s FROM requests WHERE key = ? AND at >= ?").get(key, start)!.s);
  }

  report(since = 0): Report {
    const num = (v: unknown) => Number(v ?? 0);
    const t = this.db
      .prepare(`SELECT COUNT(*) AS requests, SUM(cached) AS cached, SUM(status >= 400) AS errors, SUM(input_tokens) AS inputTokens,
                SUM(output_tokens) AS outputTokens, SUM(cost_micros) AS cost, AVG(latency_ms) AS latency FROM requests WHERE at >= ?`)
      .get(since)!;
    return {
      totals: {
        requests: num(t.requests),
        cached: num(t.cached),
        errors: num(t.errors),
        inputTokens: num(t.inputTokens),
        outputTokens: num(t.outputTokens),
        costUsd: num(t.cost) / 1e6,
        avgLatencyMs: Math.round(num(t.latency)),
      },
      byKey: this.db
        .prepare("SELECT key, COUNT(*) AS requests, SUM(input_tokens + output_tokens) AS tokens, SUM(cost_micros) AS cost FROM requests WHERE at >= ? GROUP BY key ORDER BY cost DESC")
        .all(since)
        .map((r) => ({ key: String(r.key), requests: num(r.requests), tokens: num(r.tokens), costUsd: num(r.cost) / 1e6 })),
      byModel: this.db
        .prepare(
          "SELECT provider, model, COUNT(*) AS requests, SUM(input_tokens) AS inputTokens, SUM(output_tokens) AS outputTokens, SUM(cost_micros) AS cost FROM requests WHERE at >= ? AND model IS NOT NULL GROUP BY provider, model ORDER BY cost DESC",
        )
        .all(since)
        .map((r) => ({
          provider: String(r.provider),
          model: String(r.model),
          requests: num(r.requests),
          inputTokens: num(r.inputTokens),
          outputTokens: num(r.outputTokens),
          costUsd: num(r.cost) / 1e6,
        })),
    };
  }

  close(): void {
    this.db.close();
  }
}
