// Protection in both directions: token buckets keep one client from using
// everything, circuit breakers stop the gateway hammering a provider that is
// already failing, and a small LRU cache answers repeated deterministic calls.

/** Allows bursts up to `capacity`, refilled at a steady rate. */
export class TokenBucket {
  private tokens: number;
  private updated: number;

  constructor(private readonly capacity: number, private readonly perMinute: number, private readonly now: () => number = Date.now) {
    this.tokens = capacity;
    this.updated = now();
  }

  /** Takes one token, or says how long until one is available. */
  take(): { ok: true } | { ok: false; retryAfterMs: number } {
    const now = this.now();
    this.tokens = Math.min(this.capacity, this.tokens + ((now - this.updated) * this.perMinute) / 60_000);
    this.updated = now;
    if (this.tokens >= 1) {
      this.tokens -= 1;
      return { ok: true };
    }
    return { ok: false, retryAfterMs: Math.ceil(((1 - this.tokens) * 60_000) / this.perMinute) };
  }
}

export type CircuitState = "closed" | "open" | "half-open";

/**
 * Closed: requests flow. After `threshold` failures in a row it opens and
 * requests skip this provider. After `cooldownMs` one trial request is let
 * through (half-open): success closes it, failure opens it again.
 */
export class CircuitBreaker {
  private failures = 0;
  private openedAt: number | null = null;
  private trial = false;

  constructor(private readonly threshold = 3, private readonly cooldownMs = 30_000, private readonly now: () => number = Date.now) {}

  state(): CircuitState {
    if (this.openedAt === null) return "closed";
    return this.now() - this.openedAt >= this.cooldownMs ? "half-open" : "open";
  }

  /** Whether a request may go to this provider now. Claims the trial slot when half-open. */
  allow(): boolean {
    const state = this.state();
    if (state === "closed") return true;
    if (state === "open" || this.trial) return false;
    this.trial = true;
    return true;
  }

  success(): void {
    this.failures = 0;
    this.openedAt = null;
    this.trial = false;
  }

  failure(): void {
    this.failures++;
    if (this.trial || this.failures >= this.threshold) this.openedAt = this.now();
    this.trial = false;
  }
}

/** A least-recently-used cache whose entries also expire. */
export class Cache<V> {
  private readonly map = new Map<string, { value: V; expires: number }>();

  constructor(private readonly maxEntries: number, private readonly ttlMs: number, private readonly now: () => number = Date.now) {}

  get(key: string): V | undefined {
    const hit = this.map.get(key);
    if (!hit) return undefined;
    if (hit.expires <= this.now()) {
      this.map.delete(key);
      return undefined;
    }
    // Re-insert so iteration order tracks recency.
    this.map.delete(key);
    this.map.set(key, hit);
    return hit.value;
  }

  set(key: string, value: V): void {
    this.map.delete(key);
    this.map.set(key, { value, expires: this.now() + this.ttlMs });
    while (this.map.size > this.maxEntries) this.map.delete(this.map.keys().next().value!);
  }

  get size(): number {
    return this.map.size;
  }
}
