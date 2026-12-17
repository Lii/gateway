// The gateway's configuration: providers, client keys and their limits,
// model routes with fallbacks, and prices.

import { readFileSync } from "node:fs";

export interface ProviderConfig {
  kind: "openai" | "anthropic";
  baseUrl: string;
  /** The provider API key, or "env:NAME" to read it from the environment. */
  apiKey: string;
  /** How long to wait for the provider to start answering. */
  timeoutMs?: number;
}

export interface ClientKey {
  /** Shown in logs and usage reports instead of the key itself. */
  name: string;
  key: string;
  requestsPerMinute?: number;
  monthlyBudgetUsd?: number;
}

export interface Target {
  provider: string;
  model: string;
}

export interface Config {
  providers: Record<string, ProviderConfig>;
  keys: ClientKey[];
  adminKey?: string;
  /** Model names clients ask for, each tried in order until one answers. */
  routes: Record<string, Target[]>;
  /** USD per million tokens. */
  prices: Record<string, { input: number; output: number }>;
  cache?: { maxEntries?: number; ttlSeconds?: number };
  circuit?: { failures?: number; cooldownSeconds?: number };
}

export class ConfigError extends Error {}

export function validateConfig(input: unknown, env: Record<string, string | undefined> = process.env): Config {
  const fail = (message: string): never => {
    throw new ConfigError(message);
  };
  const c = input as Config;
  if (typeof c !== "object" || c === null) fail("config must be an object");
  if (!c.providers || typeof c.providers !== "object") fail("providers is required");
  for (const [name, p] of Object.entries(c.providers)) {
    if (p.kind !== "openai" && p.kind !== "anthropic") fail(`provider ${name}: kind must be openai or anthropic`);
    try {
      new URL(p.baseUrl);
    } catch {
      fail(`provider ${name}: baseUrl is not a URL`);
    }
    if (typeof p.apiKey !== "string") fail(`provider ${name}: apiKey is required`);
    if (p.apiKey.startsWith("env:")) {
      const value = env[p.apiKey.slice(4)];
      if (!value) fail(`provider ${name}: environment variable ${p.apiKey.slice(4)} is not set`);
      p.apiKey = value!;
    }
  }
  if (!Array.isArray(c.keys) || c.keys.length === 0) fail("at least one client key is required");
  const seen = new Set<string>();
  for (const k of c.keys) {
    if (!k.name || typeof k.key !== "string" || k.key.length < 16) fail(`client key ${k.name ?? "?"}: key must be at least 16 characters`);
    if (seen.has(k.key)) fail(`client key ${k.name} is used twice`);
    seen.add(k.key);
  }
  if (!c.routes || Object.keys(c.routes).length === 0) fail("at least one route is required");
  for (const [alias, targets] of Object.entries(c.routes)) {
    if (!Array.isArray(targets) || targets.length === 0) fail(`route ${alias} needs at least one target`);
    for (const t of targets) {
      if (!c.providers[t.provider]) fail(`route ${alias}: unknown provider ${t.provider}`);
      if (!c.prices?.[t.model]) fail(`route ${alias}: no price for model ${t.model}`);
    }
  }
  return c;
}

export function loadConfig(path: string): Config {
  return validateConfig(JSON.parse(readFileSync(path, "utf8")));
}
