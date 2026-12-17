// The HTTP surface. Anything that speaks the OpenAI API can point its base URL here.
//
//   POST /v1/chat/completions   OpenAI-compatible, streaming or not
//   GET  /v1/models             the model names clients can ask for
//   GET  /admin/usage?since=    requests, tokens and cost by key and by model (admin key)
//   GET  /admin/health          the state of each provider's circuit breaker (admin key)
//   GET  /healthz               liveness

import { createServer, type IncomingMessage } from "node:http";
import { Gateway, send } from "./gateway";
import type { UsageStore } from "./store";
import { GatewayError } from "./translate";

async function readJson(req: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    size += (chunk as Buffer).length;
    if (size > 4_000_000) throw new GatewayError(413, "request body is too large");
    chunks.push(chunk as Buffer);
  }
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8"));
  } catch {
    throw new GatewayError(400, "body must be JSON");
  }
}

export function createApp(gateway: Gateway, store: UsageStore) {
  return createServer(async (req, res) => {
    const url = new URL(req.url ?? "/", "http://localhost");
    const auth = req.headers.authorization ?? (req.headers["x-api-key"] as string | undefined);
    try {
      if (req.method === "POST" && url.pathname === "/v1/chat/completions") {
        const body = await readJson(req);
        const aborted = new AbortController();
        res.on("close", () => {
          if (!res.writableFinished) aborted.abort();
        });
        await gateway.chat(auth, body, res, aborted.signal);
        return;
      }
      if (req.method === "GET" && url.pathname === "/v1/models") {
        gateway.authenticate(auth);
        return send(res, 200, gateway.models());
      }
      if (req.method === "GET" && url.pathname === "/healthz") return send(res, 200, { ok: true });
      if (req.method === "GET" && url.pathname.startsWith("/admin/")) {
        if (!gateway.isAdmin(auth)) throw new GatewayError(401, "admin key required", "invalid_api_key");
        if (url.pathname === "/admin/health") return send(res, 200, gateway.health());
        if (url.pathname === "/admin/usage") {
          const since = url.searchParams.get("since");
          const ms = since ? Date.parse(since) : 0;
          if (Number.isNaN(ms)) throw new GatewayError(400, "since must be a date");
          return send(res, 200, store.report(ms));
        }
      }
      throw new GatewayError(404, "not found", "not_found");
    } catch (error) {
      const e = error instanceof GatewayError ? error : new GatewayError(500, "internal error", "api_error");
      if (!(error instanceof GatewayError)) console.error(error);
      if (!res.headersSent) send(res, e.status, { error: { message: e.message, type: e.code, code: e.code } });
    }
  });
}
