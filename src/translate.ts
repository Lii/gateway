// Clients speak the OpenAI Chat Completions format. This file turns those
// requests into Anthropic Messages requests and turns the answers, including
// streamed ones, back into OpenAI's shape, so a client never has to know
// which provider served it.

export class GatewayError extends Error {
  constructor(readonly status: number, message: string, readonly code = "invalid_request_error", readonly retryAfterSeconds?: number) {
    super(message);
  }
}

export type Role = "system" | "developer" | "user" | "assistant";
export type Content = string | { type: string; text?: string }[];

export interface ChatMessage {
  role: Role;
  content: Content;
}

export interface ChatRequest {
  model: string;
  messages: ChatMessage[];
  max_tokens?: number;
  max_completion_tokens?: number;
  temperature?: number;
  top_p?: number;
  stop?: string | string[];
  stream?: boolean;
  stream_options?: { include_usage?: boolean };
}

export interface Usage {
  prompt_tokens: number;
  completion_tokens: number;
  total_tokens: number;
}

export interface ChatResponse {
  id: string;
  object: "chat.completion";
  created: number;
  model: string;
  choices: { index: number; message: { role: "assistant"; content: string }; finish_reason: string | null }[];
  usage: Usage;
}

const ROLES = new Set<Role>(["system", "developer", "user", "assistant"]);

/** Checks a request body from a client. Only text conversations are supported. */
export function validateChat(body: unknown): ChatRequest {
  const fail = (message: string): never => {
    throw new GatewayError(400, message);
  };
  if (typeof body !== "object" || body === null || Array.isArray(body)) return fail("body must be a JSON object");
  const req = body as Record<string, unknown>;
  if (typeof req.model !== "string" || !req.model) fail("model is required");
  if (!Array.isArray(req.messages) || req.messages.length === 0) fail("messages must be a non-empty list");
  for (const [i, m] of (req.messages as unknown[]).entries()) {
    const msg = m as Record<string, unknown>;
    if (typeof msg !== "object" || msg === null || !ROLES.has(msg.role as Role)) fail(`messages[${i}].role must be system, developer, user or assistant`);
    textOf(msg.content as Content, `messages[${i}].content`);
  }
  for (const key of ["max_tokens", "max_completion_tokens"] as const) {
    if (req[key] !== undefined && (!Number.isInteger(req[key]) || (req[key] as number) < 1)) fail(`${key} must be a positive whole number`);
  }
  if (req.temperature !== undefined && (typeof req.temperature !== "number" || req.temperature < 0 || req.temperature > 2)) fail("temperature must be between 0 and 2");
  return req as unknown as ChatRequest;
}

/** The text of a message; images, audio and tool calls are refused rather than silently dropped. */
export function textOf(content: Content, where = "content"): string {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) throw new GatewayError(400, `${where} must be a string or a list of parts`);
  return content
    .map((part) => {
      if (part?.type !== "text" || typeof part.text !== "string") throw new GatewayError(400, `${where}: only text parts are supported`);
      return part.text;
    })
    .join("");
}

export interface AnthropicRequest {
  model: string;
  max_tokens: number;
  system?: string;
  messages: { role: "user" | "assistant"; content: string }[];
  temperature?: number;
  top_p?: number;
  stop_sequences?: string[];
  stream?: boolean;
}

/**
 * OpenAI allows system messages anywhere and the same role twice in a row;
 * Anthropic wants one system prompt and strictly alternating turns that start
 * with the user. System messages are gathered up and repeated roles merged.
 */
export function toAnthropic(req: ChatRequest, model: string, defaultMaxTokens = 1024): AnthropicRequest {
  const system: string[] = [];
  const messages: AnthropicRequest["messages"] = [];
  for (const m of req.messages) {
    const text = textOf(m.content);
    if (m.role === "system" || m.role === "developer") {
      system.push(text);
      continue;
    }
    const last = messages[messages.length - 1];
    if (last && last.role === m.role) last.content += `\n\n${text}`;
    else messages.push({ role: m.role, content: text });
  }
  if (messages.length === 0) throw new GatewayError(400, "at least one user message is required");
  if (messages[0].role !== "user") messages.unshift({ role: "user", content: "(continue)" });
  const out: AnthropicRequest = { model, max_tokens: req.max_completion_tokens ?? req.max_tokens ?? defaultMaxTokens, messages };
  if (system.length) out.system = system.join("\n\n");
  if (req.temperature !== undefined) out.temperature = Math.min(1, req.temperature); // Anthropic's range is 0 to 1
  if (req.top_p !== undefined) out.top_p = req.top_p;
  if (req.stop !== undefined) out.stop_sequences = Array.isArray(req.stop) ? req.stop : [req.stop];
  if (req.stream) out.stream = true;
  return out;
}

const FINISH: Record<string, string> = { end_turn: "stop", stop_sequence: "stop", max_tokens: "length", tool_use: "tool_calls", refusal: "content_filter" };

export function finishReason(stop: string | null | undefined): string | null {
  return stop ? (FINISH[stop] ?? "stop") : null;
}

export interface AnthropicResponse {
  id: string;
  content: { type: string; text?: string }[];
  stop_reason: string | null;
  usage: { input_tokens: number; output_tokens: number };
}

export function fromAnthropic(res: AnthropicResponse, model: string, now = Date.now()): ChatResponse {
  const text = res.content.filter((c) => c.type === "text").map((c) => c.text ?? "").join("");
  const usage = { prompt_tokens: res.usage.input_tokens, completion_tokens: res.usage.output_tokens, total_tokens: res.usage.input_tokens + res.usage.output_tokens };
  return {
    id: `chatcmpl-${res.id}`,
    object: "chat.completion",
    created: Math.floor(now / 1000),
    model,
    choices: [{ index: 0, message: { role: "assistant", content: text }, finish_reason: finishReason(res.stop_reason) }],
    usage,
  };
}

/** Reads a server-sent events body as { event, data } pairs. */
export async function* readEvents(body: ReadableStream<Uint8Array>): AsyncGenerator<{ event: string; data: string }> {
  const decoder = new TextDecoder();
  let buffer = "";
  for await (const chunk of body as unknown as AsyncIterable<Uint8Array>) {
    buffer += decoder.decode(chunk, { stream: true }).replace(/\r\n?/g, "\n");
    let end: number;
    while ((end = buffer.indexOf("\n\n")) !== -1) {
      const block = buffer.slice(0, end);
      buffer = buffer.slice(end + 2);
      let event = "message";
      const data: string[] = [];
      for (const line of block.split("\n")) {
        if (line.startsWith(":")) continue;
        const colon = line.indexOf(":");
        const field = colon === -1 ? line : line.slice(0, colon);
        const value = colon === -1 ? "" : line.slice(colon + 1).replace(/^ /, "");
        if (field === "event") event = value;
        else if (field === "data") data.push(value);
      }
      if (data.length) yield { event, data: data.join("\n") };
    }
  }
}

/**
 * Turns Anthropic's stream (message_start, content_block_delta, message_delta,
 * message_stop) into OpenAI chunks. Feed it events; it returns the `data:`
 * payloads to send, ending with "[DONE]".
 */
export class AnthropicStream {
  inputTokens = 0;
  outputTokens = 0;
  private finish: string | null = null;

  constructor(private readonly id: string, private readonly model: string, private readonly includeUsage: boolean, private readonly created = Math.floor(Date.now() / 1000)) {}

  private chunk(delta: Record<string, string>, finish: string | null = null): string {
    return JSON.stringify({ id: this.id, object: "chat.completion.chunk", created: this.created, model: this.model, choices: [{ index: 0, delta, finish_reason: finish }] });
  }

  push(event: string, data: string): string[] {
    const payload = JSON.parse(data);
    switch (event) {
      case "message_start":
        this.inputTokens = payload.message?.usage?.input_tokens ?? 0;
        this.outputTokens = payload.message?.usage?.output_tokens ?? 0;
        return [this.chunk({ role: "assistant", content: "" })];
      case "content_block_delta":
        return payload.delta?.type === "text_delta" ? [this.chunk({ content: payload.delta.text })] : [];
      case "message_delta":
        this.finish = finishReason(payload.delta?.stop_reason);
        if (payload.usage?.output_tokens !== undefined) this.outputTokens = payload.usage.output_tokens;
        return [];
      case "message_stop": {
        const out = [this.chunk({}, this.finish ?? "stop")];
        if (this.includeUsage) {
          out.push(JSON.stringify({ id: this.id, object: "chat.completion.chunk", created: this.created, model: this.model, choices: [], usage: this.usage() }));
        }
        out.push("[DONE]");
        return out;
      }
      case "error":
        return [JSON.stringify({ error: { message: payload.error?.message ?? "upstream error", type: payload.error?.type ?? "api_error" } }), "[DONE]"];
      default:
        return []; // ping, content_block_start, content_block_stop
    }
  }

  usage(): Usage {
    return { prompt_tokens: this.inputTokens, completion_tokens: this.outputTokens, total_tokens: this.inputTokens + this.outputTokens };
  }
}
