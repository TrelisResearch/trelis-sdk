import { createHmac, timingSafeEqual } from "node:crypto";

export const DEFAULT_BASE_URL = "https://api.trelis.com";

export class TrelisError extends Error {
  statusCode?: number;
  payload?: unknown;
  constructor(message: string, statusCode?: number, payload?: unknown) {
    super(message);
    this.name = "TrelisError";
    this.statusCode = statusCode;
    this.payload = payload;
  }
}

export interface TrelisClientOptions {
  apiKey?: string;
  baseUrl?: string;
  fetch?: typeof globalThis.fetch;
}

export interface JobResult {
  job_id: string;
  service: string;
  status: string;
  input_duration_s?: number;
  cost_usd?: number;
  estimated_cost_usd?: number;
  artifacts?: Array<{ name: string; content_type?: string; bytes?: number }>;
  decodedArtifacts?: Record<string, unknown>;
  error?: string;
}

export interface SeparateOptions {
  fileName?: string;
  includeTranscript?: boolean;
  language?: string;
  webhookUrl?: string;
  webhookSecret?: string;
  wait?: boolean;
  pollIntervalMs?: number;
  timeoutMs?: number;
}

export interface TranscribeOptions {
  fileName?: string;
  model?:
    | "single-speaker-transcription"
    | "multispeaker-transcription"
    | "streaming-transcription"
    | "streaming-transcription-2.5"
    | "tara"
    | "batch"
    | "multispeaker"
    | "trelis-asr-turn-v1"
    | (string & {});
  language?: string;
  mode?: string;
  responseFormat?: string;
  includeFillers?: boolean;
  asyncMode?: boolean;
  webhookUrl?: string;
  webhookSecret?: string;
  wait?: boolean;
  pollIntervalMs?: number;
  timeoutMs?: number;
}

export interface SpeechOptions {
  model?: "multilingual-eu-tts" | "egyptian-arabic-tts";
  input: string;
  voice?: string;
  responseFormat?: "mp3" | "wav" | "pcm";
  language?: string;
}

export interface ChatMessage {
  role: "system" | "user" | "assistant" | "tool";
  content: string;
}

export interface ChatOptions {
  model?: string;
  systemPrompt?: string;
  messages: ChatMessage[];
  maxTokens?: number;
  temperature?: number;
}

export interface StreamingAsrUrlOptions {
  /** Streaming model ID. Defaults to "streaming-transcription" (pinned: "streaming-transcription-2.5"). */
  model?: string;
  language?: string;
  /** Turn-end detection mode: "auto" (default), "advisory", or "manual". */
  turnDetection?: "auto" | "advisory" | "manual";
  /** Keep verbal fillers ("um", "uh") when true (verbatim); strip them when false (clean). */
  includeFillers?: boolean;
  /** Up to 1,000 custom vocabulary keywords. */
  keywords?: string[];
  /** Optional output script preference when supported by the selected language. */
  script?: string;
  encoding?: "pcm_s16le" | "mulaw" | "alaw";
  sampleRate?: number;
}

export interface DuplexTextUrlOptions {
  model?: string;
  inputMode?: "text" | "audio";
  inputSampleRate?: number;
}

export function verifyWebhookSignature(
  payload: string | Uint8Array,
  signatureHeader: string,
  secret: string,
  toleranceSeconds = 300,
  nowTimestamp?: number
): boolean {
  if (!signatureHeader || !secret) {
    throw new TrelisError("Missing webhook signature header or secret.");
  }
  const fields: Record<string, string> = {};
  for (const part of signatureHeader.split(",")) {
    const idx = part.indexOf("=");
    if (idx > 0) {
      fields[part.slice(0, idx).trim()] = part.slice(idx + 1).trim();
    }
  }
  const tsRaw = fields.t || "";
  const v1 = (fields.v1 || "").toLowerCase();
  if (!/^\d+$/.test(tsRaw) || !/^[0-9a-f]{64}$/.test(v1)) {
    throw new TrelisError("Malformed X-Trelis-Signature header.");
  }
  const ts = Number(tsRaw);
  const now = nowTimestamp ?? Math.floor(Date.now() / 1000);
  if (toleranceSeconds > 0 && Math.abs(now - ts) > toleranceSeconds) {
    throw new TrelisError("Webhook timestamp outside replay tolerance.");
  }
  const body = typeof payload === "string" ? Buffer.from(payload, "utf-8") : Buffer.from(payload);
  const signed = Buffer.concat([Buffer.from(`${ts}.`, "utf-8"), body]);
  const expected = createHmac("sha256", secret).update(signed).digest("hex");
  const a = Buffer.from(expected, "hex");
  const b = Buffer.from(v1, "hex");
  if (a.length !== b.length || !timingSafeEqual(a, b)) {
    throw new TrelisError("Webhook signature mismatch.");
  }
  return true;
}

export class TrelisClient {
  readonly apiKey: string;
  readonly baseUrl: string;
  private readonly fetchImpl: typeof globalThis.fetch;

  constructor(options: TrelisClientOptions = {}) {
    const key = (options.apiKey ?? process.env.TRELIS_API_KEY ?? "").trim();
    if (!key) {
      throw new TrelisError("Missing API key. Pass { apiKey } or set TRELIS_API_KEY.");
    }
    this.apiKey = key;
    this.baseUrl = (options.baseUrl ?? DEFAULT_BASE_URL).replace(/\/+$/, "");
    this.fetchImpl = options.fetch ?? globalThis.fetch;
  }

  private async request(path: string, init: RequestInit = {}): Promise<Response> {
    const headers = new Headers(init.headers);
    headers.set("Authorization", `Bearer ${this.apiKey}`);
    const resp = await this.fetchImpl(`${this.baseUrl}${path}`, { ...init, headers });
    if (!resp.ok) {
      const text = await resp.text().catch(() => "");
      let detail = text;
      let parsed: unknown;
      try {
        parsed = JSON.parse(text);
        if (parsed && typeof parsed === "object" && "detail" in parsed) {
          detail = String((parsed as { detail: unknown }).detail);
        }
      } catch {
        // leave plain text
      }
      throw new TrelisError(`Trelis API error (${resp.status}): ${detail}`, resp.status, parsed);
    }
    return resp;
  }

  readonly jobs = {
    get: async (jobId: string): Promise<JobResult> => {
      const resp = await this.request(`/v1/jobs/${encodeURIComponent(jobId)}`);
      return (await resp.json()) as JobResult;
    },

    downloadArtifact: async (jobId: string, name: string): Promise<Uint8Array> => {
      const resp = await this.request(
        `/v1/jobs/${encodeURIComponent(jobId)}/artifacts/${encodeURIComponent(name)}`
      );
      return new Uint8Array(await resp.arrayBuffer());
    },

    wait: async (
      jobId: string,
      opts: { pollIntervalMs?: number; timeoutMs?: number; downloadArtifacts?: boolean } = {}
    ): Promise<JobResult> => {
      const pollMs = opts.pollIntervalMs ?? 2000;
      const deadline = Date.now() + (opts.timeoutMs ?? 3_600_000);
      const download = opts.downloadArtifacts ?? true;
      while (true) {
        const job = await this.jobs.get(jobId);
        if (job.status === "completed") {
          if (download && job.artifacts) {
            const decoded: Record<string, unknown> = {};
            for (const art of job.artifacts) {
              const raw = await this.jobs.downloadArtifact(jobId, art.name);
              if (art.name.endsWith(".json")) {
                decoded[art.name] = JSON.parse(new TextDecoder().decode(raw));
              } else if (/\.(srt|vtt|txt)$/.test(art.name)) {
                decoded[art.name] = new TextDecoder().decode(raw);
              } else {
                decoded[art.name] = raw;
              }
            }
            job.decodedArtifacts = decoded;
          }
          return job;
        }
        if (job.status === "failed" || job.status === "expired") {
          throw new TrelisError(`Job ${jobId} ${job.status}: ${job.error ?? ""}`, undefined, job);
        }
        if (Date.now() >= deadline) {
          throw new TrelisError(`Timed out waiting for job ${jobId}`);
        }
        await new Promise((r) => setTimeout(r, pollMs));
      }
    },
  };

  readonly audio = {
    separate: async (file: Blob | Uint8Array, options: SeparateOptions = {}): Promise<JobResult> => {
      const fd = new FormData();
      const blob = file instanceof Blob ? file : new Blob([Buffer.from(file)], { type: "audio/wav" });
      fd.append("file", blob, options.fileName ?? "dialogue.wav");
      fd.append("include_transcript", options.includeTranscript === false ? "false" : "true");
      if (options.language) fd.append("language", options.language);
      if (options.webhookUrl) fd.append("webhook_url", options.webhookUrl);
      if (options.webhookSecret) fd.append("webhook_secret", options.webhookSecret);

      const resp = await this.request("/v1/audio/separate", { method: "POST", body: fd });
      const created = (await resp.json()) as JobResult;
      if (options.wait === false) return created;
      return this.jobs.wait(created.job_id, {
        pollIntervalMs: options.pollIntervalMs,
        timeoutMs: options.timeoutMs,
      });
    },

    transcribe: async (file: Blob | Uint8Array, options: TranscribeOptions = {}): Promise<Record<string, unknown>> => {
      const fd = new FormData();
      const blob = file instanceof Blob ? file : new Blob([Buffer.from(file)], { type: "audio/wav" });
      fd.append("file", blob, options.fileName ?? "audio.wav");
      fd.append("model", options.model ?? "batch");
      fd.append("response_format", options.responseFormat ?? "json");
      fd.append("include_fillers", options.includeFillers === false ? "false" : "true");
      if (options.asyncMode) fd.append("async_mode", "true");
      if (options.language) fd.append("language", options.language);
      if (options.mode) fd.append("mode", options.mode);
      if (options.webhookUrl) fd.append("webhook_url", options.webhookUrl);
      if (options.webhookSecret) fd.append("webhook_secret", options.webhookSecret);

      const resp = await this.request("/v1/audio/transcriptions", { method: "POST", body: fd });
      const data = (await resp.json()) as Record<string, unknown>;
      if (resp.status === 200 || options.wait === false) return data;
      const done = await this.jobs.wait(String(data.job_id), {
        pollIntervalMs: options.pollIntervalMs,
        timeoutMs: options.timeoutMs,
      });
      const tr = (done.decodedArtifacts?.["transcript.json"] as Record<string, unknown> | undefined) ?? {};
      return { ...tr, job_id: done.job_id, artifacts: done.decodedArtifacts };
    },

    speech: async (options: SpeechOptions): Promise<Uint8Array> => {
      const resp = await this.request("/v1/audio/speech", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          model: options.model ?? "multilingual-eu-tts",
          voice: options.voice ?? "default",
          input: options.input,
          response_format: options.responseFormat ?? "mp3",
          ...(options.language ? { language: options.language } : {}),
        }),
      });
      return new Uint8Array(await resp.arrayBuffer());
    },
  };

  readonly chat = {
    complete: async (options: ChatOptions): Promise<Record<string, unknown>> => {
      const messages = options.systemPrompt
        ? [{ role: "system", content: options.systemPrompt }, ...options.messages]
        : options.messages;
      const resp = await this.request("/v1/chat/completions", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          model: options.model ?? "gemma-4-e4b-conversational",
          messages,
          max_tokens: options.maxTokens ?? 256,
          temperature: options.temperature ?? 0.7,
        }),
      });
      return (await resp.json()) as Record<string, unknown>;
    },
  };

  readonly realtime = {
    streamingAsrUrl: (opts: StreamingAsrUrlOptions = {}): string => {
      const wsBase = this.baseUrl.replace(/^https:/, "wss:").replace(/^http:/, "ws:");
      const qs = new URLSearchParams({
        model: opts.model ?? "streaming-transcription",
        turn_detection: opts.turnDetection ?? "auto",
        include_fillers: opts.includeFillers === false ? "false" : "true",
        encoding: opts.encoding ?? "pcm_s16le",
        sample_rate: String(opts.sampleRate ?? 16000),
      });
      if (opts.language) qs.set("language", opts.language);
      if (opts.script && opts.script.trim() && opts.script.trim().toLowerCase() !== "default") {
        qs.set("script", opts.script.trim());
      }
      if (opts.keywords) {
        const cleaned = opts.keywords.map((kw) => kw.trim()).filter(Boolean);
        if (cleaned.length > 0) qs.set("keywords", JSON.stringify(cleaned));
      }
      return `${wsBase}/v1/audio/transcriptions/stream?${qs.toString()}`;
    },

    duplexTextUrl: (opts: DuplexTextUrlOptions = {}): string => {
      const wsBase = this.baseUrl.replace(/^https:/, "wss:").replace(/^http:/, "ws:");
      const qs = new URLSearchParams({
        model: opts.model ?? "duplex-text-2",
        input_mode: opts.inputMode ?? "text",
      });
      if (opts.inputMode === "audio") {
        qs.set("input_sample_rate", String(opts.inputSampleRate ?? 16000));
      }
      return `${wsBase}/v1/duplex/text?${qs.toString()}`;
    },

    subprotocolAuth: (): [string, string] => ["trelis.auth", this.apiKey],
  };
}
