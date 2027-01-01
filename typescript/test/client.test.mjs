import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import test from "node:test";
import { TrelisClient, TrelisError, verifyWebhookSignature } from "../dist/index.js";

test("separate polls and downloads transcript artifact", async () => {
  const calls = [];
  const fakeFetch = async (url, init) => {
    calls.push(`${init?.method || "GET"} ${url}`);
    if (url.endsWith("/v1/audio/separate")) {
      return new Response(JSON.stringify({ job_id: "job_ts_1", service: "speaker-separation", status: "queued" }), { status: 202 });
    }
    if (url.endsWith("/v1/jobs/job_ts_1")) {
      return new Response(
        JSON.stringify({
          job_id: "job_ts_1",
          service: "speaker-separation",
          status: "completed",
          artifacts: [{ name: "transcript.json" }],
        }),
        { status: 200 }
      );
    }
    if (url.endsWith("/artifacts/transcript.json")) {
      return new Response(JSON.stringify({ turns: [{ speaker: "spk0", text: "Hello from TS" }] }), { status: 200 });
    }
    return new Response("Not found", { status: 404 });
  };

  const client = new TrelisClient({ apiKey: "tk_live_ts", fetch: fakeFetch });
  const job = await client.audio.separate(new Uint8Array([1, 2, 3]), { pollIntervalMs: 5 });
  assert.equal(job.job_id, "job_ts_1");
  assert.equal(job.decodedArtifacts["transcript.json"].turns[0].text, "Hello from TS");
  const defaultStreamUrl = new URL(client.realtime.streamingAsrUrl({ language: "en" }));
  assert.equal(defaultStreamUrl.origin, "wss://api.trelis.com");
  assert.equal(defaultStreamUrl.pathname, "/v1/audio/transcriptions/stream");
  assert.equal(defaultStreamUrl.searchParams.get("model"), "streaming-transcription");
  assert.equal(defaultStreamUrl.searchParams.get("language"), "en");

  const pinnedStreamUrl = new URL(
    client.realtime.streamingAsrUrl({
      model: "streaming-transcription-2.5",
      turnDetection: "advisory",
      includeFillers: false,
      keywords: ["Trelis", "Smith, Jones"],
      script: "hinglish",
    })
  );
  assert.equal(pinnedStreamUrl.searchParams.get("model"), "streaming-transcription-2.5");
  assert.equal(pinnedStreamUrl.searchParams.get("turn_detection"), "advisory");
  assert.equal(pinnedStreamUrl.searchParams.get("include_fillers"), "false");
  assert.deepEqual(JSON.parse(pinnedStreamUrl.searchParams.get("keywords")), ["Trelis", "Smith, Jones"]);
  assert.equal(pinnedStreamUrl.searchParams.get("script"), "hinglish");
  assert.deepEqual(client.realtime.subprotocolAuth(), ["trelis.auth", "tk_live_ts"]);
});

test("verifyWebhookSignature validates valid header and rejects mismatch", () => {
  const payload = JSON.stringify({ job_id: "job_1" });
  const secret = "whsec_secret_123456";
  const ts = 1796000000;
  const sig = createHmac("sha256", secret).update(`${ts}.${payload}`).digest("hex");
  assert.equal(verifyWebhookSignature(payload, `t=${ts},v1=${sig}`, secret, 300, ts), true);
  assert.throws(
    () => verifyWebhookSignature(payload, `t=${ts},v1=${"0".repeat(64)}`, secret, 300, ts),
    TrelisError
  );
});
