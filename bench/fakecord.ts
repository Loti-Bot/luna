// A fake Discord: REST answers and a gateway that replays pre-built frames (see gen.py).
// bun fakecord.ts <scenario> [port]
import { readFileSync } from "node:fs";
import { join } from "node:path";

const scenario = process.argv[2];
const port = Number(process.argv[3] ?? 8765);
const dir = join(import.meta.dir, "out", "frames", scenario);
const meta = JSON.parse(readFileSync(join(dir, "meta.json"), "utf8"));
const BOT = "900000000000000001";

type Frame = { binary: boolean; data: Uint8Array };
const cache = new Map<string, Frame[]>();
function frames(shard: number, zlib: boolean): Frame[] {
  const key = `${shard}.${zlib ? "zlib" : "text"}`;
  let out = cache.get(key);
  if (out) return out;
  const buf = readFileSync(join(dir, `${key}.bin`));
  const view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  out = [];
  for (let off = 0; off < buf.length; ) {
    const kind = view.getUint8(off);
    const len = view.getUint32(off + 1, true);
    out.push({ binary: kind === 2, data: buf.subarray(off + 5, off + 5 + len) });
    off += 5 + len;
  }
  cache.set(key, out);
  return out;
}
for (let s = 0; s < meta.shards; s++) { frames(s, true); frames(s, false); }

type WsData = { zlib: boolean; frames?: Frame[]; next: number };
function pump(ws: import("bun").ServerWebSocket<WsData>) {
  const fs = ws.data.frames!;
  while (ws.data.next < fs.length) {
    const f = fs[ws.data.next];
    const r = f.binary ? ws.sendBinary(f.data) : ws.sendText(new TextDecoder().decode(f.data));
    if (r === 0) return; // dropped: retry on drain
    ws.data.next++;
    if (r === -1) return; // queued under backpressure: continue on drain
  }
}

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), {
    status,
    headers: {
      "content-type": "application/json",
      "x-ratelimit-limit": "10000",
      "x-ratelimit-remaining": "9999",
      "x-ratelimit-reset": String(Date.now() / 1000 + 60),
      "x-ratelimit-reset-after": "60",
      "x-ratelimit-bucket": "benchbucket",
    },
  });

const me = { id: BOT, username: "bench", discriminator: "0", global_name: null, avatar: null, bot: true, flags: 0, verified: true, mfa_enabled: false, email: null, public_flags: 0 };
const app = {
  id: BOT, name: "bench", icon: null, description: "", bot_public: true, bot_require_code_grant: false,
  verify_key: "0".repeat(64), flags: 0, owner: me, team: null, summary: "", rpc_origins: [], tags: [], bot: me,
};
const message = (cid: string, mid: string) => ({
  id: mid, channel_id: cid, type: 0, content: "hello from the fake api", tts: false, timestamp: "2026-11-04T12:00:00.000000+00:00",
  edited_timestamp: null, pinned: false, mention_everyone: false, mentions: [], mention_roles: [], attachments: [], embeds: [],
  components: [], flags: 0, author: { id: "650000000000000001", username: "someone", discriminator: "0", global_name: "Someone", avatar: null, public_flags: 0 },
});
const gateway = { url: `ws://127.0.0.1:${port}`, shards: meta.shards, session_start_limit: { total: 1000, remaining: 1000, reset_after: 0, max_concurrency: meta.shards } };
const unknown = new Set<string>();

Bun.serve<WsData, {}>({
  port,
  hostname: "127.0.0.1",
  fetch(req, server) {
    const url = new URL(req.url);
    if (req.headers.get("upgrade")?.toLowerCase() === "websocket") {
      const zlib = (url.searchParams.get("compress") ?? "").startsWith("zlib");
      return server.upgrade(req, { data: { zlib, next: 0 } }) ? undefined : new Response("no", { status: 400 });
    }
    const path = url.pathname.replace(/^\/api(\/v\d+)?/, "");
    let m: RegExpMatchArray | null;
    if (path === "/gateway") return json({ url: gateway.url });
    if (path === "/gateway/bot") return json(gateway);
    if (path === "/users/@me") return json(me);
    if (path === "/applications/@me" || path === "/oauth2/applications/@me") return json(app);
    if (/^\/applications\/\d+\/emojis$/.test(path)) return json({ items: [] });
    if (/^\/applications\/\d+\/commands$/.test(path)) return json([]);
    if ((m = path.match(/^\/channels\/(\d+)\/messages\/(\d+)$/)) && req.method === "GET") return json(message(m[1], m[2]));
    if ((m = path.match(/^\/channels\/(\d+)\/messages$/)) && req.method === "POST") return json(message(m[1], "800000000000000001"));
    const key = `${req.method} ${path}`;
    if (!unknown.has(key)) { unknown.add(key); console.error("unhandled", key); }
    return json({});
  },
  websocket: {
    perMessageDeflate: false,
    maxPayloadLength: 1 << 24,
    backpressureLimit: 64 * 1024 * 1024,
    open(ws) {
      // HELLO is frame 0 of every shard's stream and identical across shards.
      const hello = frames(0, ws.data.zlib)[0];
      if (hello.binary) ws.sendBinary(hello.data); else ws.sendText(new TextDecoder().decode(hello.data));
    },
    message(ws, raw) {
      // Only uncompressed client payloads; heartbeats are left unacknowledged (interval is an hour).
      const msg = JSON.parse(typeof raw === "string" ? raw : new TextDecoder().decode(raw));
      if (msg.op === 2 && !ws.data.frames) {
        const [shard] = msg.d.shard ?? [0, 1];
        ws.data.frames = frames(shard, ws.data.zlib);
        ws.data.next = 1;
        pump(ws);
      }
    },
    drain(ws) { if (ws.data.frames) pump(ws); },
  },
});
console.log(`fakecord ${scenario} on ${port}`);
