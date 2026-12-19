import { readFile } from "node:fs/promises";
import { webcrypto } from "node:crypto";
if (!globalThis.crypto) globalThis.crypto = webcrypto;

const source = await readFile(new URL("./worker.js", import.meta.url), "utf8");
const { default: worker } = await import("data:text/javascript;base64," + Buffer.from(source).toString("base64"));

class MemoryKV {
  constructor(seed = {}) { this.data = new Map(Object.entries(seed)); this.reads = 0; this.writes = 0; this.deletes = 0; this.failKey = null; }
  async get(key, type) {
    this.reads++;
    const value = this.data.has(key) ? this.data.get(key) : null;
    if (value === null || type !== "json") return value;
    return JSON.parse(value);
  }
  async put(key, value) {
    this.writes++;
    if (key === this.failKey) throw new Error("KV daily write limit exceeded");
    this.data.set(key, String(value));
  }
  async delete(key) { this.deletes++; this.data.delete(key); }
}
const seed = {
  "db:v1:meta": JSON.stringify({ version: 1, tables: ["Credentials", "PostPlan", "Settings"] }),
  "db:v1:table:Credentials": JSON.stringify({ headers: ["BSKY_HANDLE", "BSKY_APP_PW"], rows: [["alice.bsky.social", "secret"]] }),
  "db:v1:table:PostPlan": JSON.stringify({ headers: ["File Name"], rows: [["a.jpg"], ["b.jpg"]] }),
  "db:v1:table:Settings": JSON.stringify({ headers: ["KEY", "VALUE"], rows: [["mode", "safe"]] }),
};
const env = { SETTINGS: new MemoryKV(seed), POSTER_API_KEY: "test-key" };
const request = (path, method = "GET", body) => new Request("https://worker.test" + path, {
  method, headers: { "X-API-Key": "test-key", "Content-Type": "application/json" },
  body: body === undefined ? undefined : JSON.stringify(body),
});
const summaryResponse = await worker.fetch(request("/api/admin/summary"), env);
const summary = await summaryResponse.json();
if (!summaryResponse.ok || summary.accounts !== 1 || summary.posts !== 2) throw new Error("Overview summary regression");
if (env.SETTINGS.reads !== 4) throw new Error("Overview should read metadata once and each of the three tables once; got " + env.SETTINGS.reads);

env.SETTINGS.reads = 0;
const writesBefore = env.SETTINGS.writes;
const noOp = await worker.fetch(request("/api/sheets/values:update", "POST", {
  range: "'Settings'!B2:B2", values: [["safe"]],
}), env);
if (!noOp.ok) throw new Error("No-op update should succeed");
if (env.SETTINGS.writes !== writesBefore) throw new Error("Unchanged table unexpectedly consumed KV writes");

const quotaEnv = { SETTINGS: new MemoryKV(seed), POSTER_API_KEY: "test-key" };
quotaEnv.SETTINGS.failKey = "db:v1:table:Settings";
const quotaResponse = await worker.fetch(request("/api/sheets/values:update", "POST", {
  range: "'Settings'!B2:B2", values: [["changed"]],
}), quotaEnv);
const quotaBody = await quotaResponse.json();
if (quotaResponse.status !== 429 || !/daily reset/i.test(quotaBody.error || "")) {
  throw new Error("KV quota failures should return a clear 429 response");
}
if (quotaEnv.SETTINGS.data.has("db:v1:dirty:Settings")) {
  throw new Error("Failed table write left a stale dirty marker");
}
console.log("Worker overview-read, no-op-write, and KV-quota recovery checks passed.");
