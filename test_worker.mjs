import { readFile } from "node:fs/promises";
import { webcrypto } from "node:crypto";
if (!globalThis.crypto) globalThis.crypto = webcrypto;

const source = await readFile(new URL("./worker.js", import.meta.url), "utf8");
const { default: worker } = await import(new URL("./worker.js", import.meta.url));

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
class MemoryDurableObjects {
  constructor(seed = {}) { this.tables = new Map(Object.entries(seed)); this.failWrites = false; }
  getByName(name) {
    return { fetch: async request => {
      const url = new URL(request.url);
      let state = this.tables.get(name) || { exists: false, headers: [], rows: [], dirtyVersion: null, updatedAt: null };
      if (request.method === "GET" && url.pathname === "/table") return Response.json(state);
      if (request.method === "GET" && url.pathname === "/status") return Response.json({ dirtyVersion: state.dirtyVersion || null });
      if (request.method === "PUT" && url.pathname === "/table") {
        if (this.failWrites) return Response.json({ error: "Durable Object SQL row write limit exceeded" }, { status: 500 });
        const body = await request.json();
        state = { exists: true, headers: body.headers, rows: body.rows, dirtyVersion: body.markDirty ? body.dirtyVersion : null, updatedAt: new Date().toISOString() };
        this.tables.set(name, state);
        return Response.json({ ok: true });
      }
      if (request.method === "POST" && url.pathname === "/mark-synced") {
        if (this.failWrites) return Response.json({ error: "Durable Object SQL row write limit exceeded" }, { status: 500 });
        const body = await request.json();
        if (state.dirtyVersion === body.version) { state.dirtyVersion = null; state.updatedAt = new Date().toISOString(); this.tables.set(name, state); return Response.json({ cleared: true }); }
        return Response.json({ cleared: false });
      }
      return Response.json({ error: "not found" }, { status: 404 });
    }};
  }
}
const doSeed = {
  "__registry": { exists: true, headers: ["TABLE_NAME", "ROW_COUNT"], rows: [["Settings", 1]], dirtyVersion: null, updatedAt: new Date().toISOString() },
  "Settings": { exists: true, headers: ["KEY", "VALUE"], rows: [["mode", "safe"]], dirtyVersion: null, updatedAt: new Date(Date.now() - 60000).toISOString() },
};
const overflowEnv = {
  SETTINGS: new MemoryKV({ "db:v1:meta": JSON.stringify({ version: 1, tables: ["Settings"] }) }),
  TABLES: new MemoryDurableObjects(doSeed),
  POSTER_API_KEY: "test-key",
};
overflowEnv.TABLES.failWrites = true;
const overflowResponse = await worker.fetch(request("/api/sheets/values:update", "POST", {
  range: "'Settings'!B2:B2", values: [["changed"]],
}), overflowEnv);
const overflowBody = await overflowResponse.json();
if (!overflowResponse.ok || overflowBody.storage !== "kv-overflow" || !overflowBody.fallback) {
  throw new Error("Durable Object write failure did not fall back to KV: " + JSON.stringify(overflowBody));
}
const fallbackTable = await worker.fetch(request("/api/admin/table?name=Settings"), overflowEnv);
const fallbackBody = await fallbackTable.json();
if (fallbackBody.rows[0].data[1] !== "changed") throw new Error("KV overflow fallback was not served to dashboard reads");
const fallbackExport = await worker.fetch(request("/api/admin/export"), overflowEnv);
const fallbackExportBody = await fallbackExport.json();
if (fallbackExportBody.tables.Settings.rows[0][1] !== "changed" || !fallbackExportBody.tableVersions.Settings) {
  throw new Error("Fallback snapshot was not included in export/dirty tracking");
}
const fallbackAck = await worker.fetch(request("/api/admin/mark-synced", "POST", { tableVersions: fallbackExportBody.tableVersions }), overflowEnv);
const fallbackAckBody = await fallbackAck.json();
if (!fallbackAck.ok || fallbackAckBody.remaining !== 0) throw new Error("Fallback acknowledgement did not clear dirty state");

const loginResponse = await worker.fetch(new Request("https://worker.test/api/auth/login", {
  method: "POST", headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ key: "test-key", remember: true }),
}), env);
if (!loginResponse.ok) throw new Error("Secure dashboard login failed");
const setCookie = loginResponse.headers.get("Set-Cookie") || "";
if (!setCookie.includes("HttpOnly") || !setCookie.includes("Max-Age=2592000")) {
  throw new Error("Remembered login did not issue a persistent HttpOnly cookie");
}
const cookie = setCookie.split(";")[0];
const cookieSummary = await worker.fetch(new Request("https://worker.test/api/admin/summary", {
  headers: { Cookie: cookie },
}), env);
if (!cookieSummary.ok) throw new Error("Signed session cookie did not authorize dashboard API");
const logoutResponse = await worker.fetch(new Request("https://worker.test/api/auth/logout", { method: "POST" }), env);
if (!logoutResponse.headers.get("Set-Cookie")?.includes("Max-Age=0")) {
  throw new Error("Logout did not clear the session cookie");
}
const badLogin = await worker.fetch(new Request("https://worker.test/api/auth/login", {
  method: "POST", headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ key: "wrong-key", remember: true }),
}), env);
if (badLogin.status !== 401) throw new Error("Invalid dashboard key was not rejected");

console.log("Worker overview, storage fallback, and persistent secure dashboard session checks passed.");
