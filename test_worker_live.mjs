const base = process.env.TEST_WORKER_URL || "http://127.0.0.1:8787";
const key = process.env.POSTER_API_KEY || "test-key";
async function call(path, method = "GET", body) {
  const response = await fetch(base + path, {
    method,
    headers: { "X-API-Key": key, "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const data = await response.json();
  if (!response.ok) throw new Error(path + " returned " + response.status + ": " + JSON.stringify(data));
  return data;
}
const health = await call("/api/health");
if (health.database !== "durable-objects-sqlite") throw new Error("Worker is not using SQLite Durable Objects: " + JSON.stringify(health));

const initial = {
  schemaVersion: 1,
  tables: {
    Credentials: { headers: ["BSKY_HANDLE", "BSKY_APP_PW"], rows: [["alice.bsky.social", "TEST_ONLY_NOT_A_REAL_PASSWORD"]] },
    PostPlan: { headers: ["File Name", "Status"], rows: [["one.jpg", "Pending"], ["two.jpg", "Posted"]] },
    LinkPlan: { headers: ["URL", "Status"], rows: [["https://example.test/a", "Pending"]] },
    Profiledata: { headers: ["BSKY_HANDLE", "fullname", "bio"], rows: [["alice.bsky.social", "Alice", "Hello"]] },
  },
};
const synced = await call("/api/admin/sync", "POST", initial);
if (synced.storage !== "durable-objects-sqlite" || synced.tables !== 4) throw new Error("MEGA snapshot did not populate DO storage");

const summary = await call("/api/admin/summary");
if (summary.accounts !== 1 || summary.posts !== 1 || summary.tables !== 4) throw new Error("Dashboard summary mismatch: " + JSON.stringify(summary));

await call("/api/sheets/values:update", "POST", {
  range: "'Profiledata'!B2:B2",
  values: [["Alice Updated"]],
});
const exported = await call("/api/admin/export");
if (exported.storage !== "durable-objects-sqlite") throw new Error("Export did not report Durable Objects");
if (exported.tables.Profiledata.rows[0][1] !== "Alice Updated") throw new Error("Dashboard edit was not persisted in DO storage");
if (!exported.tableVersions.Profiledata) throw new Error("Dashboard edit was not marked dirty");

const marked = await call("/api/admin/mark-synced", "POST", { tableVersions: exported.tableVersions });
if (marked.remaining !== 0) throw new Error("MEGA sync acknowledgement did not clear dirty versions");

const replacement = structuredClone(initial);
replacement.tables.Profiledata.rows[0][1] = "Alice From MEGA";
const refreshed = await call("/api/admin/sync", "POST", replacement);
if (refreshed.skippedDirtyTables.length !== 0) throw new Error("Clean tables were unexpectedly skipped");
const finalExport = await call("/api/admin/export");
if (finalExport.tables.Profiledata.rows[0][1] !== "Alice From MEGA") throw new Error("MEGA snapshot did not refresh DO storage");
console.log("Live SQLite Durable Object import, dashboard edit, dirty sync, and export checks passed.");
