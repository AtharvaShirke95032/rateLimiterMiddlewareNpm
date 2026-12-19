import { spawn, execSync } from "node:child_process";
import { createClient } from "redis";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
export const ALGOS = ["fixed-window", "token-bucket", "sliding-window"];
export const PREFIX = { "fixed-window": "fixed", "token-bucket": "bucket", "sliding-window": "sliding" };
export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export const redis = createClient({ disableOfflineQueue: true });
redis.on("error", () => {});
export async function connectRedis() { if (!redis.isOpen) await redis.connect(); }

// Only ever deletes ratelimit:* via SCAN
export async function clearKeys() {
  let n = 0;
  for await (const batch of redis.scanIterator({ MATCH: "ratelimit:*", COUNT: 1000 })) {
    const keys = Array.isArray(batch) ? batch : [batch];
    if (keys.length) { await redis.unlink(keys); n += keys.length; }
  }
  return n;
}
export async function listKeys() {
  const out = [];
  for await (const batch of redis.scanIterator({ MATCH: "ratelimit:*", COUNT: 1000 }))
    out.push(...(Array.isArray(batch) ? batch : [batch]));
  return out;
}

const running = new Set();
export function startServer(env = {}, file = "tests/testServer.js") {
  return new Promise((resolve, reject) => {
    const p = spawn(process.execPath, [file], { cwd: ROOT, env: { ...process.env, QUIET: "1", ...env }, stdio: ["ignore", "pipe", "pipe"] });
    p.logs = [];
    running.add(p);
    const t = setTimeout(() => reject(new Error(`server ${JSON.stringify(env)} did not start: ${p.logs.join("")}`)), 8000);
    p.stdout.on("data", (d) => { p.logs.push(String(d)); if (String(d).includes("Running on")) { clearTimeout(t); resolve(p); } });
    p.stderr.on("data", (d) => p.logs.push(String(d)));
    p.on("exit", () => running.delete(p));
    p.url = `http://127.0.0.1:${env.PORT}`;
  });
}
export async function stopServer(p) {
  if (!p || p.exitCode !== null) return;
  const done = new Promise((r) => p.once("exit", r));
  p.kill("SIGTERM");
  await done;
}
export async function stopAll() { await Promise.all([...running].map(stopServer)); }

export async function req(url, { path = "/hello", headers = {}, timeout = 5000 } = {}) {
  const t = performance.now();
  try {
    const r = await fetch(url + path, { headers, signal: AbortSignal.timeout(timeout) });
    const text = await r.text();
    let body; try { body = JSON.parse(text); } catch { body = text.slice(0, 80); }
    return { status: r.status, retryAfter: r.headers.get("retry-after"), ctype: r.headers.get("content-type"), body, ms: performance.now() - t };
  } catch (e) {
    return { status: "TIMEOUT/" + e.name, ms: performance.now() - t };
  }
}
export async function seq(url, n, opts) { const out = []; for (let i = 0; i < n; i++) out.push(await req(url, opts)); return out; }
export const codes = (rs) => rs.map((r) => r.status);
export const count = (rs, s) => rs.filter((r) => r.status === s).length;

export function redisPing() { try { return execSync("redis-cli ping", { stdio: ["ignore", "pipe", "ignore"] }).toString().trim() === "PONG"; } catch { return false; } }

// result collection
export const results = [];
export function record(test, algo, expected, actual, pass) {
  results.push({ test, algo, expected, actual, pass });
  console.log(`${pass ? "PASS" : "FAIL"} | ${test} | ${algo} | expected: ${expected} | actual: ${actual}`);
}
export function summarize(rs) {
  const s = rs.map((r) => r.status);
  const parts = []; let i = 0;
  while (i < s.length) { let j = i; while (j < s.length && s[j] === s[i]) j++; parts.push(`${j - i}×${s[i]}`); i = j; }
  return parts.join(", ");
}
