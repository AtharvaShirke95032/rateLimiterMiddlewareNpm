// Per-route / named limiter tests.  Usage: node tests/perRoute.mjs
import fs from "node:fs";
import { createClient } from "redis";
import { rateLimiter } from "../src/index.js";
import {
  ALGOS, PREFIX, redis, connectRedis, clearKeys, listKeys, startServer, stopServer, stopAll,
  req, seq, results, record, summarize, ROOT,
} from "./lib.mjs";

const IP = "::ffff:127.0.0.1";
const srv = (routes, port) => startServer({ ROUTES: JSON.stringify(routes), PORT: String(port) }, "tests/multiRouteServer.js");

await connectRedis();
try {
  // 1 + 5. different settings, no names, all three algorithms
  for (const [i, algo] of ALGOS.entries()) {
    await clearKeys();
    const s = await srv([
      { path: "/api", algorithm: algo, limit: 100, windowMs: 60000 },
      { path: "/upload", algorithm: algo, limit: 3, windowMs: 60000 },
    ], 3100 + i);
    const api = await seq(s.url, 3, { path: "/api" });
    const up = await seq(s.url, 4, { path: "/upload" });
    const keys = (await listKeys()).sort();
    const p = PREFIX[algo];
    const want = [`ratelimit:${p}:100-60000:${IP}`, `ratelimit:${p}:3-60000:${IP}`].sort();
    record(`${algo === "fixed-window" ? "1" : "5"}. different settings, no names`, algo,
      `3×/api ok; /upload still allowed (3×200 then 429); keys ${want.join(" + ")}`,
      `/api: ${summarize(api)}; /upload: ${summarize(up)}; keys: ${keys.join(", ")}`,
      summarize(api) === "3×200" && summarize(up) === "3×200, 1×429" && JSON.stringify(keys) === JSON.stringify(want));
    await stopServer(s);
  }

  // 2. identical settings, different names
  for (const [i, algo] of ALGOS.entries()) {
    await clearKeys();
    const s = await srv([
      { path: "/login", algorithm: algo, limit: 3, windowMs: 60000, name: "login" },
      { path: "/signup", algorithm: algo, limit: 3, windowMs: 60000, name: "signup" },
    ], 3100 + i);
    const login = await seq(s.url, 4, { path: "/login" });
    const signup = await seq(s.url, 4, { path: "/signup" });
    const keys = (await listKeys()).sort();
    record("2. same settings, different names", algo, "login 3×200,429; signup unaffected 3×200,429",
      `login: ${summarize(login)}; signup: ${summarize(signup)}; keys: ${keys.join(", ")}`,
      summarize(login) === "3×200, 1×429" && summarize(signup) === "3×200, 1×429" && keys.length === 2);
    await stopServer(s);
  }

  // 3. identical settings, no names -> shared counter
  for (const [i, algo] of ALGOS.entries()) {
    await clearKeys();
    const s = await srv([
      { path: "/a", algorithm: algo, limit: 3, windowMs: 60000 },
      { path: "/b", algorithm: algo, limit: 3, windowMs: 60000 },
    ], 3100 + i);
    const a = await seq(s.url, 3, { path: "/a" });
    const b = await seq(s.url, 1, { path: "/b" });
    const keys = await listKeys();
    record("3. same settings, no names → shared", algo, "3×/a 200, then /b 429 (one key)",
      `/a: ${summarize(a)}; /b: ${summarize(b)}; keys: ${keys.join(", ")}`,
      summarize(a) === "3×200" && b[0].status === 429 && keys.length === 1);
    await stopServer(s);
  }

  // 4. distributed, named limiter on ports 3000 + 3001
  for (const algo of ALGOS) {
    await clearKeys();
    const routes = [{ path: "/login", algorithm: algo, limit: 5, windowMs: 60000, name: "login" }];
    const a = await srv(routes, 3000), b = await srv(routes, 3001);
    const rs = [];
    for (let k = 0; k < 6; k++) rs.push({ ...(await req(k % 2 ? b.url : a.url, { path: "/login" })), port: k % 2 ? 3001 : 3000 });
    await clearKeys();
    const par = await Promise.all(Array.from({ length: 120 }, (_, k) => req(k % 2 ? b.url : a.url, { path: "/login", timeout: 10000 })));
    const keys = await listKeys();
    record("4. 2 instances, named limiter", algo, "alternating: 5×200 then 429; 120 parallel split: exactly 5×200",
      `${rs.map((r) => `${r.port}:${r.status}`).join(" ")}; parallel: ${par.filter((r) => r.status === 200).length}×200; key: ${keys.join(", ")}`,
      rs.map((r) => r.status).join() === "200,200,200,200,200,429" && par.filter((r) => r.status === 200).length === 5);
    await stopServer(a); await stopServer(b);
  }

  // 6. validation
  const client = createClient({ disableOfflineQueue: true });
  client.on("error", () => {});
  await client.connect();
  const base = { client, limit: 5, windowMs: 60000 };
  for (const [label, opts, shouldThrow] of [
    ['name ""', { ...base, name: "" }, true],
    ["name 123", { ...base, name: 123 }, true],
    ["name omitted", base, false],
    ['name "login"', { ...base, name: "login" }, false],
  ]) {
    let err = null;
    try { rateLimiter(opts); } catch (e) { err = e; }
    record("6. name validation", "-", `${label} → ${shouldThrow ? "throws" : "accepted"}`,
      err ? `throws: ${err.message}` : "accepted", shouldThrow ? !!err : !err);
  }
  await client.quit();
} finally {
  await stopAll();
  await clearKeys().catch(() => {});
  await redis.quit().catch(() => {});
  fs.writeFileSync(`${ROOT}/tests/results-perRoute.json`, JSON.stringify(results, null, 2));
}
