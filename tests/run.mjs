// Usage: node tests/run.mjs [testNumbers...]   e.g. node tests/run.mjs 1 2 6
import fs from "node:fs";
import { execSync } from "node:child_process";
import { rateLimiter } from "../src/index.js";
import { createClient } from "redis";
import {
  ALGOS, PREFIX, sleep, redis, connectRedis, clearKeys, listKeys, startServer, stopServer, stopAll,
  req, seq, codes, count, redisPing, results, record, summarize, ROOT,
} from "./lib.mjs";

const PORT = (i) => 3100 + i;
const forAll = (fn) => Promise.all(ALGOS.map((a, i) => fn(a, i)));
const near = (v, target, tol) => Math.abs(v - target) <= tol;

async function withServer(env, fn, file) {
  const s = await startServer(env, file);
  try { return await fn(s); } finally { await stopServer(s); }
}

const tests = {
  // 0. server.js itself honours ALGO?
  async 0() {
    for (const algo of ALGOS) {
      await clearKeys();
      await withServer({ ALGO: algo, PORT: "3000" }, async (s) => {
        await req(s.url);
        const keys = await listKeys();
        const ok = keys.some((k) => k.startsWith(`ratelimit:${PREFIX[algo]}:`));
        record("0. server.js uses ALGO env", algo, `key ratelimit:${PREFIX[algo]}:*`, keys.join(", "), ok);
      }, "server.js");
    }
  },

  async 1() {
    await clearKeys();
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i) }, async (s) => {
      const rs = await seq(s.url, 6);
      const last = rs[5];
      const ok = codes(rs).join() === "200,200,200,200,200,429" && last.retryAfter !== null &&
        last.body?.error === "Too Many Requests" && /json/.test(last.ctype);
      record("1. basic limit", algo, "5×200, 429 + Retry-After + JSON",
        `${summarize(rs)}; Retry-After=${last.retryAfter}; body=${JSON.stringify(last.body)}; ${last.ctype}`, ok);
    }));
  },

  async 2() {
    await clearKeys();
    const exp = { "fixed-window": [(v) => v >= 1 && v <= 60, "1..60"], "token-bucket": [(v) => near(v, 12, 1), "≈12"], "sliding-window": [(v) => near(v, 60, 1), "≈60"] };
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i) }, async (s) => {
      const rs = await Promise.all(Array.from({ length: 6 }, () => req(s.url)));
      const blocked = rs.find((r) => r.status === 429);
      const v = Number(blocked?.retryAfter);
      record("2. Retry-After after instant burst", algo, exp[algo][1], `Retry-After=${blocked?.retryAfter}`, exp[algo][0](v));
    }));
  },

  async 3() {
    await clearKeys();
    const exp = { "fixed-window": 60, "token-bucket": 12, "sliding-window": 60 };
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i) }, async (s) => {
      const t0 = Date.now();
      await seq(s.url, 5);
      let hammered = 0, freedAt = null;
      while (Date.now() - t0 < exp[algo] * 1000 + 10000) {
        const r = await req(s.url);
        if (r.status === 200) { freedAt = (Date.now() - t0) / 1000; break; }
        hammered++;
        await sleep(100);
      }
      const ok = freedAt !== null && freedAt <= exp[algo] + 1.5 && freedAt >= exp[algo] - 1.5;
      record("3. hammering doesn't extend block", algo, `frees at ≈${exp[algo]}s`,
        `freed at ${freedAt?.toFixed(2)}s after ${hammered} blocked requests`, ok);
    }));
  },

  async 4() {
    await clearKeys();
    await withServer({ ALGO: "token-bucket", PORT: PORT(1) }, async (s) => {
      const t0 = Date.now();
      const burst = await seq(s.url, 6);
      await sleep(12200 - (Date.now() - t0));
      const after = await seq(s.url, 2);
      const ok = summarize(burst) === "5×200, 1×429" && codes(after).join() === "200,429";
      record("4. token refill (wait 12s)", "token-bucket", "1×200 then 429",
        `burst: ${summarize(burst)}; after 12.2s: ${codes(after).join(", ")} (Retry-After=${after[1].retryAfter})`, ok);
    });
  },

  async 5() {
    await clearKeys();
    await withServer({ ALGO: "sliding-window", PORT: PORT(2) }, async (s) => {
      const t0 = Date.now();
      const first = await req(s.url);
      await sleep(30000 - (Date.now() - t0));
      const mid = await seq(s.url, 5);
      await sleep(60300 - (Date.now() - t0));
      const end = await seq(s.url, 2);
      const ok = first.status === 200 && codes(mid).join() === "200,200,200,200,429" && codes(end).join() === "200,429";
      record("5. sliding window slides", "sliding-window",
        "t0:200; t30: 4×200,429 (RA≈30); t60.3: 200,429",
        `t0:${first.status}; t30: ${codes(mid).join(",")} (RA=${mid[4].retryAfter}); t60.3: ${codes(end).join(",")} (RA=${end[1].retryAfter})`, ok);
    });
  },

  async 6() {
    await clearKeys();
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i) }, async (s) => {
      const rs = await Promise.all(Array.from({ length: 150 }, () => req(s.url, { timeout: 10000 })));
      record("6. 150 parallel requests", algo, "exactly 5×200, 145×429",
        `${count(rs, 200)}×200, ${count(rs, 429)}×429, other=${rs.length - count(rs, 200) - count(rs, 429)}`, count(rs, 200) === 5 && count(rs, 429) === 145);
    }));
  },

  async 7() {
    for (const algo of ALGOS) {
      await clearKeys();
      const a = await startServer({ ALGO: algo, PORT: "3000" });
      const b = await startServer({ ALGO: algo, PORT: "3001" });
      try {
        const rs = [];
        for (let i = 0; i < 6; i++) rs.push({ ...(await req(i % 2 ? b.url : a.url)), port: i % 2 ? 3001 : 3000 });
        const ok1 = codes(rs).join() === "200,200,200,200,200,429";
        record("7a. 2 instances, alternating", algo, "5×200 then 429 (shared)",
          rs.map((r) => `${r.port}:${r.status}`).join(" "), ok1);
        await clearKeys();
        const par = await Promise.all(Array.from({ length: 120 }, (_, i) => req(i % 2 ? b.url : a.url, { timeout: 10000 })));
        record("7b. 2 instances, 120 parallel split", algo, "exactly 5×200 total", `${count(par, 200)}×200, ${count(par, 429)}×429`, count(par, 200) === 5);
      } finally { await stopServer(a); await stopServer(b); }
    }
  },

  async 8() {
    await clearKeys();
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i) }, async (s) => {
      const fav = await seq(s.url, 10, { path: "/favicon.ico" });
      const keysAfterFav = (await listKeys()).filter((k) => k.includes(`:${PREFIX[algo]}:`));
      const rs = await seq(s.url, 6);
      const ok = !fav.some((r) => r.status === 429) && keysAfterFav.length === 0 && summarize(rs) === "5×200, 1×429";
      record("8. skip /favicon.ico", algo, "favicon never 429, no key; then 5×200,429",
        `favicon: ${summarize(fav)}; keys after favicon: ${keysAfterFav.length}; /hello: ${summarize(rs)}`, ok);
    }));
    // also the real server.js (token-bucket, hardcoded)
    await clearKeys();
    await withServer({ PORT: "3000" }, async (s) => {
      const fav = await seq(s.url, 10, { path: "/favicon.ico" });
      const rs = await seq(s.url, 6);
      record("8. skip /favicon.ico (server.js)", "token-bucket", "favicon not limited; then 5×200,429",
        `favicon: ${summarize(fav)}; /hello: ${summarize(rs)}`, !fav.some((r) => r.status === 429) && summarize(rs) === "5×200, 1×429");
    }, "server.js");
  },

  async 9() {
    await clearKeys();
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i), KEY_HEADER: "x-api-key" }, async (s) => {
      const A = await seq(s.url, 6, { headers: { "x-api-key": "alice" } });
      const B = await seq(s.url, 6, { headers: { "x-api-key": "bob" } });
      const keys = (await listKeys()).filter((k) => k.includes(`:${PREFIX[algo]}:`)).sort();
      const ok = summarize(A) === "5×200, 1×429" && summarize(B) === "5×200, 1×429";
      record("9. keyGenerator x-api-key", algo, "alice 5×200,429; bob 5×200,429 (separate)",
        `alice: ${summarize(A)}; bob: ${summarize(B)}; keys: ${keys.join(", ")}`, ok);
      // no header at all
      const none = await seq(s.url, 6);
      const keys2 = (await listKeys()).filter((k) => k.includes(`:${PREFIX[algo]}:`) && !/alice|bob/.test(k));
      const ipKey = `ratelimit:${PREFIX[algo]}:::ffff:127.0.0.1`;
      record("9b. keyGenerator, header missing", algo, `falls back to IP key ${ipKey}; 5×200,429`,
        `no-header requests: ${summarize(none)}; key used: ${keys2.join(", ")}`,
        keys2.length === 1 && keys2[0] === ipKey && summarize(none) === "5×200, 1×429");
    }));
  },

  async "9b0"() {
    await clearKeys();
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i), KEY_CONST: "0" }, async (s) => {
      const rs = await seq(s.url, 6);
      const keys = (await listKeys()).filter((k) => k.includes(`:${PREFIX[algo]}:`));
      const want = `ratelimit:${PREFIX[algo]}:0`;
      record("9b extra. keyGenerator returns 0", algo, `key ${want}; 5×200,429`,
        `${summarize(rs)}; keys: ${keys.join(", ")}`, keys.length === 1 && keys[0] === want && summarize(rs) === "5×200, 1×429");
    }));
  },

  async "13c"() {
    await clearKeys();
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i), LIMIT: "1000" }, async (s) => {
      const t0 = Date.now();
      const rs = [];
      for (let k = 0; k < 11; k++) rs.push(...(await Promise.all(Array.from({ length: 100 }, () => req(s.url, { timeout: 10000 })))));
      const dur = (Date.now() - t0) / 1000;
      const key = (await listKeys()).find((k) => k.includes(`:${PREFIX[algo]}:`));
      const size = algo === "sliding-window" ? ` ZCARD=${await redis.zCard(key)}` : "";
      // token bucket refills 1000/60 ≈ 16.7 tokens/s during the burst
      const allowance = algo === "token-bucket" ? Math.ceil(dur * 1000 / 60) + 1 : 0;
      const n = count(rs, 200);
      record("13c. limit 1000 (1100 sent)", algo,
        algo === "token-bucket" ? `1000 + refill during burst (≤${1000 + allowance})` : "exactly 1000×200",
        `${n}×200, ${count(rs, 429)}×429 in ${dur.toFixed(2)}s${size}`, n >= 1000 && n <= 1000 + allowance);
    }));
  },

  async "13d"() {
    for (const W of [500, 1500]) {
      await clearKeys();
      await withServer({ ALGO: "fixed-window", PORT: PORT(0), WINDOW_MS: String(W) }, async (s) => {
        const t0 = Date.now();
        await seq(s.url, 5);
        const blocked = await req(s.url);
        const key = (await listKeys())[0];
        const pttl = await redis.pTTL(key);
        await sleep(W + 50 - (Date.now() - t0));
        const r = await req(s.url);
        record(`13d. fixed-window windowMs ${W}`, "fixed-window", `PTTL ≈${W} (≤${W}, >${W - 100}); 429 inside window; 200 at ${W + 50}ms`,
          `PTTL=${pttl}ms; inside: ${blocked.status} (RA=${blocked.retryAfter}); at ${Date.now() - t0 - Math.round(r.ms)}ms → ${r.status}`,
          pttl <= W && pttl > W - 100 && blocked.status === 429 && r.status === 200);
      });
    }
  },

  async "13e"() {
    await clearKeys();
    await withServer({ ALGO: "fixed-window", PORT: PORT(0), LIMIT: "1", WINDOW_MS: "1000" }, async (s) => {
      const seen = {}; let blocked = 0;
      for (let w = 0; w < 5; w++) {            // 5 consecutive windows
        await clearKeys();
        await req(s.url);
        const t0 = Date.now();
        while (Date.now() - t0 < 1100) {        // no sleep: hammer through the end of the window
          const r = await req(s.url);
          if (r.status === 429) { blocked++; seen[r.retryAfter] = (seen[r.retryAfter] || 0) + 1; }
        }
      }
      record("13e. fixed-window Retry-After never 0", "fixed-window", "Retry-After ≥ 1 always",
        `${blocked} blocked responses over 5 windows; Retry-After values: ${JSON.stringify(seen)}`, !("0" in seen) && blocked > 0);
    });
  },

  async 10() {
    await clearKeys();
    const open = await Promise.all(ALGOS.map((a, i) => startServer({ ALGO: a, PORT: PORT(i), FAIL_OPEN: "true" })));
    const closed = await Promise.all(ALGOS.map((a, i) => startServer({ ALGO: a, PORT: PORT(10 + i), FAIL_OPEN: "false" })));
    // node-redis default client (offline queue ON); each server gets its own api-key prefix so ghost writes are visible
    const qcfg = [
      ["failOpen:true, default timeoutMs", { FAIL_OPEN: "true" }, "qopen", (r) => r.status === 200 && near(r.ms, 1000, 150), "200 after ≈1000ms"],
      ["failOpen:false, default timeoutMs", { FAIL_OPEN: "false" }, "qclosed", (r) => r.status === 503 && near(r.ms, 1000, 150), "503 after ≈1000ms"],
      ["failOpen:true, timeoutMs:200", { FAIL_OPEN: "true", TIMEOUT_MS: "200" }, "q200", (r) => r.status === 200 && near(r.ms, 200, 100), "200 after ≈200ms"],
    ];
    const queued = await Promise.all(qcfg.map(([, env], i) => startServer({ ALGO: "token-bucket", PORT: PORT(20 + i), OFFLINE_QUEUE: "1", KEY_HEADER: "x-api-key", ...env })));
    try {
      // exhaust limits first so a 200 while down proves fail-open, not "still had budget"
      for (const s of [...open, ...closed]) await seq(s.url, 5);
      execSync("brew services stop redis", { stdio: "ignore" });
      for (let i = 0; i < 50 && redisPing(); i++) await sleep(200);
      record("10. (setup) Redis stopped", "-", "ping fails", redisPing() ? "still up!" : "down", !redisPing());
      await sleep(500);
      for (const [i, s] of open.entries()) {
        const r = await req(s.url, { timeout: 3000 });
        record("10a. Redis down, disableOfflineQueue, failOpen:true", ALGOS[i], "instant 200", `${r.status} in ${r.ms.toFixed(0)}ms`, r.status === 200 && r.ms < 300);
      }
      for (const [i, s] of closed.entries()) {
        const r = await req(s.url, { timeout: 3000 });
        record("10b. Redis down, disableOfflineQueue, failOpen:false", ALGOS[i], "instant 503",
          `${r.status} in ${r.ms.toFixed(0)}ms body=${JSON.stringify(r.body)}`, r.status === 503 && r.ms < 300);
      }
      await Promise.all(queued.map(async (s, i) => {
        const [name, , tag, ok, exp] = qcfg[i];
        const rs = [];
        for (let k = 0; k < 3; k++) rs.push(await req(s.url, { timeout: 5000, headers: { "x-api-key": `${tag}-${k}` } }));
        record(`10c. Redis down, default client (offline queue), ${name}`, "token-bucket", `${exp} (3 requests)`,
          rs.map((r) => `${r.status} in ${r.ms.toFixed(0)}ms`).join("; ") + ` body=${JSON.stringify(rs[0].body)}`, rs.every(ok));
      }));
    } finally {
      execSync("brew services start redis", { stdio: "ignore" });
      for (let i = 0; i < 100 && !redisPing(); i++) await sleep(200);
    }
    record("10. (teardown) Redis restarted", "-", "PONG", redisPing() ? "PONG" : "DOWN", redisPing());
    await connectRedis().catch(() => {});
    for (let i = 0; i < 50 && !redis.isReady; i++) await sleep(200);
    // wait for servers to reconnect; then look for queued commands that ran after the timeout already answered
    const t0 = Date.now();
    await sleep(4000);
    const ghosts = (await listKeys()).filter((k) => /:q(open|closed|200)-/.test(k)).sort();
    record("10c'. queued evals replayed after restart (info)", "token-bucket", "(observe) keys for timed-out requests",
      ghosts.length ? `${ghosts.length} keys written after reconnect: ${ghosts.join(", ")}` : "none", true);
    for (const [i, s] of [...open, ...closed].entries()) {
      const algo = ALGOS[i % 3], mode = i < 3 ? "failOpen:true" : "failOpen:false";
      await clearKeys();
      const rs = await seq(s.url, 6);
      record(`10d. after Redis restart (${mode}), no server restart`, algo, "5×200, 429",
        `${summarize(rs)} (${((Date.now() - t0) / 1000).toFixed(1)}s after restart)`, summarize(rs) === "5×200, 1×429");
    }
    for (const [i, s] of queued.entries()) {
      await clearKeys();
      const rs = await seq(s.url, 6, { headers: { "x-api-key": "after" } });
      record(`10d. after restart, default client, ${qcfg[i][0]}`, "token-bucket", "5×200, 429", summarize(rs), summarize(rs) === "5×200, 1×429");
    }
    for (const s of [...open, ...closed, ...queued]) await stopServer(s);
  },

  async "12t"() {
    const client = createClient({ disableOfflineQueue: true });
    client.on("error", () => {});
    await client.connect();
    const base = { client, limit: 5, windowMs: 60000 };
    for (const v of [0, -5, 1.5, "1000"]) {
      let err = null;
      try { rateLimiter({ ...base, timeoutMs: v }); } catch (e) { err = e; }
      record("12t. timeoutMs validation", "-", `timeoutMs ${JSON.stringify(v)} → throws`, err ? `throws: ${err.message}` : "DID NOT THROW", !!err);
    }
    {
      let err = null;
      try { rateLimiter(base); } catch (e) { err = e; }
      record("12t. timeoutMs validation", "-", "timeoutMs omitted → accepted", err ? `throws: ${err.message}` : "accepted", !err);
    }
    const checks = [
      ['limit "5"', { ...base, limit: "5" }, '(got "5")'],
      ['windowMs "60s"', { ...base, windowMs: "60s" }, '(got "60s")'],
      ['failOpen "yes"', { ...base, failOpen: "yes" }, '(got "yes")'],
      ['algorithm "token-buckt"', { ...base, algorithm: "token-buckt" }, '(got "token-buckt")'],
      ["limit 2.5 (number)", { ...base, limit: 2.5 }, "(got 2.5)"],
      ['timeoutMs "1000"', { ...base, timeoutMs: "1000" }, '(got "1000")'],
      ["fake client", { ...base, client: {} }, 'rateLimiter: "client" must be a node-redis client (an object with an eval method)'],
    ];
    for (const [name, opts, want] of checks) {
      let msg = "DID NOT THROW";
      try { rateLimiter(opts); } catch (e) { msg = e.message; }
      record("12m. message format", "-", `${name} → contains ${want}`, msg, msg.includes(want));
    }
    await client.quit();
  },

  async 11() {
    await clearKeys();
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i) }, async (s) => {
      await seq(s.url, 6);
      const key = (await listKeys()).find((k) => k.includes(`:${PREFIX[algo]}:`));
      const pttl = await redis.pTTL(key);
      await sleep(61500);
      const exists = await redis.exists(key);
      record("11. keys expire after window", algo, "0 < PTTL ≤ 60000, key gone after ~61.5s",
        `PTTL right after burst=${pttl}; exists after 61.5s=${exists}`, pttl > 0 && pttl <= 60000 && exists === 0);
    }));
    const left = await listKeys();
    record("11. no ratelimit:* keys remain", "all", "0 keys", `${left.length} keys`, left.length === 0);
  },

  async 12() {
    const client = createClient({ disableOfflineQueue: true });
    client.on("error", () => {});
    await client.connect();
    const base = { client, limit: 5, windowMs: 60000 };
    const cases = [
      ["no args", () => rateLimiter()],
      ["missing client", () => rateLimiter({ limit: 5, windowMs: 60000 })],
      ["fake client without eval", () => rateLimiter({ ...base, client: { get() {} } })],
      ['algorithm "token-buckt"', () => rateLimiter({ ...base, algorithm: "token-buckt" })],
      ["limit 0", () => rateLimiter({ ...base, limit: 0 })],
      ["limit -1", () => rateLimiter({ ...base, limit: -1 })],
      ["limit 2.5", () => rateLimiter({ ...base, limit: 2.5 })],
      ['limit "5"', () => rateLimiter({ ...base, limit: "5" })],
      ["windowMs 0", () => rateLimiter({ ...base, windowMs: 0 })],
      ['windowMs "60s"', () => rateLimiter({ ...base, windowMs: "60s" })],
      ['failOpen "yes"', () => rateLimiter({ ...base, failOpen: "yes" })],
      ['skip "x"', () => rateLimiter({ ...base, skip: "x" })],
      ["keyGenerator 123", () => rateLimiter({ ...base, keyGenerator: 123 })],
      ["windowMs 0.5", () => rateLimiter({ ...base, windowMs: 0.5 })],
      ["windowMs 1500.5", () => rateLimiter({ ...base, windowMs: 1500.5 })],
      ["limit 1e21", () => rateLimiter({ ...base, limit: 1e21 })],
    ];
    for (const [name, fn] of cases) {
      let err = null;
      try { fn(); } catch (e) { err = e; }
      record("12. validation", "-", `${name} → throws`, err ? `throws: ${err.message}` : "DID NOT THROW", !!err);
    }
    {
      let err = null;
      try { rateLimiter({ ...base, windowMs: 1000 }); } catch (e) { err = e; }
      record("12. validation", "-", "windowMs 1000 → accepted", err ? `throws: ${err.message}` : "accepted", !err);
    }
    // extras (not in spec list): things that pass validation
    const extras = [
      ["limit NaN", () => rateLimiter({ ...base, limit: NaN })],
      ["windowMs Infinity", () => rateLimiter({ ...base, windowMs: Infinity })],
      ["limit 1e21 (huge)", () => rateLimiter({ ...base, limit: 1e21 })],
      ["windowMs 0.5 (sub-ms)", () => rateLimiter({ ...base, windowMs: 0.5 })],
      ["algorithm null", () => rateLimiter({ ...base, algorithm: null })],
      ["fake client {eval(){}}", () => rateLimiter({ ...base, client: { eval() {} } })],
      ["client created but never connected", () => rateLimiter({ ...base, client: createClient() })],
    ];
    for (const [name, fn] of extras) {
      let err = null;
      try { fn(); } catch (e) { err = e; }
      record("12x. validation extras (info)", "-", `${name}`, err ? `throws: ${err.message}` : "accepted", true);
    }
    // what happens at request time with the accepted bad clients
    for (const [name, c] of [["fake {eval(){}}", { eval() {} }], ["never-connected client", createClient()]]) {
      const mw = rateLimiter({ ...base, client: c });
      let nextCalled = false, status = null;
      const errs = []; const orig = console.error; console.error = (...a) => errs.push(a.join(" "));
      const res = { status(s) { status = s; return this; }, json() { return this; }, set() { return this; } };
      for (let i = 0; i < 10; i++) { nextCalled = false; await mw({ ip: "1.2.3.4", path: "/" }, res, () => { nextCalled = true; }); }
      console.error = orig;
      record("12y. bad client at request time (info)", "-", "(observe)",
        `${name}: 10th request next()=${nextCalled}, status=${status}, logged: "${errs[0]}"`, true);
    }
    await client.quit();
  },

  async 13() {
    // a) windowMs 1000
    await clearKeys();
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i), WINDOW_MS: "1000" }, async (s) => {
      const rs = await seq(s.url, 6);
      await sleep(1100);
      const after = await seq(s.url, 6);
      record("13a. windowMs 1000, limit 5", algo, "5×200,429; after 1.1s 5×200,429 again",
        `${summarize(rs)} (RA=${rs[5].retryAfter}); after: ${summarize(after)}`, summarize(rs) === "5×200, 1×429" && summarize(after) === "5×200, 1×429");
    }));
    // b) limit 1
    await clearKeys();
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i), LIMIT: "1" }, async (s) => {
      const rs = await seq(s.url, 3);
      record("13b. limit 1", algo, "200, 429, 429; RA≈60", `${codes(rs).join(", ")} (RA=${rs[1].retryAfter})`, codes(rs).join() === "200,429,429");
    }));
    // c) limit 1000
    await clearKeys();
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i), LIMIT: "1000" }, async (s) => {
      const rs = [];
      for (let k = 0; k < 11; k++) rs.push(...(await Promise.all(Array.from({ length: 100 }, () => req(s.url, { timeout: 10000 })))));
      const extra = await req(s.url);
      const key = (await listKeys()).find((k) => k.includes(`:${PREFIX[algo]}:`));
      const size = algo === "sliding-window" ? ` ZCARD=${await redis.zCard(key)}` : "";
      record("13c. limit 1000", algo, "exactly 1000×200 of 1100", `${count(rs, 200)}×200, ${count(rs, 429)}×429; next=${extra.status}${size}`, count(rs, 200) === 1000);
    }));
    // d) fixed window sub-second / non-whole-second windows
    for (const W of [500, 1500]) {
      await clearKeys();
      await withServer({ ALGO: "fixed-window", PORT: PORT(0), WINDOW_MS: String(W) }, async (s) => {
        await seq(s.url, 5);
        const key = (await listKeys())[0];
        const pttl = await redis.pTTL(key);
        await sleep(W + 100);
        const r = await req(s.url);
        record(`13d. fixed-window windowMs ${W}`, "fixed-window", `allowed again after ${W + 100}ms`,
          `key PTTL=${pttl}ms; request at ${W + 100}ms → ${r.status} (RA=${r.retryAfter})`, r.status === 200);
      });
    }
    // e) Retry-After lower bound for each algo (should never be 0)
    await clearKeys();
    await forAll((algo, i) => withServer({ ALGO: algo, PORT: PORT(i), LIMIT: "1", WINDOW_MS: "1000" }, async (s) => {
      await req(s.url);
      const seen = new Set();
      const t0 = Date.now();
      while (Date.now() - t0 < 950) { const r = await req(s.url); if (r.status === 429) seen.add(r.retryAfter); await sleep(20); }
      record("13e. Retry-After never 0", algo, "Retry-After ≥ 1", `values seen: ${[...seen].join(", ")}`, !seen.has("0"));
    }));
    // f) throwing callbacks
    for (const which of ["skip", "keygen"]) {
      await clearKeys();
      await withServer({ ALGO: "token-bucket", PORT: PORT(1), THROW: which }, async (s) => {
        const r = await req(s.url);
        record(`13f. ${which === "skip" ? "skip" : "keyGenerator"} throws (info)`, "token-bucket", "(observe; failOpen:true)",
          `${r.status} ${typeof r.body === "string" ? r.body.replace(/\s+/g, " ").slice(0, 60) : JSON.stringify(r.body)}`, true);
      });
    }
  },

  async 14() {
    const bin = `${ROOT}/tests/node_modules/.bin/autocannon`;
    if (!fs.existsSync(bin)) execSync("npm install --prefix tests --no-save --no-package-lock autocannon", { stdio: "ignore" });
    const configs = [["no limiter", { NO_LIMIT: "1" }], ...ALGOS.map((a) => [a, { ALGO: a, LIMIT: "1000000000" }])];
    for (const [name, env] of configs) {
      await clearKeys();
      await withServer({ ...env, PORT: "3200" }, async () => {
        const out = JSON.parse(execSync(`${bin} -c 50 -d 10 -j http://127.0.0.1:3200/hello`, { maxBuffer: 1 << 26, stdio: ["ignore", "pipe", "ignore"] }).toString());
        record("14. throughput (50 conns, 10s)", name, "(measure)",
          `${Math.round(out.requests.average)} req/s, avg latency ${out.latency.average.toFixed(2)}ms, p99 ${out.latency.p99}ms, non-2xx=${out.non2xx}, errors=${out.errors}`, out.non2xx === 0 && out.errors === 0);
      });
    }
    await clearKeys();
  },
};

const pick = process.argv.slice(2).length ? process.argv.slice(2) : Object.keys(tests);
await connectRedis();
try {
  for (const t of pick) {
    console.log(`\n=== test ${t}`);
    try { await tests[t](); } catch (e) { record(`${t}. (crashed)`, "-", "-", e.stack.split("\n").slice(0, 3).join(" "), false); }
  }
} finally {
  await stopAll();
  if (!redisPing()) execSync("brew services start redis", { stdio: "ignore" });
  await clearKeys().catch(() => {});
  await redis.quit().catch(() => {});
  const file = `${ROOT}/tests/results-${pick.join("_")}.json`;
  fs.writeFileSync(file, JSON.stringify(results, null, 2));
}
