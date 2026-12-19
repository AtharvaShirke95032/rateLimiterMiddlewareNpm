// Configurable copy of server.js for tests. Does not modify server.js.
// env: ALGO, PORT, LIMIT, WINDOW_MS, FAIL_OPEN ("false" to disable),
//      KEY_HEADER (use req.get(KEY_HEADER) as key), OFFLINE_QUEUE=1 (node-redis default queueing),
//      NO_LIMIT=1 (no middleware, baseline), THROW=skip|keygen (callback throws)
import express from "express";
import { createClient } from "redis";
import { rateLimiter } from "../src/index.js";

const env = process.env;
const client = createClient({ disableOfflineQueue: env.OFFLINE_QUEUE !== "1" });
client.on("error", (err) => { if (!env.QUIET) console.error("Redis error:", err.message); });
await client.connect();

const app = express();
const PORT = env.PORT || 3000;

if (env.NO_LIMIT !== "1") {
  const opts = {
    client,
    algorithm: env.ALGO || "token-bucket",
    limit: Number(env.LIMIT || 5),
    windowMs: Number(env.WINDOW_MS || 60000),
    failOpen: env.FAIL_OPEN !== "false",
    skip: (req) => {
      if (env.THROW === "skip") throw new Error("skip blew up");
      return req.path === "/favicon.ico";
    },
  };
  if (env.KEY_HEADER) opts.keyGenerator = (req) => req.get(env.KEY_HEADER);
  if (env.TIMEOUT_MS) opts.timeoutMs = Number(env.TIMEOUT_MS);
  if (env.KEY_CONST !== undefined) opts.keyGenerator = () => Number(env.KEY_CONST);
  if (env.THROW === "keygen") opts.keyGenerator = () => { throw new Error("keygen blew up"); };
  app.use(rateLimiter(opts));
}

app.get("/hello", (req, res) => res.json({ ip: req.ip, message: "hello there" }));

app.listen(PORT, () => console.log(`Running on http://localhost:${PORT}`));
