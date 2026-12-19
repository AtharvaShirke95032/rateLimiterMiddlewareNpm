import { fixedWindow } from "./algorithms/fixedWindow.js";
import { tokenBucket } from "./algorithms/tokenBucket.js";
import { slidingWindow } from "./algorithms/slidingWindow.js";
import { validateOptions } from "./validateOptions.js";

function withTimeout(promise, ms) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`Redis did not respond within ${ms}ms`)), ms);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

const algorithms = {
  "fixed-window": fixedWindow,
  "token-bucket": tokenBucket,
  "sliding-window": slidingWindow,
};

export function rateLimiter({
  client,
  algorithm = "token-bucket",
  name,
  limit,
  windowMs,
  failOpen = true,
  timeoutMs = 1000,
  skip = () => false,
  keyGenerator = (req) => req.ip,
} = {}) {
  validateOptions({
    client,
    algorithm,
    name,
    algorithms,
    limit,
    windowMs,
    failOpen,
    timeoutMs,
    skip,
    keyGenerator,
  });

  const algo = algorithms[algorithm];
  const limiterName = name ?? `${limit}-${windowMs}`;

  return async (req, res, next) => {
    if (skip(req)) return next();

    const id = keyGenerator(req);
    const key = `ratelimit:${algo.prefix}:${limiterName}:${id === undefined || id === null || id === "" ? req.ip : id}`;

    let allowed, retryAfter;

    try {
      [allowed, retryAfter] = await withTimeout(
        client.eval(algo.script, {
          keys: [key],
          arguments: algo.args({ limit, windowMs }),
        }),
        timeoutMs
      );
    } catch (err) {
      console.error("Rate limiter error:", err.message);

      if (failOpen) {
        return next();
      }

      return res.status(503).json({ error: "Rate limiter unavailable" });
    }
    if (allowed === 0) {
      res.set("Retry-After", retryAfter);
      return res.status(429).json({ error: "Too Many Requests" });
    }

    next();
  };
}
