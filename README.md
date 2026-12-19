# atomic-ratelimit

Distributed rate limiting middleware for Express, backed by Redis.

Every check runs as a single atomic Lua script inside Redis, so limits stay correct across many server instances and under heavy concurrent traffic, with no race conditions.

```bash
npm install atomic-ratelimit redis
```

## Features

- **Three algorithms**: fixed window, token bucket and sliding window log
- **Distributed**: all your server instances share one limit through Redis
- **Atomic**: each check is one Lua script, so simultaneous requests can never slip past the limit
- **Per-route limits**: use different limits on different routes, each with its own counter
- **Custom keys**: limit by IP, user ID, API key or anything else
- **Resilient**: choose to fail open or fail closed when Redis is down, with a built-in timeout so requests never hang
- **Standard responses**: `429 Too Many Requests` with a `Retry-After` header
- **Clear errors at startup**: invalid options throw immediately with a helpful message

## Quick start

```js
import express from "express";
import { createClient } from "redis";
import { rateLimiter } from "atomic-ratelimit";

const client = createClient({ disableOfflineQueue: true });
client.on("error", (err) => console.error("Redis error:", err.message));
await client.connect();

const app = express();

app.use(
  rateLimiter({
    client,
    algorithm: "token-bucket",
    limit: 100,         // 100 requests...
    windowMs: 60_000,   // ...per minute
  })
);

app.get("/", (req, res) => res.send("Hello!"));

app.listen(3000);
```

When a client goes over the limit, they get:

```
HTTP/1.1 429 Too Many Requests
Retry-After: 12
Content-Type: application/json; charset=utf-8

{"error":"Too Many Requests"}
```

`Retry-After` is the number of seconds to wait before trying again.

## Options

| Option | Type | Default | Description |
|---|---|---|---|
| `client` | node-redis client | **required** | A connected `redis` client. See [Redis client setup](#redis-client-setup). |
| `algorithm` | string | `"token-bucket"` | `"fixed-window"`, `"token-bucket"` or `"sliding-window"` |
| `name` | string | `` `${limit}-${windowMs}` `` | Identifies this limiter in Redis. Limiters with the same algorithm and name share a counter. See [Different limits on different routes](#different-limits-on-different-routes). |
| `limit` | number | **required** | Maximum number of requests per window. A positive whole number. |
| `windowMs` | number | **required** | Window length in milliseconds. A positive whole number. |
| `failOpen` | boolean | `true` | What to do if Redis is unavailable. `true` lets requests through; `false` rejects them with `503`. |
| `timeoutMs` | number | `1000` | How long to wait for Redis before treating it as unavailable. |
| `skip` | `(req) => boolean` | `() => false` | Return `true` to skip rate limiting for a request. |
| `keyGenerator` | `(req) => string` | `(req) => req.ip` | Returns the identifier to limit by. Falls back to `req.ip` if it returns `undefined`, `null` or `""`. |

## Choosing an algorithm

| | Fixed window | Token bucket | Sliding window |
|---|---|---|---|
| **How it counts** | Requests per fixed time block, reset at the end of each block | A bucket of tokens that refills at a steady rate | A log of the exact time of each request in the last window |
| **Accuracy** | Allows up to 2× the limit around block edges | Good | Exact |
| **Bursts** | Allowed, including double bursts at block edges | Allowed, up to `limit` at once | Never more than `limit` in any window |
| **Memory per client** | 1 number | 2 numbers | Up to `limit` entries |
| **Best for** | Simple, high-volume limits where small overshoots don't matter | **General-purpose APIs** (the default) | Small, strict limits like login attempts |

### Fixed window

Counts requests in fixed blocks of `windowMs`. The count resets when the block ends. It's the simplest and cheapest algorithm, but a client can send `limit` requests at the end of one block and `limit` more at the start of the next.

### Token bucket

Each client has a bucket holding up to `limit` tokens. Every request uses one token, and tokens refill continuously at `limit / windowMs`. With `limit: 5, windowMs: 60_000`, a client can burst 5 requests at once, then gets 1 more every 12 seconds. This smooths traffic while still allowing short bursts.

### Sliding window

Stores the timestamp of every allowed request. On each request, timestamps older than `windowMs` are removed, and the request is allowed only if fewer than `limit` remain. Slots free up one at a time as old requests age out. It's the most accurate, but it stores one entry per request, so it suits small limits best.

## Recipes

### Different limits on different routes

```js
// general API limit
app.use("/api", rateLimiter({ client, limit: 100, windowMs: 60_000 }));

// strict limit on uploads
app.post("/upload", rateLimiter({ client, limit: 3, windowMs: 60_000 }), uploadHandler);
```

Each limiter keeps its own counter in Redis, identified by its algorithm and `name`. If you don't set a `name`, it's built from `limit` and `windowMs`, so limiters with different settings are kept apart automatically.

If two limiters have **the same settings** but should count separately, give them different names:

```js
app.post("/login", rateLimiter({ client, name: "login", limit: 5, windowMs: 15 * 60_000 }), loginHandler);
app.post("/signup", rateLimiter({ client, name: "signup", limit: 5, windowMs: 15 * 60_000 }), signupHandler);
```

Without the names, these two would share one counter. That can be useful too, for example to give a group of routes one combined limit.

Names must be the same on every server instance so they share the limit, so use fixed strings rather than anything generated at runtime.

Because the default name comes from `limit` and `windowMs`, changing either one on an unnamed limiter starts a fresh counter (clients' current usage resets once when you deploy). Set a `name` if you want counts to carry over when you adjust the settings.

### Limit by API key or user ID

```js
// per API key, checked by your auth middleware first
app.use(checkApiKey);
app.use(
  rateLimiter({
    client,
    limit: 60,
    windowMs: 60_000,
    keyGenerator: (req) => req.get("x-api-key"),
  })
);

// per logged-in user, falling back to IP
app.use(auth);
app.use(
  rateLimiter({
    client,
    limit: 100,
    windowMs: 60_000,
    keyGenerator: (req) => req.user?.id,
  })
);
```

> **Only use identifiers clients can't fake.** If `keyGenerator` reads a header that nobody verifies, a client can send a different value on every request and bypass the limit. Make sure your authentication middleware runs **before** the rate limiter.

### Skip certain requests

```js
rateLimiter({
  client,
  limit: 100,
  windowMs: 60_000,
  skip: (req) => req.path === "/health" || req.path === "/favicon.ico",
});
```

### Behind a proxy or load balancer

If your app runs behind a proxy (Nginx, a cloud load balancer, etc.), `req.ip` will be the proxy's address unless you tell Express to trust it. Otherwise all your users would share one limit.

```js
app.set("trust proxy", 1); // 1 = one proxy in front of the app
```

See the [Express docs on trust proxy](https://expressjs.com/en/guide/behind-proxies.html).

## Redis client setup

```js
const client = createClient({
  url: process.env.REDIS_URL, // e.g. redis://user:password@host:6379
  disableOfflineQueue: true,
});
```

**`disableOfflineQueue: true` is strongly recommended.** By default, node-redis queues commands while disconnected. With this option, commands fail immediately when Redis is down, so the limiter can apply `failOpen` straight away.

Without it, `timeoutMs` still makes sure requests don't hang, but the queued commands are sent once Redis reconnects. That can use up slots for requests that were already answered during the outage.

## When Redis is unavailable

| `failOpen` | Behaviour |
|---|---|
| `true` (default) | Requests are let through without limiting, and the error is logged. Your API stays up. |
| `false` | Requests are rejected with `503 Service Unavailable` and `{"error":"Rate limiter unavailable"}`. Use this where protection matters more than availability. |

The limiter recovers automatically once Redis is reachable again. No restart is needed.

## How it works

Each algorithm is a Lua script that Redis runs as one atomic operation: no other command can run between reading the current state and writing the new one. This is what keeps the limit exact when many requests arrive at the same moment across several servers. The scripts read the time from Redis itself (`TIME`), so servers with slightly different clocks still agree.

Keys are stored as `ratelimit:<algorithm>:<name>:<identifier>`, for example `ratelimit:bucket:100-60000:203.0.113.7`, and expire automatically once they're no longer needed.

| Algorithm | Redis type |
|---|---|
| Fixed window | String (counter) |
| Token bucket | Hash (`tokens`, `lastRefill`) |
| Sliding window | Sorted set (timestamps) |

## Testing

Tested against a local Redis with:

- **Concurrency**: 150 simultaneous requests with `limit: 5` allowed exactly 5, for all three algorithms
- **Multiple instances**: two servers sharing one Redis enforced a single shared limit
- **Redis outages**: instant `200` (fail open) or `503` (fail closed), and automatic recovery after Redis restarted
- **Validation**: invalid options throw clear errors at startup

A quick local throughput check (MacBook Air, local Redis, autocannon with 50 connections for 8 seconds) measured roughly 75,000 requests/second with the limiter, compared with about 90,000 without it. Treat these as rough numbers; results depend heavily on your hardware and network.

## Requirements

- Node.js 20 or later
- Redis server 5 or later
- [`redis`](https://www.npmjs.com/package/redis) (node-redis) v6

## Notes

- Errors thrown inside your own `skip` or `keyGenerator` functions aren't caught by the limiter. In Express 5 they're passed to Express's error handling, so bugs in your code stay visible.
- When testing locally, the same machine may appear as both `::1` (IPv6) and `::ffff:127.0.0.1` (IPv4), which counts as two separate clients.

## License

MIT © Atharva Shirke