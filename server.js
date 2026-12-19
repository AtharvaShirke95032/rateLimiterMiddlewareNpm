import express from "express";
import { createClient } from "redis";
import { rateLimiter } from "./src/index.js";

// the app creates its OWN Redis connection
const client = createClient({ disableOfflineQueue: true });
client.on("error", (err) => console.error("Redis error:", err.message));
await client.connect();

const app = express();
const PORT = process.env.PORT || 3000;

app.use(rateLimiter({
  client,
  algorithm: process.env.ALGO || "sliding-window",
  limit: 5,
  windowMs: 60 * 1000,
  skip: (req) => req.path === "/favicon.ico",
}));

app.get("/hello", (req, res) => {
  res.json({ ip: req.ip, message: "hello there" });
});

app.listen(PORT, () => console.log(`Running on http://localhost:${PORT}`));