// Test server with several limiters on different routes.
// env ROUTES = JSON array of { path, algorithm, limit, windowMs, name? }, PORT
import express from "express";
import { createClient } from "redis";
import { rateLimiter } from "../src/index.js";

const client = createClient({ disableOfflineQueue: true });
client.on("error", () => {});
await client.connect();

const app = express();
for (const { path, ...opts } of JSON.parse(process.env.ROUTES)) {
  app.get(path, rateLimiter({ client, ...opts }), (req, res) => res.json({ path }));
}
app.listen(process.env.PORT, () => console.log(`Running on http://localhost:${process.env.PORT}`));
