const show = (value) => (typeof value === "string" ? `"${value}"` : String(value));

export function validateOptions({ client, algorithm, name, algorithms, limit, windowMs, failOpen, timeoutMs, skip, keyGenerator }) {
  if (!client || typeof client.eval !== "function") {
    throw new Error(`rateLimiter: "client" must be a node-redis client (an object with an eval method)`);
  }

  if (!Object.hasOwn(algorithms, algorithm)) {
    throw new Error(
      `rateLimiter: unknown "algorithm" (got ${show(algorithm)}). Use one of: ${Object.keys(algorithms).join(", ")}`
    );
  }

  if (name !== undefined && (typeof name !== "string" || name === "")) {
    throw new Error(`rateLimiter: "name" must be a non-empty string (got ${show(name)})`);
  }

  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw new Error(`rateLimiter: "limit" must be a positive whole number (got ${show(limit)})`);
  }

  if (!Number.isInteger(windowMs) || windowMs < 1) {
    throw new Error(`rateLimiter: "windowMs" must be a positive whole number of milliseconds (got ${show(windowMs)})`);
  }

  if (typeof failOpen !== "boolean") {
    throw new Error(`rateLimiter: "failOpen" must be true or false (got ${show(failOpen)})`);
  }

  if (!Number.isInteger(timeoutMs) || timeoutMs < 1) {
    throw new Error(`rateLimiter: "timeoutMs" must be a positive whole number of milliseconds (got ${show(timeoutMs)})`);
  }

  if (typeof skip !== "function") {
    throw new Error(`rateLimiter: "skip" must be a function`);
  }

  if (typeof keyGenerator !== "function") {
    throw new Error(`rateLimiter: "keyGenerator" must be a function`);
  }
}