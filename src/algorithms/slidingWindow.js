import { randomUUID } from "crypto";

export const slidingWindow = {
  prefix: "sliding",

  script: `
    local key = KEYS[1]
    local limit = tonumber(ARGV[1])
    local windowMs = tonumber(ARGV[2])
    local requestId = ARGV[3]

    local t = redis.call('TIME')
    local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

    redis.call('ZREMRANGEBYSCORE', key, '-inf', now - windowMs)

    local count = redis.call('ZCARD', key)
    local allowed = 0
    local retryAfter = 0

    if count < limit then
      redis.call('ZADD', key, now, requestId)
      allowed = 1
    else
      local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
      local oldestTime = tonumber(oldest[2])
      retryAfter = math.ceil((oldestTime + windowMs - now) / 1000)
    end

    redis.call('PEXPIRE', key, windowMs)

    return {allowed, retryAfter}
  `,

  args: ({ limit, windowMs }) => [String(limit), String(windowMs), randomUUID()],
};