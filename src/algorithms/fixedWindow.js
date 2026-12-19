export const fixedWindow = {
  prefix: "fixed",

  script: `
    local count = redis.call('INCR', KEYS[1])

    if count == 1 then
      redis.call('PEXPIRE', KEYS[1], ARGV[1])
    end

    local limit = tonumber(ARGV[2])
    local allowed = 1
    local retryAfter = 0

    if count > limit then
      allowed = 0
      local msLeft = redis.call('PTTL', KEYS[1])
      retryAfter = math.max(1, math.ceil(msLeft / 1000))
    end

    return {allowed, retryAfter}
  `,

  args: ({ limit, windowMs }) => [String(windowMs), String(limit)],
};