import client from "./redisClient.js";

const SCRIPT = `
    local key = KEYS[1]
    local capacity = tonumber(ARGV[1])
    local refillRate = tonumber(ARGV[2])

    local t = redis.call('TIME')
    local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

    local data = redis.call('HMGET',key,'tokens','lastRefill')
    local tokens = tonumber(data[1])
    local lastRefill = tonumber(data[2])

    if tokens == nil then 
        tokens = capacity
        lastRefill = now
    end

    local elapsed = now - lastRefill
    tokens = math.min(capacity,tokens + elapsed * refillRate)

    local allowed = 0 
    local retryAfter = 0 

    if tokens >=1 then 
        tokens = tokens - 1
        allowed = 1
    else 
        retryAfter = math.ceil((1 - tokens) / refillRate)
    end
    
    redis.call('HSET', key, 'tokens', tokens, 'lastRefill', now)
    redis.call('EXPIRE', key, math.ceil(capacity / refillRate))

    return {allowed, retryAfter}

`;

function tokenBucket({limit,windowMs}){
    const windowSeconds = windowMs/1000
    const capacity = limit
    const refillRate = limit/windowSeconds;

    return async(req,res,next)=>{
        const key = `bucket:${req.ip}`
        const [allowed,retryAfter] = await client.eval(SCRIPT,{
            keys:[key],
            arguments:[String(capacity),String(refillRate)]
        })

        if(allowed == 0){
            res.set("Retry-After",retryAfter)
            return res.status(429).json({error:"Too Many Requests"})
        }
        next();
    }
}

export default tokenBucket;