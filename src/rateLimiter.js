import client from "./redisClient.js";
const SCRIPT = `
 local count = redis.call('INCR', KEYS[1])
 if count == 1 then
    redis.call('EXPIRE',KEYS[1],ARGV[1])
 end

 local ttl = redis.call('TTL',KEYS[1])

 return {count,ttl}

`
function rateLimiter({limit,windowMs}) { 
    const windowSeconds = Math.ceil(windowMs/1000);
    return async (req,res,next)=>{
        const key = `rate:${req.ip}`

        const [count, ttl] = await client.eval(SCRIPT,{
            keys:[key],
            arguments:[String(windowSeconds)],
        })

        if(count > limit){
            res.set("Retry-After",ttl);
            return res.status(429).json({error:"Too Many Requests"})
        }
        next();
    }
}
export default rateLimiter;