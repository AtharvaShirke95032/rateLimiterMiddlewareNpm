import client from "./redisClient.js";

function rateLimiter({limit,windowMs}) { 
    const windowSeconds = Math.ceil(windowMs/1000);
    return async (req,res,next)=>{
        const key = `rate:${req.ip}`

        const count = await client.incr(key);
        if(count == 1){
            await client.expire(key,windowSeconds)
        }
        if(count > limit) {
            const secondsLeft = await client.ttl(key);
            res.set("Retry-After", secondsLeft)
            return res.status(429).json({ error: "Too many requests" });

        }
        next()
    }
}
export default rateLimiter;