const store ={}

function rateLimiter({limit,windowMs}) { 
    return (req,res,next) =>{ 
        const key = req.ip;
        const now = Date.now()

        if(!store[key] || now - store[key].windowStart >= windowMs){
            store[key] = {count: 0, windowStart: now}
            
        }

        if(store[key].count >= limit){
            
            const remainingTime = Math.ceil(((store[key].windowStart + windowMs) - now)/1000);
            res.set("Retry-After",remainingTime);
            return res.status(429).json({error: "Too many requests"})
            
        }
        store[key].count++
        next()
        
    }
}

export default rateLimiter;