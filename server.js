import express from "express";
// import rateLimiter from "./src/rateLimiter.js";
import tokenBucket from "./src/tokenBucket.js";
const app = express();
const PORT = process.env.PORT || 3000;

app.use(tokenBucket({limit:5,windowMs:60*1000}))
app.get("/hello",(req,res)=>{
    res.json({ ip: req.ip, message: "hello there" });
});

app.listen(PORT,()=>console.log(`Running on http://localhost:${PORT}`));