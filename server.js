import express from "express";
import rateLimiter from "./src/rateLimiter.js";
const app = express();
const PORT = process.env.PORT || 3000;

app.use(rateLimiter({limit:5,windowMs:60*1000}))
app.get("/hello",(req,res)=>{
    res.json(req.ip,"hello there");
});

app.listen(PORT,()=>console.log(`Running on http://localhost:${PORT}`));