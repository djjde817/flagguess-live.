import express from "express";
import http from "node:http";
import { Server } from "socket.io";
import Database from "better-sqlite3";
import { TikTokLiveConnection, WebcastEvent } from "tiktok-live-connector";

const app=express(), server=http.createServer(app), io=new Server(server);
app.use(express.json({limit:"1mb"}));
app.use(express.static("public"));
const db=new Database(process.env.DB_PATH||"flagguess.db");
db.exec(`CREATE TABLE IF NOT EXISTS players(id TEXT PRIMARY KEY, username TEXT, nickname TEXT, avatar TEXT, correct INTEGER DEFAULT 0, last_seen TEXT);
CREATE TABLE IF NOT EXISTS rounds(id INTEGER PRIMARY KEY AUTOINCREMENT, country TEXT, started_at TEXT, correct_count INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS answers(id INTEGER PRIMARY KEY AUTOINCREMENT, round_id INTEGER, player_id TEXT, answer TEXT, is_correct INTEGER, created_at TEXT);`);
const state={connected:false,liveUser:"",round:0,question:null,paused:false,seconds:15,remaining:15,roundActive:false,correctUsers:[],status:"Ожидает подключения"};
let live=null, clock=null, transition=null;
const countries=[
{code:"fr",country:"Франция",flag:"🇫🇷",options:["Франция","Италия","Нидерланды","Россия"]},
{code:"jp",country:"Япония",flag:"🇯🇵",options:["Китай","Япония","Южная Корея","Вьетнам"]},
{code:"br",country:"Бразилия",flag:"🇧🇷",options:["Аргентина","Мексика","Бразилия","Колумбия"]},
{code:"ua",country:"Украина",flag:"🇺🇦",options:["Швеция","Украина","Польша","Румыния"]},
{code:"ca",country:"Канада",flag:"🇨🇦",options:["США","Австралия","Канада","Великобритания"]},
{code:"it",country:"Италия",flag:"🇮🇹",options:["Италия","Ирландия","Венгрия","Болгария"]},
{code:"es",country:"Испания",flag:"🇪🇸",options:["Португалия","Испания","Франция","Мальта"]},
{code:"gr",country:"Греция",flag:"🇬🇷",options:["Греция","Финляндия","Израиль","Аргентина"]},
{code:"tr",country:"Турция",flag:"🇹🇷",options:["Тунис","Турция","Марокко","Алжир"]},
{code:"de",country:"Германия",flag:"🇩🇪",options:["Бельгия","Германия","Австрия","Швейцария"]},
{code:"gb",country:"Великобритания",flag:"🇬🇧",options:["Норвегия","Исландия","Великобритания","Дания"]},
{code:"kr",country:"Южная Корея",flag:"🇰🇷",options:["Япония","Китай","Южная Корея","Таиланд"]},
{code:"au",country:"Австралия",flag:"🇦🇺",options:["Австралия","Новая Зеландия","Канада","США"]},
{code:"eg",country:"Египет",flag:"🇪🇬",options:["Египет","Ирак","Сирия","Йемен"]},
{code:"in",country:"Индия",flag:"🇮🇳",options:["Индия","Пакистан","Бангладеш","Непал"]},
{code:"nl",country:"Нидерланды",flag:"🇳🇱",options:["Люксембург","Россия","Нидерланды","Франция"]},
{code:"pl",country:"Польша",flag:"🇵🇱",options:["Польша","Австрия","Монако","Чехия"]},
{code:"mx",country:"Мексика",flag:"🇲🇽",options:["Мексика","Перу","Чили","Эквадор"]},
{code:"no",country:"Норвегия",flag:"🇳🇴",options:["Норвегия","Дания","Исландия","Швеция"]},
{code:"ch",country:"Швейцария",flag:"🇨🇭",options:["Швейцария","Австрия","Германия","Лихтенштейн"]}
];
const norm=s=>String(s||"").toLowerCase().replace(/[ё]/g,"е").replace(/[^a-zа-я0-9]/gi,"").trim();
function emit(){io.emit("state",{...state,correctUsers:state.correctUsers.slice(-30)});}
function stopClock(){if(clock)clearInterval(clock);clock=null;}
function endRound(){stopClock();state.roundActive=false;state.remaining=0;state.status="Раунд завершён";io.emit("round-result",{correct:state.question.country,correctCount:state.correctUsers.length,correctUsers:state.correctUsers});emit();transition=setTimeout(nextRound,3000);}
function nextRound(){
clearTimeout(transition);stopClock();
let q=countries[Math.floor(Math.random()*countries.length)];
state.round++;state.question={...q,options:[...q.options].sort(()=>Math.random()-.5)};state.remaining=state.seconds;state.correctUsers=[];state.roundActive=true;state.paused=false;state.status="Игра идёт";
db.prepare("INSERT INTO rounds(country,started_at) VALUES(?,?)").run(q.country,new Date().toISOString());
emit();io.emit("round-start",state.question);
clock=setInterval(()=>{if(state.paused||!state.roundActive)return;state.remaining--;io.emit("tick",state.remaining);if(state.remaining<=0)endRound();},1000);
}
function processComment(comment){
if(!state.roundActive||state.paused||!state.question)return;
const text=norm(comment.text);
const options=state.question.options;
const match=options.find(o=>norm(o)===text);
if(!match)return;
const user=comment.user||{},id=String(user.uniqueId||user.userId||user.id||"anon-"+Math.random());
if(state.correctUsers.some(u=>u.id===id))return;
const right=match===state.question.country;
db.prepare(`INSERT INTO players(id,username,nickname,avatar,last_seen) VALUES(?,?,?,?,?)
ON CONFLICT(id) DO UPDATE SET username=excluded.username,nickname=excluded.nickname,avatar=excluded.avatar,last_seen=excluded.last_seen`)
.run(id,user.uniqueId||"",user.nickname||user.uniqueId||"Игрок",user.avatar?.urlList?.[0]||user.avatar?.url||"",new Date().toISOString());
db.prepare("INSERT INTO answers(round_id,player_id,answer,is_correct,created_at) VALUES(?,?,?,?,?)").run(state.round,id,match,right?1:0,new Date().toISOString());
if(right){
const player={id,nickname:user.nickname||user.uniqueId||"Игрок",username:user.uniqueId||"",avatar:user.avatar?.urlList?.[0]||user.avatar?.url||""};
state.correctUsers.push(player);db.prepare("UPDATE players SET correct=correct+1 WHERE id=?").run(id);
io.emit("correct-answer",{player,answer:match,count:state.correctUsers.length});emit();
}else io.emit("wrong-answer",{nickname:user.nickname||user.uniqueId||"Игрок",answer:match});
}
app.get("/api/state",(req,res)=>res.json(state));
app.get("/api/players",(req,res)=>res.json(db.prepare("SELECT * FROM players ORDER BY correct DESC LIMIT 100").all()));
app.post("/api/connect",async(req,res)=>{
const username=String(req.body.username||"").replace(/^@/,"").trim();
if(!username)return res.status(400).json({error:"Укажи TikTok @username"});
try{if(live)await live.disconnect();live=new TikTokLiveConnection(username);live.on(WebcastEvent.CHAT,e=>processComment({text:e.comment,user:e.user}));live.on("disconnected",()=>{state.connected=false;state.status="TikTok отключён";emit();});await live.connect();state.connected=true;state.liveUser=username;state.status="TikTok LIVE подключён";emit();res.json({ok:true,message:"Подключено к публичному LIVE @"+username});}
catch(e){state.connected=false;state.status="Не удалось подключиться";emit();res.status(502).json({error:"Коннектор не смог подключиться. Убедись, что аккаунт сейчас ведёт LIVE. "+e.message});}
});
app.post("/api/disconnect",async(req,res)=>{try{if(live)await live.disconnect();}catch{}live=null;state.connected=false;state.status="Отключено";emit();res.json({ok:true});});
app.post("/api/start", (req,res)=>{state.seconds=Math.max(5,Math.min(60,Number(req.body.seconds)||15));nextRound();res.json({ok:true});});
app.post("/api/next",(req,res)=>{nextRound();res.json({ok:true});});
app.post("/api/pause",(req,res)=>{state.paused=!state.paused;state.status=state.paused?"Пауза":"Игра идёт";emit();res.json({paused:state.paused});});
app.post("/api/stop",(req,res)=>{stopClock();clearTimeout(transition);state.roundActive=false;state.status="Игра остановлена";emit();res.json({ok:true});});
app.get("/api/stats",(req,res)=>res.json({players:db.prepare("SELECT COUNT(*) n FROM players").get().n,rounds:db.prepare("SELECT COUNT(*) n FROM rounds").get().n,top:db.prepare("SELECT nickname,correct FROM players ORDER BY correct DESC LIMIT 20").all()}));
const port=process.env.PORT||3000;server.listen(port,"0.0.0.0",()=>console.log(`FlagGuess LIVE listening on ${port}`));