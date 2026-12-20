const http=require('http'),fs=require('fs'),path=require('path');
const {WebSocketServer}=require('ws');
const srv=http.createServer((q,r)=>{
  const f=[path.join(__dirname,'index.html'),path.join(__dirname,'public','index.html')].find(fs.existsSync);
  if(!f){console.error('index.html not found in',__dirname,fs.readdirSync(__dirname));r.writeHead(500);return r.end('index.html not found')}
  r.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});fs.createReadStream(f).pipe(r);
});
const wss=new WebSocketServer({server:srv});
const rooms=new Map(),cache=new Map();
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
const norm=s=>(s||'').toLowerCase().normalize('NFKD').replace(/[^\p{L}\p{N}]/gu,'');
const mask=t=>{let f=0;return [...t].map(c=>/[\p{L}\p{N}]/u.test(c)?(f++?'_':c):c).join('')};

async function page(p){
  if(cache.has(p))return cache.get(p);
  for(let i=0;i<4;i++){
    await sleep(450);
    const r=await fetch(`https://api.jikan.moe/v4/top/anime?page=${p}&limit=25`);
    if(r.ok){const d=(await r.json()).data;cache.set(p,d);return d}
    await sleep(1200);
  }
  throw new Error('jikan');
}
function toAnime(a){
  const title=a.title_english||a.title;
  const names=[a.title,a.title_english,a.title_japanese,...(a.titles||[]).map(x=>x.title)].map(norm).filter(Boolean);
  const year=a.year||(a.aired&&a.aired.prop&&a.aired.prop.from.year);
  const img=a.images.jpg.large_image_url||a.images.jpg.image_url;
  // เรียงจากยาก -> ง่าย
  const steps=[{k:'letter'}];
  if(year)steps.push({k:'year',v:year});
  (a.genres||[]).forEach(g=>steps.push({k:'genre',v:g.name}));
  if(a.source&&a.source!=='Unknown')steps.push({k:'source',v:a.source});
  if(a.type)steps.push({k:'type',v:a.type});
  if(a.studios&&a.studios.length)steps.push({k:'studio',v:a.studios.map(s=>s.name).join(', ')});
  [24,14,7,0].forEach(b=>steps.push({k:'img',v:img,b}));
  return {title,names,img,steps};
}

function send(r){
  const c=r.cur,show=r.phase==='reveal';
  const m=JSON.stringify({t:'state',code:r.code,hostId:r.hostId,s:r.s,phase:r.phase,round:r.round,total:r.list.length,
    now:Date.now(),endsAt:r.endsAt,err:r.err,winner:r.winner,gain:r.gain,
    players:[...r.players.values()].map(p=>({id:p.id,name:p.name,score:p.score})).sort((a,b)=>b.score-a.score),
    clues:r.phase==='play'||show?c.steps.slice(0,r.step+1):[],mask:c&&(r.phase==='play'||show)?mask(c.title):'',
    ans:show?{title:c.title,img:c.img}:null,feed:r.feed.slice(-30)});
  r.players.forEach(p=>p.ws.readyState===1&&p.ws.send(m));
}
async function start(r){
  r.phase='loading';r.err='';send(r);
  try{
    const ranks=Array.from({length:r.s.top},(_,i)=>i+1).sort(()=>Math.random()-.5).slice(0,r.s.rounds);
    const list=[];
    for(const rk of ranks){const d=await page(Math.ceil(rk/25));const a=d[(rk-1)%25];if(a)list.push(toAnime(a))}
    r.list=list;
  }catch(e){r.phase='lobby';r.err='โหลดข้อมูลจาก Jikan ไม่สำเร็จ ลองกดเริ่มใหม่อีกครั้ง';return rooms.has(r.code)&&send(r)}
  if(!rooms.has(r.code))return;
  r.players.forEach(p=>p.score=0);r.round=0;next(r);
}
function next(r){
  if(r.round>=r.list.length){r.phase='over';return send(r)}
  r.cur=r.list[r.round++];r.step=0;r.phase='play';r.winner=null;r.feed=[];
  r.iv=Math.min(r.s.every,r.s.time/r.cur.steps.length)*1000; // ให้ clue เปิดครบก่อนหมดเวลา
  r.t0=Date.now();r.endsAt=r.t0+r.s.time*1000;
  r.tick=setInterval(()=>{
    const n=Date.now();if(n>=r.endsAt)return end(r,null,0);
    const st=Math.min(r.cur.steps.length-1,Math.floor((n-r.t0)/r.iv));
    if(st!==r.step){r.step=st;send(r)}
  },300);
  send(r);
}
function end(r,w,g){
  clearInterval(r.tick);r.phase='reveal';r.winner=w;r.gain=g;send(r);
  r.to=setTimeout(()=>next(r),6000);
}

wss.on('connection',ws=>{
  const err=msg=>ws.send(JSON.stringify({t:'error',msg}));
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw)}catch{return}
    let r=ws.room;
    if(m.t==='create'||m.t==='join'){
      if(r)return;
      const name=String(m.name||'').trim().slice(0,16)||'Player'+(Math.random()*100|0);
      if(m.t==='create'){
        let code;do code=Array.from({length:4},()=>'ABCDEFGHJKLMNPQRSTUVWXYZ'[Math.random()*24|0]).join('');while(rooms.has(code));
        r={code,players:new Map(),s:{time:60,every:8,rounds:10,top:300},phase:'lobby',feed:[],round:0,list:[],step:0};
        rooms.set(code,r);
      }else{
        r=rooms.get(String(m.code||'').trim().toUpperCase());
        if(!r)return err('ไม่พบห้องนี้');
        if(r.phase!=='lobby')return err('เกมในห้องนี้เริ่มไปแล้ว');
      }
      const id=Math.random().toString(36).slice(2,9);
      r.players.set(id,{id,name,score:0,ws});if(!r.hostId)r.hostId=id;
      ws.room=r;ws.pid=id;ws.send(JSON.stringify({t:'you',id}));return send(r);
    }
    const p=r&&r.players.get(ws.pid);if(!p)return;
    const host=r.hostId===p.id;
    if(m.t==='settings'&&host&&r.phase==='lobby'){
      const c=(v,a,b,d)=>Math.min(b,Math.max(a,+v||d)),s=m.s||{};
      r.s={time:c(s.time,15,300,60),every:c(s.every,2,60,8),rounds:c(s.rounds,1,30,10),top:[100,300,500,1000].includes(+s.top)?+s.top:300};
      send(r);
    }else if(m.t==='start'&&host&&r.phase==='lobby')start(r);
    else if(m.t==='again'&&host&&r.phase==='over'){r.phase='lobby';send(r)}
    else if(m.t==='guess'&&r.phase==='play'){
      const text=String(m.text||'').slice(0,60),g=norm(text);if(!g)return;
      if(r.cur.names.includes(g)){
        const gain=Math.max(20,100-8*r.step);p.score+=gain;
        r.feed.push({n:p.name,ok:1});return end(r,p.name,gain);
      }
      r.feed.push({n:p.name,x:text});send(r);
    }
  });
  ws.on('close',()=>{
    const r=ws.room;if(!r)return;r.players.delete(ws.pid);
    if(!r.players.size){clearInterval(r.tick);clearTimeout(r.to);rooms.delete(r.code);return}
    if(r.hostId===ws.pid)r.hostId=r.players.keys().next().value;
    send(r);
  });
});
srv.listen(process.env.PORT||3000,()=>console.log('http://localhost:'+(process.env.PORT||3000)));
