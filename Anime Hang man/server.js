const http=require('http'),fs=require('fs'),path=require('path');
const {WebSocketServer}=require('ws');
const srv=http.createServer((q,r)=>{
  if(q.url==='/titles'){r.writeHead(200,{'Content-Type':'application/json','Cache-Control':'no-store'});return r.end(JSON.stringify(titles()))}
  const f=[path.join(__dirname,'index.html'),path.join(__dirname,'public','index.html')].find(fs.existsSync);
  if(!f){console.error('index.html not found in',__dirname,fs.readdirSync(__dirname));r.writeHead(500);return r.end('index.html not found')}
  r.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});fs.createReadStream(f).pipe(r);
});
const wss=new WebSocketServer({server:srv});
const rooms=new Map(),cache=new Map();
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
const norm=s=>(s||'').toLowerCase().normalize('NFKD').replace(/[^\p{L}\p{N}]/gu,'');
const mask=(t,L)=>{ // เปิดชื่อทีละตัวอักษร (L ตัว) ไม่แสดงช่องที่เหลือ จึงไม่บอกความยาว
  if(!L)return '';const al=c=>/[\p{L}\p{N}]/u.test(c);let c=0,o='';for(const ch of t){if(al(ch)&&c++>=L)break;o+=ch}return o.trimEnd()};

const Q='query($p:Int){Page(page:$p,perPage:50){media(type:ANIME,sort:POPULARITY_DESC,isAdult:false){title{romaji english native}synonyms seasonYear genres source format studios(isMain:true){nodes{name}}coverImage{extraLarge large}}}}';
async function page(p){
  if(cache.has(p))return cache.get(p);
  for(let i=0;i<4;i++){
    await sleep(700);
    const r=await fetch('https://graphql.anilist.co',{method:'POST',headers:{'Content-Type':'application/json',Accept:'application/json'},body:JSON.stringify({query:Q,variables:{p}})});
    if(r.ok){const d=(await r.json()).data.Page.media;cache.set(p,d);return d}
    console.error('AniList API',r.status,(await r.text()).slice(0,300));
    await sleep(r.status===429?Math.min(20,+r.headers.get('retry-after')||5)*1000:1500);
  }
  throw new Error('AniList API failed');
}
const nice=s=>String(s).toLowerCase().replace(/_/g,' ').replace(/^./,c=>c.toUpperCase());
const TYPE={TV:'TV',TV_SHORT:'TV Short',MOVIE:'Movie',SPECIAL:'Special',OVA:'OVA',ONA:'ONA',MUSIC:'Music'};
function toAnime(a){
  const t=a.title||{};
  const title=t.english||t.romaji||t.native;
  const names=[t.romaji,t.english,t.native,...(a.synonyms||[])].map(norm).filter(Boolean);
  const img=a.coverImage&&(a.coverImage.extraLarge||a.coverImage.large);
  // เรียงจากยาก -> ง่าย
  const steps=[];
  if(a.seasonYear)steps.push({k:'year',v:a.seasonYear});
  (a.genres||[]).forEach(g=>steps.push({k:'genre',v:g}));
  if(a.source&&a.source!=='OTHER')steps.push({k:'source',v:nice(a.source)});
  if(a.format)steps.push({k:'type',v:TYPE[a.format]||nice(a.format)});
  const st=a.studios&&a.studios.nodes||[];
  if(st.length)steps.push({k:'studio',v:st.map(x=>x.name).join(', ')});
  if(img)[24,14,7,0].forEach(b=>steps.push({k:'img',v:img,b}));
  const n=[...title].filter(c=>/[\p{L}\p{N}]/u.test(c)).length;
  return {title,names,img,steps,cap:Math.min(10,Math.max(1,n-1))}; // เปิดตัวอักษรได้สูงสุด 10 ตัว (หรือความยาว-1)
}

function titles(){const o=[];for(let p=1;p<=20;p++)for(const a of cache.get(p)||[]){const t=a.title||{},d=t.english||t.romaji;if(d)o.push(t.english&&t.romaji&&t.english!==t.romaji?[d,t.romaji]:[d])}return o}
async function warm(){for(let p=1;p<=20;p++){try{await page(p)}catch(e){console.error('warm failed page',p)}}}
const rid=()=>require('crypto').randomBytes(8).toString('hex');
function toLobby(r){clearInterval(r.tick);clearTimeout(r.to);r.phase='lobby';r.cur=null;r.list=[];r.feed=[];r.winner=null;r.err='';send(r)}
function drop(r,id){
  r.players.delete(id);
  if(!r.players.size){clearInterval(r.tick);clearTimeout(r.to);rooms.delete(r.code);return}
  if(r.hostId===id)r.hostId=([...r.players.values()].find(x=>x.ws)||r.players.values().next().value).id;
  send(r);
}
function send(r){
  const c=r.cur,show=r.phase==='reveal';
  const m=JSON.stringify({t:'state',code:r.code,hostId:r.hostId,s:r.s,phase:r.phase,round:r.round,total:r.list.length,
    now:Date.now(),endsAt:r.endsAt,dl:r.dl,st:r.t0,backAt:r.backAt,err:r.err,winner:r.winner,gain:r.gain,
    players:[...r.players.values()].map(p=>({id:p.id,name:p.name,score:p.score,off:!p.ws})).sort((a,b)=>b.score-a.score),
    clues:r.phase==='play'||show?c.steps.slice(0,r.step+1):[],mask:c&&(r.phase==='play'||show)?mask(c.title,Math.min(c.cap,Math.max(0,r.step+1-c.steps.length))):'',
    ans:show?{title:c.title,img:c.img}:null,feed:r.feed.slice(-30)});
  r.players.forEach(p=>p.ws&&p.ws.readyState===1&&p.ws.send(m));
}
async function start(r){
  r.phase='loading';r.err='';send(r);
  try{
    const ranks=Array.from({length:r.s.top},(_,i)=>i+1).sort(()=>Math.random()-.5).slice(0,r.s.rounds);
    const list=[];
    for(const rk of ranks){const d=await page(Math.ceil(rk/50));const a=d[(rk-1)%50];if(a)list.push(toAnime(a))}
    r.list=list;
  }catch(e){console.error(e);r.phase='lobby';r.err='โหลดข้อมูลจาก AniList ไม่สำเร็จ ลองกดเริ่มใหม่อีกครั้ง';return rooms.has(r.code)&&send(r)}
  if(!rooms.has(r.code))return;
  r.players.forEach(p=>p.score=0);r.round=0;next(r);
}
function next(r){
  if(r.round>=r.list.length){r.phase='over';r.backAt=Date.now()+5000;r.to=setTimeout(()=>toLobby(r),5000);return send(r)}
  r.cur=r.list[r.round++];r.step=0;r.phase='play';r.winner=null;r.feed=[];
  r.iv=r.s.every*1000;r.t0=Date.now();r.dl=r.t0+r.s.time*1000;
  r.endsAt=r.t0+Math.max(r.s.time*1000,(r.cur.steps.length+r.cur.cap)*r.iv); // หมดเวลาแล้วยังเปิด clue ต่อจนครบ
  r.tick=setInterval(()=>{
    const n=Date.now();if(n>=r.endsAt)return end(r,null,0);
    const st=Math.min(r.cur.steps.length+r.cur.cap-1,Math.floor((n-r.t0)/r.iv));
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
    if(m.t==='resume'){
      if(r)return;
      const rr=rooms.get(String(m.code||'')),pp=rr&&rr.players.get(String(m.id||''));
      if(!pp||pp.tok!==m.tok)return ws.send(JSON.stringify({t:'error',gone:1,msg:'ห้องเดิมถูกปิดไปแล้ว กรุณาสร้างหรือเข้าห้องใหม่'}));
      clearTimeout(pp.to);if(pp.ws&&pp.ws!==ws){pp.ws.room=null;pp.ws.close()}
      pp.ws=ws;ws.room=rr;ws.pid=pp.id;ws.send(JSON.stringify({t:'you',id:pp.id,tok:pp.tok,code:rr.code}));return send(rr);
    }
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
      }
      let q=[...r.players.values()].find(x=>!x.ws&&x.name===name); // ใช้ชื่อเดิมเข้าห้องซ้ำ = รับที่นั่งเดิมคืน
      if(q){clearTimeout(q.to);q.ws=ws;q.tok=rid()}else{q={id:rid(),name,score:0,ws,tok:rid()};r.players.set(q.id,q)}
      if(!r.hostId)r.hostId=q.id;
      ws.room=r;ws.pid=q.id;ws.send(JSON.stringify({t:'you',id:q.id,tok:q.tok,code:r.code}));return send(r);
    }
    const p=r&&r.players.get(ws.pid);if(!p)return;
    const host=r.hostId===p.id;
    if(m.t==='leave'){ws.room=null;drop(r,p.id)}
    else if(m.t==='settings'&&host&&r.phase==='lobby'){
      const c=(v,a,b,d)=>Math.min(b,Math.max(a,+v||d)),s=m.s||{};
      r.s={time:c(s.time,15,300,60),every:c(s.every,2,60,8),rounds:c(s.rounds,1,30,10),top:[100,300,500,1000].includes(+s.top)?+s.top:300};
      send(r);
    }else if(m.t==='start'&&host&&r.phase==='lobby')start(r);
    else if((m.t==='again'||m.t==='abort')&&host&&r.phase!=='lobby'&&r.phase!=='loading')toLobby(r);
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
    const r=ws.room,p=r&&r.players.get(ws.pid);if(!p||p.ws!==ws)return;
    p.ws=null;p.to=setTimeout(()=>drop(r,p.id),120000);send(r);
  });
});
srv.listen(process.env.PORT||3000,()=>console.log('http://localhost:'+(process.env.PORT||3000)));
warm();setInterval(warm,120000);
