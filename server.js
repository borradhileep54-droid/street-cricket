// STREET CRICKET LIVE - zero-dependency backend (REST + Server-Sent Events + JSON persistence)
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const PORT=process.env.PORT||3000,DB=path.join(__dirname,'data.json');
let db={};try{db=JSON.parse(fs.readFileSync(DB,'utf8'))}catch{}
const save=()=>{try{fs.writeFileSync(DB,JSON.stringify(db))}catch{}cloudSave()};
// ---- Permanent cloud storage (Upstash Redis REST). Without it, data lives only in local files ----
const clean=v=>String(v||'').trim().replace(/^[A-Z_]{6,}\s*=\s*/,'').replace(/^Bearer\s+/i,'').replace(/^["']+|["']+$/g,'').trim(); // forgives pasted quotes, spaces, KEY= prefixes
const UP0=clean(process.env.UPSTASH_REDIS_REST_URL),UP=(/^https?:\/\//.test(UP0)?UP0:UP0?'https://'+UP0:'').replace(/\/+$/,''),UT=clean(process.env.UPSTASH_REDIS_REST_TOKEN),cloud=!!(UP&&UT);
let timer=null,snap={},snapMeta='',ready=false,cloudErr='';
async function rc(cmds){const r=await fetch(UP+'/pipeline',{method:'POST',headers:{Authorization:'Bearer '+UT,'Content-Type':'application/json'},body:JSON.stringify(cmds)});
 if(!r.ok)throw new Error('HTTP '+r.status);const a=await r.json(),bad=a.find(x=>x.error);if(bad)throw new Error(bad.error);return a.map(x=>x.result)}
function cloudSave(){if(!cloud||!ready||timer)return;timer=setTimeout(flush,400)}
async function flush(){timer=null;const cmds=[];
 for(const[k,m]of Object.entries(db)){const j=JSON.stringify(m);if(snap[k]!==j){cmds.push(['HSET','scl:matches',k,j]);snap[k]=j}}
 for(const k of Object.keys(snap))if(!db[k]){cmds.push(['HDEL','scl:matches',k]);delete snap[k]}
 const mj=JSON.stringify(meta);if(mj!==snapMeta){cmds.push(['SET','scl:meta',mj]);snapMeta=mj}
 if(cmds.length)try{await rc(cmds)}catch(e){console.log('Cloud save failed, will retry:',e.message);snap={};snapMeta='';timer=setTimeout(flush,5000)}}
async function cloudInit(){
 if(!cloud){console.log('Storage: LOCAL FILES ONLY - data can be lost when the server restarts');return}
 for(let i=1;;i++){try{const[mj,hm]=await rc([['GET','scl:meta'],['HGETALL','scl:matches']]);
   if(mj)meta=Object.assign({users:{},logins:[],tourneys:{}},JSON.parse(mj));
   const pairs=Array.isArray(hm)?hm:Object.entries(hm||{}).flat();
   if(pairs.length){db={};for(let k=0;k<pairs.length;k+=2){db[pairs[k]]=JSON.parse(pairs[k+1]);snap[pairs[k]]=pairs[k+1]}}
   if(mj)snapMeta=mj;break}
  catch(e){console.log(`Cloud load failed (${i}/3): ${e.message}`);
   if(/401|403/.test(e.message)){cloudErr='Cloud storage login was rejected ('+e.message+'). Re-copy the REST URL and REST TOKEN from Upstash into Render. Running WITHOUT permanent storage meanwhile.';
    console.log('Upstash rejected the URL/token. Starting in LOCAL-ONLY mode so the website stays up. '+cloudErr);return}if(/401|403/.test(e.message))console.log('Upstash rejected the URL/token. Copy the REST URL and REST TOKEN (not the Redis endpoint, not the read-only token) from the REST API section of your Upstash database.');if(i>=3){console.log('Exiting so the host restarts and retries.');process.exit(1)}await new Promise(r=>setTimeout(r,2000))}}
 if(process.env.SECRET)meta.secret=process.env.SECRET;meta.tourneys=meta.tourneys||{};
 ready=true;console.log(`Storage: CLOUD connected - ${Object.keys(db).length} matches loaded`);flush()}
const subs={};
// ---- Auth: admin from env (ADMIN_USER / ADMIN_PASS), viewers stored hashed in meta.json ----
const META=path.join(__dirname,'meta.json');let meta={users:{},secret:crypto.randomBytes(24).toString('hex')};
try{meta=Object.assign(meta,JSON.parse(fs.readFileSync(META,'utf8')))}catch{}
meta.tourneys=meta.tourneys||{};
if(process.env.SECRET)meta.secret=process.env.SECRET;
const saveMeta=()=>{try{fs.writeFileSync(META,JSON.stringify(meta))}catch{}cloudSave()};saveMeta();
const ADMIN_USER=process.env.ADMIN_USER||'admin',ADMIN_PASS=process.env.ADMIN_PASS||'admin123';
const h256=x=>crypto.createHash('sha256').update(String(x)).digest();
const eq=(a,b)=>crypto.timingSafeEqual(h256(a),h256(b));
const hash=(p,salt)=>crypto.scryptSync(p,salt,32).toString('hex');
const sign=d=>crypto.createHmac('sha256',meta.secret).update(d).digest('hex');
const mk=(u,role)=>{const d=Buffer.from(JSON.stringify({u,role,e:Date.now()+30*864e5})).toString('base64url');return d+'.'+sign(d)};
const who=req=>{let tk=(req.headers.authorization||'').replace('Bearer ','');if(!tk){try{tk=new URL(req.url,'http://x').searchParams.get('t')||''}catch{}}const[d,sg]=tk.split('.');if(!d||!sg||!eq(sign(d),sg))return null;
 try{const o=JSON.parse(Buffer.from(d,'base64url'));return o.e>Date.now()?o:null}catch{return null}};
const isAdmin=req=>{const w=who(req);return !!w&&w.role==='admin'};

// ---- Scoring engine: state is derived by replaying the event log (makes undo trivial & safe) ----
function inn(m,i){
 const I=m.innings[i],squad=m.teams[I.bat].players,maxW=Math.max(1,squad.length-1);
 const S={team:I.bat,runs:0,wkts:0,balls:0,extras:0,batters:{},bowlers:{},order:[],striker:null,nonStriker:null,bowler:null,prev:null,over:[],log:[],opened:false,maxW};
 const B=n=>S.batters[n]||(S.order.push(n),S.batters[n]={r:0,b:0,f:0,s:0,out:false,how:''});
 const W=n=>S.bowlers[n]||(S.bowlers[n]={b:0,r:0,w:0,m:0,or:0});
 let slot=null;
 for(const e of I.events){
  if(e.t==='open'){S.opened=true;S.striker=e.s;S.nonStriker=e.n;B(e.s);B(e.n)}
  else if(e.t==='bowler'){S.bowler=e.name;W(e.name).or=0;S.over=[]}
  else if(e.t==='bat'){B(e.name);if(slot==='s')S.striker=e.name;else S.nonStriker=e.name;slot=null}
  else if(e.t==='ball'){
   const k=e.k,rn=+e.runs||0,legal=k!=='wd'&&k!=='nb',tot=rn+(legal?0:1);
   const st=B(S.striker),bn=S.bowler,bw=W(bn),sn=S.striker;
   S.runs+=tot;S.extras+=k==='wd'?tot:k==='nb'?1:(k==='bye'||k==='lb')?rn:0;
   if(k!=='wd')st.b++;
   if(k==='run'||k==='nb'||k==='wkt'){st.r+=rn;if(rn===4)st.f++;if(rn===6)st.s++}
   if(k!=='bye'&&k!=='lb'){bw.r+=tot;bw.or+=tot}
   if(legal){S.balls++;bw.b++}
   const lb=legal?`${(S.balls-1)/6|0}.${(S.balls-1)%6+1}`:`${S.balls/6|0}.${S.balls%6}`;
   const tag=k==='run'?String(rn):k==='wd'?'Wd'+(rn?'+'+rn:''):k==='nb'?'Nb'+(rn?'+'+rn:''):k==='bye'?rn+'B':k==='lb'?rn+'Lb':'W';
   const pl=rn+' run'+(rn>1?'s':'');
   const desc=k==='run'?(rn===0?'no run':rn===4?'FOUR!':rn===6?'SIX!':pl):k==='wd'?'wide'+(rn?' + '+pl:''):k==='nb'?'no ball'+(rn?' + '+pl:''):k==='bye'?'bye, '+pl:k==='lb'?'leg bye, '+pl:'OUT! '+e.how;
   if(k==='wkt'){
    S.wkts++;const o=e.out==='n'?S.nonStriker:S.striker;B(o).out=true;B(o).how=e.how+(e.how==='Run Out'?'':' b '+bn);
    if(!/Run Out|Retired/.test(e.how))bw.w++;
    if(o===S.striker){S.striker=null;slot='s'}else{S.nonStriker=null;slot='n'}
   }else if(rn%2){[S.striker,S.nonStriker]=[S.nonStriker,S.striker]}
   S.over.push(tag);S.log.unshift({o:lb,tag,txt:`${bn} to ${sn}, ${desc}`});
   if(legal&&S.balls%6===0){ // end of over: swap ends, maiden check, need new bowler
    [S.striker,S.nonStriker]=[S.nonStriker,S.striker];if(slot)slot=slot==='s'?'n':'s';
    if(bw.or===0)bw.m++;S.prev=bn;S.bowler=null;
   }
  }
 }
 S.target=i>0?inn(m,0).runs+1:null;
 S.done=S.wkts>=maxW||S.balls>=m.overs*6||(S.target!=null&&S.runs>=S.target);
 S.slot=slot;S.needs=!S.opened?'open':S.done?'done':slot?'bat':!S.bowler?'bowler':'ball';
 return S;
}
function view(m){
 const inns=m.innings.map((_,i)=>inn(m,i)),last=inns[inns.length-1];
 const state=m.cancelled?'cancelled':!inns[0].opened?'upcoming':inns.length===2&&last.done?'completed':inns.length===1&&last.done?'break':'live';
 let result=null;
 if(state==='completed'){const a=inns[0],b=inns[1],tn=x=>m.teams[x.team].name,pl=(n,u)=>n+' '+u+(n>1?'s':'');
  if(b.runs>=b.target)result=`${tn(b)} won by ${pl(b.maxW-b.wkts,'wicket')}`;
  else if(b.runs<a.runs)result=`${tn(a)} won by ${pl(a.runs-b.runs,'run')}`;else result='Match tied';}
 return{slug:m.slug,tid:m.tid||null,teams:m.teams,overs:m.overs,location:m.location,organizer:m.organizer,toss:m.toss,state,inns,result,potm:m.potm||null,awards:state==='completed'?awards(m,inns):null,views:m.views||0,created:m.created,seq:m.seq};
}
const summary=m=>{const v=view(m);return{slug:v.slug,tid:v.tid,views:v.views,state:v.state,toss:v.toss?{w:v.teams[v.toss.winner].name,d:v.toss.decision}:null,overs:v.overs,location:v.location,result:v.result,created:v.created,
 teams:{A:{name:v.teams.A.name,color:v.teams.A.color},B:{name:v.teams.B.name,color:v.teams.B.color}},inns:v.inns.map(s=>({team:s.team,runs:s.runs,wkts:s.wkts,balls:s.balls}))}};
const list=()=>Object.values(db).map(summary).sort((a,b)=>b.created-a.created);

// ---- Awards: best batter, best bowler, auto Man of the Match ----
function awards(m,inns){const P={};const g=(n,t)=>P[n]||(P[n]={n,team:t,r:0,b:0,f:0,s:0,w:0,rc:0,mdn:0,ob:0});
 inns.forEach(S=>{const bt=S.team==='A'?'B':'A';
  Object.entries(S.batters).forEach(([n,b])=>{const p=g(n,m.teams[S.team].name);p.r+=b.r;p.b+=b.b;p.f+=b.f;p.s+=b.s});
  Object.entries(S.bowlers).forEach(([n,b])=>{const p=g(n,m.teams[bt].name);p.w+=b.w;p.rc+=b.r;p.mdn+=b.m;p.ob+=b.b})});
 const L=Object.values(P);if(!L.length)return null;const pts=p=>p.r+p.f+2*p.s+25*p.w+10*p.mdn;
 return{mom:L.slice().sort((a,b)=>pts(b)-pts(a))[0],bat:L.filter(p=>p.b).sort((a,b)=>b.r-a.r||a.b-b.b)[0]||null,bowl:L.filter(p=>p.ob).sort((a,b)=>b.w-a.w||a.rc-b.rc)[0]||null}}
// ---- Career player stats aggregated across all matches ----
function stats(tid){const P={};
 const g=n=>P[n.toLowerCase()]||(P[n.toLowerCase()]={name:n,team:'',m:0,inn:0,r:0,b:0,f:0,s:0,hs:0,out:0,ob:0,or:0,w:0,mdn:0});
 for(const m of Object.values(db)){if(m.cancelled||(tid&&m.tid!==tid))continue;const v=view(m);if(!v.inns[0].opened)continue;const seen=new Set();
  v.inns.forEach(S=>{
   Object.entries(S.batters).forEach(([n,b])=>{const p=g(n);p.team=m.teams[S.team].name;seen.add(n);
    if(b.b>0||b.out){p.inn++;p.r+=b.r;p.b+=b.b;p.f+=b.f;p.s+=b.s;p.hs=Math.max(p.hs,b.r);if(b.out)p.out++}});
   Object.entries(S.bowlers).forEach(([n,b])=>{const p=g(n);seen.add(n);p.ob+=b.b;p.or+=b.r;p.w+=b.w;p.mdn+=b.m})});
  seen.forEach(n=>g(n).m++)}
 return Object.values(P)}
const statsOK=req=>process.env.STATS_PUBLIC==='true'||isAdmin(req);
const pres=new Map(),seenV=new Set();
const online=()=>{const c=Date.now()-45000;for(const[k,v]of pres)if(v.t<c)pres.delete(k);return[...pres.values()]};
function profile(name){const nm=name.toLowerCase(),log=[];
 for(const m of Object.values(db)){if(m.cancelled)continue;const v=view(m);
  v.inns.forEach(S=>{const b=Object.entries(S.batters).find(([n])=>n.toLowerCase()===nm),w=Object.entries(S.bowlers).find(([n])=>n.toLowerCase()===nm);
   if(b||w)log.push({slug:m.slug,date:m.created,vs:m.teams[b?(S.team==='A'?'B':'A'):S.team].name,bat:b?b[1]:null,bowl:w?w[1]:null})})}
 const c=stats().find(p=>p.name.toLowerCase()===nm);
 return(log.length||c)?{name:c?c.name:name,career:c||null,log:log.sort((a,b)=>b.date-a.date)}:null}
function tstats(t){const ms=Object.values(db).filter(m=>m.tid===t.id&&!m.cancelled).map(m=>[m,view(m)]).filter(([,v])=>v.inns[0].opened);
 let runs=0,wk=0,f=0,s6=0,hi=null;
 ms.forEach(([m,v])=>v.inns.forEach(S=>{runs+=S.runs;wk+=S.wkts;Object.values(S.batters).forEach(b=>{f+=b.f;s6+=b.s});if(!hi||S.runs>hi.runs)hi={team:m.teams[S.team].name,runs:S.runs,wkts:S.wkts}}));
 return{players:stats(t.id),totals:{matches:ms.length,completed:ms.filter(([,v])=>v.state==='completed').length,runs,wkts:wk,fours:f,sixes:s6,highest:hi}}}
// ---- Tournaments: points table (win 2, tie 1) with net run rate ----
const tsum=t=>({id:t.id,name:t.name,overs:t.overs,location:t.location,teams:t.teams.map(x=>({name:x.name,color:x.color})),matches:Object.values(db).filter(m=>m.tid===t.id).length});
function table(t){const R={};t.teams.forEach(x=>R[x.name]={name:x.name,color:x.color,p:0,w:0,l:0,t:0,pts:0,rf:0,bf:0,ra:0,ba:0});
 for(const m of Object.values(db).filter(m=>m.tid===t.id)){const v=view(m);if(v.state!=='completed')continue;
  const[a,b]=v.inns,A=R[m.teams[a.team].name],B=R[m.teams[b.team].name];if(!A||!B)continue;
  const fb=x=>x.wkts>=x.maxW?m.overs*6:x.balls; // all out counts as full quota
  A.p++;B.p++;A.rf+=a.runs;A.bf+=fb(a);A.ra+=b.runs;A.ba+=fb(b);B.rf+=b.runs;B.bf+=fb(b);B.ra+=a.runs;B.ba+=fb(a);
  if(b.runs>=b.target){B.w++;B.pts+=2;A.l++}else if(b.runs<a.runs){A.w++;A.pts+=2;B.l++}else{A.t++;B.t++;A.pts++;B.pts++}}
 return Object.values(R).map(r=>({name:r.name,color:r.color,p:r.p,w:r.w,l:r.l,t:r.t,pts:r.pts,nrr:(r.bf&&r.ba)?r.rf*6/r.bf-r.ra*6/r.ba:0})).sort((x,y)=>y.pts-x.pts||y.nrr-x.nrr)}
function apply(m,b){
 const n=m.innings.length-1,I=m.innings[n],S=inn(m,n),need=S.needs,sq=t=>m.teams[t].players;
 const bat=sq(S.team),bowl=sq(S.team==='A'?'B':'A');
 switch(b.type){
  case'toss':if(m.innings.length!==1||I.events.length||m.toss)throw'Toss already done';if(!['A','B'].includes(b.winner))throw'Pick the toss winner';
   {const d=b.decision==='bowl'?'bowl':'bat';m.toss={winner:b.winner,decision:d};I.bat=(d==='bat')===(b.winner==='A')?'A':'B'}break;
  case'open':if(!m.toss)throw'Do the toss first';if(need!=='open'||b.s===b.n||!bat.includes(b.s)||!bat.includes(b.n))throw'Invalid openers';I.events.push({t:'open',s:b.s,n:b.n});break;
  case'bowler':if(need!=='bowler'||!bowl.includes(b.name))throw'Bowler not allowed now';
   if(bowl.length>1&&b.name===S.prev)throw'Same bowler cannot bowl consecutive overs';I.events.push({t:'bowler',name:b.name});break;
  case'bat':if(need!=='bat'||!bat.includes(b.name)||S.batters[b.name])throw'Invalid batter';I.events.push({t:'bat',name:b.name});break;
  case'ball':if(need!=='ball')throw'Not ready for a delivery';
   if(!['run','wd','nb','bye','lb','wkt'].includes(b.k))throw'Bad delivery';
   const r=Math.max(0,Math.min(7,parseInt(b.runs)||0));
   I.events.push({t:'ball',k:b.k,runs:r,how:b.how||'Bowled',out:b.out==='n'?'n':'s'});break;
  case'undo':if(I.events.length)I.events.pop();else if(n>0)m.innings.pop();else throw'Nothing to undo';break;
  case'next':if(n!==0||!S.done)throw'Innings not finished';m.innings.push({bat:S.team==='A'?'B':'A',events:[]});break;
  case'potm':m.potm=String(b.name||'').slice(0,60);break;
  case'cancel':m.cancelled=!m.cancelled;break;
  case'edit':if(b.location!=null)m.location=String(b.location).slice(0,80);if(b.organizer!=null)m.organizer=String(b.organizer).slice(0,60);
   ['A','B'].forEach(t=>{if(b['name'+t])m.teams[t].name=String(b['name'+t]).slice(0,30);
    if(Array.isArray(b['players'+t])&&b['players'+t].length>=2&&!m.innings.some(x=>x.events.length))m.teams[t].players=b['players'+t].map(s=>String(s).trim().slice(0,30)).filter(Boolean)});break;
  default:throw'Unknown action';
 }
 m.seq++;
}
// ---- HTTP ----
const json=(res,c,o)=>{res.writeHead(c,{'Content-Type':'application/json'});res.end(JSON.stringify(o))};
const body=(req,lim=2e5)=>new Promise(r=>{let d='';req.on('data',c=>{d+=c;if(d.length>lim)req.destroy()});req.on('end',()=>{try{r(JSON.parse(d||'{}'))}catch{r({})}})});
function push(slug){const m=db[slug];
 if(m){const v=`data: ${JSON.stringify(view(m))}\n\n`;(subs[slug]||[]).forEach(r=>r.write(v))}
 const l=`data: ${JSON.stringify(list())}\n\n`;(subs['*']||[]).forEach(r=>r.write(l))}
function stream(req,res,k,first){
 res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache',Connection:'keep-alive'});
 res.write(`data: ${JSON.stringify(first)}\n\n`);(subs[k]=subs[k]||new Set()).add(res);req.on('close',()=>subs[k].delete(res));
}
setInterval(()=>Object.values(subs).forEach(s=>s.forEach(r=>r.write(': ping\n\n'))),25000);
const slugify=s=>s.toLowerCase().replace(/[^a-z0-9]+/g,'-').replace(/^-|-$/g,'').slice(0,60);

const handler=async(req,res)=>{
 const u=new URL(req.url,'http://x'),p=u.pathname.split('/').filter(Boolean);
 try{
  if(p[0]==='api'){
   // Scores, fixtures, tournaments and stats need a login. Only these stay public:
   if(!['login','register','me','config','ping'].includes(p[1])&&!who(req))return json(res,401,{error:'Please log in to view matches'});
   if(p[1]==='stream')return stream(req,res,'*',list());
   if(p[1]==='login'&&req.method==='POST'){const b=await body(req),u=String(b.username||'').trim().toLowerCase(),pw=String(b.password||'');
    const lg=role=>{meta.logins=meta.logins||[];meta.logins.unshift({u,role,t:Date.now()});meta.logins.length=Math.min(meta.logins.length,5000);saveMeta();return json(res,200,{token:mk(u,role),user:{name:u,role}})};
    const isA=eq(u,ADMIN_USER.toLowerCase())&&eq(pw,ADMIN_PASS);
    if(b.as==='admin')return isA?lg('admin'):json(res,401,{error:'Invalid admin credentials'});
    if(isA)return json(res,401,{error:'This is the admin account - use the Admin tab'});
    const x=meta.users[u];if(x&&eq(hash(pw,x.salt),x.hash))return lg('user');
    return json(res,401,{error:'Wrong username or password'})}
   if(p[1]==='register'&&req.method==='POST'){const b=await body(req),u=String(b.username||'').trim().toLowerCase(),pw=String(b.password||'');
    if(!/^[a-z0-9_]{3,20}$/.test(u))return json(res,400,{error:'Username: 3-20 letters, numbers or _'});
    if(pw.length<6)return json(res,400,{error:'Password must be at least 6 characters'});
    if(eq(u,ADMIN_USER.toLowerCase())||meta.users[u])return json(res,400,{error:'Username already taken'});
    const salt=crypto.randomBytes(8).toString('hex');meta.users[u]={salt,hash:hash(pw,salt),created:Date.now()};saveMeta();
    return json(res,201,{ok:true,message:'Account created. Please login.'})}
   if(p[1]==='me'){const w=who(req);return json(res,200,w?{name:w.u,role:w.role}:null)}
   if(p[1]==='users'){if(!isAdmin(req))return json(res,403,{error:'Admin only'});
    if(req.method==='POST'){const b=await body(req);delete meta.users[String(b.username||'')];saveMeta()}
    return json(res,200,Object.entries(meta.users).map(([n,x])=>({name:n,created:x.created})))}
   if(p[1]==='stats'){if(!statsOK(req))return json(res,403,{error:'Stats are available to admins'});return json(res,200,stats())}
   if(p[1]==='players'){if(!statsOK(req))return json(res,403,{error:'Stats are available to admins'});const r=profile(decodeURIComponent(p[2]||''));return r?json(res,200,r):json(res,404,{error:'Player not found'})}
   if(p[1]==='config')return json(res,200,{statsPublic:process.env.STATS_PUBLIC==='true',cloud:cloud&&ready,cloudError:cloudErr});
   if(p[1]==='backup'){if(!isAdmin(req))return json(res,403,{error:'Admin only'});const m2=Object.assign({},meta);delete m2.secret;
    res.writeHead(200,{'Content-Type':'application/json','Content-Disposition':'attachment; filename="scl-backup.json"'});return res.end(JSON.stringify({v:1,at:Date.now(),matches:db,meta:m2}))}
   if(p[1]==='restore'&&req.method==='POST'){if(!isAdmin(req))return json(res,403,{error:'Admin only'});const b=await body(req,8e6);
    if(!b||typeof b.matches!=='object'||!b.meta)return json(res,400,{error:'Not a valid backup file'});
    const secret=meta.secret;db=b.matches;meta=Object.assign({users:{},logins:[],tourneys:{}},b.meta,{secret});save();saveMeta();return json(res,200,{matches:Object.keys(db).length})}
   if(p[1]==='ping'&&req.method==='POST'){const b=await body(req),vid=String(b.vid||'').slice(0,40),pa=String(b.path||'/').slice(0,100);if(!vid)return json(res,400,{error:'vid'});
    const w=who(req),old=pres.get(vid);pres.set(vid,{name:w?w.u:null,role:w?w.role:'guest',path:pa,t:Date.now(),since:old&&old.path===pa?old.since:Date.now()});
    const on=online(),mm=pa.match(/^\/match\/([^\/]+)/),m=mm&&db[mm[1]];let views=0,watching=0;
    if(m&&w){const k=vid+'|'+m.slug;if(!seenV.has(k)){seenV.add(k);m.views=(m.views||0)+1;save()}views=m.views||0;watching=on.filter(x=>x.path===pa).length}
    return json(res,200,{views,watching,online:on.length})}
   if(p[1]==='activity'){if(!isAdmin(req))return json(res,403,{error:'Admin only'});
    return json(res,200,{online:online().map(x=>({name:x.name,role:x.role,path:x.path,since:x.since})),logins:(meta.logins||[]).slice(0,100),registered:Object.keys(meta.users).length})}
   if(p[1]==='tournaments'){
    if(!p[2]){
     if(req.method==='GET')return json(res,200,Object.values(meta.tourneys).map(tsum).reverse());
     if(req.method==='POST'){if(!isAdmin(req))return json(res,403,{error:'Only the admin can create tournaments'});
      const b=await body(req),name=String(b.name||'').trim().slice(0,60);if(!name)return json(res,400,{error:'Tournament name is required'});
      const tm=Array.isArray(b.teams)?b.teams.slice(0,16):[];if(tm.length<2)return json(res,400,{error:'Add at least 2 teams'});
      const teams=[],names=new Set();
      for(const x of tm){const n=String(x.name||'').trim().slice(0,30),pl=(x.players||[]).map(q=>String(q).trim().slice(0,30)).filter(Boolean);
       if(!n||pl.length<2)return json(res,400,{error:'Every team needs a name and at least 2 players'});
       if(names.has(n.toLowerCase()))return json(res,400,{error:'Team names must be different'});names.add(n.toLowerCase());
       teams.push({name:n,color:/^#[0-9a-f]{6}$/i.test(x.color)?x.color:'#39ff14',players:pl})}
      let id=slugify(name)||'tournament';if(meta.tourneys[id])id+='-'+crypto.randomBytes(2).toString('hex');
      meta.tourneys[id]={id,name,overs:[5,6,7,8,10,15,20].includes(+b.overs)?+b.overs:8,location:String(b.location||'Local Ground').slice(0,80),teams,created:Date.now()};
      saveMeta();return json(res,201,{id})}
    }
    const t=meta.tourneys[p[2]];if(!t)return json(res,404,{error:'Tournament not found'});
    if(p[3]==='teams'&&req.method==='POST'){if(!isAdmin(req))return json(res,403,{error:'Admin only'});const b=await body(req);
     if(p[4]==='remove'){const n=String(b.name||'');
      if(Object.values(db).some(m=>m.tid===t.id&&(m.teams.A.name===n||m.teams.B.name===n)))return json(res,400,{error:'This team already has matches, so it cannot be removed'});
      if(t.teams.length<=2)return json(res,400,{error:'A tournament needs at least 2 teams'});t.teams=t.teams.filter(x=>x.name!==n);saveMeta();return json(res,200,{ok:true})}
     const n=String(b.name||'').trim().slice(0,30),pl=(b.players||[]).map(q=>String(q).trim().slice(0,30)).filter(Boolean);
     if(!n||pl.length<2)return json(res,400,{error:'A team needs a name and at least 2 players'});
     if(t.teams.length>=16)return json(res,400,{error:'Maximum 16 teams'});
     if(t.teams.some(x=>x.name.toLowerCase()===n.toLowerCase()))return json(res,400,{error:'A team with this name already exists'});
     t.teams.push({name:n,color:/^#[0-9a-f]{6}$/i.test(b.color)?b.color:'#ff8a00',players:pl});saveMeta();return json(res,201,{ok:true,teams:t.teams.length})}
    if(p[3]==='fixtures'&&req.method==='POST'){if(!isAdmin(req))return json(res,403,{error:'Admin only'});
     const bd=await body(req);
     const ex=new Set(Object.values(db).filter(m=>m.tid===t.id).map(m=>[m.teams.A.name,m.teams.B.name].sort().join('|')));let n=0,last;
     for(let i=0;i<t.teams.length;i++)for(let j=i+1;j<t.teams.length;j++){const a=t.teams[i],b=t.teams[j];if(ex.has([a.name,b.name].sort().join('|'))||(bd.one&&n>=1))continue;
      let slug=slugify(`${t.id}-${a.name}-vs-${b.name}`);if(db[slug])slug+='-'+crypto.randomBytes(2).toString('hex');
      db[slug]={slug,key:'',tid:t.id,teams:{A:Object.assign({},a),B:Object.assign({},b)},overs:t.overs,location:t.location,organizer:t.name,toss:null,innings:[{bat:'A',events:[]}],seq:0,created:Date.now()+n};n++;last=slug}
     if(n){save();push(last)}return json(res,200,{created:n})}
    if(p[3]==='delete'&&req.method==='POST'){if(!isAdmin(req))return json(res,403,{error:'Admin only'});delete meta.tourneys[t.id];saveMeta();return json(res,200,{ok:true})}
    if(p[3]==='stats'){if(!statsOK(req))return json(res,403,{error:'Stats are available to admins'});return json(res,200,tstats(t))}
    return json(res,200,Object.assign({},t,{table:table(t),matches:Object.values(db).filter(m=>m.tid===t.id).map(summary).sort((a,b)=>a.created-b.created)}))}
   if(p[1]!=='matches')return json(res,404,{error:'Not found'});
   if(!p[2]){
    if(req.method==='GET')return json(res,200,list());
    if(req.method==='POST'){if(!isAdmin(req))return json(res,403,{error:'Only the admin can create matches'});const b=await body(req),T={};
     for(const t of['A','B']){const x=b['team'+t]||{};const pl=(x.players||[]).map(s=>String(s).trim().slice(0,30)).filter(Boolean);
      if(!x.name||pl.length<2)return json(res,400,{error:`Team ${t} needs a name and at least 2 players`});
      T[t]={name:String(x.name).slice(0,30),color:/^#[0-9a-f]{6}$/i.test(x.color)?x.color:'#39ff14',players:pl}}
     const overs=[5,6,7,8,10,15,20].includes(+b.overs)?+b.overs:6;
     let slug=slugify(b.slug||`${T.A.name}-vs-${T.B.name}`)||'match';if(db[slug])slug+='-'+crypto.randomBytes(2).toString('hex');
     const win=b.tossWinner==='B'?'B':'A',bat=(b.decision==='bowl')===(win==='A')?'B':'A';
     const key=crypto.randomBytes(8).toString('hex');
     db[slug]={slug,key,tid:(b.tid&&meta.tourneys[b.tid])?b.tid:undefined,teams:T,overs,location:String(b.location||'Local Ground').slice(0,80),organizer:String(b.organizer||'Organizer').slice(0,60),
      toss:(b.tossWinner==='A'||b.tossWinner==='B')?{winner:win,decision:b.decision==='bowl'?'bowl':'bat'}:null,innings:[{bat,events:[]}],seq:0,created:Date.now()};
     save();push(slug);return json(res,201,{slug,key});}
   }
   const m=db[p[2]];if(!m)return json(res,404,{error:'Match not found'});
   if(p[3]==='stream')return stream(req,res,m.slug,view(m));
   if(!p[3]&&req.method==='GET')return json(res,200,view(m));
   if(p[3]==='event'&&req.method==='POST'){
    if(!isAdmin(req))return json(res,403,{error:'Admin login required to score this match'});
    const b=await body(req);
    if(b.type==='delete'){delete db[m.slug];save();(subs[m.slug]||[]).forEach(r=>r.end());push(m.slug);return json(res,200,{ok:true})}
    if(b.seq!=null&&b.seq!==m.seq)return json(res,409,{error:'Out of sync / duplicate update ignored'});
    try{apply(m,b)}catch(e){return json(res,400,{error:String(e)})}
    save();push(m.slug);return json(res,200,{ok:true});
   }
   return json(res,404,{error:'Not found'});
  }
  res.writeHead(200,{'Content-Type':'text/html'});res.end(fs.readFileSync(path.join(__dirname,'public','index.html')));
 }catch(e){json(res,500,{error:'Server error'})}
};
cloudInit().then(()=>http.createServer(handler).listen(PORT,()=>console.log(`STREET CRICKET LIVE running on http://localhost:${PORT}`)));
