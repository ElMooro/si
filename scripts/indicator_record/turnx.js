// The test behind jh-chart-turnx.js: for each new tool and for Copp, what came after its turns, how its turns lined up with the S&P 500's
// big turns, and what it said through 1998, 2008 and 2020. Only what was known on each bar is used.
// node scripts/indicator_record/turnx.js [write]   -> prints the record; "write" puts it into the chart's file
//
// Bars: aws/ops/reports/8011-pattern-bars.json.gz (daily; S&P 500 from 1970, 82 stocks, funds, metals and bitcoin).
// Halves: 1996-2010 and 2011-2026 (to mid-December). After each turn: the next three months' (63 bars) change, the share that rose,
// and whether a 10% fall came within three months, against every day of the same half. Luck: the same number of turns put at shifted
// dates inside the same half (circular shifts); the share of shifts that did as well. Thirteen tools are tried (26 tests, up and down),
// so a tool needs luck at or under 2 in 100 in both halves across markets, and the same side on the S&P 500, to be called proven.
// S&P 500 turns: swings of 15% or more between closes since 1996 (a zigzag that only counts a swing once it is 15% away from its end).
const fs=require('fs'),path=require('path'),zlib=require('zlib'),ROOT=path.join(__dirname,'..','..'),FILE=path.join(ROOT,'jh-chart-turnx.js'),X=require(FILE);
const raw=JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(ROOT,'aws/ops/reports/8011-pattern-bars.json.gz')))).bars,B={};
for(const s in raw) if(!/^\^(NDX|DJI)$/.test(s)){ const b=raw[s]; B[s]=b.t.map((t,i)=>({time:t*86400,open:b.o[i]||b.c[i],high:b.h[i],low:b.l[i],close:b.c[i]})).filter(b=>b.close>0&&b.high>=b.low); }
const S=Object.keys(B),SPX='^GSPC',T0=Date.UTC(1996,0,1)/1e3,T1=Date.UTC(2011,0,1)/1e3,H=63,day=t=>new Date(t*1000).toISOString().slice(0,10);
const F={};
for(const s of S){ const d=B[s],n=d.length,ret=new Float64Array(n).fill(NaN),fall=new Int8Array(n).fill(-1);
  for(let i=0;i+H<n;i++){ ret[i]=100*(d[i+H].close/d[i].close-1); let m=1e99; for(let j=i+1;j<=i+H;j++) if(d[j].low<m) m=d[j].low; fall[i]=m<=0.9*d[i].close?1:0; }
  const a=d.findIndex(b=>b.time>=T0),b=d.findIndex(x=>x.time>=T1); F[s]={ret,fall,p:[a>=0&&b-a>300?[a,b-1]:null,[b,n-H-1]]}; }
// Copp as on his chart: calendar months, 10-month weighted average of the 14- and 11-month % changes; a turn is a change of direction, known at the month's last close
function copp(d){ const n=d.length,ev=new Array(n).fill(0),st=new Array(n).fill(0),end=[];
  for(let i=0;i<n;i++){ const m=day(d[i].time).slice(0,7); if(i===n-1||day(d[i+1].time).slice(0,7)!==m) end.push(i); }
  const c=end.map(i=>d[i].close),r=c.map((v,k)=>k>=14?100*(v/c[k-14]-1)+100*(v/c[k-11]-1):NaN),w=r.map((v,k)=>{ if(k<23) return NaN; let s=0,q=0; for(let j=0;j<10;j++){ s+=(10-j)*r[k-j]; q+=10-j; } return s/q; });
  let s=0; for(let k=1;k<end.length;k++){ if(!(w[k]===w[k])||!(w[k-1]===w[k-1])) continue; const nw=w[k]>w[k-1]?1:w[k]<w[k-1]?-1:s; if(nw!==s&&s!==0) ev[end[k]]=nw; if(nw!==s&&s===0) ev[end[k]]=0; s=nw; const to=k+1<end.length?end[k+1]:n; for(let i=end[k];i<to;i++) st[i]=s; }
  return {ev,st}; }
const IDS=X.ids,SIG={};
for(const id of IDS.concat(['copp'])){ SIG[id]={}; for(const s of S) SIG[id][s]=id==='copp'?copp(B[s]):X.calc[id](B[s],s==='BTC-USD'?365:252); }
function stats(id,L,p,dir){ let n=0,r=0,u=0,f=0,N=0,R=0,U=0,FF=0; const at=[];
  for(const s of L){ const g=F[s].p[p]; if(!g||g[1]-g[0]<300) continue; const e=SIG[id][s].ev;
    for(let i=g[0];i<=g[1];i++){ const x=F[s].ret[i]; if(!(x===x)) continue; N++; R+=x; U+=x>0; FF+=F[s].fall[i]; if(e[i]===dir){ n++; r+=x; u+=x>0; f+=F[s].fall[i]; at.push([s,i]); } } }
  if(!n) return {n:0};
  const Z=L.length>1?60:400,st=L.length>1?Math.max(1,Math.floor(at.length/1500)):1; let br=0,bf=0;
  for(let z=1;z<=Z;z++){ const sh=130+Math.floor(z*0.618034*3000)%2900; let y=0,q=0,k=0; for(let a=0;a<at.length;a+=st){ const [s,i]=at[a],g=F[s].p[p],j=g[0]+(i-g[0]+sh)%(g[1]-g[0]+1); y+=F[s].ret[j]; q+=F[s].fall[j]; k++; } if(y/k>=r/n) br++; if(q/k>=f/n) bf++; }
  return {n,ret:+(r/n).toFixed(2),up:Math.round(100*u/n),fall:Math.round(100*f/n),anyRet:+(R/N).toFixed(2),anyUp:Math.round(100*U/N),anyFall:Math.round(100*FF/N),luckRet:Math.round(100*(br+1)/(Z+1)),luckFall:Math.round(100*(bf+1)/(Z+1))}; }
// S&P 500 swings of 15%
const sp=B[SPX],i0=sp.findIndex(b=>b.time>=T0),TURN=[]; { let dir=0,ext=i0; for(let i=i0+1;i<sp.length;i++){ const c=sp[i].close,e=sp[ext].close;
  if(dir>=0){ if(c>e) ext=i; else if(c<=0.85*e){ if(dir===1||dir===0) TURN.push({i:ext,k:'top'}); dir=-1; ext=i; } }
  else { if(c<e) ext=i; else if(c>=1.15*e){ TURN.push({i:ext,k:'bottom'}); dir=1; ext=i; } } } }
function swings(d,from,pct){ const T=[]; let dir=0,ext=from; for(let i=from+1;i<d.length;i++){ const c=d[i].close,e=d[ext].close;
  if(dir>=0){ if(c>e) ext=i; else if(c<=(1-pct)*e){ T.push({i:ext,k:'top'}); dir=-1; ext=i; } } else { if(c<e) ext=i; else if(c>=(1+pct)*e){ T.push({i:ext,k:'bottom'}); dir=1; ext=i; } } } return T; }
// turns of 20% in every market since 1996: caught within three months, against what the same number of turns at random dates would catch
function timingAll(id){ let caught=0,of=0,chance=0; for(const s of S){ const d=B[s],a=d.findIndex(b=>b.time>=T0); if(a<0||d.length-a<600) continue; const e=SIG[id][s].ev,n=d.length; let ku=0,kd=0; for(let j=a;j<n;j++){ if(e[j]>0) ku++; if(e[j]<0) kd++; }
  for(const t of swings(d,a,0.2)){ const want=t.k==='top'?-1:1,q=(want>0?ku:kd)/(n-a); of++; chance+=1-Math.pow(1-q,127); for(let j=Math.max(0,t.i-63);j<=Math.min(n-1,t.i+63);j++) if(e[j]===want){ caught++; break; } } }
  return {caught,of,chance:Math.round(chance)}; }
function timing(id){ const e=SIG[id][SPX].ev,out={caught:0,of:TURN.length,lags:[]}; for(const t of TURN){ const want=t.k==='top'?-1:1; let best=null; for(let j=Math.max(0,t.i-63);j<=Math.min(sp.length-1,t.i+63);j++) if(e[j]===want){ best=j-t.i; break; } if(best!==null){ out.caught++; out.lags.push(best); } }
  out.lags.sort((a,b)=>a-b); out.median=out.lags.length?out.lags[Math.floor(out.lags.length/2)]:null; let k=0,ku=0,kd=0; for(let j=i0;j<sp.length;j++){ if(e[j]>0) ku++; if(e[j]<0) kd++; } out.chance=Math.round(TURN.reduce((z,t)=>z+1-Math.pow(1-(t.k==='top'?kd:ku)/(sp.length-i0),127),0)); for(let j=i0;j<sp.length;j++) if(e[j]) k++; out.perYear=+(k/((sp.length-i0)/252)).toFixed(1); delete out.lags; return out; }
const CRISES=[['1998','1998-07-17','1998-10-08'],['2008','2007-10-09','2009-03-09'],['2020','2020-02-19','2020-03-23']];
function crises(id){ const e=SIG[id][SPX].ev,st=SIG[id][SPX].st,ix=d=>sp.findIndex(b=>day(b.time)>=d); return CRISES.map(([k,top,bot])=>{ const a=ix(top),b=ix(bot); let dn=null,upAfter=null,falseUp=0;
  for(let j=a-63;j<=a+63;j++) if(e[j]===-1){ dn=j-a; break; } for(let j=a+1;j<b-10;j++) if(e[j]===1) falseUp++; for(let j=b-21;j<=b+126;j++) if(e[j]===1){ upAfter=j-b; break; }
  return {k,down:dn,stateAtBottom:st[b],up:upAfter,falseUp}; }); }
const rec={_markets:S.length-1,_tried:IDS.length,_turns:TURN.map(t=>[day(sp[t.i].time),t.k])};
for(const id of IDS.concat(['copp'])){ const o={};
  for(const [name,L] of [['spx',[SPX]],['all',S]]) for(const dir of [1,-1]) o[name+(dir>0?'Up':'Down')]=[0,1].map(p=>stats(id,L,p,dir));
  o.timing=timing(id); o.timingAll=timingAll(id); o.crises=crises(id);
  const ok=(a,key,luck,worse)=>a.every(h=>h.n>=8&&(worse?h[key]>h['any'+key[0].toUpperCase()+key.slice(1)]:h[key]>h['any'+key[0].toUpperCase()+key.slice(1)])&&h[luck]<=2);
  const upEdge=ok(o.allUp,'ret','luckRet')&&o.spxUp.every(h=>h.n>=3&&h.ret>h.anyRet);
  const dnEdge=ok(o.allDown,'fall','luckFall',true)&&o.spxDown.every(h=>h.n>=3&&h.fall>h.anyFall);
  o.verdict=upEdge&&dnEdge?'proven both ways':upEdge?'proven for turns up':dnEdge?'proven as a warning':'no edge, reference';
  const u=o.allUp,w=o.allDown,s=o.spxUp,t=o.timing;
  o.text='Turns up across '+S.length+' markets: next 3 months '+u.map((h,p)=>(p?'since 2011 ':'1996-2010 ')+(h.n?h.ret.toFixed(1)+'% (any day '+h.anyRet.toFixed(1)+'%, luck '+h.luckRet+' in 100)':'none')).join(', ')+'. '+
    'S&P 500: '+s.map((h,p)=>(p?'since 2011 ':'1996-2010 ')+(h.n?h.n+' turns up, '+h.ret.toFixed(1)+'% (any day '+h.anyRet.toFixed(1)+'%)':'none')).join(', ')+'. '+
    'Turns down came before a 10% fall within 3 months '+w.map((h,p)=>(h.n?h.fall+' times in 100 (any day '+h.anyFall+')':'n/a')+(p?' since 2011':' in 1996-2010')).join(' and ')+' across markets. '+
    'Of the S&P 500\'s '+t.of+' swings of 15% since 1996 it turned the same way within three months of '+t.caught+' (as many turns at random dates: '+t.chance+')'+(t.median!=null?' (typically '+Math.abs(t.median)+' days '+(t.median<0?'before':'after')+')':'')+', with '+t.perYear+' turns a year; in all markets '+o.timingAll.caught+' of '+o.timingAll.of+' swings of 20% (random: '+o.timingAll.chance+'). '+
    o.crises.map(c=>c.k+': '+(c.down==null?'no turn down near the top':'turned down '+Math.abs(c.down)+' days '+(c.down<0?'before':'after')+' the top')+', '+(c.up==null?'no turn up near the bottom':'up '+Math.abs(c.up)+' days '+(c.up<0?'before':'after')+' the bottom')+(c.falseUp?', '+c.falseUp+(c.falseUp>1?' false turns':' false turn')+' up on the way down':'')).join('; ')+'. Verdict: '+o.verdict+'.';
  rec[id]=o; }
const brief={}; for(const id in rec) if(!id.startsWith('_')) brief[id]={v:rec[id].verdict,up:rec[id].allUp.map(h=>[h.n,h.ret,h.anyRet,h.luckRet]),dn:rec[id].allDown.map(h=>[h.n,h.fall,h.anyFall,h.luckFall]),spxUp:rec[id].spxUp.map(h=>[h.n,h.ret,h.anyRet]),t:rec[id].timing,ta:rec[id].timingAll,c:rec[id].crises};
console.log(JSON.stringify(brief,null,0).replace(/\},"/g,'},\n"'));
console.log('S&P 500 turns',JSON.stringify(rec._turns));
if(process.argv[2]==='write'){ const slim={}; for(const id in rec){ if(id.startsWith('_')){ slim[id]=rec[id]; continue; } const o=rec[id]; slim[id]={verdict:o.verdict,text:o.text,spx:o.spxUp.map(h=>h.n),timing:o.timing,timingAll:o.timingAll,crises:o.crises,up:o.allUp.map(h=>[h.n,h.ret,h.anyRet,h.luckRet]),down:o.allDown.map(h=>[h.n,h.fall,h.anyFall,h.luckFall])}; }
  fs.writeFileSync(FILE,fs.readFileSync(FILE,'utf8').replace(/\/\*REC\*\/.*?\/\*REC\*\//s,'/*REC*/'+JSON.stringify(slim)+'/*REC*/')); }
