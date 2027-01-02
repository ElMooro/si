// Scores for the classic chart indicators: what the S&P 500 and 85 stocks, funds, metals and bitcoin did after each one's own textbook
// signal. Rules as their authors published them, nothing tuned. 1996-2010 and 2011 on are kept apart; luck = the same signals moved
// together to other days. Runs the chart's own formulas: node scripts/indicator_record/study.js [engine file] [out.json]
const fs=require('fs'),path=require('path'),zlib=require('zlib');
const ROOT=path.join(__dirname,'..','..'), load=require('./engine_math.js');
const file=process.argv[2]||path.join(ROOT,'jh-chart-engine.js'), out=process.argv[3]||'';
const E=load(file), only=(process.argv[4]||'').split(',').filter(Boolean);
const raw=JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(ROOT,'aws/ops/reports/8011-pattern-bars.json.gz')))).bars, B={};
for(const s in raw){ const b=raw[s]; B[s]=b.t.map((t,i)=>({time:t*86400,open:b.o[i]||b.c[i],high:b.h[i],low:b.l[i],close:b.c[i],volume:b.v[i]})).filter(b=>b.close>0&&b.high>=b.low); }
const T0=Date.UTC(1996,0,1)/1000, T1=Date.UTC(2011,0,1)/1000;
const al=(d,pts,k='value')=>{ const m=new Map(pts.map(p=>[p.time,p[k]])); return d.map(b=>{ const v=m.get(b.time); return v==null?NaN:v; }); };
const ev=(n,f)=>{ const o=[]; for(let i=1;i<n;i++) if(f(i)) o.push(i); return o; };
const up=(a,v)=>ev(a.length,i=>a[i-1]<=v&&a[i]>v), dn=(a,v)=>ev(a.length,i=>a[i-1]>=v&&a[i]<v);
const over=(a,b)=>ev(a.length,i=>a[i-1]<=b[i-1]&&a[i]>b[i]), under=(a,b)=>over(b,a);
const starts=(n,f)=>ev(n,i=>f(i)&&!f(i-1));
const avg=(d,a,n)=>{ const q=[]; d.forEach((b,i)=>{ if(a[i]===a[i]) q.push({time:b.time,close:a[i]}); }); return al(d,E.sma(q,n)); };
const eavg=(d,a,n)=>{ const q=[]; d.forEach((b,i)=>{ if(a[i]===a[i]) q.push({time:b.time,close:a[i]}); }); return al(d,E.ema(q,n)); };
const px=(f)=>(d,c)=>{ const a=al(d,f(d)); return [over(c,a),under(c,a)]; };
const zero=(f)=>(d)=>{ const a=al(d,f(d)); return [up(a,0),dn(a,0)]; };
const lev=(f,lo,hi)=>(d)=>{ const a=al(d,f(d)); return [up(a,lo),dn(a,hi)]; };
const sig=(f,n,e)=>(d)=>{ const a=al(d,f(d)), s=(e?eavg:avg)(d,a,n); return [over(a,s),under(a,s)]; };
const flip=(f)=>(d,c)=>{ const a=al(d,f(d)); return [starts(d.length,i=>c[i]>a[i]&&a[i]===a[i]),starts(d.length,i=>c[i]<a[i]&&a[i]===a[i])].map(x=>x.slice(1)); };
const TOOLS={
  rsi:lev(d=>E.rsi(d,14),30,70), stoch:(d)=>{ const s=E.stochFull(d,14,3,3),k=al(d,s.k),q=al(d,s.d); return [over(k,q).filter(i=>k[i]<20),under(k,q).filter(i=>k[i]>80)]; },
  stochrsi:lev(d=>E.stochRsi(d),20,80), macd:(d)=>{ const m=E.macd(d),a=al(d,m,'macd'),s=al(d,m,'signal'); return [over(a,s),under(a,s)]; },
  cci:lev(d=>E.cci(d,20),-100,100), willr:lev(d=>E.willr(d,14),-80,-20), mfi:lev(d=>E.mfi(d,14),20,80), obv:sig(d=>E.obv(d),20), ad:sig(d=>E.adline(d),20), cvd:sig(d=>E.cvd(d),20),
  cmf:zero(d=>E.cmf(d,20)), adx:(d)=>{ const m=E.dmi(d,14),p=al(d,m,'pdi'),q=al(d,m,'mdi'),x=al(d,m,'adx'); return [over(p,q).filter(i=>x[i]>20),under(p,q).filter(i=>x[i]>20)]; },
  ao:zero(d=>E.ao(d)), mom:zero(d=>E.mom(d,10)), roc:zero(d=>E.roc(d,12)), aroon:(d)=>{ const a=E.aroonFull(d,25),u=al(d,a.up),w=al(d,a.dn); return [over(u,w),under(u,w)]; },
  uo:lev(d=>E.uo(d),30,70), trix:sig(d=>E.trix(d,15),9,1), chaikin:zero(d=>E.chaikin(d)), force:zero(d=>E.force(d,13)), ppo:sig(d=>E.ppo(d),9,1), tsi:sig(d=>E.tsi(d),13,1),
  vortex:(d)=>{ const v=E.vortexFull(d,14),p=al(d,v.p),m=al(d,v.m); return [over(p,m),under(p,m)]; },
  eld:(d)=>{ const e=al(d,E.ema(d,13)),x=E.elderFull(d,13),u=al(d,x.bull),w=al(d,x.bear); return [starts(d.length,i=>e[i]>e[i-1]&&w[i]<0&&w[i]>w[i-1]),starts(d.length,i=>e[i]<e[i-1]&&u[i]>0&&u[i]<u[i-1])]; },
  kst:sig(d=>E.kst(d),9), fisher:(d)=>{ const a=al(d,E.fisher(d,10)); return [ev(d.length,i=>i>1&&a[i]>a[i-1]&&a[i-1]<=a[i-2]),ev(d.length,i=>i>1&&a[i]<a[i-1]&&a[i-1]>=a[i-2])]; },
  rvi:(d)=>{ const r=E.rvi(d,10),a=al(d,r),s=E.swmaOf?al(d,E.swmaOf(r)):al(d,r.map((p,i)=>({time:p.time,value:i<3?NaN:(p.value+2*r[i-1].value+2*r[i-2].value+r[i-3].value)/6}))); return [over(a,s),under(a,s)]; },
  cmo:lev(d=>E.cmo(d,14),-50,50), mass:(d)=>{ const a=al(d,E.massIndex(d,25)),e=al(d,E.ema(d,9)); let hot=false; const b=[],s=[]; for(let i=1;i<d.length;i++){ if(a[i]>27) hot=true; else if(hot&&a[i]<26.5){ hot=false; (e[i]<e[i-1]?b:s).push(i); } } return [b,s]; },
  copp:(d)=>{ const a=al(d,E.coppock(d)); return [ev(d.length,i=>i>1&&a[i]<0&&a[i]>a[i-1]&&a[i-1]<=a[i-2]),ev(d.length,i=>i>1&&a[i]>0&&a[i]<a[i-1]&&a[i-1]>=a[i-2])]; },
  voldd:(d)=>{ const v=E.volDoD(d,50,2),m=new Map(v.map(p=>[p.time,p.tag])); return [ev(d.length,i=>m.get(d[i].time)==='STOP'),[]]; },
  bbw:(d,c)=>{ const w=E.bbWidthSeries(d,20,2),t=al(d,E.bbTight?E.bbTight(w,252):w),x=al(d,w),b=E.bbands(d,20,2),u=al(d,b.up),l=al(d,b.dn); const near=i=>{ for(let k=Math.max(0,i-5);k<i;k++) if(x[k]<=t[k]) return true; return false; }; return [starts(d.length,i=>c[i]>u[i]&&near(i)),starts(d.length,i=>c[i]<l[i]&&near(i))]; },
  bbsqz:(d)=>{ const q=E.ttmSqueeze(d,20,2,1.5),v=al(d,q),s=al(d,q,'squeeze'); return [ev(d.length,i=>s[i-1]===1&&s[i]===0&&v[i]>0),ev(d.length,i=>s[i-1]===1&&s[i]===0&&v[i]<0)]; },
  bbp:lev(d=>E.bbPctB(d,20,2),0,100), zscore:lev(d=>E.zScore(d,20),-2,2), eom:zero(d=>E.eom(d,14)), ac:zero(d=>E.accel(d)), bop:zero(d=>E.bop(d)), dem:lev(d=>E.demarker(d,14),30,70),
  rngpos:(d)=>{ const a=al(d,E.rangePos(d,252)); return [up(a,80),dn(a,20)]; }, htrsi:lev(d=>E.htfRsi(d,14),30,70), wvf:(d)=>{ const v=E.vixFix(d,22),h=v.map(p=>p.hot); return [ev(d.length,i=>h[i-1]&&!h[i]),[]]; },
  tdrei:lev(d=>E.tdRei(d,5),-40,40), mao:zero(d=>E.maOsc(d,10,30)),
  sma9:px(d=>E.sma(d,9)), sma20:px(d=>E.sma(d,20)), sma50:px(d=>E.sma(d,50)), sma100:px(d=>E.sma(d,100)), sma200:px(d=>E.sma(d,200)), sma250:px(d=>E.sma(d,250)), ema9:px(d=>E.ema(d,9)), ema21:px(d=>E.ema(d,21)), ema50:px(d=>E.ema(d,50)), ema200:px(d=>E.ema(d,200)), ema250:px(d=>E.ema(d,250)),
  wma20:px(d=>E.wma(d,20)), hull20:px(d=>E.hull(d,20)), vwma20:px(d=>E.vwma(d,20)), dema20:px(d=>E.dema(d,20)), tema20:px(d=>E.tema(d,20)), t3:px(d=>E.t3ma(d,8)), mcg:px(d=>E.mcginley(d,14)), kama:px(d=>E.kama(d,10)), wilder:px(d=>E.wilderMa(d,14)), linreg:px(d=>E.linreg(d,20)),
  gdx:(d)=>{ const a=al(d,E.sma(d,50)),b=al(d,E.sma(d,200)); return [over(a,b),under(a,b)]; }, htfma:(d)=>{ const h=E.htfSma(d),a=al(d,h.s10),b=al(d,h.s40); return [over(a,b),under(a,b)]; },
  kc:(d,c)=>{ const k=E.keltner(d),u=al(d,k.up),l=al(d,k.dn); return [over(c,u),under(c,l)]; }, dc:(d,c)=>{ const k=E.donchian(d,20),u=al(d,k.up),l=al(d,k.dn); return [starts(d.length,i=>c[i]>u[i-1]),starts(d.length,i=>c[i]<l[i-1])]; },
  env:(d,c)=>{ const k=E.envelope(d),u=al(d,k.up),l=al(d,k.dn); return [over(c,l),under(c,u)]; }, seb:(d,c)=>{ const k=E.seBands(d,20,2),u=al(d,k.up),l=al(d,k.dn); return [over(c,l),under(c,u)]; }, atrb:(d,c)=>{ const k=E.atrBands(d,20,2),u=al(d,k.up),l=al(d,k.dn); return [over(c,u),under(c,l)]; },
  st:flip(d=>E.supertrend(d)), sar:flip(d=>E.sar(d)), ce:flip(d=>E.chandelier(d)),
  ich:(d,c)=>{ const k=E.ichimoku(d),a=al(d,k.spanA),b=al(d,k.spanB); return [starts(d.length,i=>c[i]>Math.max(a[i],b[i])),starts(d.length,i=>c[i]<Math.min(a[i],b[i]))]; },
  allig:(d)=>{ const k=E.alligator(d),j=al(d,k.jaw),t=al(d,k.teeth),l=al(d,k.lips); return [starts(d.length,i=>l[i]>t[i]&&t[i]>j[i]),starts(d.length,i=>l[i]<t[i]&&t[i]<j[i])]; },
  ribbon:(d)=>{ const a=[8,13,21,34,55].map(n=>al(d,E.ema(d,n))); return [starts(d.length,i=>a.every((x,k)=>!k||a[k-1][i]>x[i])),starts(d.length,i=>a.every((x,k)=>!k||a[k-1][i]<x[i]))]; },
  gmma:(d)=>{ const s=[3,5,8,10,12,15].map(n=>al(d,E.ema(d,n))),l=[30,35,40,45,50,60].map(n=>al(d,E.ema(d,n))); const mn=(a,i)=>Math.min(...a.map(x=>x[i])),mx=(a,i)=>Math.max(...a.map(x=>x[i])); return [starts(d.length,i=>mn(s,i)>mx(l,i)),starts(d.length,i=>mx(s,i)<mn(l,i))]; },
  pvwap:px(d=>E.periodVwap(d,'year')), hilo52:(d,c)=>{ const a=al(d,E.rangePos(d,252)); let h=-1e9,l=-1e9; const b=[],s=[]; for(let i=252;i<d.length;i++){ let H=-1e99,L=1e99; for(let j=i-251;j<i;j++){ if(d[j].high>H)H=d[j].high; if(d[j].low<L)L=d[j].low; } if(d[i].high>H){ if(i-h>21) b.push(i); h=i; } if(d[i].low<L){ if(i-l>21) s.push(i); l=i; } } return [b,s]; },
};
const H=[21,63], syms=Object.keys(B).filter(s=>!/^\^(NDX|DJI)$/.test(s)), F={};
for(const s of syms){ const d=B[s],n=d.length,f=F[s]={c:d.map(b=>b.close),r:H.map(h=>Float64Array.from(d,(b,i)=>i+h<n?100*(d[i+h].close/b.close-1):NaN)),dip:new Uint8Array(n),per:d.map(b=>b.time<T0?-1:b.time<T1?0:1)};
  for(let i=0;i<n;i++){ let m=1e99; for(let j=i+1;j<=Math.min(n-1,i+63);j++) if(d[j].low<m) m=d[j].low; f.dip[i]=m<=0.9*d[i].close?1:0; }
  f.rng=[0,1].map(p=>{ const a=f.per.indexOf(p),b=f.per.lastIndexOf(p); return a<0?null:[a,b-63>a?(p===1?b-63:b):a]; }); }
const any=(list,p)=>{ const o=[0,0,0,0,0,0]; for(const s of list){ const f=F[s],g=f.rng[p]; if(!g) continue; for(let i=g[0];i<=g[1];i++){ if(f.r[1][i]!==f.r[1][i]) continue; o[0]++; o[1]+=f.r[0][i]; o[2]+=f.r[0][i]>0; o[3]+=f.r[1][i]; o[4]+=f.r[1][i]>0; o[5]+=f.dip[i]; } } return [o[1]/o[0],100*o[2]/o[0],o[3]/o[0],100*o[4]/o[0],100*o[5]/o[0]]; };
const LISTS={spx:['^GSPC'],all:syms}, ANY={}; for(const k in LISTS) ANY[k]=[any(LISTS[k],0),any(LISTS[k],1)];
const R2=x=>Math.round(x*100)/100;
function score(S,side){ const r={};
  for(const k in LISTS) r[k]=[0,1].map(p=>{ let n=0,a=0,u=0,b=0,w=0,q=0; const at=[]; for(const s of LISTS[k]){ const f=F[s],g=f.rng[p]; if(!g) continue; for(const i of S[s][side]) if(i>=g[0]&&i<=g[1]&&f.r[1][i]===f.r[1][i]){ n++; a+=f.r[0][i]; u+=f.r[0][i]>0; b+=f.r[1][i]; w+=f.r[1][i]>0; q+=f.dip[i]; at.push([s,i]); } }
    if(!n) return [0]; const m3=b/n, m1=a/n; let b3=0,b1=0,bq=0,N=k==='spx'?1000:200; for(let z=1;z<=N;z++){ const sh=Math.floor(z*0.6180339887*3000)%2900+40; let x=0,y=0,u=0; for(const [s,i] of at){ const f=F[s],g=f.rng[p],L=g[1]-g[0]+1,j=g[0]+(i-g[0]+sh)%L; x+=f.r[1][j]; y+=f.r[0][j]; u+=f.dip[j]; } if(u>=q) bq++; if(side===0?x/n>=m3:x/n<=m3) b3++; if(side===0?y/n>=m1:y/n<=m1) b1++; }
    return [n,R2(m1),Math.round(100*u/n),R2(m3),Math.round(100*w/n),Math.round(100*q/n),R2(100*(b1+1)/(N+1)),R2(100*(b3+1)/(N+1)),R2(100*(bq+1)/(N+1))]; });
  return r; }
function hold(S,s){ const f=F[s]; return [0,1].map(p=>{ const a=f.per.indexOf(p),b=f.per.lastIndexOf(p); let on=false; for(let i=a;i>=0;i--){ const x=S[s][0].includes(i),y=S[s][1].includes(i); if(x||y){ on=x; break; } } const bu=new Set(S[s][0]),se=new Set(S[s][1]); let v=1,pk=1,dd=0,t=0,inn=0; for(let i=a+1;i<=b;i++){ if(on){ v*=f.c[i]/f.c[i-1]; inn++; } if(v>pk) pk=v; if(v/pk-1<dd) dd=v/pk-1; if(bu.has(i)&&!on){ on=true; t++; v*=0.9995; } else if(se.has(i)&&on){ on=false; t++; v*=0.9995; } } const y=(b-a)/252; return [R2(100*(Math.pow(v,1/y)-1)),Math.round(100*dd),Math.round(100*inn/(b-a)),R2(t/y)]; }); }
const res={markets:syms.length,days:[new Date(T0*1000).toISOString().slice(0,10),new Date(B['^GSPC'].at(-1).time*1000).toISOString().slice(0,10)],any:{spx:ANY.spx.map(a=>a.map(R2)),all:ANY.all.map(a=>a.map(R2))},held:{},tools:{}};
{ const f=F['^GSPC'],S={'^GSPC':[[f.per.indexOf(0)],[]]}; res.held=[0,1].map(p=>{ const a=f.per.indexOf(p),b=f.per.lastIndexOf(p); let pk=0,dd=0; for(let i=a;i<=b;i++){ if(f.c[i]>pk) pk=f.c[i]; if(f.c[i]/pk-1<dd) dd=f.c[i]/pk-1; } return [R2(100*(Math.pow(f.c[b]/f.c[a],252/(b-a))-1)),Math.round(100*dd)]; }); }
for(const id in TOOLS){ if(only.length&&!only.includes(id)) continue; const S={}; for(const s of syms) S[s]=TOOLS[id](B[s],F[s].c); res.tools[id]={buy:score(S,0),sell:score(S,1),hold:S['^GSPC'][1].length?hold(S,'^GSPC'):null}; }
if(out) fs.writeFileSync(out,JSON.stringify(res));
module.exports=res;
if(require.main===module){ console.log('any day S&P',res.any.spx,'all',res.any.all,'held',res.held); for(const id in res.tools){ const t=res.tools[id]; console.log(id.padEnd(9),'BUY spx',t.buy.spx.map(x=>x.length>1?`${x[0]}:${x[3]}(${x[7]})`:'-').join(' | '),' all',t.buy.all.map(x=>x.length>1?`${x[3]}(${x[7]})`:'-').join(' | '),' SELL spx',t.sell.spx.map(x=>x.length>1?`${x[0]}:${x[3]}(${x[7]})`:'-').join(' | '),' all',t.sell.all.map(x=>x.length>1?`${x[3]}(${x[7]})`:'-').join(' | '),' hold',JSON.stringify(t.hold)); } }
