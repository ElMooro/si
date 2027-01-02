// The test behind jh-chart-more.js: what came after each weak state, and who was closest to the next month's volatility.
// node scripts/indicator_record/more.js [write]   -> prints the record; "write" puts it into the chart's file
const fs=require('fs'),path=require('path'),zlib=require('zlib'),ROOT=path.join(__dirname,'..','..'),FILE=path.join(ROOT,'jh-chart-more.js'),M=require(FILE).math,T=require(FILE).tools;
const raw=JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(ROOT,'aws/ops/reports/8011-pattern-bars.json.gz')))).bars,B={};
for(const s in raw) if(!/^\^(NDX|DJI)$/.test(s)){ const b=raw[s]; B[s]=b.t.map((t,i)=>({time:t*86400,open:b.o[i]||b.c[i],high:b.h[i],low:b.l[i],close:b.c[i]})).filter(b=>b.close>0&&b.high>=b.low); }
const T0=Date.UTC(1996,0,1)/1e3,T1=Date.UTC(2011,0,1)/1e3,ann=s=>s==='BTC-USD'?365:252,S=Object.keys(B),F={},rec={},luck={};
for(const s of S){ const d=B[s],n=d.length,q=new Float32Array(n).fill(-1); for(let i=0;i+63<n;i++){ let m=1e99; for(let j=i+1;j<=i+63;j++) if(d[j].low<m) m=d[j].low; q[i]=m<=0.9*d[i].close?1:0; }
  const a=d.findIndex(b=>b.time>=T0),b=d.findIndex(x=>x.time>=T1); F[s]={q,p:[b-a>300?[a,b-1]:null,[b,n-64]]}; }
for(const id of ['xstr','xsmi','xrvix','xcta']){ const X={}; for(const s of S) X[s]=({xstr:M.stretch,xsmi:M.smi,xrvix:M.dorsey,xcta:M.cta})[id](B[s]).map(v=>v===v&&T[id].weak(v)); rec[id]=[]; luck[id]=[];
  for(const L of [['^GSPC'],S]) for(const p of [0,1]){ let n=0,k=0,N=0,K=0; const at=[]; for(const s of L){ const g=F[s].p[p]; if(!g||g[1]-g[0]<300) continue; for(let i=g[0];i<=g[1];i++){ N++; K+=F[s].q[i]; if(X[s][i]){ n++; k+=F[s].q[i]; at.push([s,i]); } } }
    let as=0; const Z=L.length>1?40:400,st=L.length>1?3:1; for(let z=1;z<=Z;z++){ const sh=130+Math.floor(z*0.618034*3000)%2900; let y=0; for(let a=0;a<at.length;a+=st){ const [s,i]=at[a],g=F[s].p[p]; y+=F[s].q[g[0]+(i-g[0]+sh)%(g[1]-g[0]+1)]; } if(y*st>=k) as++; } rec[id].push(Math.round(100*k/n),Math.round(100*K/N)); luck[id].push(Math.round(100*(as+1)/(Z+1))); } }
rec.xyz=[]; for(const L of [['^GSPC'],S]) for(const p of [0,1]){ const e=[0,0]; let n=0; for(const s of L){ const d=B[s],a=M.yz(d,20,ann(s)),b=M.hv(d,20,ann(s)),t=M.hv(d,21,ann(s)),g=F[s].p[p]; if(!g) continue; for(let i=Math.max(g[0],300);i<=g[1];i++){ const x=t[i+21]; if(!(x>0)||!(a[i]>=0)||!(b[i]>=0)) continue; e[0]+=Math.abs(a[i]/x-1); e[1]+=Math.abs(b[i]/x-1); n++; } } rec.xyz.push(Math.round(100*e[0]/n),Math.round(100*e[1]/n)); }
console.log(JSON.stringify(rec)); console.log('luck (share of turned-around days with as many falls)',JSON.stringify(luck));
if(process.argv[2]==='write') fs.writeFileSync(FILE,fs.readFileSync(FILE,'utf8').replace(/\/\*REC\*\/.*?\/\*REC\*\//,'/*REC*/'+JSON.stringify(rec).replace(/"(\w+)":/g,'$1:')+'/*REC*/'));
