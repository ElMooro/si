// Khalid 2026-12-17: "Why does eth history only goes back to 2017? It should go farther than that." ops 10200: Yahoo starts every older
// coin on 2017-11-09. The days before come from data/crypto-deep/<SYM>.json (justhodl-crypto-deep-history), joined under Yahoo and
// the bank only when the file is the same coin, with its volume in the units of the rows it sits under.
const test=require('node:test'),assert=require('node:assert/strict'),path=require('node:path'),{pathToFileURL}=require('node:url');
const SRC=path.join(__dirname,'../cloudflare/workers/justhodl-data-proxy/src'),workerURL=pathToFileURL(path.join(SRC,'index.js')),deepURL=pathToFileURL(path.join(SRC,'crypto-deep.js'));
const DAY=86400,NOW=Date.UTC(2026,10,21,17,30),TODAY=Date.UTC(2026,10,21)/1000,px=d=>3000+d*.5+200*Math.sin(d/3),day=d=>TODAY+d*DAY;
const S3='justhodl-dashboard-live.s3.us-east-1.amazonaws.com';
const iso=d=>new Date(day(d)*1000).toISOString().slice(0,10);
const range=(a,b)=>Array.from({length:b-a+1},(_,i)=>a+i);
const bankRows=(a,b)=>range(a,b).map(d=>[day(d),px(d),px(d)*1.01,px(d)*.99,px(d),1000]);
const yahoo=(days,scale=1)=>({chart:{result:[{timestamp:days.map(day),indicators:{quote:[{open:days.map(d=>px(d)*scale),high:days.map(d=>px(d)*scale*1.01),low:days.map(d=>px(d)*scale*.99),close:days.map(d=>px(d)*scale),volume:days.map(()=>5e6)}]}}]}});
const deepDoc=(a,b,scale=1,src='f')=>({rows:range(a,b).map(d=>[iso(d),px(d)*scale,px(d)*scale*1.01,px(d)*scale*.99,px(d)*scale,5e6/px(d),src])});
async function ohlc(ticker,{bank,answers}){
 const calls=[],original=global.fetch,savedCaches=global.caches,savedNow=Date.now;Date.now=()=>NOW;global.caches={default:{match:async()=>null,put:async()=>{}}};
 global.fetch=async(input)=>{const u=new URL(typeof input==='string'?input:input.url);calls.push(u.href);
  if(u.hostname==='bank.example')return Response.json({warehouse_empty:false,warehouse_key:'data/warm/katlin/crypto-bars/'+ticker.split('-')[0]+'.json.gz',bars:bank,source_span:'day',source_mult:1});
  const a=answers[u.hostname];if(a===undefined)throw new Error('unexpected host '+u.hostname);
  if(typeof a==='number')return new Response('x',{status:a});
  return Response.json(typeof a==='function'?a(u):a);};
 try{const worker=(await import(workerURL)).default,r=await worker.fetch(new Request('https://worker.example/ohlc?ticker='+ticker+'&span=day&days=12000'),{SYMDIR_URL:'https://bank.example'},{waitUntil:()=>{}});
  return {doc:await r.json(),calls};}
 finally{global.fetch=original;global.caches=savedCaches;Date.now=savedNow;}
}
test('ether reaches back past Yahoo\'s first day, Yahoo and the bank keep their own days, volume in Yahoo\'s dollars',async()=>{
 const r=await ohlc('ETH-USD',{bank:bankRows(-60,-1),answers:{'query1.finance.yahoo.com':yahoo(range(-400,0)),[S3]:u=>{assert.equal(u.pathname,'/data/crypto-deep/ETH.json');return deepDoc(-1200,-1);},'api.exchange.coinbase.com':404,'api.binance.com':451,'data-api.binance.vision':[]}});
 const d=r.doc,c=Object.fromEntries(d.bars.map(b=>[(b.time-TODAY)/DAY,b]));
 assert.equal(d.bars[0].time,day(-1200));assert.equal(d.source,'warehouse+yahoo+deep');assert.equal(d.history_source,'yahoo');
 assert.equal(d.deep_first,iso(-1200));assert.deepEqual(d.deep_sources,['fmp']);assert.match(d.deep_policy,/Yahoo and the bank win every day they carry/);
 assert.ok(Math.abs(c[-1000].value-5e6)<1,'coins times close = Yahoo\'s dollars: '+c[-1000].value);
 assert.equal(c[-100].value,5e6);                                             // Yahoo's own rows untouched
 const t=d.bars.map(b=>b.time);assert.ok(t.every((x,i)=>!i||x>t[i-1]),'oldest first, no repeats');
});
test('a deep file of another coin is refused and named; a missing file changes nothing',async()=>{
 let r=await ohlc('TON-USD',{bank:bankRows(-60,-1),answers:{'query1.finance.yahoo.com':yahoo(range(-400,0)),[S3]:deepDoc(-1200,-1,0.004),'api.exchange.coinbase.com':404,'api.binance.com':451,'data-api.binance.vision':[]}});
 assert.equal(r.doc.bars[0].time,day(-400));assert.equal(r.doc.source,'warehouse+yahoo');assert.ok(r.doc.outside_refused.some(x=>x.source==='deep'));
 r=await ohlc('TON-USD',{bank:bankRows(-60,-1),answers:{'query1.finance.yahoo.com':yahoo(range(-400,0)),[S3]:404,'api.exchange.coinbase.com':404,'api.binance.com':451,'data-api.binance.vision':[]}});
 assert.equal(r.doc.bars[0].time,day(-400));assert.equal(r.doc.deep_n,undefined);
});
test('when Yahoo is refused, the deep file alone carries the older years',async()=>{
 const r=await ohlc('MKR-USD',{bank:bankRows(-60,-1),answers:{'query1.finance.yahoo.com':yahoo(range(-400,0),0.7),[S3]:deepDoc(-900,-1,1,'c'),'api.exchange.coinbase.com':404,'api.binance.com':451,'data-api.binance.vision':[]}});
 assert.equal(r.doc.bars[0].time,day(-900));assert.equal(r.doc.history_source,'deep');assert.equal(r.doc.source,'warehouse+deep');
 assert.deepEqual(r.doc.deep_sources,['coinmetrics']);assert.match(r.doc.deep_credit,/Coin Metrics community data \(CC BY-NC 4\.0/);
});
test('volume units: coins become dollars, dollars stay dollars, an unknown unit gives no volume',async()=>{
 const m=await import(deepURL);
 assert.equal(m.deepSymbol('data/warm/katlin/crypto-bars/ETH.json.gz'),'ETH');assert.equal(m.deepSymbol('data/warm/polygon/AAPL.json.gz'),'');
 const deep=m.deepRowsToBars({rows:[...range(-20,-1).map(d=>[iso(d),10,11,9,10,100,'b']),...range(-20,-1).map(d=>[iso(d-30),10,11,9,10,1000,'c'])]});
 const near=range(-20,-1).map(d=>({time:day(d),close:10,value:1000}));
 const u=m.volumeUnits(deep,near);assert.equal(u.bitfinex,'times');assert.equal(u.coinmetrics,undefined);
 const out=m.applyUnits(deep,u,true);assert.equal(out.find(r=>r.time===day(-5)).value,1000);assert.equal(out.find(r=>r.time===day(-35)).value,null);
 assert.equal(m.deepRowsToBars({rows:[['2015-08-07',0,1,1,1,1,'f'],['x',1,1,1,1,1,'f']]}).length,0);
});
test('the Worker change is three ledgered hunks on top of the coin history layer',()=>{
 const fs=require('node:fs'),crypto=require('node:crypto'),hash=s=>crypto.createHash('sha256').update(s).digest('hex');
 const t=JSON.parse(fs.readFileSync(path.join(__dirname,'fixtures/worker-crypto-deep/transition.json'),'utf8'));
 const below=JSON.parse(fs.readFileSync(path.join(__dirname,'fixtures/worker-coin-history/transition.json'),'utf8'));
 const raw=require('./helpers/worker-userstore-preservation.cjs').peelTickerChanges(fs.readFileSync(path.join(__dirname,'..',t.path),'utf8'),t.path);   // 2026-12-22: the changed-ticker layer sits on top
 assert.equal(hash(raw),t.after_sha256);assert.equal(t.replacements.length,3);
 assert.equal(hash(require('./helpers/worker-userstore-preservation.cjs').peelCryptoDeep(raw,t.path)),t.before_sha256);assert.equal(t.before_sha256,below.after_sha256);
});
