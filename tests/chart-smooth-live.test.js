// Khalid 2026-12-16 14:17 UTC: "4 hour chart is extremely slow to move".
//  Measured live first (ops 8107): Bitcoin's 4h chart was busy 3.5 s in 2 s of dragging (19.7 s with volume studies; 1h 85 s), SPY was smooth.
//  Causes: every 15 s live tick repainted the whole chart (and jh-chart-bbfix paints it again), and two New York clock lookups ran
//  toLocaleString once per bar. Fix: a tick that only moves the last candles updates those candles in place; the clock is kept per hour.
// Actual source functions; no network.
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm'),crypto=require('node:crypto');
const read=f=>fs.readFileSync(f,'utf8'),engine=read('jh-chart-engine.js'),inst=read('jh-chart-inst.js');
const ledger=require('./helpers/chart-macro-line-preservation.cjs');
const acorn={exports:{}};Function('exports','module',process.binding('natives')['internal/deps/acorn/acorn/dist/acorn'])(acorn.exports,acorn);
function nodes(src){const out=[],stack=[acorn.exports.parse(src,{ecmaVersion:'latest'})];while(stack.length){const n=stack.pop();if(!n||typeof n.type!=='string')continue;out.push(n);for(const k in n){const v=n[k];if(Array.isArray(v))for(const x of v)stack.push(x);else if(v&&typeof v.type==='string')stack.push(v);}}return out;}
const E=nodes(engine),I=nodes(inst);
function fn(src,all,name){const a=all.filter(n=>n.type==='FunctionDeclaration'&&n.id.name===name);assert.equal(a.length,1,name);return src.slice(a[0].start,a[0].end);}
function variable(src,all,name){const n=all.find(n=>n.type==='VariableDeclarator'&&n.id.name===name);assert.ok(n,name);return 'var '+src.slice(n.start,n.end)+';';}
const sha=s=>crypto.createHash('sha256').update(s).digest('hex');

function oldYMD(ts){var s=new Date(ts*1000).toLocaleString('en-US',{timeZone:'America/New_York',hour12:false});var p=s.match(/(\d+)\/(\d+)\/(\d+)/);return p?{y:+p[3],m:+p[1],d:+p[2]}:{y:1970,m:1,d:1};}
function oldClock(ts){var s=new Date(ts*1000).toLocaleString('en-US',{timeZone:'America/New_York',hour12:false});var p=s.match(/(\d+)\/(\d+)\/(\d+),?\s+(\d+):(\d+)/);if(!p)return{y:1970,m:1,d:1,hh:0,mm:0,min:0,key:'1970-1-1'};var hh=+p[4];if(hh===24)hh=0;return{y:+p[3],m:+p[1],d:+p[2],hh,mm:+p[5],min:hh*60+(+p[5]),key:p[3]+'-'+p[1]+'-'+p[2]};}
const stamps=[];for(let t=Date.UTC(2019,0,1)/1000;t<Date.UTC(2027,0,1)/1000;t+=7919)stamps.push(t);
// both daylight-saving changes of 2026 to the minute
for(const base of [Date.UTC(2026,2,8,6)/1000,Date.UTC(2026,10,1,5)/1000])for(let t=base;t<base+4*3600;t+=60)stamps.push(t);

test('the engine\'s New York date kept per hour matches the per-bar lookup it replaced',()=>{
 const c={};vm.createContext(c);vm.runInContext(variable(engine,E,'nyYMDMemo')+fn(engine,E,'nyYMD'),c);
 for(const t of stamps)assert.deepEqual({...c.nyYMD(t)},oldYMD(t),String(t));
 const a=c.nyYMD(stamps[0]);a.y=1;assert.notEqual(c.nyYMD(stamps[0]).y,1,'callers get their own copy');
});
test('the studies\' New York clock kept per hour matches the per-bar lookup it replaced, minutes included',()=>{
 const c={};vm.createContext(c);vm.runInContext(variable(inst,I,'nyMemo')+fn(inst,I,'nyClock'),c);
 for(const t of stamps)assert.deepEqual({...c.nyClock(t)},oldClock(t),String(t));
});

function series(points){const s={pts:points.map(p=>({...p})),updates:[],data(){return this.pts;},update(p){this.updates.push(p);this.pts[this.pts.findIndex(x=>x.time===p.time)]=p;}};return s;}
function bars(n){const out=[];for(let i=0;i<n;i++)out.push({time:1700000000+i*14400,open:100+i,high:102+i,low:99+i,close:101+i,volume:10+i});return out;}
function harness(over={}){
 const c={mode:'price',kind:'candles',quoted:[],roundBar:b=>({time:b.time,open:b.open,high:b.high,low:b.low,close:b.close}),reportedVolume:v=>Number.isFinite(v)?v:null,...over};
 c.lastBars=over.lastBars||bars(6);c.mainSeries=series(c.lastBars.map(b=>({time:b.time,open:b.open,high:b.high,low:b.low,close:b.close,color:'#39ff14'})));
 c.volSeries=series(c.lastBars.map(b=>({time:b.time,value:b.volume,color:'#123'})));c.quoteUI=d=>c.quoted.push(d);
 vm.createContext(c);vm.runInContext(fn(engine,E,'liveLight'),c);return c;
}
test('a tick that moves only the last candle updates it in place and keeps the frame, so nothing repaints',()=>{
 const c=harness(),frame=c.lastBars,d=bars(6);d[5]={...d[5],high:120,close:119,volume:99};
 assert.equal(c.liveLight(d),true);
 assert.equal(c.lastBars,frame,'same array, so the second painter sees no new frame');
 assert.equal(c.lastBars[5],d[5]);
 assert.equal(c.mainSeries.updates.length,1);assert.deepEqual({...c.mainSeries.updates[0]},{time:d[5].time,open:d[5].open,high:120,low:d[5].low,close:119,color:'#39ff14'});
 assert.equal(c.volSeries.updates.length,1);assert.equal(c.volSeries.updates[0].value,99);assert.equal(c.volSeries.updates[0].color,'#123');
 assert.equal(c.quoted.length,1);
});
test('a new candle, a changed older candle or another view still takes the full repaint',()=>{
 let c=harness(),d=bars(7);assert.equal(c.liveLight(d),false,'new candle');
 c=harness();d=bars(6);d[1]={...d[1],close:1};assert.equal(c.liveLight(d),false,'older candle revised');
 c=harness();d=bars(6);d[3]={...d[3],time:d[3].time+60};assert.equal(c.liveLight(d),false,'times moved');
 for(const over of [{kind:'heikin'},{mode:'pct'},{mainSeries:null}]){c=harness();Object.assign(c,over);d=bars(6);d[5]={...d[5],close:7};assert.equal(c.liveLight(d),false,JSON.stringify(over));}
 c=harness();c.mainSeries.pts.pop();d=bars(6);d[5]={...d[5],close:7};assert.equal(c.liveLight(d),false,'series holds other points');
 assert.equal(harness().mainSeries.updates.length,0);
});
test('a coin frame whose volume the page rescaled is compared on prices, and the live volume is put on the same scale',()=>{
 const raw=bars(6).map(b=>({...b,close:60000+b.close,open:60000+b.open,high:60000+b.high,low:60000+b.low,volume:1500+b.time%7}));
 const shown=raw.map(b=>({...b,volume:b.volume*b.close}));shown.__jhVol=1;
 const c=harness({lastBars:shown}),d=raw.map(b=>({...b}));d[5]={...d[5],close:d[5].close+50,volume:900};
 assert.equal(c.liveLight(d),true,'interior volumes differ only by the page\'s rescale');
 assert.equal(c.lastBars[5].volume,900*d[5].close);assert.equal(c.volSeries.updates[0].value,900*d[5].close);assert.equal(d[5].volume,900,'the fetched bar is left as it came');
 const c2=harness({lastBars:shown.slice()});c2.lastBars.__jhVol=1;const d2=raw.map(b=>({...b}));d2[2]={...d2[2],close:1};assert.equal(c2.liveLight(d2),false,'a price revision still repaints');
 const plain=harness(),d3=bars(6);d3[2]={...d3[2],volume:1};assert.equal(plain.liveLight(d3),false,'without the rescale a volume revision still repaints');
});
test('the live tick tries the in-place update first and falls back to a repaint',()=>{
 const t=fn(engine,E,'tickLive');
 assert.ok(t.includes('try{ light=liveLight(d); }catch(eL){ light=false; }'));
 assert.ok(t.includes('if(!light && JSON.stringify(lastBars)!==JSON.stringify(d)){ await paint(d); }'));
 assert.ok(read('chart.html').includes('&nonav=20261216&smooth=20261216b&'),'chart.html fetches the new engine');
});
test('the layer is ledgered on top of the navigator removal and comes off cleanly',()=>{
 const L=JSON.parse(read('tests/fixtures/chart-smooth-live/pairs.json'));
 for(const f of ['jh-chart-engine.js','chart.html']){const raw=read(f);assert.equal(sha(raw),L[f].after,f);assert.equal(sha(ledger.peelSmoothLive(raw,f)),L[f].before,f);}
});
