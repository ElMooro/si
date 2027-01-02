// What a person presses on the chart is still there after leaving and coming back, every window draws, and nothing lies over the newest bars.
const test=require('node:test'), assert=require('node:assert/strict'), fs=require('fs'), path=require('path'), vm=require('vm'), crypto=require('crypto');
const root=path.join(__dirname,'..'), read=f=>fs.readFileSync(path.join(root,f),'utf8'), sha=s=>crypto.createHash('sha256').update(s).digest('hex');
const ledger=require('./helpers/chart-macro-line-preservation.cjs'), eng=read('jh-chart-engine.js');
function fn(name){ const a=eng.indexOf('  function '+name+'('); assert.ok(a>=0,name); let i=eng.indexOf('{',a),n=0; for(;i<eng.length;i++){ if(eng[i]==='{') n++; else if(eng[i]==='}'&&--n===0) break; } return eng.slice(a,i+1); }

test('the ledger takes this layer off first',()=>{
  const L=require('./fixtures/chart-keeps/pairs.json')['jh-chart-engine.js'];
  assert.equal(sha(ledger.peelRevx(eng,'jh-chart-engine.js')),L.after); assert.equal(sha(ledger.peelKeeps(eng,'jh-chart-engine.js')),L.before);   // Dec 28: trend reversal tools sit on top
});
test('TSI is the double-smoothed momentum ratio and has a value on every settled bar',()=>{
  const c=vm.createContext({}); vm.runInContext(fn('ema')+fn('tsi')+';this.t=tsi;',c);
  const up=Array.from({length:120},(_,i)=>({time:86400*i,close:100+i})), o=c.t(up);
  assert.ok(o.length>60,String(o.length)); assert.ok(o.every(p=>Math.abs(p.value-100)<1e-6),'only rises reads 100');
  const wave=Array.from({length:300},(_,i)=>({time:86400*i,close:100+10*Math.sin(i/9)})), w=c.t(wave);
  assert.ok(w.every(p=>Number.isFinite(p.value)&&Math.abs(p.value)<=100)&&w.some(p=>p.value>20)&&w.some(p=>p.value<-20));
});
test('no indicator feeds one smoothing straight into another without its closes',()=>{
  assert.ok(!/ema\(ema\([a-z]+,\s*\d+\),\s*\d+\)/.test(eng),'ema() reads .close and returns .value');
});
test('the time frame, the change view and the scale are saved, and a scale the chart picked itself is not',()=>{
  const c=vm.createContext({}); vm.runInContext(`var compare=[],scaleBeforeCmp=null,scaleBeforeAll=null,scaleMode=0,tf='1d',mode='price',kind='candles',keptSig=null,saves=0;function saveLay(){saves++;}`+fn('keptScale')+fn('keepView'),c);
  const run=s=>vm.runInContext(s,c);
  run('keepView()'); assert.equal(run('saves'),0,'opening the chart saves nothing');
  run("tf='1w';keepView()"); assert.equal(run('saves'),1); run('keepView()'); assert.equal(run('saves'),1,'a live price saves nothing');
  run("scaleMode=1;keepView()"); assert.equal(run('saves'),2); run("mode='yoy';keepView()"); assert.equal(run('saves'),3);
  run("scaleBeforeAll=0;scaleMode=1"); assert.equal(run('keptScale()'),0,'the All range picks Log by itself');
  run("scaleBeforeAll=null;compare=['QQQ'];scaleBeforeCmp=1;scaleMode=2"); assert.equal(run('keptScale()'),1,'compare picks % by itself');
  assert.match(eng,/mode:mode,scale:keptScale\(\)/); assert.match(eng,/if\(typeof lay\.mode==="string"\) mode=lay\.mode;/); assert.match(eng,/if\(s && !pick\("m"\)\) mode="price";/);
});
test('an indicator switched on from the search box is kept like any other',()=>{
  assert.match(eng,/push\("ind", ind\.n, function\(\)\{ window\.jhToggleIndicator\(ind\.id\); \}/);
  assert.match(eng,/push\("osc", o\.n, function\(\)\{ window\.jhToggleIndicator\(o\.id\); \}/);
});
test('the tags on the price axis are short',()=>{
  const c=vm.createContext({}); vm.runInContext(fn('axisTag')+';this.t=axisTag;',c);
  const all=[...new Set([...eng.matchAll(/title:"([^"]+)"/g),...read('jh-chart-quant.js').matchAll(/title: ?"([^"]+)"/g),...eng.matchAll(/,n:"([^"]+)",on:/g)].map(m=>m[1]))];
  assert.ok(all.length>150,String(all.length)); for(const t of all) assert.ok(c.t(t).length<=14&&c.t(t).length>0,t+' -> '+c.t(t));
  assert.equal(c.t('Vol MA 20 · complete windows'),'Vol MA 20'); assert.equal(c.t('EPS growth vs a year ago (pts)'),'EPS growth'); assert.equal(c.t('RSI 14'),'RSI 14');
});
test('a CryptoQuant window says when its history ended, and says so when there is none',()=>{
  assert.match(eng,/CryptoQuant has no history for this one/); assert.match(eng,/cqGap>7/); assert.match(eng,/stopped answering, not a current reading/);
});
test('the structure box is folded until wanted and leaves the chips beside it free to press',()=>{
  const s=read('jh-chart-structure.js'), a=read('jh-chart-auction.js');
  assert.match(s,/open = localStorage\.getItem\(K \+ "\.open"\) === "1" \? 1 : 0/); assert.match(s,/b\.style\.display = open \? "" : "none"/); assert.match(s,/--jh-struct-w/);
  assert.match(a,/left:var\(--jh-struct-w,8px\);bottom:var\(--jh-struct-b,36px\)/); assert.match(eng,/left:calc\(var\(--jh-struct-w,8px\) \+ var\(--jh-desk-w,0px\)\)/);
  assert.match(read('jh-tv-watchlist.js'),/#jhwl-toast\{[^}]*pointer-events:none/);
});
test('on a phone the icon rows fold into one button, and the watchlist has its own way out',()=>{
  const ui=read('jh-fred-ui.js'), w=read('jh-tv-watchlist.js');
  assert.match(ui,/@media\(max-width:620px\)\{\.jhfu-fold\{display:inline-flex!important\}\.jhfu-folded #legend \.jhfu-ql,\.jhfu-folded #legend \.jhfu-f\{display:none!important\}/);
  assert.match(ui,/"\.jhfu-fold\{display:none!important\}@media/,'nothing changes on a wider screen');
  assert.match(w,/act === "shut"\) \{ if \(root\.jhWatchUnpin\) root\.jhWatchUnpin\(\);/); assert.match(w,/#jhwl \.wl-shut\{display:none!important\}@media\(max-width:720px\)/);
});

test('a stock starred on its research page reaches the chart watchlist, once',()=>{
  const w=read('jh-tv-watchlist.js'), body=w.slice(w.indexOf('  function takeStars() {'), w.indexOf('  function noteTvDrop('));
  const D={seeded:true,order:['a'],lists:{a:{items:['NASDAQ:NVDA','SPY']}}}, saved=[];
  const run=new Function('D','root','addList','save',body+'return takeStars;')(D,{localStorage:{getItem:()=>JSON.stringify(['NVDA','KO','bad ticker!','ko'])}},(n,i,o)=>{D.lists[o.id]={name:n,items:i};},()=>saved.push(1));
  assert.equal(run(),1); assert.deepEqual(D.lists.stars.items,['KO']); assert.equal(run(),0);
  D.lists.stars.items=[]; assert.equal(run(),0,'taken out here stays out'); assert.equal(saved.length,1);
  assert.match(read('why.html'),/justhodl_watchlist_v1/); assert.match(w,/takeStars\(\); render\(\)/);
});
