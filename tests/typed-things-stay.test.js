// What is typed on a page is still there after leaving and coming back, and a list that did not load is never written over.
const test=require('node:test'), assert=require('node:assert/strict'), fs=require('fs'), path=require('path'), vm=require('vm');
const read=f=>fs.readFileSync(path.join(__dirname,'..',f),'utf8');
function page(api){
  const html=read('watchlist.html'), code=[...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map(m=>m[1]).find(s=>s.includes('function markDirty'));
  const els={}, el=id=>els[id]||(els[id]={value:'',textContent:'',className:'',disabled:false,innerHTML:'',style:{},classList:{add(){},remove(){}},addEventListener(){},querySelectorAll(){return [];}});
  const timers=[], calls=[], on={};
  const c={console,JSON,Object,Array,Promise,Date,Math,String,Error,document:{getElementById:el,querySelector:()=>el('q'),querySelectorAll:()=>[],createElement:()=>el('new'),addEventListener(){}},
    localStorage:{removeItem(){},getItem(){return null;},setItem(){}},setInterval(){},clearTimeout(i){if(i)timers[i-1]=null;},setTimeout(f){timers.push(f);return timers.length;},
    fetch:async(u,o)=>{const body=o&&o.body?JSON.parse(o.body):null;calls.push(body);const j=await api(body);return {ok:j.ok!==false,status:j.ok===false?500:200,json:async()=>j};}};
  c.window=c; c.JustHodlAuth={getUser:()=>({id:'u'})}; c.JustHodlPrivateArtifacts={ready:async()=>{}}; c.addEventListener=(n,f)=>{on[n]=f;};
  vm.createContext(c); vm.runInContext(code,c); const run=s=>vm.runInContext(s,c), settle=async()=>{for(let i=0;i<12;i++)await new Promise(r=>setImmediate(r));};
  const tick=async()=>{const t=timers.splice(0,timers.length,...timers.map(()=>null));for(const f of t)if(f)f();await settle();};
  return {run,settle,tick,calls,els,on};
}
const list=(v,w)=>({ok:true,watchlist:{version:v,categories:{holdings:['SPY'],watching:w,research:[],exit_zone:[]},tags:{},settings:{}}});
test('a ticker added on the watchlist page saves itself, with the rest of the list',async()=>{
  let v=3, w=['NVDA']; const p=page(b=>{ if(b){ v++; w=b.categories.watching; } return list(v,w); }); await p.settle();
  p.run("$('quickAdd').value='KO';$('quickAddCategory').value='watching';quickAddTicker()"); assert.equal(p.run('DIRTY'),true);
  let held=0; p.on.beforeunload({preventDefault(){held=1;}}); assert.equal(held,1,'leaving in between asks first');
  await p.tick(); const sent=p.calls.filter(Boolean); assert.equal(sent.length,1); assert.deepEqual(sent[0].categories,{holdings:['SPY'],watching:['KO','NVDA'],research:[],exit_zone:[]});
  assert.equal(p.run('DIRTY'),false);
});
test('a list that could not be read is never written over',async()=>{
  const p=page(()=>({ok:false})); await p.settle(); p.run("$('quickAdd').value='KO';$('quickAddCategory').value='watching';quickAddTicker()"); await p.tick();
  p.run('saveWatchlist()'); await p.settle(); assert.equal(p.calls.filter(Boolean).length,0);
});
test('one failed refresh leaves the list on screen',async()=>{
  let bad=false; const p=page(()=>bad?{ok:false}:list(3,['NVDA'])); await p.settle(); bad=true; p.run('reloadFromServer()'); await p.settle(); assert.equal(p.run('DRAFT.categories.watching.join()'),'NVDA');
});
test('the portfolio builder keeps the amounts typed into it',()=>{
  const s=read('jh-portfolio-builder.js'); assert.match(s,/save\(\{ value: \$\('pb-value'\)\.value \}\)/); assert.match(s,/if \(st\.value\) \$\('pb-value'\)\.value = st\.value;/); assert.match(s,/if \(st\.hedge_value\)/);
});

test("the alert page says what reached Telegram, not that alerts are delivered", () => {
  const h = require("node:fs").readFileSync(require("node:path").join(__dirname, "..", "alerts.html"), "utf8");
  assert.ok(!h.includes("alerts delivered to Telegram")); assert.match(h, /D\.last_sent_date\?/); assert.match(h, /no alert has reached Telegram/);
});
