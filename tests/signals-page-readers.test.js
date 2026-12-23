const test=require('node:test'),assert=require('node:assert/strict'),fs=require('fs'),path=require('path'),vm=require('vm');
const page=fs.readFileSync(path.join(__dirname,'..','signals.html'),'utf8');
const fn=n=>{const a=page.indexOf('async function '+n+'('),b=page.indexOf('\n}',a);assert.ok(a>0,n);return page.slice(a,b+2);};
async function card(name,doc){
  const out={};
  const ctx={fetchJSON:async()=>doc,setStat:(id,s,l)=>{out.stat=[s,l];},set:(id,t)=>{out[id]=t;},setHTML:(id,t)=>{out[id]=t;},fmtSign:(v,d)=>v.toFixed(d)};
  vm.createContext(ctx);await vm.runInContext(fn(name)+';'+name+'()',ctx);return out;
}
test('the VIX card reads the 2.0 document',async()=>{
  const o=await card('loadVixCurve',{composite_regime:'NORMAL_CONTANGO',composite_signal:'Normal contango',current:{vix9d:15,vix:17.35,vix3m:20.13}});
  assert.deepEqual([...o.stat],['neutral','normal contango']);assert.equal(o['vc-headline'],'17.4');assert.equal(o['vc-meta'],'9D 15 · 30D 17.35 · 3M 20.13');
  assert.equal((await card('loadVixCurve',{composite_regime:'BACKWARDATED_STRESS',current:{}})).stat[0],'bad');
  assert.deepEqual([...(await card('loadVixCurve',{composite_regime:'STEEP_CONTANGO_GRIND',current:{}})).stat],['good','steep contango']);
});
test('missing readings say no data and are not counted as neutral',async()=>{
  assert.equal((await card('loadGex',{regime:'no_options_feed',spot:728.7})).stat[1],'no data');
  assert.equal((await card('loadOnchain',{btc:{}})).stat[1],'no data');assert.equal((await card('loadOnchain',{btc:{mvrv:0.97}})).stat[1],'accumulation');
  assert.equal((await card('loadOECD',{by_country:{}})).stat[1],'no data');
  assert.equal((await card('loadAaii',{latest:{bull_bear_spread:-0.01},extremes:{is_bullish_extreme:null,is_bearish_extreme:null}})).stat[1],'not judged');
});
