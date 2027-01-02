const test=require('node:test'),assert=require('node:assert/strict'),fs=require('fs'),path=require('path'),vm=require('vm');
const page=fs.readFileSync(path.join(__dirname,'..','squeeze.html'),'utf8');
const a=page.indexOf('  // ---------- CROWDED SHORTS'),b=page.indexOf('  // ---------- LIVE TAPE',a);
function draw(si,fv){
  const el={},ctx={si,fv,esc:String,fmtPct:(v,d)=>v==null?'—':v.toFixed(d)+'%',fmtNum:(v,d)=>v==null?'—':v.toFixed(d),fmtZ:v=>v==null?'—':String(v),document:{getElementById:i=>el[i]=el[i]||{}}};
  vm.runInNewContext(page.slice(a,b),ctx);return el;
}
const row=(f,d,v)=>({short_float_pct:f,short_ratio:d,avg_volume:v});
test('crowded and days-to-cover tables rank the market file when FINRA publishes no lists',()=>{
  const e=draw({contract:'short-interest-original-research.v1'},{by_ticker:{BIG:row(47,6,900),LOW:row(6,20,900),THIN:row(90,9,10),BAD:row(285,9,900),NONE:row(null,3,900)}});
  assert.ok(e.crowded.innerHTML.indexOf('BIG')<e.crowded.innerHTML.indexOf('LOW'));assert.doesNotMatch(e.crowded.innerHTML,/THIN|BAD|NONE/);
  assert.ok(e.highdtc.innerHTML.indexOf('LOW')<e.highdtc.innerHTML.indexOf('BIG'));assert.match(e.covering.innerHTML,/No reading/);
});
test('without either file nothing is claimed',()=>{const e=draw(null,null);for(const k of ['crowded','highdtc','squrisk'])assert.match(e[k].innerHTML,/No reading/);});
