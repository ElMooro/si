const test=require('node:test'),assert=require('node:assert/strict'),fs=require('fs'),path=require('path'),vm=require('vm');
const page=fs.readFileSync(path.join(__dirname,'..','fundamental-graphs.html'),'utf8');
const a=page.indexOf('let SECMED=null;'),b=page.indexOf('const MCACHE={}',a),code=page.slice(a,b)+';globalThis.go=async()=>{await ensureSecmed();return secMedFor("pe_ttm")};';
async function run(own){
  const ctx={PX:'/',S:{sec:true,syms:['X']},DCACHE:{X_q:{profile:{sector:'Technology'}}},basePer:()=>'q',
    fetch:async u=>({ok:true,json:async()=>u.includes('market-scatter')?{sector_medians:{Technology:{n:90,med:{pe:31.2,ps:null}}}}:own})};
  vm.createContext(ctx);vm.runInContext(code,ctx);return ctx.go();
}
test('empty sector medians are replaced by the market scatter medians',async()=>{assert.equal((await run({sectors:{}})).v,31.2);});
test('its own medians stay first',async()=>{assert.equal((await run({sectors:{Technology:{pe_ttm:20}}})).v,20);});
