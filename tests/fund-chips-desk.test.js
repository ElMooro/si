const test=require('node:test'),assert=require('node:assert/strict'),fs=require('fs'),path=require('path'),vm=require('vm');
const code=fs.readFileSync(path.join(__dirname,'..','jh-fund-chips.js'),'utf8');
async function load(table){
  const window={},asked=[];
  vm.runInNewContext(code,{window,document:{documentElement:{},querySelectorAll:()=>[]},MutationObserver:class{observe(){}},
    fetch:async u=>{asked.push(u);return u.includes('share-flows-desk/table.json')?{ok:!!table,json:async()=>table}:{ok:false};}});
  await window.JHF.ready;return{J:window.JHF,asked};
}
const cols=['ticker','read','sh_yoy_pct','buyback_net_yield_pct','market_cap','data_suspect','old'];
test('chips read the live share flows desk, not the file that stopped on 2026-09-26',async()=>{
  const {J,asked}=await load({engine:'justhodl-share-flows-desk',cols,rows:[['AAPL','SHRINKING',-1.917,1.741,4.96e12,false,false],['OLD','NEUTRAL',1,1,1e9,false,true],['BAD','NEUTRAL',1,1,1e9,true,false]]});
  assert.match(J.chips('AAPL'),/MCAP 4\.96T · SHARES -1\.9% 1y · NET BB 1\.7%/);assert.match(J.readline('AAPL'),/shrinking share count \(-1\.9%\/yr\)/);
  assert.equal(J.chips('OLD'),'');assert.equal(J.chips('BAD'),'');assert.equal(J.chips('ZZZ'),'');
  assert.ok(!asked.some(u=>u.includes('data/share-flows.json')));
});
test('no table, or another document, shows nothing',async()=>{
  assert.equal((await load(null)).J.chips('AAPL'),'');
  assert.equal((await load({engine:'x',cols,rows:[['AAPL','SHRINKING',-1,1,1e9,false,false]]})).J.chips('AAPL'),'');
});
