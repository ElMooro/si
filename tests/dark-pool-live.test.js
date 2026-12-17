const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const ROOT=path.join(__dirname,'..'),code=fs.readFileSync(path.join(ROOT,'jh-dark-pool-live.js'),'utf8');
function load(){const window={};vm.runInNewContext(code,{window,document:{readyState:'loading',addEventListener(){}},fetch:()=>new Promise(()=>{})});return window.JHDarkPoolLive;}
const row=(t,ats,chg)=>({t,n:t+' Inc',ats,ats_pct:12.3,ats_chg:chg});
const D={as_of:{T1:'2026-11-23',T2:'2026-11-09'},totals:[['2026-11-02',1.3e12,1.6e12,0,0,6.4e12,20.62,45.83],['2026-11-09',9.5e11,1.4e12,0,0,4.9e12,19.25,48.25]],
 boards:{largest:[row('NVDA',4e10,19.1),row('SPY',3e10,-19.4)],rise:[row('NVDL',7e8,491)],share_rise:[],fall:[row('X',1e8,-60)]}};
test('S&P 500 fund goes first, the board keeps its order after it',()=>{
 const J=load();assert.deepEqual(J.spxFirst(D.boards.largest).map(r=>r.t),['SPY','NVDA']);
});
test('panel shows the newest week, both shares, the full-desk link and the older-record note',()=>{
 const h=load().html(D,'Oct 16, 2026');
 assert.match(h,/\$950\.0B/);assert.match(h,/19\.3%/);assert.match(h,/48\.3%/);assert.match(h,/-1\.4 pts on the week/);
 assert.match(h,/institutional-money\.html\?tab=dark/);assert.match(h,/last updated Oct 16, 2026/);
 assert.ok(h.indexOf('>SPY<')<h.indexOf('>NVDA<'));assert.match(h,/<svg class="dpl-chart"/);
});
test('both off-exchange pages load the panel',()=>{
 for(const f of ['dark-pool.html','offexchange-research.html'])assert.match(fs.readFileSync(path.join(ROOT,f),'utf8'),/jh-dark-pool-live\.js/);
});
