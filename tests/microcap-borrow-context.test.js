// The microcap float squeeze page shows the borrow context the engine carries beside each request record
// (2026-12-07, by the owner's word): one broker's indicative fee and the shares it offers, as two columns of the
// Requests table. No reading is written as no reading - never as a cheap borrow - and nothing else on the page moves.
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const root=path.join(__dirname,'..'),api=require('../jh-table-values.js'),M=require('../jh-microcap-observations.js');
const flush=async()=>{for(let i=0;i<3;i++)await new Promise(r=>setImmediate(r));};

function packet(){
 const record=(ticker,borrow)=>({ticker,acquisitions:[],latest_parsed_finra_date:'2026-12-04',price_evidence:{records:95,averages:{'30':{reported_volume_mean:1200.5},'60':{reported_volume_mean:900}}},finra_observations:[],borrow_rate:null,...(borrow===undefined?{}:{borrow_context:borrow})});
 return {measurement_contract:M.CONTRACT,generated_at:'2026-12-07T22:01:00+00:00',finra_acquisitions:[],finra_file_coverage:{files:[]},
  borrow_context:{status:'read',tickers_with_reading:3,source:{day:'2026-12-04'}},
  request_records:[
   record('DEAR',{status:'reading',as_of:'2026-12-04',fee:61.5,rebate:-57.2,available:4200,capped:false,fee_band:'50 to 100%',dear:true}),
   record('WILD',{status:'reading',as_of:'2026-12-04',fee:4438,available:0,capped:false}),
   record('EASY',{status:'reading',as_of:'2026-12-04',fee:0.25,available:10000000,capped:true}),
   record('GONE',{status:'not_in_the_brokers_file',as_of:'2026-12-04'}),
   record('NULL',null),
   record('OLD'),
   record('<img src=x>',{status:'reading',fee:'61.5',available:'<b>9</b>',capped:'yes'})]};
}

function page(p){
 const nodes=new Map();
 const get=id=>{
  if(!nodes.has(id)){
   const n={value:'',headers:[],querySelectorAll(selector){return selector.startsWith('button')?[]:this.headers;},scrollIntoView(){},setAttribute(k,v){this[k]=v;}};
   let html='',text='';
   Object.defineProperty(n,'innerHTML',{get:()=>html,set:v=>{html=v;text='';n.headers=[...v.matchAll(/<th\b[^>]*data-k="([^"]+)"[^>]*>/g)].map(m=>({dataset:{k:m[1]},setAttribute(k,v){this[k]=v;},focus(){}}));}});
   Object.defineProperty(n,'textContent',{get:()=>text,set:v=>{text=String(v);html='';n.headers=[];}});
   nodes.set(id,n);
  }
  return nodes.get(id);
 };
 const document={getElementById:get,activeElement:null};
 const ctx=vm.createContext({console,Date,Number,String,Array,Object,JSON,BigInt,Math,TextDecoder,Uint8Array,AbortController,setTimeout,clearTimeout,Promise,Error,document,
  JHTableValues:{...api,load:async()=>({packet:p,raw:JSON.stringify(p)})}});ctx.window=ctx;
 vm.runInContext(fs.readFileSync(path.join(root,'jh-microcap-observations.js'),'utf8'),ctx);
 for(const m of fs.readFileSync(path.join(root,'microcap-float-squeeze.html'),'utf8').matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/g))vm.runInContext(m[1],ctx);
 return {get};
}
const cells=html=>[...html.matchAll(/<tr>([\s\S]*?)<\/tr>/g)].slice(1).map(m=>[...m[1].matchAll(/<td>([\s\S]*?)<\/td>/g)].map(c=>c[1]));

test('the model carries the reading only where the engine says it read one',()=>{
 const rows=M.model(packet()).requests,by=Object.fromEntries(rows.map(r=>[r.ticker,r]));
 assert.deepEqual([by.DEAR.borrowFee,by.DEAR.borrowShares,by.DEAR.borrowCapped,by.DEAR.borrowNote],[61.5,4200,false,'']);
 assert.deepEqual([by.EASY.borrowFee,by.EASY.borrowShares,by.EASY.borrowCapped],[0.25,10000000,true]);
 assert.deepEqual([by.WILD.borrowFee,by.WILD.borrowShares],[4438,0],'zero shares on offer is a reading, not a gap');
 assert.deepEqual([by.GONE.borrowFee,by.GONE.borrowShares,by.GONE.borrowNote],[null,null,"Not in the broker's file"]);
 for(const t of ['NULL','OLD'])assert.deepEqual([by[t].borrowFee,by[t].borrowShares,by[t].borrowCapped,by[t].borrowNote],[null,null,false,'No reading'],t);
 const odd=by['<img src=x>'];assert.deepEqual([odd.borrowFee,odd.borrowShares,odd.borrowCapped],[null,null,false],'text is never read as a number, and only true is capped');
 assert.equal(rows.length,7);assert.ok(rows.every(r=>r.raw.borrow_rate===null),'the engine establishes no borrow rate of its own');
});

test('the Requests table shows the fee and the shares on offer, and writes no reading as no reading',async()=>{
 const s=page(packet());await flush();
 let h=s.get('board').innerHTML;assert.ok(!/Borrow fee/.test(h),'the flows table is as it was');
 s.get('mode').value='requests';s.get('mode').onchange();h=s.get('board').innerHTML;
 const heads=[...h.matchAll(/<th data-k="([^"]+)">([^<]*)<\/th>/g)].map(m=>[m[1],m[2]]);
 assert.deepEqual(heads.map(x=>x[0]),['index','ticker','count','matched','average30','average60','borrowFee','borrowShares','date','status']);
 assert.equal(heads[6][1],'Borrow fee, % a year (one broker, indicative)');assert.equal(heads[7][1],'Shares on offer to borrow');
 const rows=cells(h),by=Object.fromEntries(rows.map(r=>[r[1],r]));
 assert.deepEqual([by.DEAR[6],by.DEAR[7]],['61.50','4,200']);
 assert.deepEqual([by.WILD[6],by.WILD[7]],['4,438.00','0'],'a four-figure fee is written whole');
 assert.deepEqual([by.EASY[6],by.EASY[7]],['0.25','10,000,000 or more'],'the broker caps what it shows');
 assert.deepEqual([by.GONE[6],by.GONE[7]],['Not in the broker&#39;s file','Not in the broker&#39;s file']);
 for(const t of ['NULL','OLD'])assert.deepEqual([by[t][6],by[t][7]],['No reading','No reading'],t);
 assert.deepEqual([by.DEAR[4],by.DEAR[5],by.DEAR[2]],['1200.50','900.00','95'],'the older columns read as before');
 assert.ok(!h.includes('<img')&&!h.includes('<b>9</b>'),'nothing from the document is written as markup');
 assert.match(s.get('rows').textContent,/7 matching \/ 7 received requests/);
 s.get('mode').value='files';s.get('mode').onchange();assert.ok(!/Borrow fee/.test(s.get('board').innerHTML));
});

test('the borrow columns sort as numbers with the rows that have no reading last',()=>{
 const rows=M.model(packet()).requests;
 const order=d=>rows.slice().sort((a,b)=>api.compare(a,b,'borrowFee',d,'number')).map(r=>r.ticker);
 assert.deepEqual(order(-1).slice(0,3),['WILD','DEAR','EASY']);assert.deepEqual(order(1).slice(0,3),['EASY','DEAR','WILD']);
 for(const d of [1,-1])assert.deepEqual(order(d).slice(3).sort(),['<img src=x>','GONE','NULL','OLD'].sort());
});
