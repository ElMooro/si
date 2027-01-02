// Puts the scores of study.js into the chart's record file: node scripts/indicator_record/write.js <out.json of study.js>
const fs=require('fs'),path=require('path'),F=path.join(__dirname,'..','..','jh-chart-ind-record.js'),R=JSON.parse(fs.readFileSync(process.argv[2],'utf8'));
const r1=x=>Math.round(x*10)/10, rec={}, tally={};
for(const id in R.tools){ const t=R.tools[id],b=t.buy.spx,s=t.sell.spx,A=t.buy.all,Z=t.sell.all,v=(a,k)=>a.length>1?a[k]:null, h=t.hold||[[null,null],[null,null]];
  const good=(x)=>[0,1].every(p=>x.spx[p].length>1&&x.spx[p][0]>=10&&x.spx[p][7]<=10&&x.all[p].length>1&&x.all[p][7]<=10);                         // beat turned-around days in both halves, on the index and on all markets
  const falls=[0,1].every(p=>b[p].length>1&&b[p][0]>=15&&b[p][5]>=R.any.spx[p][4]+3&&b[p][8]<=10&&A[p].length>1&&A[p][5]>R.any.all[p][4]);        // more 10% falls than usual after its buys, both halves, both lists
  const w=good(t.buy)||good(t.sell)?2:falls?1:0; tally[w]=(tally[w]||[]).concat(id);
  const n=x=>x==null?null:r1(x); rec[id]=[n(v(b[0],3)),b[0][0]||0,n(v(b[1],3)),b[1][0]||0,n(v(s[0],3)),s[0][0]||0,n(v(s[1],3)),s[1][0]||0,v(b[0],5),v(b[1],5),n(h[0][0]),h[0][1],n(h[1][0]),h[1][1],n(v(A[0],3)),n(v(A[1],3)),n(v(Z[0],3)),n(v(Z[1],3)),w]; }
const any={spx:[r1(R.any.spx[0][2]),r1(R.any.spx[1][2]),Math.round(R.any.spx[0][4]),Math.round(R.any.spx[1][4])],all:[r1(R.any.all[0][2]),r1(R.any.all[1][2])],held:[r1(R.held[0][0]),R.held[0][1],r1(R.held[1][0]),R.held[1][1]],days:R.days,markets:R.markets};
fs.writeFileSync(F,fs.readFileSync(F,'utf8').replace(/\/\*REC\*\/.*?\/\*REC\*\//,()=>'/*REC*/'+JSON.stringify(rec).replace(/"(\w+)":/g,'$1:')+'/*REC*/').replace(/\/\*ANY\*\/.*?\/\*ANY\*\//,()=>'/*ANY*/'+JSON.stringify(any).replace(/"(\w+)":/g,'$1:')+'/*ANY*/'));
console.log(JSON.stringify(tally));
