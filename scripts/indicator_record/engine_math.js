// The formulas of jh-chart-engine.js as plain functions, read from the file itself, so a test or a study runs what the chart runs.
const fs=require('fs');
module.exports=function(file){
  const src=fs.readFileSync(file,'utf8'), L=src.split('\n');
  const a=L.findIndex(x=>/^  function reportedVolume\(/.test(x)), b=L.findIndex(x=>/^  function rvolAt\(/.test(x));
  let e=b; while(!/^  }/.test(L[e])) e++;
  const m=L.findIndex(x=>/^  function sma\(d,n\)/.test(x)), z=L.findIndex(x=>/^  function htfRsi\(/.test(x));
  let y=z; while(!/^  }\s*$/.test(L[y])) y++;
  const body=L.slice(a,e+1).join('\n')+'\n'+L.slice(m,y+1).join('\n');
  const names=[...body.matchAll(/^  function ([A-Za-z0-9_]+)\(/gm)].map(x=>x[1]);
  return new Function('window','active','tf','lastBars','UP','DN','loadSpxDaily','klines','paint','lastBenchName', body+'\nreturn {'+[...new Set(names)].join(',')+'};')({}, '^GSPC','1d',[],'#089981','#f23645',()=>Promise.resolve([]),()=>Promise.resolve([]),()=>{},'SPX');
};
