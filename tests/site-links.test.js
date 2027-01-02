// Every link from one page of the site to another opens a page that exists, and every moved page points at one that does.
const fs=require('fs'), path=require('path'), assert=require('assert');
const root=path.join(__dirname,'..');
const DENY=new Set(['aws','.github','scripts','ci','config','cloudflare','ops','docs','supabase','tools-src','chrome-extension','node_modules','_partials','_site','tests','vendor','.git','desktop','data','tools']);
const files=[];
(function walk(d,depth){ for(const e of fs.readdirSync(path.join(root,d),{withFileTypes:true})){ const r=d?d+'/'+e.name:e.name; if(e.isDirectory()){ if(depth===0&&(DENY.has(e.name)||e.name.startsWith('.'))) continue; walk(r,depth+1); } else if(/\.(html|js)$/.test(e.name)) files.push(r); } })('',0);
const pages=new Set(files.filter(f=>f.endsWith('.html')));
const NOT_LINKS=new Set(['jh-design.js','jh-moved-pages.js','jh-portfolio-core.js']); // lists of names and comments, nothing to press
const bad=[]; let seen=0;
for(const f of files){ if(NOT_LINKS.has(f)) continue; const s=fs.readFileSync(path.join(root,f),'utf8');
  for(const m of s.matchAll(/(?:href\s*[=:]\s*\\?|,)["'](\/?[A-Za-z0-9_][A-Za-z0-9_\/-]*\.html)(?=["'#?\\])/g)){ seen++; const u=m[1]; const p=u.startsWith('/')?u.slice(1):path.posix.normalize(path.posix.join(path.posix.dirname(f),u));
    if(!pages.has(p)&&!pages.has(u.replace(/^\//,''))) bad.push(f+' -> '+u); } }
assert(seen>3000,'read only '+seen+' links');
assert.deepStrictEqual([...new Set(bad)],[], 'links to pages that do not exist');
const {MOVED,to}=require('../jh-moved-pages.js');
for(const [a,b] of Object.entries(MOVED)){ assert(pages.has(b.slice(1)),a+' is sent to a page that does not exist: '+b); assert(!pages.has(a),a+' exists, so it has not moved'); }
assert.strictEqual(to('/best-setups'),'/master-board.html'); assert.strictEqual(to('/chart.html'),''); assert.strictEqual(to('/'),'');
console.log('site links ok:',seen,'links,',pages.size,'pages');
