/* Native credit: exact source units, dated comparisons and explicit scenarios. */
(function(root){
 'use strict';
 const PREFIX='data/credit-research/',CURRENT='data/credit-stress.json';
 const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
 const finite=v=>typeof v==='number'&&Number.isFinite(v);
 const fmt=(v,d=3)=>finite(v)?(Object.is(v,-0)?0:v).toLocaleString('en-US',{maximumFractionDigits:d}):'Unavailable';
 const safe=key=>/^data\/credit-research\/(?:runs|inputs|outputs|compilers)\/[a-f0-9]{64}\.(?:json|py)$/.test(key||'');
 const link=(key,label)=>safe(key)?'<a href="/'+key+'">'+esc(label)+'</a>':esc(label+' unavailable');
 const permissions=['forecast_qualified','calls_eligible','sizing_eligible','execution_eligible'];
 const typed=p=>p?.contract==='credit-native-research.v1'&&p.call===null&&p.portfolio_action==='WAIT'&&permissions.every(k=>p[k]===false)&&p.measurements&&typeof p.measurements==='object'&&!Array.isArray(p.measurements)&&Array.isArray(p.source_evidence);
 function clock(value){
  if(typeof value!=='string'||!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/.test(value))return NaN;
  const day=Date.parse(value.slice(0,10)+'T00:00:00Z');
  return finite(day)&&new Date(day).toISOString().slice(0,10)===value.slice(0,10)?Date.parse(value):NaN;
 }
 function collectionState(p,now=Date.now()){
  const generated=clock(p?.generated_at),due=clock(p?.freshness?.pipeline_check_due_at);
  if(!finite(now)||!finite(generated)||!finite(due)||due<=generated)return 'invalid';
  let limit=Math.min(due,generated+36*3600000);
  if(Object.prototype.hasOwnProperty.call(p.freshness,'collection_policy')){
   const expected=collectionPolicy(p.generated_at);
   if(p.version!=='2.1.0'||!expected||JSON.stringify(stable(expected))!==JSON.stringify(stable(p.freshness.collection_policy))||due!==clock(expected.pipeline_check_due_at))return 'invalid';
   limit=due;
  }else if(p.version!=='2.0.0')return 'invalid';
  if(now<generated)return 'future';
  return now<limit?'within_age_ceiling':'expired';
 }
 function collectionPolicy(generatedAt){
  const generated=clock(generatedAt);if(!finite(generated))return null;
  const origin=new Date(generated);origin.setUTCHours(0,0,0,0);
  for(let offset=0;offset<8;offset++){
   const day=origin.getTime()+offset*86400000;if([0,6].includes(new Date(day).getUTCDay()))continue;
   for(const minutes of [1200,1330]){
    const next=day+minutes*60000;if(next<=generated)continue;
    const iso=t=>new Date(t).toISOString().replace('.000Z','+00:00');
    return {contract:'credit-collection-cadence.v1',timezone:'UTC',weekdays:[0,1,2,3,4],collection_times:['20:00','22:10'],
     next_collection_at:iso(next),completion_allowance_seconds:300,pipeline_check_due_at:iso(next+300000),
     basis:'Next existing weekday collection opportunity plus the observed 300-second native timeout. Not a provider release or holiday calendar.',
     provider_release_calendar_verified:false,successful_collection_asserted:false};
   }
  }
  return null;
 }
 function current(p,now=Date.now()){return collectionState(p,now)==='within_age_ceiling';}
 function rowCurrent(p,m,now=Date.now()){
  if(!m||!current(p,now)||m.quality?.status!=='within_age_ceiling'||!finite(m.value_pct))return false;
  const date=m.observation_date,day=typeof date==='string'&&/^\d{4}-\d{2}-\d{2}$/.test(date)?Date.parse(date+'T00:00:00Z'):NaN;
  if(!finite(day)||new Date(day).toISOString().slice(0,10)!==date)return false;
  return day<=now&&now<Math.min(clock(m.source_valid_until),day+6*86400000);
 }
 function comparisonCurrent(p,c,now=Date.now()){
  if(!c||c.current_comparison_available!==true||c.both_latest_dates_match!==true||!finite(c.value_bps))return false;
  if(comparisonTrace(p,c).status!=='reproduced')return false;
  const left=p.measurements?.[c.left_series_id],right=p.measurements?.[c.right_series_id];
  return rowCurrent(p,left,now)&&rowCurrent(p,right,now)&&left.observation_date===right.observation_date&&
   c.observation_date===left.observation_date&&c.left_latest_date===left.observation_date&&c.right_latest_date===right.observation_date;
 }
 function clockNotice(p,now){
  const state=collectionState(p,now);
  return state==='within_age_ceiling'?'The collection is within its age ceiling. Each observation is checked separately; this is not verified release-calendar freshness.':
   state==='expired'?'The collection deadline has passed. Dated readings remain visible; current use is withheld.':
   state==='future'?'The publication clock is in the future. Dated readings remain visible; current use is withheld.':
   'The collection clocks could not be verified. Dated readings remain visible; current use is withheld.';
 }
 const comparisonLabel=(p,c,now)=>comparisonCurrent(p,c,now)?'Current use: within age ceiling; both latest dates match.':'Current use: withheld. Any value shown is dated comparison context.';
 function publisher(sid,label){return /^[A-Z0-9_]+$/.test(sid||'')?'<a href="https://fred.stlouisfed.org/series/'+sid+'">'+esc(label||sid)+'</a>':esc(label||sid);}
 // Fixed integer scale matches the native provider's at-most-twelve decimal
 // places. Do not subtract rounded card values or coerce null into zero.
 const DECIMAL_SCALE=1000000000000n;
 function exactDecimal(value){
  if(typeof value!=='string'||value.length>32||! /^-?\d{1,6}(?:\.\d{1,12})?$/.test(value))return null;
  const negative=value.startsWith('-'),parts=value.replace(/^-/,'').split('.');
  const n=BigInt(parts[0])*DECIMAL_SCALE+BigInt((parts[1]||'').padEnd(12,'0'));
  return negative?-n:n;
 }
 function decimalText(n){
  const sign=n<0n?'-':'',a=n<0n?-n:n,tail=String(a%DECIMAL_SCALE).padStart(12,'0').replace(/0+$/,'');
  return sign+String(a/DECIMAL_SCALE)+(tail?'.'+tail:'');
 }
 function nativeShown(n){
  const a=n<0n?-n:n,unit=1000000n,r=a%unit;let q=a/unit;
  if(r>unit/2n||(r===unit/2n&&q%2n===1n))q++;
  // Native Decimal uses half-even at six places, preserving tiny nonzero values.
  return q===0n&&a!==0n?Number(n)/Number(DECIMAL_SCALE):Number(n<0n?-q:q)/1000000;
 }
 function comparisonTrace(p,c){
  const out={status:'unavailable',reason:'Matching retained terms are unavailable.',terms:[],equation:null};
  if(!c||c.unit!=='basis_points'||permissions.some(k=>c[k]!==false))return out;
  const pairs={bbb_minus_aaa:['BAMLC0A4CBBB','BAMLC0A1CAAA'],ccc_minus_bb:['BAMLH0A3HYC','BAMLH0A1HYBB'],
   hy_minus_ig:['BAMLH0A0HYM2','BAMLC0A0CM'],em_hy_minus_us_hy:['BAMLEMHBHYCRPIOAS','BAMLH0A0HYM2']};
  if(pairs[c.id]?.[0]!==c.left_series_id||pairs[c.id]?.[1]!==c.right_series_id)return out;
  const day=c.observation_date,stamp=typeof day==='string'&&/^\d{4}-\d{2}-\d{2}$/.test(day)?Date.parse(day+'T00:00:00Z'):NaN;
  if(!finite(stamp)||new Date(stamp).toISOString().slice(0,10)!==day)return out;
  const inventory=Array.isArray(p?.source_evidence)?p.source_evidence:[];
  out.terms=['left','right'].map(side=>{
   const sid=c[side+'_series_id'],m=p?.measurements?.[sid];
   return {side,series_id:sid,label:m?.meta?.name||sid,date:day,row_index:c[side+'_original_row_index'],value_pct:null,
    evidence:inventory.filter(e=>e?.series_id===sid).map(e=>({kind:e.kind,sha256:e.sha256,bytes:e.bytes,acquired_at:e.acquired_at}))};
  });
  const integers=[];let sourcesComplete=true;
  for(const side of ['left','right']){
   const sid=c[side+'_series_id'],m=p?.measurements?.[sid],index=c[side+'_original_row_index'];
   const evidence=inventory.filter(e=>e?.series_id===sid);
   if(!m||m.series_id!==sid||m.kind!=='oas'||m.source_unit!=='Percent'||m.unit!=='percent'||permissions.some(k=>m[k]!==false))return out;
   if(m.observation_date!==day||c[side+'_latest_date']!==day||!Number.isSafeInteger(index)||index<0||m.original_row_index!==index)return out;
   const n=exactDecimal(m.exact?.value_pct);
   if(n===null||!finite(m.value_pct)||m.value_pct!==nativeShown(n)||m.value_bps!==nativeShown(n*100n))return out;
   out.terms[side==='left'?0:1].value_pct=decimalText(n);integers.push(n);
   sourcesComplete=sourcesComplete&&evidence.length===2&&['definition','observations'].every(kind=>evidence.filter(e=>e.kind===kind).length===1)&&
    evidence.every(e=>e.provider==='fred'&&/^[a-f0-9]{64}$/.test(e.sha256||'')&&Number.isSafeInteger(e.bytes)&&e.bytes>0&&finite(clock(e.acquired_at))&&clock(e.acquired_at)<=clock(p.generated_at));
  }
  const pp=integers[0]-integers[1],bp=pp*100n;
  out.equation='100 × ('+decimalText(integers[0])+' − '+decimalText(integers[1])+') = '+decimalText(bp)+' bp';
  if(!finite(c.value_bps)||!finite(c.value_pp)||c.value_bps!==nativeShown(bp)||c.value_pp!==nativeShown(pp)){
   out.status='mismatch';out.reason='The retained comparison differs from its exact terms.';return out;
  }
  if(!sourcesComplete){out.reason='The comparison matches, but its source-reference inventory is incomplete or ambiguous.';return out;}
  out.status='reproduced';out.reason='Subtraction reproduced from exact terms in this retained packet. This browser has not read the protected provider originals.';return out;
 }
 function traceDetails(p,c){
  const trace=comparisonTrace(p,c);
  return '<details class="credit-comparison-trace"><summary>Trace calculation: '+esc(c.label||c.id)+'</summary><p>'+esc(trace.reason)+'</p>'+
   (trace.equation?'<p><code>'+esc(trace.equation)+'</code></p><p>Terms are source percent; multiplying the percentage-point difference by 100 gives basis points.</p>':'')+
   trace.terms.map(t=>'<div><h4>'+esc(t.side==='left'?'Left term':'Right term')+' · '+publisher(t.series_id,t.label)+'</h4><p>'+esc(t.series_id)+' · '+esc(t.date)+' · '+(t.value_pct===null?'Exact term unavailable':esc(t.value_pct)+' %')+'</p><p>Provider observation array index (zero-based): '+(Number.isSafeInteger(t.row_index)&&t.row_index>=0?String(t.row_index):'Unavailable')+'</p>'+t.evidence.map(e=>'<p>'+esc(e.kind)+' · '+fmt(e.bytes)+' bytes · acquired '+esc(e.acquired_at)+'<br><code>'+esc(e.sha256)+'</code></p>').join('')+'</div>').join('')+
   '<p>Rows refer to the retained response vintage, not today’s provider page. A matched equation does not establish currentness, independent evidence or investment permission.</p></details>';
 }
 function render(p,now=Date.now()){
  if(!typed(p))return '<section class="notice" role="alert"><h2>Verified credit research unavailable</h2><p>The native measurement contract could not be established.</p></section>';
  const rows=Object.values(p.measurements),fresh=rows.filter(m=>rowCurrent(p,m,now)).length;
  let html='<section class="notice"><p class="eyebrow">CREDIT OBSERVATIONS</p><h2>Compensation, dispersion and source quality</h2><p><span data-credit-age-count>'+fresh+' of '+rows.length+' measurements pass the current age checks.</span> Collected '+esc(p.generated_at)+'.</p><p>Trade status: WAIT · this research supplies no qualified return forecast or target position.</p>';
  html+='<p data-credit-clock-notice role="status">'+esc(clockNotice(p,now))+'</p>';
  html+='<p>'+link(p.replay?.manifest_key,'Run evidence')+' · <a href="/data/credit-stress.json">Download current packet</a> · <button type="button" data-credit-refresh>Refresh</button></p></section>';
  html+='<section><h2>Credit snapshot</h2><div class="grid">'+[['BAMLH0A0HYM2','US high yield OAS'],['BAMLC0A0CM','US investment grade OAS'],['BAMLEMCBPIOAS','EM corporate plus OAS'],['T10Y2Y','US Treasury 10y minus 2y']].map(([sid,label])=>{
   const m=p.measurements[sid]||{};return '<article><h3>'+esc(label)+'</h3><p class="value">'+fmt(m.value_bps)+' <small>bp</small></p><p>'+fmt(m.value_pct)+' '+(sid==='T10Y2Y'?'percentage points':'%')+' · '+esc(m.observation_date||'unavailable')+'</p><p class="muted">'+(sid==='BAMLEMCBPIOAS'?'Mixed investment-grade and below-investment-grade corporate/quasi-government debt.':sid==='T10Y2Y'?'Difference between two Treasury yields.':'Provider model-based option-adjusted spread.')+'</p><p>'+publisher(sid,'Source definition')+' · '+'<span data-credit-measurement-status="'+esc(sid)+'">'+(rowCurrent(p,m,now)?'Within age ceiling':'Withheld')+'</span>'+'</p></article>';
  }).join('')+'</div></section>';
  html+='<section><h2>Compare matched observation dates</h2><div class="grid">'+Object.values(p.comparisons||{}).map(c=>'<article><h3>'+esc(c.label)+'</h3><p class="value">'+fmt(c.value_bps)+' <small>bp</small></p><p>'+esc(c.observation_date||'No matched date')+' · publication status: '+esc(c.status)+'</p><p class="muted" data-credit-comparison-status="'+esc(c.id)+'">'+esc(comparisonLabel(p,c,now))+'</p><p>'+publisher(c.left_series_id,'Left series')+' − '+publisher(c.right_series_id,'right series')+'</p>'+traceDetails(p,c)+'</article>').join('')+'</div><p class="muted">These index differences include changes in rating, maturity, currency and sector composition. They are not pure default premiums or executable spreads.</p></section>';
  html+='<section><h2>Explore the credit measurements</h2><div class="controls"><label for="credit-unit">Display units</label><select id="credit-unit"><option value="bp">Basis points</option><option value="pct">Source percent / percentage points</option></select></div><div id="credit-measurements"></div></section>';
  html+='<section><h2>Inspect a calculation</h2><label for="credit-series">Series</label><select id="credit-series">'+rows.map(m=>'<option value="'+esc(m.series_id)+'"'+(m.series_id==='BAMLH0A0HYM2'?' selected':'')+'>'+esc(m.meta?.name||m.series_id)+' · '+esc(m.series_id)+'</option>').join('')+'</select><div id="credit-detail"></div></section>';
  html+='<section><h2>Test a position’s spread sensitivity</h2><p>Illustrative inputs. Replace them with a position’s signed market value and measured spread duration. This is an isolated first-order spread shock, not a trade recommendation.</p><div class="scenario-grid"><label>Signed market value (USD)<input id="credit-exposure" type="number" value="1000000" step="1000" min="-1000000000000" max="1000000000000"></label><label>Spread duration (years)<input id="credit-duration" type="number" value="5" step="0.1" min="0" max="100"></label><label>Spread shock (bp)<input id="credit-shock" type="number" value="100" step="10" min="-10000" max="10000"></label></div><div id="credit-scenario" aria-live="polite"></div><p class="muted">Wider spreads usually lower a long position’s price under this approximation. Rate duration, convexity, currency, carry, defaults and liquidity effects are excluded. Large shocks can invalidate the linear approximation.</p><p><a href="/position-sizer.html">Open Portfolio scenarios</a> to examine entered exposures and additional risks.</p></section>';
  html+='<section class="two"><article><h2>What these measurements mean</h2><p>'+esc(p.definitions?.oas)+'</p><p>'+esc(p.definitions?.effective_yield)+'</p><p>'+esc(p.definitions?.maturity_buckets)+'</p><p>'+esc(p.definitions?.em_corporate_plus)+'</p></article><article><h2>Timing and evidence</h2><p>'+esc(p.freshness?.source_age_rule)+'</p><p>Pipeline check due '+esc(p.freshness?.pipeline_check_due_at)+'. No source release time is invented.</p><p>Recorded deadline rule: '+esc(p.freshness?.collection_policy?.basis||'Legacy collection cap of 36 hours; observation-age ceilings apply separately.')+'</p><p>'+esc(p.definitions?.weekends)+'</p><p>'+esc(p.quality?.independence_note)+'</p></article></section>';
  html+='<section><h2>Reproduction and history</h2><p>The authorized AWS runner re-executes the calculations from complete retained FRED definitions and observations before publication. This page verifies the run and exact retained output. Original index responses remain in the protected source archive.</p><p>All 28 source identities remain in the inventory. Statistics show the actual returned window; no five-year or all-time coverage is inferred from a shorter response.</p><p>'+esc(p.definitions?.vintage)+'</p><details><summary>Previous public history</summary><p>The prior history packet remains dated and unchanged. It is not an input to these native calculations and has no native replay or forecasting qualification.</p><p><a href="/data/credit-stress-history.json">Inspect the legacy history packet</a></p></details></section>';
  return html;
 }
 function table(p,unit,now=Date.now()){
  if(!['bp','pct'].includes(unit))return '';
  const groups=[['oas','Option-adjusted spreads'],['effective_yield','Effective yields and maturity baskets'],['treasury_slope','Treasury curve context']];
  return groups.map(([kind,title])=>'<h3>'+title+'</h3><div class="table-wrap" tabindex="0" role="region" aria-label="'+title+'"><table><thead><tr><th>Series</th><th>Value</th><th>Observed</th><th>Change (bp)</th><th>Previous observation</th><th>Current use</th></tr></thead><tbody>'+Object.values(p.measurements).filter(m=>(m.kind||((m.series_id||'').endsWith('EY')?'effective_yield':m.series_id==='T10Y2Y'?'treasury_slope':'oas'))===kind).map(m=>'<tr><td>'+publisher(m.series_id,m.meta?.name||m.series_id)+'</td><td>'+fmt(m[unit==='bp'?'value_bps':'value_pct'])+' '+(unit==='bp'?'bp':kind==='treasury_slope'?'pp':'%')+'</td><td>'+esc(m.observation_date||'unavailable')+'</td><td>'+fmt(m.change_bps)+'</td><td>'+esc(m.previous_observation_date||'unavailable')+(finite(m.comparison_gap_days)?' · '+fmt(m.comparison_gap_days)+' calendar days':'')+'</td><td data-credit-measurement-status="'+esc(m.series_id)+'">'+(rowCurrent(p,m,now)?'Within age ceiling':'Withheld')+'</td></tr>').join('')+'</tbody></table></div>').join('');
 }
 function detail(p,sid){
  const m=p.measurements[sid];if(!m)return '';
  const stats=m.descriptive_statistics||{},h=m.history_coverage||{},pct=stats.calendar_365_day_percentile||{};
  let html='<article><h3>'+esc(m.definition||sid)+'</h3><p>'+publisher(sid)+' · native unit '+esc(m.source_unit||'unavailable')+' · '+esc(m.frequency||'unavailable')+' · '+esc(m.seasonal_adjustment||'unavailable')+'</p><p>'+fmt(h.provider_rows)+' provider rows: '+fmt(h.numeric_rows)+' numeric and '+fmt(h.null_rows)+' missing, from '+esc(h.first_date||'unavailable')+' to '+esc(h.last_date||'unavailable')+'.</p><p>'+esc(h.history_limit||'History unavailable')+'</p><div class="table-wrap" tabindex="0" role="region" aria-label="Descriptive observation windows"><table><thead><tr><th>Reference window</th><th>Actual dates</th><th>Mean (source units)</th><th>Sample standard deviation (pp)</th><th>Descriptive z-score</th><th>Missing rows inside span</th></tr></thead><tbody>'+Object.values(stats.observation_windows||{}).map(s=>'<tr><td>'+fmt(s.numeric_observations)+' / '+fmt(s.requested_observations)+' numeric observations</td><td>'+esc(s.first_date||'unavailable')+' → '+esc(s.last_date||'unavailable')+'</td><td>'+fmt(s.mean_pct)+'</td><td>'+fmt(s.sample_stddev_pp)+'</td><td>'+fmt(s.z_score)+'</td><td>'+fmt(s.missing_rows_inside_span)+'</td></tr>').join('')+'</tbody></table></div><p>Calendar 365-day empirical percentile: '+fmt(pct.percentile_pct)+'%. '+fmt(pct.numeric_observations)+' numeric rows from '+esc(pct.first_returned_date||'unavailable')+' to '+esc(pct.last_returned_date||'unavailable')+'. Ties receive half weight. This is a sample rank, not a probability forecast.</p><p class="muted">The 60/252 windows count numeric provider observations, not assumed trading days. Missing records remain counted in their actual date span. A constant window has no z-score.</p><details><summary>Inspect retained source evidence</summary><p>Definition updated '+esc(m.provider_updated_at||'unavailable')+'. Compilation does not establish when historical values first became available.</p>'+p.source_evidence.filter(e=>e.series_id===sid).map(e=>'<p>'+esc(e.kind)+' · acquired '+esc(e.acquired_at)+' · '+fmt(e.bytes)+' bytes<br><code>'+esc(e.sha256)+'</code></p>').join('')+'</details></article>';
  return html;
 }
 function scenario(value,duration,shock){
  if(![value,duration,shock].every(finite)||Math.abs(value)>1e12||duration<0||duration>100||Math.abs(shock)>10000)return '<p role="alert">Enter a finite signed market value, spread duration from 0 to 100 years, and a shock from −10,000 to 10,000 bp.</p>';
  const fraction=-duration*shock/10000,pnl=value*fraction;
  const points=[-100,-50,0,50,100].map(bp=>({bp,pnl:value*(-duration*bp/10000)}));
  return '<article><h3>Illustrative spread-only effect</h3><p class="value">'+fmt(pnl,2)+' <small>USD</small></p><p>Underlying price approximation: '+fmt(100*fraction,2)+'% for '+fmt(shock)+' bp. Signed market value × (−spread duration × shock / 10,000).</p>'+(Math.abs(fraction)>=.2?'<p class="warning">This large modeled price effect calls for full repricing; the linear approximation may be unsuitable.</p>':'')+'<div class="table-wrap" tabindex="0" role="region" aria-label="Spread shock sensitivity"><table><thead><tr><th>Spread shock</th><th>Approximate P&amp;L</th></tr></thead><tbody>'+points.map(p=>'<tr><td>'+fmt(p.bp)+' bp</td><td>'+fmt(p.pnl,2)+' USD</td></tr>').join('')+'</tbody></table></div><p>No order or portfolio change is produced. Inputs stay in this page.</p></article>';
 }
 function stable(v){if(Array.isArray(v))return v.map(stable);if(v&&typeof v==='object')return Object.fromEntries(Object.keys(v).sort().map(k=>[k,stable(v[k])]));return v;}
 async function sha(raw){return Array.from(new Uint8Array(await root.crypto.subtle.digest('SHA-256',raw)),x=>x.toString(16).padStart(2,'0')).join('');}
 async function load(key,fetcher,signal){
  if(key!==CURRENT&&!safe(key))throw Error('Unapproved research path');const r=await fetcher('/'+key,{cache:key===CURRENT?'no-store':'default',signal});if(!r.ok)throw Error('HTTP '+r.status);
  const raw=await r.arrayBuffer();if(raw.byteLength>4*1024*1024)throw Error('Research response bound');return {raw,doc:JSON.parse(new TextDecoder().decode(raw))};
 }
 async function verifyPacket(packet,fetcher,signal){
  const key=packet?.replay?.manifest_key;if(!typed(packet)||!/^data\/credit-research\/runs\/[a-f0-9]{64}\.json$/.test(key||''))throw Error('Native research required');
  const run=await load(key,fetcher,signal),m=run.doc;
  if(key!==PREFIX+'runs/'+await sha(run.raw)+'.json'||m.contract!=='credit-native-replay.v1'||m.output_sha256!==packet.replay.output_sha256||m.generated_at!==packet.generated_at)throw Error('Run differs');
  const ref=m.output;if(ref?.key!==PREFIX+'outputs/'+m.output_sha256+'.json'||ref.sha256!==m.output_sha256)throw Error('Output reference differs');
  const out=await load(ref.key,fetcher,signal);if(out.raw.byteLength!==ref.bytes||await sha(out.raw)!==ref.sha256)throw Error('Output bytes differ');
  const {replay,...body}=packet;if(JSON.stringify(stable(body))!==JSON.stringify(stable(out.doc)))throw Error('Current packet differs');return packet;
 }
 function updateCurrentness(host,p,now=Date.now()){
  const text=(node,value)=>{if(node&&node.textContent!==value)node.textContent=value;};
  const rows=Object.values(p.measurements),fresh=rows.filter(m=>rowCurrent(p,m,now)).length;
  text(host.querySelector('[data-credit-age-count]'),fresh+' of '+rows.length+' measurements pass the current age checks.');
  text(host.querySelector('[data-credit-clock-notice]'),clockNotice(p,now));
  for(const node of host.querySelectorAll('[data-credit-measurement-status]')){
   const m=p.measurements[node.getAttribute('data-credit-measurement-status')];
   text(node,rowCurrent(p,m,now)?'Within age ceiling':'Withheld');
  }
  for(const node of host.querySelectorAll('[data-credit-comparison-status]')){
   text(node,comparisonLabel(p,p.comparisons?.[node.getAttribute('data-credit-comparison-status')],now));
  }
 }
 function watchCurrentness(host,p,{events=root,doc=root.document,timers=root,now=()=>Date.now()}={}){
  let timer=null,disposed=false;
  const pause=()=>{if(timer!==null){timers.clearInterval(timer);timer=null;}};
  const paint=()=>{if(disposed)return;if(host.isConnected===false){dispose();return;}updateCurrentness(host,p,now());};
  const start=()=>{if(disposed)return;paint();if(!disposed&&timer===null&&doc?.visibilityState!=='hidden')timer=timers.setInterval(paint,60000);};
  const visibility=()=>{if(doc?.visibilityState==='hidden')pause();else start();};
  function dispose(){disposed=true;pause();events.removeEventListener?.('pagehide',pause);events.removeEventListener?.('pageshow',start);doc?.removeEventListener?.('visibilitychange',visibility);}
  events.addEventListener?.('pagehide',pause);events.addEventListener?.('pageshow',start);doc?.addEventListener?.('visibilitychange',visibility);
  start();return dispose;
 }
 let pending,stopClock=()=>{};
 async function mount(){
  const host=root.document?.getElementById('credit-research');if(!host)return;stopClock();if(pending)pending.abort();const controller=new AbortController();pending=controller;
  const timer=setTimeout(()=>controller.abort(),15000);host.innerHTML='<p role="status">Loading and verifying native credit measurements…</p>';
  try{
   const p=await verifyPacket((await load(CURRENT,root.fetch.bind(root),controller.signal)).doc,root.fetch.bind(root),controller.signal);if(controller!==pending)return;
   host.innerHTML=render(p);host.querySelector('#credit-measurements').innerHTML=table(p,'bp');host.querySelector('#credit-detail').innerHTML=detail(p,'BAMLH0A0HYM2');
   host.querySelector('#credit-unit').onchange=e=>{host.querySelector('#credit-measurements').innerHTML=table(p,e.target.value);};
   host.querySelector('#credit-series').onchange=e=>{host.querySelector('#credit-detail').innerHTML=detail(p,e.target.value);};
   function recalc(){const values=['credit-exposure','credit-duration','credit-shock'].map(id=>{const el=host.querySelector('#'+id);return el.value.trim()===''?NaN:Number(el.value);});host.querySelector('#credit-scenario').innerHTML=scenario(...values);}
   for(const id of ['credit-exposure','credit-duration','credit-shock'])host.querySelector('#'+id).oninput=recalc;
   recalc();host.querySelector('[data-credit-refresh]').onclick=mount;stopClock=watchCurrentness(host,p);
  }catch(e){if(controller===pending){host.innerHTML='<section class="notice" role="alert"><h2>Verified credit research unavailable</h2><p>The current packet or retained output could not be verified. No current reading or scenario has been substituted.</p><button type="button" id="credit-retry">Retry</button></section>';host.querySelector('#credit-retry').onclick=mount;}}
  finally{clearTimeout(timer);}
 }
 const api={render,table,detail,scenario,verifyPacket,current,rowCurrent,comparisonCurrent,comparisonTrace,traceDetails,collectionState,collectionPolicy,updateCurrentness,watchCurrentness,typed};root.JHCreditResearch=api;if(typeof module!=='undefined')module.exports=api;
 if(root.document){if(root.document.readyState==='loading')root.document.addEventListener('DOMContentLoaded',mount);else mount();}
})(typeof globalThis!=='undefined'?globalThis:this);
