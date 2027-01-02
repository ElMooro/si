/* Complete reported statement populations; source amounts are not investment tiers. */
(function(root){
 'use strict';
 const CONTRACT='revenue-statement-observations.v1',obj=v=>v&&typeof v==='object'&&!Array.isArray(v)?v:{},text=v=>typeof v==='string'?v:'';
 const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
 const numeric=v=>typeof v==='number'&&Number.isFinite(v)&&Math.abs(v)<=Number.MAX_SAFE_INTEGER?v:null;
 function model(p){
  const out={native:p.measurement_contract===CONTRACT,statements:[],requests:[]};
  if(out.native){
   if(!Array.isArray(p.request_records))throw Error('Complete request population required');
   p.request_records.forEach((value,requestIndex)=>{
    const r=obj(value);for(const key of ['acquisitions','statement_observations','period_comparisons','quote_records'])if(!Array.isArray(r[key]))throw Error('Complete source population required: '+key);
    const acquisitions=r.acquisitions.map(a=>{const{original_base64,...metadata}=obj(a);return metadata;});
    out.requests.push({index:requestIndex,ticker:text(r.ticker),end:'',start:'',period:'',currency:'',revenue:r.statement_observations.length,
     status:r.acquisitions.map(a=>text(obj(a).endpoint)+': '+text(obj(a).status)).join(' / '),
     raw:{universe_member:r.universe_member,quote_records:r.quote_records,source_population_status:r.source_population_status,acquisitions},pointer:'/request_records/'+requestIndex});
    r.statement_observations.forEach((value,i)=>{
     const s=obj(value),v=obj(s.values),comparisons=r.period_comparisons.filter(c=>obj(c).source_index===s.source_index),c=comparisons.length===1?obj(comparisons[0]):{};
     const valid=s.status==='reported_statement_amounts',year=obj(obj(obj(c.yoy).changes).revenue);
     out.statements.push({index:out.statements.length,ticker:text(r.ticker),reported:text(obj(s.raw).symbol),period:text(s.reported_period),
      start:text(s.period_start),end:text(s.period_end),currency:text(s.reported_currency)||'Unreported',revenue:valid?numeric(v.revenue):null,
      growth:valid?numeric(year.pct_positive_base):null,acceleration:valid?numeric(c.revenue_growth_acceleration_pp):null,
      gross_margin:valid?numeric(s.gross_margin_pct):null,ttm:valid?numeric(c.ttm_revenue):null,
      status:text(s.status)+' / '+text(c.status),raw:{statement:value,comparison:c,acquisition_metadata:acquisitions},pointer:'/request_records/'+requestIndex+'/statement_observations/'+i});
    });
   });return out;
  }
  for(const[key,values]of [['all_qualifying',p.all_qualifying],['summary/top_25_overall',obj(p.summary).top_25_overall],['summary/tier_s',obj(p.summary).tier_s],['summary/microcap_picks',obj(p.summary).microcap_picks]]){
   if(values!==undefined&&!Array.isArray(values))throw Error('Malformed legacy population: '+key);
   (values||[]).forEach((value,i)=>{const r=obj(value);out.statements.push({index:out.statements.length,ticker:typeof value==='string'?value:text(r.symbol),
    start:'',end:'',period:'Unverified legacy period',currency:'Unreported',revenue:null,growth:null,acceleration:null,gross_margin:null,ttm:null,
    status:'Legacy '+key+'; growth and tier claims unverified',raw:value,pointer:'/'+key+'/'+i});});
  }return out;
 }
 function coverage(p){
  if(p.measurement_contract!==CONTRACT)return null;
  if(!Array.isArray(p.request_records))throw Error('Complete request population required');
  const rows=p.request_records,counts={selected:rows.length,received:0,unattempted:0,other:0,pending:null,visited:null,stop:null,cycle_complete:null};
  const statuses=rows.map(r=>{const a=obj(r).acquisitions;if(!Array.isArray(a)||!a.length||obj(a[0]).endpoint!=='income-statement')throw Error('Statement acquisition outcome required');return obj(a[0]).status;});
  for(const status of statuses){if(status==='received')counts.received++;else if(status==='not_attempted_runtime_rate_or_size_limit')counts.unattempted++;else counts.other++;}
  if(p.acquisition_progress!==undefined){
   const a=obj(p.acquisition_progress),members=obj(p.universe_membership).selected;
   if(a.contract!=='revenue-acquisition-progress.v1'||!Array.isArray(members)||members.length!==rows.length)throw Error('Acquisition progress population differs');
   const seen=new Map(),keys=members.map((r,i)=>{if(rows[i].request_index!==i||!r||typeof r!=='object'||(r.ticker!==null&&typeof r.ticker!=='string'))throw Error('Acquisition occurrence coordinates differ');const label=r.ticker===null?'!invalid':r.ticker,n=seen.get(label)||0;seen.set(label,n+1);return label+'#'+n;});
   const planned=a.planned_request_indices,visited=a.visited_request_indices;
   if(!Array.isArray(planned)||!Array.isArray(visited)||planned.some(i=>!Number.isInteger(i)||i<0||i>=rows.length)||new Set(planned).size!==planned.length||
    visited.some((i,n)=>!Number.isInteger(i)||i!==planned[n])||visited.length>planned.length||
    JSON.stringify(a.planned_occurrence_keys)!==JSON.stringify(planned.map(i=>keys[i]))||
    JSON.stringify(a.remaining_occurrence_keys)!==JSON.stringify(planned.slice(visited.length).map(i=>keys[i]))||
    a.visited_occurrences!==visited.length||a.pending_occurrences!==planned.length-visited.length||a.cycle_complete!==(planned.length===visited.length)||
    !['planned_window_complete','source_byte_budget','runtime_reserve','provider_rate_limit'].includes(a.stop_reason)||
    (a.stop_reason==='planned_window_complete'&&a.pending_occurrences!==0)||a.schedule_accelerated!==false||a.request_order_is_rank!==false)throw Error('Acquisition progress partition differs');
   const visitedSet=new Set(visited);
   if(statuses.some((status,i)=>(status==='not_attempted_runtime_rate_or_size_limit')===visitedSet.has(i)))throw Error('Visited acquisition outcomes differ');
   Object.assign(counts,{pending:a.pending_occurrences,visited:a.visited_occurrences,stop:a.stop_reason,cycle_complete:a.cycle_complete});
  }return counts;
 }
 function summary(p){const m=model(p),c=coverage(p);return {native:m.native,coverage:c,message:m.native?
  c.received+' / '+c.selected+' selected request occurrences returned income-statement data in this publication; '+c.unattempted+' not attempted; '+c.other+' other acquisition outcomes. '+m.statements.length+' reported statements. No qualified investment signal.':m.statements.length+' published legacy occurrences. Period comparisons and investment tiers remain unverified.',generated_at:text(p.generated_at)||'unavailable'};}
 function coverageMessage(c){return c?(c.pending===null?'This older publication has no resumable progress record. ':c.pending+' request occurrences remain in this acquisition cycle. '+c.visited+' visited this run; a visit is not necessarily a successful response. Stop reason: '+c.stop.replace(/_/g,' ')+'. ')+
  'Coverage is partial unless every selected occurrence returned data. Unvisited rows are not refreshed; earlier complete publications remain in immutable history. '+
  'The next original scheduled run resumes the remaining queue. A full cycle is not simultaneous or current whole-universe coverage.':'Legacy acquisition coverage is unverified. ';}
 function start(){
  const api=root.JHTableValues,$=id=>root.document.getElementById(id);let data={statements:[],requests:[]},loaded=false,page=0,key='index',direction=1;
  function render(){
   if(!loaded){$('board').textContent='No verified display population';$('rows').textContent='';$('previous').disabled=true;$('next').disabled=true;return;}
   const mode=$('mode').value||'statements',all=data[mode]||[],query=$('q').value.trim().toLowerCase();
   const rows=all.filter(r=>[r.ticker,r.reported,r.start,r.end,r.period,r.status,r.pointer].join(' ').toLowerCase().includes(query));
   const numbers=['index','revenue','growth','acceleration','gross_margin','ttm'];rows.sort((a,b)=>api.compare(a,b,key,direction,numbers.includes(key)?'number':'text'));
   const pages=Math.max(1,Math.ceil(rows.length/100));page=Math.min(Math.max(page,0),pages-1);const shown=rows.slice(page*100,(page+1)*100);
   $('rows').textContent=rows.length+' matching / '+all.length+(mode==='requests'?' selected requests':' received '+mode)+' occurrences. Page '+(page+1)+' of '+pages+'.';$('previous').disabled=page===0;$('next').disabled=page+1===pages;
   const cols=mode==='requests'?[['index','Occurrence'],['ticker','Requested ticker'],['revenue','Statement records'],['status','Acquisition outcomes']]:
    [['index','Occurrence'],['ticker','Requested ticker'],['period','Reported period'],['start','Period start'],['end','Period end'],['currency','Reported currency'],['revenue','Revenue amount'],['growth','Annual revenue change %'],['acceleration','Growth change pp'],['gross_margin','Gross margin %'],['ttm','Trailing-year revenue'],['status','Qualification']];
   $('board').innerHTML='<table><thead><tr>'+cols.map(([k,label])=>'<th data-k="'+k+'">'+label+'</th>').join('')+'<th scope="col">Complete source and calculation</th></tr></thead><tbody>'+shown.map(r=>'<tr>'+cols.map(([k])=>'<td>'+esc(k==='index'?r.index+1:numbers.includes(k)?(api.format(r[k],mode==='requests'?0:2)||'Unavailable'):r[k])+'</td>').join('')+'<td><details><summary>Inspect '+esc(r.pointer)+'</summary><pre>'+esc(JSON.stringify(r.raw,null,2))+'</pre></details></td></tr>').join('')+'</tbody></table>';
   api.bindSort($('board').querySelectorAll('th[data-k]'),key,direction,k=>{direction=key===k?-direction:1;key=k;page=0;render();});
  }
  $('q').oninput=()=>{page=0;render();};$('mode').onchange=()=>{page=0;key='index';direction=1;render();};$('previous').onclick=()=>{page--;render();};$('next').onclick=()=>{page++;render();};
  (async()=>{try{
   const received=await api.load('/data/revenue-acceleration.json'),p=received.packet;$('original').textContent=received.raw;const projected=model(p),s=summary(p);data=projected;loaded=true;
   $('status').textContent=s.message+' Generated '+s.generated_at+'. Collection time does not establish filing availability.';
   $('coverage').textContent=coverageMessage(s.coverage)+' Every published occurrence is retained. Inspect failed and unattempted requests, original statement records and calculation coordinates. Repeated income-statement sources are shared evidence, not independent investment votes.';render();
  }catch(e){$('status').textContent='Stored revenue research unavailable: '+e.message;$('board').textContent='No verified display population';$('rows').textContent='';$('previous').disabled=true;$('next').disabled=true;if(e.original_text!==undefined)$('original').textContent=e.original_text;}})();
 }
 const api={CONTRACT,model,summary,coverage,coverageMessage,start,escape:esc};if(typeof module!=='undefined'&&module.exports)module.exports=api;else root.JHRevenueObservations=api;
})(typeof globalThis!=='undefined'?globalThis:this);
