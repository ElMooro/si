(async function(){
 'use strict';const api=window.ForeignResearch,$=id=>document.getElementById(id);
 try{
  const params=new URL(location.href).searchParams,pinned=params.has('run');let run=params.get('run'),pointer=null;
  if(!run){const r=await fetch('/data/foreign-flows.json',{cache:'no-store'});if(!r.ok)throw Error('Current foreign research unavailable');pointer=await r.json();run=pointer.replay?.manifest_key?.match(/^data\/foreign-research\/runs\/([a-f0-9]{64})\.json$/)?.[1];}
  if(!/^[a-f0-9]{64}$/.test(run||''))throw Error('A verified foreign research run is required.');
  const key=api.PREFIX+'runs/'+run+'.json',response=await fetch('/'+key,{cache:'no-store'});if(!response.ok)throw Error('Research run unavailable');
  const raw=await response.arrayBuffer();if(raw.byteLength>1024*1024)throw Error('Research manifest bound');
  const digest=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',raw)),v=>v.toString(16).padStart(2,'0')).join('');if(digest!==run)throw Error('Research run hash differs');
  const manifest=JSON.parse(new TextDecoder().decode(raw));if(manifest.contract!=='foreign-original-replay.v1'||manifest.output_sha256!==manifest.output.sha256||pointer&&pointer.replay.output_sha256!==manifest.output_sha256)throw Error('Research replay binding differs');
  const packet=api.boundary(await api.verified(fetch,manifest.output));if(packet.generated_at!==manifest.generated_at)throw Error('Generation binding differs');
  const codes=Object.keys(packet.groups).sort((a,b)=>a==='99996'?-1:b==='99996'?1:packet.groups[a].name.localeCompare(packet.groups[b].name));
  let selected=codes.includes(params.get('group'))?params.get('group'):'99996',family=Object.hasOwn(api.families,params.get('family'))?params.get('family'):'lt_treas',measure=Object.hasOwn(api.measures,params.get('measure'))?params.get('measure'):'pos',view=params.get('view')==='decomposition'?'decomposition':'native';
  let history=null,page=0,ticket=0,scenario=null;
  $('selection').innerHTML=codes.map(code=>`<option value="${code}">${api.esc(packet.groups[code].name)} · ${api.esc(packet.groups[code].scope.replaceAll('_',' '))}</option>`).join('');$('selection').value=selected;
  $('family').innerHTML=Object.entries(api.families).map(([key,label])=>`<option value="${key}">${label}</option>`).join('');$('family').value=family;$('measure').value=measure;$('history-kind').value=view;
  function link(){const href='/foreign-flows.html?run='+run+'&group='+selected+'&family='+family+'&measure='+measure+'&view='+view;$('permanent').href=href;return href;}
  function overview(){const value=api.summary(packet,Date.now(),pinned);$('state').textContent=(pinned?'Pinned research · ':'Current publication · ')+value.state+'. Research only; no Calls or allocation authority.';$('cards').innerHTML=value.cards;}
  function records(){if(!history)return;const value=api.history(history,family,measure,view,page);$('history-title').textContent=history.name+' · '+api.families[family]+' · '+(view==='decomposition'?'holdings-change reconciliation':api.measures[measure]);$('history').innerHTML=value.html;$('page-count').textContent=value.count+' monthly records · page '+(page+1)+' of '+Math.max(1,value.pages);$('prev').disabled=page===0;$('next').disabled=page+1>=value.pages;$('chart').innerHTML=api.chart(history,family,measure,view,Number($('range').value),$('chart').clientWidth);
   try{const range=Number($('range').value),dec=view==='decomposition';let rows=api.selectedRows(history,family,measure,view).map(r=>({date:dec?r.ending_month:r.date,v:dec?r.holdings_change_usd_million_decimal:r.value_decimal}));if(range)rows=rows.slice(-range);
    if(rows.length>=6&&$('chart').querySelector('svg'))(window.__jhcmQ=window.__jhcmQ||[]).push([$('chart'),{x:rows.map(r=>r.date),series:[rows.map(r=>api.num(r.v)===null?null:Number(r.v)/1000)],names:[history.name],label:history.name+' · '+(dec?'holdings change':api.measures[measure])+' USD bn'}]);}catch(e){}}
  function choices(){const series=packet.groups[selected].series;const available=Object.keys(api.families).filter(f=>Object.keys(series).some(k=>k.startsWith(f+':')));
   for(const option of $('family').options)option.disabled=!available.includes(option.value);if(!available.includes(family)){family=available[0];$('family').value=family;}
   for(const option of $('measure').options)option.disabled=!series[family+':'+option.value];if(!series[family+':'+measure]){measure=Object.keys(api.measures).find(m=>series[family+':'+m]);$('measure').value=measure;}
   const decomposable=Object.hasOwn(packet.groups[selected].current_decompositions,family);$('history-kind').options[1].disabled=!decomposable;if(!decomposable){view='native';$('history-kind').value=view;}
  }
  async function select(){const current=++ticket;selected=$('selection').value;family=$('family').value;measure=$('measure').value;view=$('history-kind').value;choices();page=0;history=null;invalidate();link();
   $('download-history').disabled=true;$('detail').textContent='Loading complete source history…';$('chart').textContent='Verifying selected history…';$('history').textContent='';$('page-count').textContent='';$('prev').disabled=true;$('next').disabled=true;
   try{const doc=await api.verified(fetch,packet.groups[selected].history);if(current!==ticket)return;
    if(doc.contract!=='foreign-history.v1'||doc.kind!=='reporting_group'||doc.code!==selected||doc.name!==packet.groups[selected].name)throw Error('Selected history identity differs');
    api.selectedRows(doc,family,measure,view);history=doc;$('detail').innerHTML=api.detail(packet,doc,family,measure);records();$('download-history').disabled=false;
   }catch(error){if(current!==ticket)return;$('detail').textContent=error.message;$('chart').textContent='History verification failed.';}
  }
  $('asof').textContent='Observation month '+packet.latest_month.slice(0,7)+' · period ended '+packet.quality.observation_period_end+' · source acquired '+packet.source_clocks.bulk+' · compiled '+packet.generated_at;
  $('context').innerHTML=api.context(packet);
  const table=packet.holdings_table,cal=packet.release_calendar;
  $('comparison').textContent=table.matching_checks+' of '+table.distribution_checks+' Treasury Table5/native comparisons match within their reported rounding precision. Both are distributions of the same Treasury evidence. Holdings include long-term and short-term securities; the “All Other” row is a residual of the table’s named countries.';
  $('comparison-link').href='/'+table.history.key;
  $('calendar').textContent=cal?'Latest completed calendar date '+cal.latest_completed_calendar_date+'; next scheduled date '+cal.next_calendar_date+'. Calendar dates do not establish an exact publication time.':'Release calendar unavailable.';
  $('evidence').innerHTML=`<p>${api.fmt(packet.archive.verified_foreign_series,0)} verified foreign series across ${api.fmt(packet.archive.reported_areas_and_groups,0)} reported areas and groups; ${api.fmt(packet.native_observations,0)} native observations. The full original archive also retains ${api.fmt(packet.archive.unselected_series_retained,0)} series outside this engine’s scope.</p><p>${api.esc(packet.country_note)}</p><p><a href="/${api.esc(key)}">Immutable manifest</a> · <a href="/${api.esc(manifest.input.key)}">Original source references</a> · <a href="/${api.esc(manifest.output.key)}">Exact output</a></p><p>The page checks selected output and history bytes against retained hashes. The reproduction command also verifies and recompiles every original and every history shard.</p><code>python scripts/replay_foreign_research.py --run ${run}</code><p class="dim">${api.esc(packet.vintage_note)}</p>`;
  function save(name,doc){const url=URL.createObjectURL(new Blob([JSON.stringify(doc,null,2)],{type:'application/json'})),a=document.createElement('a');a.href=url;a.download=name;a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);}
  function invalidate(){scenario=null;$('scenario-result').textContent='Enter or recalculate every assumption.';$('download-scenario').disabled=true;}
  $('scenario-form').addEventListener('input',invalidate);
  $('scenario-form').addEventListener('submit',event=>{event.preventDefault();invalidate();try{const x={};for(const key of ['exposure','priceMove','income','costs','days']){const text=$('s-'+key).value;if(text==='')throw Error('Enter every assumption, including explicit zero income or costs.');x[key]=Number(text);}scenario=api.scenario(x);$('scenario-result').textContent=api.signed(scenario.net_pnl)+' USD net scenario P&L = '+api.signed(scenario.price_pnl)+' price change + '+api.fmt(scenario.cash_income)+' cash income − '+api.fmt(scenario.costs)+' costs. Break-even price move '+api.fmt(scenario.break_even_price_move_pct)+'%. Price movement is your assumption, not a forecast inferred from foreign flows.';$('download-scenario').disabled=false;}catch(error){$('scenario-result').textContent=error.message;}});
  $('download-scenario').addEventListener('click',()=>{if(scenario)save('foreign-scenario-'+run.slice(0,12)+'.json',{contract:'foreign-user-scenario.v1',research_run:key,research_output_sha256:manifest.output_sha256,selection:{group:selected,family,measure,view},snapshot_link:link(),scenario});});
  $('download-history').addEventListener('click',()=>{if(history)save('foreign-'+selected+'-'+run.slice(0,12)+'.json',history);});
  for(const id of ['selection','family','measure','history-kind'])$(id).addEventListener('change',select);$('range').addEventListener('change',records);
  $('prev').addEventListener('click',()=>{page=Math.max(0,page-1);records();});$('next').addEventListener('click',()=>{if(history&&page+1<Math.ceil(api.selectedRows(history,family,measure,view).length/24)){page++;records();}});
  let resizeFrame=0;window.addEventListener('resize',()=>{cancelAnimationFrame(resizeFrame);resizeFrame=requestAnimationFrame(records);});overview();await select();setInterval(overview,30000);
 }catch(error){$('state').textContent=error.message;$('asof').textContent='No unverified values have been substituted.';}
})();
