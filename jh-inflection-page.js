(async function(){
 'use strict';const $=id=>document.getElementById(id),api=window.JHInflectionResearch;
 try{
  const response=await fetch('/data/liquidity-inflection.json',{cache:'no-store'});
  if(!response.ok)throw Error('Liquidity packet unavailable (HTTP '+response.status+').');
  const packet=await response.json(),view=api.render(packet);
  for(const key of ['summary','legs','series','chart','context','dates','evidence'])$(key).innerHTML=view[key];
  try{const hist=packet.calendar_research?.history||{},cr=Object.entries(hist).map(([day,row])=>({day,v:row&&row.slope_usd_mn_per_week})).sort((a,b)=>a.day.localeCompare(b.day));
   if(cr.length>=6&&$('chart').querySelector('svg'))(window.__jhcmQ=window.__jhcmQ||[]).push([$('chart'),{x:cr.map(r=>r.day),series:[cr.map(r=>typeof r.v==='number'&&Number.isFinite(r.v)?r.v:null)],names:['13-week slope'],colors:['#60c6de'],label:'Liquidity 13-week slope · USD m / week'}]);}catch(e){}
  for(const key of ['stamp','archive','methodology','reason'])$(key).textContent=view[key];
  const select=$('dates'),show=()=>{$('sample').innerHTML=api.inspect(packet,select.value);};
  select.addEventListener('change',show);show();$('status').textContent='Research only · WAIT means abstain';
 }catch(error){$('status').textContent=error.message;$('status').classList.add('error');$('stamp').textContent='No current research values are displayed.';}
})();
