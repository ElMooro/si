/* jh-chart-yoyturn.js 1.0.0 (2026-12-18) jh-reskin-skip (phase colours are meaning, not theme)
   "YoY turn forecast": where the year-over-year change is heading over the next 3 and 6 months, and the momentum phase.
   Khalid, 2026-12-18: "I like the change over year % change bcs it shows me trend Reversal. Is there any similar
   mathematical that you can add to my system that would enhance it and help it predict future moves?"

   Pane for chart.html, computed from the chart's own bars (any symbol; daily, weekly or monthly bars; FRED series too).
     line    = YoY % change (each bar against the last bar on or before the same date a year earlier), coloured by phase:
               green  boom        YoY above 0 and higher than 3 months ago
               amber  slowing     YoY above 0 and lower than 3 months ago
               red    contracting YoY below 0 and lower than 3 months ago
               blue   recovering  YoY below 0 and higher than 3 months ago
     dashed  = forecast of the YoY 3 and 6 months ahead. The months that will drop out of the year are already known, so
               the forecast swaps them for the series' own long-run growth (its average yearly growth from its first bar
               to that day, needs 5 years). This beat recent pace (3- or 6-month annualized rate), a flat line and
               "YoY stays where it is" on 1996-2010 and held on 2011-2026 (tested on 36 monthly US economic series,
               the S&P 500 and 78 stocks, funds, metals and bitcoin).
     arrows  = month-end turn calls: YoY fell over the last 3 months and the forecast says it rises (up arrow), or the
               reverse (down arrow). A new arrow only when the call changes. The live reading at the right edge uses the
               month so far.
   For prices this forecasts the YoY line, not the price: a turn of a price's YoY mostly comes from last year's moves
   dropping out, and the next 3 months' price moves after a turn call were no better than any month (tested).
   Records are baked in below from the study (scripts in the task notes); RECORD keys: economy, spx, markets. */
(function(){
  "use strict";
  var VERSION="1.0.0";
  var ID="xyoy";
  var DAY=86400;
  var COL={boom:"#26a69a", slowing:"#ffb300", contracting:"#ef5350", recovering:"#42a5f5", none:"#9598a1"};
  var GUIDE="rgba(120,123,134,.55)";
  /* direction hit = share of months where the forecast called the YoY move (up or down) right; err = forecast error as a
     share of "YoY stays where it is" (median across series); up/dn = turn calls and how often the YoY really turned,
     against how often it turned after any 3-month fall (rise) */
  var RECORD={"economy":{"h3":{"train":{"series":35,"err":0.76,"hit":68.2,"n":5975,"up_n":1944,"up_hit":56.8,"up_base":44.4,"dn_n":1126,"dn_hit":71.3,"dn_base":44.2},"test":{"series":36,"err":0.69,"hit":71.0,"n":6751,"up_n":1990,"up_hit":62.4,"up_base":45.0,"dn_n":1248,"dn_hit":75.2,"dn_base":46.1}},"h6":{"train":{"series":35,"err":0.77,"hit":66.2,"n":5975},"test":{"series":36,"err":0.77,"hit":69.1,"n":6643}}},
    "spx":{"h3":{"train":{"series":1,"err":0.68,"hit":68.9,"n":180,"up_n":47,"up_hit":53.2,"up_base":44.0,"dn_n":47,"dn_hit":78.7,"dn_base":52.5},"test":{"series":1,"err":0.69,"hit":74.1,"n":189,"up_n":38,"up_hit":84.2,"up_base":51.0,"dn_n":64,"dn_hit":70.3,"dn_base":55.9}},"h6":{"train":{"series":1,"err":0.75,"hit":69.4,"n":180},"test":{"series":1,"err":0.7,"hit":71.0,"n":186}}},
    "markets":{"h3":{"train":{"series":61,"err":0.68,"hit":73.5,"n":8765,"up_n":2310,"up_hit":69.5,"up_base":50.0,"dn_n":2206,"dn_hit":77.9,"dn_base":51.6},"test":{"series":78,"err":0.7,"hit":75.3,"n":13630,"up_n":3455,"up_hit":74.2,"up_base":49.6,"dn_n":3510,"dn_hit":78.2,"dn_base":53.6}},"h6":{"train":{"series":61,"err":0.7,"hit":72.2,"n":8765},"test":{"series":77,"err":0.71,"hit":74.4,"n":13386}}}};
  /* momentum phase as a risk gauge (markets only): chance of a dip of more than 10% within 3 months, and the next 3
     months' volatility, against any month; month-end readings, 1996-2010 / 2011-2026 */
  var PHASE_RISK={
    spx:{contracting:{train:[54,18],test:[17,13]}, boom:{train:[6,18],test:[10,13]}},
    markets:{contracting:{train:[48,37],test:[36,31],vol:[[38,30],[27,25]]}, boom:{train:[31,37],test:[28,31]}}
  };

  function num(x){ return typeof x==="number" && isFinite(x); }
  function tsec(t){
    if(typeof t==="number") return t>1e12?Math.floor(t/1000):t;
    if(typeof t==="string") return Math.floor(Date.parse(t.length<=10?t+"T00:00:00Z":t)/1000);
    if(t && typeof t==="object" && t.year) return Math.floor(Date.UTC(t.year,(t.month||1)-1,t.day||1)/1000);
    return NaN;
  }
  function val(b){ if(!b) return NaN; var v=num(b.close)?b.close:(num(b.value)?b.value:NaN); return v; }
  /* same calendar date k months earlier (k may be negative), in seconds; day clamped by Date (Feb 29 -> Mar 1) */
  function monthsBack(s, k){ var d=new Date(s*1000); d.setUTCMonth(d.getUTCMonth()-k); return Math.floor(d.getTime()/1000); }
  function lastAtOrBefore(ts, x){ var lo=0, hi=ts.length-1, a=-1; while(lo<=hi){ var m=(lo+hi)>>1; if(ts[m]<=x){ a=m; lo=m+1; } else hi=m-1; } return a; }
  function monthKey(s){ var d=new Date(s*1000); return d.getUTCFullYear()*12+d.getUTCMonth(); }
  function kindOf(sym, gapDays){
    var s=String(sym||"").toUpperCase();
    if(/^(\^GSPC|\^SPX|SPX|SPY|ES1!|ES=F|SP500|\^SPXEW)$/.test(s)||/S&P ?500/.test(s)) return "spx";
    if(/^(FRED|SERIES|ECON|ECONOMICS|MACRO|IMF|OECD|ECB|BLS|BEA|WORLDBANK|EUROSTAT)[:_]/.test(s)) return "economy";
    return "markets";
  }
  /* month-end series: last bar of each calendar month, as month number -> value (gaps carried from the last month seen) */
  function monthly(ts, vs){
    var keys=[], vals=[], lastIdx=[];
    for(var i=0;i<ts.length;i++){
      if(!num(vs[i])||!(vs[i]>0)) continue;
      var k=monthKey(ts[i]);
      if(keys.length&&keys[keys.length-1]===k){ vals[vals.length-1]=vs[i]; lastIdx[lastIdx.length-1]=i; }
      else { keys.push(k); vals.push(vs[i]); lastIdx.push(i); }
    }
    return {keys:keys, vals:vals, idx:lastIdx};
  }
  function at(M, k){ /* value of month k (carry last month at or before k) */
    var j=lastAtOrBefore(M.keys, k); if(j<0) return NaN; if(k-M.keys[j]>3) return NaN; return M.vals[j];
  }
  /* the study's month-end core, month for month: YoY, its 3-month change, the drift forecast at 3 and 6 months */
  function core(M){
    var n=M.keys.length, Y=new Array(n), past=new Array(n), P3=new Array(n), P6=new Array(n), k0=M.keys[0], lv0=n?Math.log(M.vals[0]):NaN, i;
    for(i=0;i<n;i++){
      var k=M.keys[i], v=M.vals[i], y0=at(M,k-12);
      Y[i]=num(y0)?(v/y0-1)*100:NaN;
    }
    for(i=0;i<n;i++){
      var j3=lastAtOrBefore(M.keys, M.keys[i]-3);
      past[i]=(j3>=0&&M.keys[i]-M.keys[j3]<=5&&num(Y[i])&&num(Y[j3]))?Y[i]-Y[j3]:NaN;
      var yrs=(M.keys[i]-k0)/12, drift=yrs>=5?(Math.log(M.vals[i])-lv0)/yrs:NaN;
      var b3=at(M,M.keys[i]-9), b6=at(M,M.keys[i]-6);
      P3[i]=(num(drift)&&num(b3))?(M.vals[i]*Math.exp(drift*3/12)/b3-1)*100:NaN;
      P6[i]=(num(drift)&&num(b6))?(M.vals[i]*Math.exp(drift*6/12)/b6-1)*100:NaN;
    }
    return {Y:Y, past:past, P3:P3, P6:P6};
  }
  function phaseOf(y, p){ if(!num(y)||!num(p)) return "none"; return y>=0?(p>=0?"boom":"slowing"):(p>=0?"recovering":"contracting"); }
  function callOf(y, p, f){ if(!num(y)||!num(p)||!num(f)) return 0; if(p<0&&f>y) return 1; if(p>0&&f<y) return -1; return 0; }

  /* pure: bars -> per-bar YoY + phase, month-end calls, live forecast */
  function calc(d){
    var ts=[], vs=[], i;
    for(i=0;i<d.length;i++){ var s=tsec(d[i].time); ts.push(s); vs.push(val(d[i])); }
    var n=ts.length, out={yoy:new Array(n), past:new Array(n), phase:new Array(n), calls:[], live:null, span:n?(ts[n-1]-ts[0])/DAY:0, gap:0};
    var g=[]; for(i=Math.max(1,n-60);i<n;i++){ var dd=ts[i]-ts[i-1]; if(dd>0) g.push(dd); } g.sort(function(a,b){return a-b;}); out.gap=g.length?g[g.length>>1]/DAY:1;
    for(i=0;i<n;i++){
      out.yoy[i]=NaN; out.past[i]=NaN; out.phase[i]="none";
      if(!(vs[i]>0)) continue;
      var tgt=monthsBack(ts[i],12), j=lastAtOrBefore(ts,tgt);
      if(j<0||tgt-ts[j]>100*DAY||!(vs[j]>0)) continue;
      out.yoy[i]=(vs[i]/vs[j]-1)*100;
    }
    for(i=0;i<n;i++){
      if(!num(out.yoy[i])) continue;
      var t3=monthsBack(ts[i],3), j3=lastAtOrBefore(ts,t3);
      if(j3>=0&&t3-ts[j3]<=100*DAY&&num(out.yoy[j3])){ out.past[i]=out.yoy[i]-out.yoy[j3]; out.phase[i]=phaseOf(out.yoy[i], out.past[i]); }
    }
    var M=monthly(ts, vs), C=core(M), prev=0;
    for(i=0;i<M.keys.length;i++){
      var cl=callOf(C.Y[i], C.past[i], C.P3[i]);
      var complete=i<M.keys.length-1;
      if(complete&&cl!==0&&cl!==prev) out.calls.push({i:M.idx[i], dir:cl, y:C.Y[i], f3:C.P3[i], key:M.keys[i]});
      if(complete) prev=cl;
    }
    var L=M.keys.length-1;
    if(L>=0) out.live={y:C.Y[L], past:C.past[L], f3:C.P3[L], f6:C.P6[L], call:callOf(C.Y[L],C.past[L],C.P3[L]), phase:phaseOf(C.Y[L],C.past[L]),
      years:(M.keys[L]-M.keys[0])/12, month:M.keys[L], prev:prev};
    out.monthly=M; out.core=C;
    return out;
  }

  function narrow(){ return typeof window!=="undefined"&&window.innerWidth>0&&window.innerWidth<760; }
  function sg(x,nd){ return (x>=0?"+":"\u2212")+Math.abs(x).toFixed(nd==null?1:nd); }
  function readout(ctx, text, short, tip){
    var ve=ctx.head&&ctx.head.querySelector&&ctx.head.querySelector(".osc-v");
    if(ve){ ve.textContent=narrow()?short:text; ve.title=tip?text+"\n\n"+tip:text;
      if(ve.style){ ve.style.whiteSpace="nowrap"; ve.style.overflow="hidden"; ve.style.textOverflow="ellipsis"; ve.style.minWidth="0"; } }
    if(ctx.head&&tip) ctx.head.title=tip;
  }
  var PNAME={boom:"boom (YoY up and rising)", slowing:"slowing (YoY up but falling)", contracting:"contracting (YoY down and falling)", recovering:"recovering (YoY down but rising)", none:"—"};
  function recLines(kind){
    var R=RECORD[kind], W={economy:"36 monthly US economic series", spx:"the S&P 500", markets:"78 stocks, funds, metals and bitcoin"}[kind];
    function one(lbl, r3, r6){
      return lbl+": called the YoY's direction 3 months ahead "+Math.round(r3.hit)+"% of the time (6 months: "+Math.round(r6.hit)+"%), "+
        "error "+Math.round((1-r3.err)*100)+"% smaller than assuming the YoY stays put. Turn-down calls came true "+Math.round(r3.dn_hit)+"% ("+r3.dn_n+" calls; any rising stretch turned "+Math.round(r3.dn_base)+"%), "+
        "turn-up calls "+Math.round(r3.up_hit)+"% ("+r3.up_n+"; base "+Math.round(r3.up_base)+"%).";
    }
    return "Tested on "+W+", month-end readings, forecast compared with the YoY actually printed 3 and 6 months later.\n"+
      one("Rule set on 1996-2010", R.h3.train, R.h6.train)+"\n"+one("Checked on 2011-2026", R.h3.test, R.h6.test);
  }
  function riskLines(kind){
    var P=PHASE_RISK[kind==="spx"?"spx":"markets"], nm=kind==="spx"?"S&P 500":"78 markets pooled";
    return "Phase as a risk gauge ("+nm+"): in a contracting phase a dip of more than 10% within 3 months came "+P.contracting.train[0]+"% of the time vs "+P.contracting.train[1]+"% in any month (1996-2010), "+
      P.contracting.test[0]+"% vs "+P.contracting.test[1]+"% (2011-2026); in a boom phase "+P.boom.train[0]+"% vs "+P.boom.train[1]+"% and "+P.boom.test[0]+"% vs "+P.boom.test[1]+"%. "+
      "Phase did not forecast the next 3 months' price direction, and neither did turn calls: they forecast the YoY line, not the price.";
  }
  function tipText(kind, live){
    var s="YoY turn forecast: the year-over-year % change coloured by phase (green boom, amber slowing, red contracting, blue recovering). "+
      "Dashed lines = forecast YoY 3 and 6 months ahead: the months about to drop out of the year are already known, so they are swapped for the series' own long-run growth. "+
      "Arrows = month-end turn calls (YoY fell over 3 months and the forecast says it rises, or the reverse).\n"+recLines(kind);
    if(kind!=="economy") s+="\n"+riskLines(kind);
    if(live&&num(live.years)&&live.years<5) s+="\nForecast needs 5 years of history; this chart has "+live.years.toFixed(1)+".";
    s+="\nThe right-edge reading uses the month so far.";
    return s;
  }

  function draw(ctx){
    if(!ctx||!ctx.c||!ctx.o) return null;
    var d=(ctx.d||[]).filter(function(b){ return b&&b.time!=null&&num(val(b)); });
    ctx.out=ctx.out||[];
    if(d.length<30){ readout(ctx,"needs bars","needs bars"); return null; }
    var r=calc(d);
    if(r.span<400){ readout(ctx,"needs more than a year of bars: switch to daily, weekly or monthly","needs a year of bars"); return null; }
    var kind=kindOf(ctx.sym, r.gap), line=[], zero=[], i;
    for(i=0;i<d.length;i++){
      if(!num(r.yoy[i])) continue;
      line.push({time:d[i].time, value:r.yoy[i], color:COL[r.phase[i]]||COL.none});
      zero.push({time:d[i].time, value:0});
    }
    if(!line.length){ readout(ctx,"no year-ago bars (values must be above zero)","no YoY here"); return null; }
    var c=ctx.c;
    var zs=c.addLineSeries({color:GUIDE,lineWidth:1,lineStyle:2,lastValueVisible:false,priceLineVisible:false,crosshairMarkerVisible:false,title:""}); zs.setData(zero); ctx.out.push(zs);
    var ls=c.addLineSeries({color:COL.none,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"YoY %",crosshairMarkerVisible:true,crosshairMarkerRadius:3});
    ls.setData(line); ctx.out.push(ls);
    var lv=r.live||{};
    try{
      if(num(lv.f3)) ls.createPriceLine({price:lv.f3,color:lv.f3>=lv.y?COL.boom:COL.contracting,lineWidth:1,lineStyle:2,axisLabelVisible:true,title:"3M ahead"});
      if(num(lv.f6)) ls.createPriceLine({price:lv.f6,color:"rgba(149,152,161,.9)",lineWidth:1,lineStyle:3,axisLabelVisible:true,title:"6M ahead"});
    }catch(eP){}
    var first=tsec(d[0].time), marks=[], seen={};
    for(i=0;i<r.calls.length;i++){
      var cl=r.calls[i], bi=cl.i; if(bi==null||bi<0||bi>=d.length||seen[bi]) continue; seen[bi]=1;
      marks.push({time:d[bi].time, position:cl.dir>0?"belowBar":"aboveBar", color:cl.dir>0?COL.boom:COL.contracting, shape:cl.dir>0?"arrowUp":"arrowDown", size:1});
    }
    if(lv.call&&lv.call!==lv.prev) marks.push({time:d[d.length-1].time, position:lv.call>0?"belowBar":"aboveBar", color:lv.call>0?COL.boom:COL.contracting, shape:lv.call>0?"arrowUp":"arrowDown", size:2, text:lv.call>0?"turn up ahead":"turn down ahead"});
    if(marks.length&&ls.setMarkers){ try{ ls.setMarkers(marks.slice(-160)); }catch(eM){} }
    var Ld=line[line.length-1].value, Lp=r.past[d.length-1], ph=r.phase[d.length-1];
    var ahead=num(lv.f3)?"ahead "+sg(lv.f3)+"% in 3M"+(num(lv.f6)?", "+sg(lv.f6)+"% in 6M":""):"forecast needs 5 yrs";
    var callW=lv.call>0?"TURN UP AHEAD":(lv.call<0?"TURN DOWN AHEAD":(num(lv.f3)?(lv.f3>=Ld?"rising ahead":"falling ahead"):""));
    var text="YoY "+sg(Ld)+"%"+(num(Lp)?" ("+sg(Lp)+" pts in 3M)":"")+" · "+ahead+(callW?" · "+callW:"")+" · phase "+(ph||"none");
    var short="YoY "+sg(Ld)+"% · "+(num(lv.f3)?"3M "+sg(lv.f3)+"%":"no forecast")+(lv.call?(lv.call>0?" · turn up":" · turn down"):"");
    readout(ctx, text, short, tipText(kind, lv));
    return line.map(function(p){ return {time:p.time, value:p.value}; });
  }
  var api={version:VERSION, id:ID, calc:calc, core:core, monthly:monthly, kindOf:kindOf, phaseOf:phaseOf, callOf:callOf, draw:draw, record:RECORD, phaseRisk:PHASE_RISK, tipText:tipText};
  if(typeof window!=="undefined") window.JHYoYTurn=api;
  if(typeof module!=="undefined" && module.exports) module.exports=api;
})();
