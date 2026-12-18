/* jh-chart-betalead.js 1.0.0 (2026-12-18) jh-reskin-skip (green / amber are meaning, not theme)
   "Beta vs leaders": high-beta stocks running while the market's leaders go sideways.
   Khalid, 2026-12-18: "Build me another indicator that measure betas running while leaders going sideways.
   Test it against history for accuracy."

   Market-level pane for chart.html (any symbol, any time frame). The numbers come from the daily engine
   justhodl-beta-leaders (/data/beta-leaders/series.json):
     line   = beta run percentile 0-100: high beta's 21-day return minus the S&P 500's, ranked against every
              reading since 1993 up to that day (no look-ahead). High beta = SPHB from June 2012, before that a
              replica basket of the highest-beta third of 62 large US stocks.
     shade  = days the S&P 500 is within 3% of where it was 21 trading days ago (leaders sideways).
     dots   = signals: percentile >= 80 while the leaders are sideways, after 21 days without one (big dot >= 90).
   Each bar shows the reading of the last session it covers; intraday bars show the prior session's close.
   The rule was chosen on 1996-2010 and checked on 2011 onward; the hover text gives both records. */
(function(){
  "use strict";
  var VERSION="1.0.0";
  var ID="xbeta";
  var URL="/data/beta-leaders/series.json";
  var LINE="#4fc3f7", ON="#00e676", HOT="#ffb300", SHADE="rgba(120,123,134,.16)", GUIDE="rgba(120,123,134,.55)";
  var S={doc:null, state:"idle", at:0, err:""};

  function num(x){ return typeof x==="number" && isFinite(x); }
  function tsec(t){
    if(typeof t==="number") return t>1e12?Math.floor(t/1000):t;
    if(typeof t==="string") return Math.floor(Date.parse(t.length<=10?t+"T00:00:00Z":t)/1000);
    if(t && typeof t==="object" && t.year) return Math.floor(Date.UTC(t.year,(t.month||1)-1,t.day||1)/1000);
    return NaN;
  }
  /* session day of a bar: daily and longer bars carry their session date in UTC (stamps run 00:00-20:00 UTC of the
     session); intraday bars are moved to New York time (UTC-5 is enough to land them on their session) */
  function nyDay(t, intraday){
    var s=tsec(t); if(!num(s)) return "";
    return new Date((intraday?s-5*3600:s)*1000).toISOString().slice(0,10);
  }
  function medianGap(d){
    var g=[]; for(var i=Math.max(1,d.length-60);i<d.length;i++){ var a=tsec(d[i-1].time), b=tsec(d[i].time); if(num(a)&&num(b)&&b>a) g.push(b-a); }
    if(!g.length) return 86400; g.sort(function(a,b){return a-b;}); return g[g.length>>1];
  }
  function lastAtOrBefore(keys, k){ /* index of the last key <= k, -1 if none */
    var lo=0, hi=keys.length-1, ans=-1;
    while(lo<=hi){ var m=(lo+hi)>>1; if(keys[m]<=k){ ans=m; lo=m+1; } else hi=m-1; }
    return ans;
  }
  /* map the daily series onto the chart's bars */
  function mapBars(d, doc){
    var keys=doc.d, out=[], intraday=medianGap(d)<20*3600;
    for(var i=0;i<d.length;i++){
      var day=nyDay(d[i].time,intraday), j;
      if(intraday){ j=lastAtOrBefore(keys, day); if(j>=0&&keys[j]===day) j--; }
      else {
        var next=i+1<d.length?nyDay(d[i+1].time,false):"9999-12-31";
        j=lastAtOrBefore(keys, next); if(j>=0&&keys[j]===next&&i+1<d.length) j--;
      }
      out.push(j);
    }
    return out;
  }
  function load(){
    if(S.state==="loading"||(S.state==="ok"&&Date.now()-S.at<30*60*1000)) return;
    if(typeof fetch!=="function") return;
    S.state="loading";
    fetch(URL,{cache:"no-store"}).then(function(r){ if(!r.ok) throw new Error("HTTP "+r.status); return r.json(); })
      .then(function(doc){
        if(!doc||!doc.d||!doc.d.length) throw new Error("empty");
        S.doc=doc; S.state="ok"; S.at=Date.now();
        if(window.jhIndicatorOn&&window.jhIndicatorOn(ID)&&window.jhToggleIndicator) window.jhToggleIndicator(ID,true);
      })
      .catch(function(e){ S.state="err"; S.err=String(e&&e.message||e); S.at=Date.now();
        if(window.jhIndicatorOn&&window.jhIndicatorOn(ID)&&window.jhToggleIndicator) window.jhToggleIndicator(ID,true); });
  }
  function narrow(){ return typeof window!=="undefined"&&window.innerWidth>0&&window.innerWidth<760; }
  function ord(n){ n=Math.round(n); var s=(n%100>=11&&n%100<=13)?"th":({1:"st",2:"nd",3:"rd"}[n%10]||"th"); return n+s; }
  function sg(x,nd){ return (x>=0?"+":"")+x.toFixed(nd==null?1:nd); }
  function readout(ctx, text, short, tip){
    var ve=ctx.head&&ctx.head.querySelector&&ctx.head.querySelector(".osc-v");
    if(ve){ ve.textContent=narrow()?short:text; ve.title=tip?text+"\n\n"+tip:text;
      if(ve.style){ ve.style.whiteSpace="nowrap"; ve.style.overflow="hidden"; ve.style.textOverflow="ellipsis"; ve.style.minWidth="0"; } }
    if(ctx.head&&tip) ctx.head.title=tip;
  }
  function recLine(name, r){
    if(!r||!r.n) return name+": no signals yet.";
    return name+": "+r.n+" signals; S&P 500 3 months later "+sg(r.sig63)+"% on average, up "+Math.round(r.up63)+"% of the time"+
      " (any day: "+sg(r.base63)+"%, up "+Math.round(r.baseup63)+"%); worst dip within 3 months "+sg(r.dip)+"% (any day "+sg(r.basedip)+"%).";
  }
  function tipText(doc){
    var r=doc.record||{};
    return "Beta vs leaders: high-beta stocks (SPHB; a replica basket before June 2012) against the S&P 500 over 21 days, "+
      "ranked against every reading since 1993 up to that day. Shaded = S&P 500 within 3% of 21 days ago (leaders sideways). "+
      "Dot = signal: top 20% run while leaders are sideways (big dot: top 10%).\n"+
      recLine("Rule set on 1996-2010",r.train)+"\n"+recLine("Checked on 2011 to today",r.test)+
      (doc.verdict?"\n"+doc.verdict:"")+"\nMarket reading: the same on every symbol. Data to "+(doc.as_of||"?")+".";
  }
  function stateWord(p, side){ if(!num(p)) return "—"; if(p>=80&&side) return p>=90?"STRONG SIGNAL":"SIGNAL"; if(p>=80) return "running, leaders not sideways"; return side?"leaders sideways, betas quiet":"off"; }

  function draw(ctx){
    if(!ctx||!ctx.c||!ctx.o) return null;
    var d=(ctx.d||[]).filter(function(b){ return b&&b.time!=null; });
    ctx.out=ctx.out||[];
    if(S.state!=="ok"){ load(); readout(ctx, S.state==="err"?"could not load ("+S.err+")":"loading…", S.state==="err"?"could not load":"loading…"); return null; }
    var doc=S.doc;
    if(!d.length){ readout(ctx,"needs bars","needs bars"); return null; }
    var map=mapBars(d, doc), pct=doc.pct, side=doc.side, i, line=[], shade=[], g80=[], g90=[], g50=[];
    for(i=0;i<d.length;i++){
      var j=map[i]; if(j<0) continue;
      var p=pct[j]; if(!num(p)) continue;
      var t=d[i].time, on=side[j]===1;
      line.push({time:t,value:p,color:p>=80?(on?ON:HOT):LINE});
      shade.push({time:t,value:on?100:0,color:on?SHADE:"rgba(0,0,0,0)"});
      g80.push({time:t,value:80}); g90.push({time:t,value:90}); g50.push({time:t,value:50});
    }
    if(!line.length){ readout(ctx,"no beta reading for these dates (history starts "+doc.d[0]+")","no data here"); return null; }
    var c=ctx.c;
    var hs=c.addHistogramSeries({color:SHADE,priceLineVisible:false,lastValueVisible:false,title:"",base:0}); hs.setData(shade); ctx.out.push(hs);
    [[g90,"90",2],[g80,"80",2],[g50,"50",3]].forEach(function(g){ var s=c.addLineSeries({color:GUIDE,lineWidth:1,lineStyle:g[2],lastValueVisible:false,priceLineVisible:false,crosshairMarkerVisible:false,title:g[1]}); s.setData(g[0]); ctx.out.push(s); });
    var ls=c.addLineSeries({color:LINE,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"Beta run pct",crosshairMarkerVisible:true,crosshairMarkerRadius:3}); ls.setData(line); ctx.out.push(ls);
    /* signal dots on the bar that covers each signal day */
    var sig=doc.signals||[], keys=[], bi, marks=[], seen={}, intra=medianGap(d)<20*3600;
    for(bi=0;bi<d.length;bi++) keys.push(nyDay(d[bi].time,intra));
    var first=keys[0], lastK=keys[keys.length-1];
    for(i=0;i<sig.length;i++){
      var sd=sig[i][0]; if(sd<first||sd>lastK) continue;
      var k=lastAtOrBefore(keys, sd); if(k<0) continue;
      if(intra){ /* intraday: first bar of the next session */ k=lastAtOrBefore(keys, sd)+1; if(k>=keys.length) continue; }
      if(seen[k]) continue; seen[k]=1;
      marks.push({time:d[k].time,position:"belowBar",color:ON,shape:"circle",size:sig[i][1]?2:1});
    }
    if(marks.length&&ls.setMarkers){ try{ ls.setMarkers(marks.slice(-120)); }catch(e){} }
    var rd=doc.reading||{}, L=line[line.length-1].value, lj=map[map.length-1];
    var run=num(doc.run[lj])?doc.run[lj]:null, sp=num(doc.spx21[lj])?doc.spx21[lj]:null, on1=doc.side[lj]===1;
    var lead=on1?"sideways":(sp!=null&&sp>0?"rising":"falling");
    var text="Beta run "+ord(L)+" pct"+(run!=null?" · "+sg(run)+" pts vs S&P (21d)":"")+(sp!=null?" · S&P "+sg(sp)+"% ("+lead+")":"")+" · "+stateWord(L,on1)+
      (rd.last_signal?" · last signal "+rd.last_signal:"");
    var short="Beta run "+ord(L)+" pct · "+stateWord(L,on1);
    readout(ctx, text, short, tipText(doc));
    return line.map(function(p){ return {time:p.time,value:p.value}; });
  }
  var api={version:VERSION, id:ID, url:URL, draw:draw, load:load, mapBars:mapBars, nyDay:nyDay, state:function(){ return {state:S.state, as_of:S.doc&&S.doc.as_of, n:S.doc&&S.doc.d.length, err:S.err}; },
    _set:function(doc){ S.doc=doc; S.state=doc?"ok":"idle"; S.at=Date.now(); }};
  if(typeof window!=="undefined") window.JHBetaLead=api;
  if(typeof module!=="undefined" && module.exports) module.exports=api;
})();
