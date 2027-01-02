/* jh-chart-betalead.js 2.0.0 (2026-12-22) jh-reskin-skip (green / amber / red are meaning, not theme)
   "Beta vs leaders": a market's high-beta names running while its leaders go sideways.
   Khalid, 2026-12-18: "Build me another indicator that measure betas running while leaders going sideways."
   Khalid, 2026-12-22: "make sure you are comparing the real betas to the leaders for ex in crypto you will be comparing
   bitcoin and ethereum to altcoins".

   The pane picks the pair from the chart's symbol: bitcoin + ether vs altcoins on a coin, chip leaders vs chip betas on a
   chip stock, gold vs miners on gold, the S&P 500 vs its high-beta stocks on the index, and so on (20 groups; a symbol
   with no group of its own falls back to the US market and says so). Numbers come from the daily engine
   justhodl-beta-leaders: /data/beta-leaders/groups.json (symbol -> group, every group's reading and record) and
   /data/beta-leaders/g/<group>.json (daily leaders and betas lines, gap, percentile, signals, members by month).

   Views (buttons on the pane): Move (default) = leaders' and betas' change over the window (21 sessions, 30 days for
   crypto) with the gap between them as bars; YoY = the same over a year; Lines = both as lines from 100 at the first bar
   shown (log scale); Rank = the gap's percentile in its own history with the 80 / 90 lines. Dots mark signals (top 20%
   gap while the leaders are sideways; big dot top 10%). The leaders' line turns amber on sideways days.
   Each bar shows the reading of the last session it covers; intraday bars show the prior session's. */
(function(){
  "use strict";
  var VERSION="2.0.0";
  var ID="xbeta";
  var URL="/data/beta-leaders/groups.json";
  var GURL="/data/beta-leaders/g/";
  var LEAD="#cfd8dc", SIDE="#ffb300", BETA="#4fc3f7", ON="#00e676", HOT="#ffb300", UP="rgba(0,230,118,.45)", DN="rgba(255,82,82,.45)",
      SHADE="rgba(120,123,134,.16)", GUIDE="rgba(120,123,134,.55)";
  var MODES=[["move","Move"],["yoy","YoY"],["lines","Lines"],["rank","Rank"]];
  var S={index:null, state:"idle", at:0, err:"", groups:{}, gstate:{}};

  function num(x){ return typeof x==="number" && isFinite(x); }
  function tsec(t){
    if(typeof t==="number") return t>1e12?Math.floor(t/1000):t;
    if(typeof t==="string") return Math.floor(Date.parse(t.length<=10?t+"T00:00:00Z":t)/1000);
    if(t && typeof t==="object" && t.year) return Math.floor(Date.UTC(t.year,(t.month||1)-1,t.day||1)/1000);
    return NaN;
  }
  /* session day of a bar: daily and longer bars carry their session date in UTC; intraday bars move to New York time */
  function nyDay(t, intraday){
    var s=tsec(t); if(!num(s)) return "";
    return new Date((intraday?s-5*3600:s)*1000).toISOString().slice(0,10);
  }
  function medianGap(d){
    var g=[]; for(var i=Math.max(1,d.length-60);i<d.length;i++){ var a=tsec(d[i-1].time), b=tsec(d[i].time); if(num(a)&&num(b)&&b>a) g.push(b-a); }
    if(!g.length) return 86400; g.sort(function(a,b){return a-b;}); return g[g.length>>1];
  }
  function lastAtOrBefore(keys, k){
    var lo=0, hi=keys.length-1, ans=-1;
    while(lo<=hi){ var m=(lo+hi)>>1; if(keys[m]<=k){ ans=m; lo=m+1; } else hi=m-1; }
    return ans;
  }
  /* map the daily series onto the chart's bars: a daily+ bar reads the last series day before the next bar starts;
     an intraday bar reads the session before its own */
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

  /* ---------- which group a symbol belongs to ---------- */
  var COIN_RE=/^([A-Z0-9]{2,12}?)(?:-?(?:USDT|USDC|USD))$/;
  function clean(sym){
    var s=String(sym||"").trim().toUpperCase();
    s=s.replace(/^(X|CRYPTO|BINANCE|COINBASE|BITSTAMP|KRAKEN|NASDAQ|NYSE|AMEX|ARCA|BATS|CBOE|TVC|INDEX|SP|DJ|CME|COMEX|NYMEX|FX|OANDA|FRED|ECONOMICS)[:]/,"");
    return s;
  }
  function groupOf(sym, index){
    var s=clean(sym), map=(index&&index.map)||{}, coins=(index&&index.coins)||[];
    if(!s) return {id:"us", fallback:true};
    if(map[s]) return {id:map[s], fallback:false};
    var s2=s.replace(/\./g,"-"); if(map[s2]) return {id:map[s2], fallback:false};
    var m=COIN_RE.exec(s);
    if(m){ var base=m[1]; if(base==="BTC"||base==="ETH"||base==="XBT"||coins.indexOf(base)>=0) return {id:"crypto", fallback:false}; }
    if(/^(BTC|ETH)/.test(s)) return {id:"crypto", fallback:false};
    return {id:"us", fallback:true};
  }

  function rerender(){ if(typeof window!=="undefined"&&window.jhIndicatorOn&&window.jhIndicatorOn(ID)&&window.jhToggleIndicator) window.jhToggleIndicator(ID,true); }
  function load(){
    if(S.state==="loading"||(S.state==="ok"&&Date.now()-S.at<30*60*1000)) return;
    if(typeof fetch!=="function") return;
    S.state="loading";
    fetch(URL,{cache:"no-store"}).then(function(r){ if(!r.ok) throw new Error("HTTP "+r.status); return r.json(); })
      .then(function(doc){ if(!doc||!doc.groups||!doc.groups.length) throw new Error("empty"); S.index=doc; S.state="ok"; S.at=Date.now(); rerender(); })
      .catch(function(e){ S.state="err"; S.err=String(e&&e.message||e); S.at=Date.now(); rerender(); });
  }
  function loadGroup(id){
    var st=S.gstate[id]||"";
    if(st==="loading"||(st==="ok"&&S.groups[id]&&Date.now()-S.groups[id]._at<30*60*1000)) return;
    if(typeof fetch!=="function") return;
    S.gstate[id]="loading";
    fetch(GURL+encodeURIComponent(id)+".json",{cache:"no-store"}).then(function(r){ if(!r.ok) throw new Error("HTTP "+r.status); return r.json(); })
      .then(function(doc){ if(!doc||!doc.d||!doc.d.length) throw new Error("empty"); doc._at=Date.now(); S.groups[id]=doc; S.gstate[id]="ok"; rerender(); })
      .catch(function(e){ S.gstate[id]="err:"+String(e&&e.message||e); rerender(); });
  }

  function narrow(){ return typeof window!=="undefined"&&window.innerWidth>0&&window.innerWidth<760; }
  function ord(n){ n=Math.round(n); var s=(n%100>=11&&n%100<=13)?"th":({1:"st",2:"nd",3:"rd"}[n%10]||"th"); return n+s; }
  function sg(x,nd){ return (x>=0?"+":"")+x.toFixed(nd==null?1:nd); }
  function getMode(){ try{ var m=localStorage.getItem("jh-beta-mode"); for(var i=0;i<MODES.length;i++) if(MODES[i][0]===m) return m; }catch(e){} return "move"; }
  function setMode(m){ try{ localStorage.setItem("jh-beta-mode",m); }catch(e){} rerender(); }
  function modeButtons(ctx, mode){
    var h=ctx.head; if(!h||!h.querySelector||typeof document==="undefined") return;
    var box=h.querySelector(".jhbl-modes");
    if(!box){
      box=document.createElement("span"); box.className="jhbl-modes";
      box.style.cssText="display:inline-flex;gap:2px;margin:0 6px;flex:0 0 auto";
      MODES.forEach(function(m){
        var b=document.createElement("button"); b.type="button"; b.textContent=m[1]; b.setAttribute("data-bl-mode",m[0]);
        b.style.cssText="font:10px/1.4 inherit;padding:0 5px;border:1px solid rgba(120,123,134,.5);border-radius:3px;background:transparent;color:inherit;cursor:pointer";
        b.addEventListener("click",function(ev){ ev.stopPropagation(); ev.preventDefault(); setMode(m[0]); });
        box.appendChild(b);
      });
      var ve=h.querySelector(".osc-v"); if(ve&&ve.parentNode===h) h.insertBefore(box, ve); else h.appendChild(box);
    }
    var bs=box.querySelectorAll("button");
    for(var i=0;i<bs.length;i++){ var on=bs[i].getAttribute("data-bl-mode")===mode; bs[i].style.background=on?"rgba(79,195,247,.25)":"transparent"; bs[i].style.borderColor=on?BETA:"rgba(120,123,134,.5)"; }
  }
  function readout(ctx, text, short, tip){
    var ve=ctx.head&&ctx.head.querySelector&&ctx.head.querySelector(".osc-v");
    if(ve){ ve.textContent=narrow()?short:text; ve.title=tip?text+"\n\n"+tip:text;
      if(ve.style){ ve.style.whiteSpace="nowrap"; ve.style.overflow="hidden"; ve.style.textOverflow="ellipsis"; ve.style.minWidth="0"; } }
    if(ctx.head&&tip) ctx.head.title=tip;
  }
  function names(list, n){ var a=(list||[]).map(function(x){ return x[0]; }); return a.slice(0,n).join(", ")+(a.length>n?" +"+(a.length-n):""); }
  function horizonWord(g){ return g.id==="crypto"?"90 days":"3 months"; }
  function recLine(name, r, g){
    if(!r||!r.n) return name+": no signals.";
    return name+" ("+String(r.from||"").slice(0,4)+"-"+String(r.to||"").slice(0,4)+"): "+r.n+" signals; leaders "+horizonWord(g)+" later "+sg(r.sig63)+"% on average, up "+Math.round(r.up63)+"% of the time"+
      " (any day: "+sg(r.base63)+"%, up "+Math.round(r.baseup63)+"%); worst dip "+sg(r.dip)+"% (any day "+sg(r.basedip)+"%).";
  }
  function tipText(g, fb, sym){
    var r=g.record||{}, m=g.members_now||{}, rl=g.rule||{};
    var lines=[];
    if(fb) lines.push(clean(sym)+" has no group of its own, so this is the US market's reading.");
    lines.push("Beta vs leaders · "+g.name+": "+g.leaders_label+" against "+g.betas_label+".");
    if(m.leaders&&m.leaders.length) lines.push("Leaders now ("+(m.as_of||"")+"): "+m.leaders.map(function(x){ return x[0]+(num(x[1])&&x[1]<1?" "+Math.round(x[1]*100)+"%":""); }).join(", ")+".");
    if(m.betas&&m.betas.length) lines.push("Betas now: "+m.betas.map(function(x){ return x[0]+(num(x[1])?" (beta "+x[1].toFixed(1)+")":""); }).join(", ")+".");
    lines.push("Gap = betas' move minus the leaders' over "+(rl.window||21)+(g.id==="crypto"?" days":" sessions")+", ranked in its own history. Sideways = leaders' move "+
      (rl.side_fixed?"within "+rl.side_fixed+"%":"within half a normal move for this market")+". Signal = top 20% gap while sideways (big dot top 10%).");
    lines.push(recLine("Early years (rule set on the US market)",r.train,g));
    lines.push(recLine("Later years",r.test,g));
    if(g.edge_text) lines.push(g.edge_text);
    if(g.note) lines.push(g.note);
    lines.push("Data to "+(g.as_of||"?")+".");
    return lines.join("\n");
  }
  function stateWord(p, side){ if(!num(p)) return "—"; if(p>=80&&side) return p>=90?"STRONG SIGNAL":"SIGNAL"; if(p>=80) return "betas running, leaders not sideways"; return side?"leaders sideways, betas quiet":"off"; }
  function edgeWord(e){ return {tested:"tested edge", warning:"tested warning", later_only:"edge only in later years", early_only:"edge faded", none:"no tested edge", few:"too few signals"}[e]||""; }

  function draw(ctx){
    if(!ctx||!ctx.c||!ctx.o) return null;
    var d=(ctx.d||[]).filter(function(b){ return b&&b.time!=null; });
    ctx.out=ctx.out||[];
    if(S.state!=="ok"){ load(); readout(ctx, S.state==="err"?"could not load ("+S.err+")":"loading…", S.state==="err"?"could not load":"loading…"); return null; }
    var who=groupOf(ctx.sym, S.index), id=who.id;
    if(!S.groups[id]){
      loadGroup(id); var st=S.gstate[id]||"";
      if(st.indexOf("err")===0&&id!=="us"){ who={id:"us",fallback:true}; id="us"; if(!S.groups.us){ loadGroup("us"); readout(ctx,"loading…","loading…"); return null; } }
      else { readout(ctx, st.indexOf("err")===0?"could not load ("+st.slice(4)+")":"loading…", "loading…"); return null; }
    }
    var g=S.groups[id], mode=getMode();
    modeButtons(ctx, mode);
    if(!d.length){ readout(ctx,"needs bars","needs bars"); return null; }
    var map=mapBars(d, g), w=(g.rule&&g.rule.window)||21, yr=id==="crypto"?365:252;
    var L=g.L, B=g.B, pct=g.pct, side=g.side, i, j;
    function chg(arr, k, n){ return k-n>=0&&num(arr[k])&&num(arr[k-n])&&arr[k-n]>0 ? 100*(arr[k]/arr[k-n]-1) : null; }
    var lead=[], beta=[], gap=[], base=null, pts=[], c=ctx.c;
    var n=mode==="yoy"?yr:w;
    for(i=0;i<d.length;i++){
      j=map[i]; if(j<0) continue;
      var t=d[i].time, on=side[j]===1;
      if(mode==="rank"){
        var p=pct[j]; if(!num(p)) continue;
        lead.push({time:t,value:p,color:p>=80?(on?ON:HOT):BETA}); gap.push({time:t,value:on?100:0,color:on?SHADE:"rgba(0,0,0,0)"});
        pts.push({time:t,value:p}); continue;
      }
      if(mode==="lines"){
        if(!num(L[j])||!num(B[j])) continue;
        if(base===null) base=[L[j],B[j]];
        var lv=100*L[j]/base[0], bv=100*B[j]/base[1];
        lead.push({time:t,value:lv,color:on?SIDE:LEAD}); beta.push({time:t,value:bv}); pts.push({time:t,value:bv}); continue;
      }
      var a=chg(L,j,n), b=chg(B,j,n); if(a===null||b===null) continue;
      lead.push({time:t,value:a,color:on?SIDE:LEAD}); beta.push({time:t,value:b}); gap.push({time:t,value:b-a,color:b-a>=0?UP:DN}); pts.push({time:t,value:b});
    }
    if(!lead.length){ readout(ctx,"no "+g.name.toLowerCase()+" reading for these dates (history starts "+g.d[0]+")","no data here"); return null; }
    try{ if(c.priceScale) c.priceScale("right").applyOptions({mode:mode==="lines"?1:0}); }catch(e){}
    var ls, bs2=null;
    if(mode==="rank"){
      var hs=c.addHistogramSeries({color:SHADE,priceLineVisible:false,lastValueVisible:false,title:"",base:0}); hs.setData(gap); ctx.out.push(hs);
      [[90,"90",2],[80,"80",2],[50,"50",3]].forEach(function(gd){ var s=c.addLineSeries({color:GUIDE,lineWidth:1,lineStyle:gd[2],lastValueVisible:false,priceLineVisible:false,crosshairMarkerVisible:false,title:gd[1]}); s.setData(lead.map(function(x){ return {time:x.time,value:gd[0]}; })); ctx.out.push(s); });
      ls=c.addLineSeries({color:BETA,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"Gap pct",crosshairMarkerVisible:true,crosshairMarkerRadius:3}); ls.setData(lead); ctx.out.push(ls);
    } else {
      if(mode!=="lines"){ var hg=c.addHistogramSeries({color:UP,priceLineVisible:false,lastValueVisible:false,title:"Gap",base:0}); hg.setData(gap); ctx.out.push(hg); }
      ls=c.addLineSeries({color:LEAD,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"Leaders",crosshairMarkerVisible:true,crosshairMarkerRadius:3}); ls.setData(lead); ctx.out.push(ls);
      bs2=c.addLineSeries({color:BETA,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"Betas",crosshairMarkerVisible:true,crosshairMarkerRadius:3}); bs2.setData(beta); ctx.out.push(bs2);
    }
    /* signal dots on the bar that covers each signal day */
    var sig=g.signals||[], keys=[], bi, marks=[], seen={}, intra=medianGap(d)<20*3600, tgt=bs2||ls;
    for(bi=0;bi<d.length;bi++) keys.push(nyDay(d[bi].time,intra));
    var first=keys[0], lastK=keys[keys.length-1];
    for(i=0;i<sig.length;i++){
      var sd=sig[i][0]; if(sd<first||sd>lastK) continue;
      var k=lastAtOrBefore(keys, sd); if(k<0) continue;
      if(intra){ k=k+1; if(k>=keys.length) continue; }
      if(seen[k]) continue; seen[k]=1;
      marks.push({time:d[k].time,position:"belowBar",color:ON,shape:"circle",size:sig[i][1]?2:1});
    }
    if(marks.length&&tgt.setMarkers){ try{ tgt.setMarkers(marks.slice(-150)); }catch(e){} }
    var lj=map[map.length-1]; if(lj<0) lj=g.d.length-1;
    var P=num(pct[lj])?pct[lj]:null, on1=side[lj]===1, la=chg(L,lj,w), ba=chg(B,lj,w), rd=g.reading||{}, m=g.members_now||{};
    var leadW=on1?"sideways":(la!=null&&la>0?"rising":"falling");
    var pair=(m.leaders&&m.leaders.length?names(m.leaders,3):g.leaders_label)+" vs "+(m.betas&&m.betas.length?names(m.betas,3):g.betas_label);
    var text=g.name+(who.fallback?" (no own group)":"")+" · "+pair+
      (ba!=null&&la!=null?" · betas "+sg(ba)+"% vs leaders "+sg(la)+"% ("+w+"d)":"")+
      (P!=null?" · gap "+ord(P)+" pct":"")+" · leaders "+leadW+" · "+stateWord(P,on1)+(g.edge?" · "+edgeWord(g.edge):"")+
      (rd.last_signal?" · last signal "+rd.last_signal:"");
    var short=g.name+" · gap "+(P!=null?ord(P)+" pct":"—")+" · "+stateWord(P,on1);
    readout(ctx, text, short, tipText(g, who.fallback, ctx.sym));
    return pts;
  }
  var api={version:VERSION, id:ID, url:URL, draw:draw, load:load, mapBars:mapBars, nyDay:nyDay, groupOf:groupOf, clean:clean,
    state:function(){ return {state:S.state, as_of:S.index&&S.index.as_of, groups:S.index&&S.index.groups.length, loaded:Object.keys(S.groups), err:S.err, mode:getMode()}; },
    group:function(id){ return S.groups[id]||null; },
    setMode:setMode,
    _set:function(index, groups){ S.index=index; S.state=index?"ok":"idle"; S.at=Date.now(); S.groups={}; S.gstate={};
      Object.keys(groups||{}).forEach(function(k){ var gd=groups[k]; gd._at=Date.now(); S.groups[k]=gd; S.gstate[k]="ok"; }); }};
  if(typeof window!=="undefined") window.JHBetaLead=api;
  if(typeof module!=="undefined" && module.exports) module.exports=api;
})();
