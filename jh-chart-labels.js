/* jh-chart-labels.js 1.2.0 (2027-01-01) jh-reskin-skip (signal colours are meaning, not theme)
   Khalid, 2027-01-01 17:21 UTC: "In a lot of indicators when you have writings like this it blocks the most current data. Like i cant see it it hide it".

   The chart library writes the name of a line or level inside the plot, left of its number, right over the newest bars. This file stands
   between the library and everything that draws (it loads straight after the library), so no name reaches the plot any more, whoever
   draws: the number keeps its box on the price axis, and the name moves to a thin key above the plot with the same colour and its value,
   following the pointer. Resting the pointer on the axis (or a tap there) lists the names of the boxes near it.
   The code that draws keeps writing `title` as before and still reads it back. */
(function(){
  "use strict";
  var VERSION="1.2.0", W=window, LC=W.LightweightCharts;
  if(!LC||typeof LC.createChart!=="function"||W.JHLabels) return;
  var ADD=["addLineSeries","addAreaSeries","addBaselineSeries","addHistogramSeries","addCandlestickSeries","addBarSeries"], charts=[];
  function num(x){ return typeof x==="number"&&isFinite(x); }
  function valOf(p){ return !p?null:num(p.value)?p.value:num(p.close)?p.close:null; }
  function without(o){ return o&&o.title?Object.assign({},o,{title:""}):o; }
  function css(){
    if(document.getElementById("jhkey-css")) return;
    var st=document.createElement("style"); st.id="jhkey-css";
    st.textContent=".jhkey{display:flex;flex:none;align-items:center;gap:0 10px;height:15px;overflow:hidden;white-space:nowrap;font:11px/15px 'IBM Plex Mono',ui-monospace,Menlo,monospace;color:#b2b5be;box-sizing:border-box;min-width:0;max-width:100%}"+
      ".jhkey span,#oscwrap .jhlane-i .jhkey span{flex:none;min-width:auto;overflow:visible}.jhkey i{display:inline-block;width:8px;height:8px;border-radius:2px;margin-right:4px;font-style:normal}.jhkey b{font-weight:600;margin-left:5px}"+
      ".osc>.jhkey{padding:0 10px}.osc-head .jhkey{margin:0 6px}.jhlane-i .jhkey{max-width:78%}.osc.osc-hid .jhkey{display:none}"+
      ".jhkey-m{padding:0 12px;gap:0 14px;cursor:default;background:var(--bg,#000)}"+
      ".jhkey-t{position:absolute;right:0;z-index:9;display:none;padding:4px 8px;border:1px solid #363a45;border-radius:4px;background:#1e222d;color:#fff;font:11px/16px 'IBM Plex Mono',ui-monospace,Menlo,monospace;white-space:nowrap;pointer-events:none}"+
      ".jhkey-t i{display:inline-block;width:8px;height:8px;border-radius:2px;margin-right:5px}@media(max-width:760px){.jhkey{font-size:10px;gap:0 8px}.osc>.jhkey{padding:0 6px}.osc .jhkey b,.jhkey-m{display:none}.jhlane-i .jhkey{max-width:none}"+
      /* a phone: the buttons of the price chart keep off the newest bars. The legend's rows end before them, and the chips at the bottom open and fold with STRUCT (jh-chart-structure.js) */
      "#chart-readouts>#legend{max-width:calc(100% - 42px)}#jt-chip{font-size:0!important;gap:0!important}html:not(.jh-struct-open) .jh-desk>div:first-child,html:not(.jh-struct-open) #vol-tools{display:none!important}}";
    (document.head||document.documentElement).appendChild(st);
  }
  /* a number as the axis writes it */
  function text(R,E,o,x){
    var a=Math.abs(x), t=o.priceFormat&&o.priceFormat.type, loc=null;
    if(t!=="custom"&&a>=1e7) return a>=1e12?(x/1e12).toFixed(2)+"T":a>=1e9?(x/1e9).toFixed(2)+"B":(x/1e6).toFixed(2)+"M";
    if(t==="price"||!t) try{ loc=R.c.options().localization.priceFormatter; if(typeof loc==="function") return loc(x); }catch(e){}
    try{ return E.s.priceFormatter().format(x); }catch(e){ return String(x); }
  }
  /* what the axis shows and who it is: [{name, color, value, text}] in the order drawn; `at` = values under the pointer */
  function rows(R,at){
    var out=[];
    R.series.forEach(function(E){
      var o={}; try{ o=E.raw.options.call(E.s)||{}; }catch(e){}
      if(o.visible===false) return;
      var p=at&&at.get?at.get(E.s):null, v=valOf(p); if(v==null){ v=E.last; p=E.point; }
      function say(x){ return text(R,E,o,x); }
      if(E.name&&o.lastValueVisible!==false&&num(v)) out.push({name:E.name,flat:E.flat,color:(p&&p.color)||o.color||o.lineColor||o.topLineColor||o.upColor||"#b2b5be",value:E.last,text:say(v),s:E.s});
      (E.marks||[]).forEach(function(m){ out.push({name:m.name,color:m.color||"#b2b5be",value:null,text:"",s:E.s,level:true}); });
      E.lines.forEach(function(L){
        var q={}; try{ q=L.options.call(L.pl)||{}; }catch(e){}
        if(!L.name||q.axisLabelVisible===false||!num(q.price)) return;
        var t=say(q.price); out.push({name:L.name,color:q.axisLabelColor||q.color||"#b2b5be",value:q.price,text:L.name.indexOf(t)>=0||/^[HL] [-+\d$]/.test(L.name)?"":t,s:E.s,level:true});
      });
    });
    return out;
  }
  function low(x){ return String(x||"").toLowerCase().replace(/\s+/g," ").trim(); }
  function same(a,b){ a=low(a); b=low(b); return !!a&&!!b&&(a===b||b.indexOf(a)===0||a.indexOf(b)===0); }
  /* where a chart's key stands: an indicator window has one name in its title row and more of them in a row above its plot (the row of
     jh-chart-indyoy.js where there is one); the price chart has a thin row of its own right over it; any other chart none: the pointer on its axis says the names */
  function put(box,into,before){ if(box.parentNode!==into||box.nextSibling!==before){ var was=box.parentNode; into.insertBefore(box,before); if(was&&was!==into) empty(was); } }
  function empty(up){ if(up&&/jhlane-i/.test(up.className)&&!up.childNodes.length) up.style.display="none"; }
  function place(R,n){
    var box=R.box, pane=R.el.closest?R.el.closest(".osc"):null, at;
    box.className="jhkey";
    if(pane){
      var v=pane.querySelector(".osc-head .osc-v"), strip=pane.querySelector(".jhlane-i");
      if(n===1&&v&&pane.clientWidth>760){ pane.__jhkey=null; put(box,v.parentNode,v.nextSibling===box?box.nextSibling:v.nextSibling); return; }
      pane.__jhkey=box;
      if(strip){ put(box,strip,strip.firstChild===box?box.nextSibling:strip.firstChild); strip.style.display=""; }
      else put(box,R.el.parentNode,R.el);
      return;
    }
    if(R.el.id==="host"){
      at=document.getElementById("stage"); if(!at) return; box.className="jhkey jhkey-m"; put(box,at.parentNode,at);                                       // a row of its own over the chart: in the legend it lay on older bars
      return;
    }
  }
  function paint(R){
    R.raf=0; if(R.dead||!R.el.isConnected) return;
    var list=rows(R,R.at), pane=R.el.closest?R.el.closest(".osc"):null, own=pane?(pane.querySelector(".osc-n")||{}).textContent:"";
    if(R.el.id==="host"){ var leg=[].map.call(document.querySelectorAll("#legend .leg-n"),function(n){ return n.textContent; }); list=list.filter(function(r){ return !r.flat&&(r.level||!leg.some(function(n){ return same(r.name,n); })); }); }
    else { list=list.filter(function(r){ return !r.flat; }); if(pane&&list.length===1&&same(list[0].name,own)) list=[]; }      // a fixed guide line (70, 30, 0) needs no name here: the axis says it
    var seen={}; list=list.filter(function(r){ var k=r.name+"|"+r.text; if(seen[k]) return false; seen[k]=1; return true; });
    var key=JSON.stringify(list.map(function(r){ return [r.name,r.color,r.text]; }));
    if(key===R.key&&(!list.length||R.box&&R.box.isConnected)) return;
    R.key=key;
    if(!pane&&R.el.id!=="host") return;                     // the other chart pages have a readout of their own: the pointer on the axis names the lines there
    if(!list.length){ if(R.box){ var up=R.box.parentNode; R.box.remove(); empty(up); if(pane) pane.__jhkey=null; } return; }
    css();
    if(!R.box){ R.box=document.createElement("div"); R.box.className="jhkey"; }
    R.box.textContent="";
    list.forEach(function(r){ var e=document.createElement("span"), i=document.createElement("i"); i.style.background=r.color; e.appendChild(i); e.appendChild(document.createTextNode(r.name)); if(r.text){ var b=document.createElement("b"); b.textContent=r.text; e.appendChild(b); } R.box.appendChild(e); });
    R.box.title=list.map(function(r){ return r.name+" "+r.text; }).join("  ·  ");
    place(R,list.length);
  }
  function soon(R){ if(!R.raf&&!R.dead) R.raf=requestAnimationFrame(function(){ paint(R); }); }
  function line(R,E,o){
    var pl=E.raw.createPriceLine.call(E.s,without(o)), L={pl:pl,name:String(o&&o.title||""),options:pl.options,apply:pl.applyOptions};
    pl.options=function(){ var q=L.options.call(pl); return q&&L.name?Object.assign({},q,{title:L.name}):q; };
    pl.applyOptions=function(q){ if(q&&q.title!=null) L.name=String(q.title); var r=L.apply.call(pl,without(q)); soon(R); return r; };
    E.lines.push(L); soon(R); return pl;
  }
  /* Marks that come with a long word ("Congress"): each keeps its dot on its bar, the word stands once per run of equal ones and never
     on the newest 12 bars. times = the bars' times, px = pixels a bar. -> {marks, said: names whose word was left out} */
  function words(list,times,px){
    if(!Array.isArray(list)||!list.length||!times||times.length<20) return {marks:list,said:[]};
    var at={}, n=times.length, said=[], last={}, room=Math.max(12,Math.ceil(64/(px>0?px:6)));
    times.forEach(function(t,i){ at[typeof t==="object"?JSON.stringify(t):t]=i; });
    return {marks:list.map(function(m){
      var x=m&&String(m.text||""), i=m?at[typeof m.time==="object"?JSON.stringify(m.time):m.time]:null; if(!x||x.length<6||i==null) return m;
      var wide=Math.ceil(x.length*3.3/(px>0?px:6)), k=x+"|"+m.position, keep=i+wide<n-12&&!(last[k]!=null&&i-last[k]<room);
      if(keep){ last[k]=i; return m; }
      if(!said.some(function(q){ return q.name===x; })) said.push({name:x,color:m.color}); return Object.assign({},m,{text:""});
    }),said:said};
  }
  function wrap(R,s,title){
    var E={s:s,times:null,marks:[],name:String(title||""),last:null,point:null,flat:false,lines:[],raw:{options:s.options,applyOptions:s.applyOptions,setData:s.setData,update:s.update,createPriceLine:s.createPriceLine,removePriceLine:s.removePriceLine}};
    R.series.push(E);
    s.options=function(){ var o=E.raw.options.call(s); return o&&E.name?Object.assign({},o,{title:E.name}):o; };
    s.applyOptions=function(o){ if(o&&o.title!=null) E.name=String(o.title); var r=E.raw.applyOptions.call(s,without(o)); soon(R); return r; };
    s.setData=function(d){ var r=E.raw.setData.apply(s,arguments); E.last=E.point=null; if(R.el.id==="host") E.times=(d||[]).map(function(p){ return p&&p.time; }); for(var i=(d||[]).length-1;i>=0;i--){ var v=valOf(d[i]); if(v!=null){ E.last=v; E.point=d[i]; break; } } E.flat=(d||[]).length>5&&d.every(function(p){ var v=valOf(p); return v==null||v===E.last; }); soon(R); return r; };
    s.update=function(p){ var r=E.raw.update.apply(s,arguments), v=valOf(p); if(E.times&&p&&p.time!==E.times[E.times.length-1]) E.times.push(p.time); if(v!=null){ E.last=v; E.point=p; } soon(R); return r; };
    if(R.el.id==="host"&&typeof s.setMarkers==="function"){ var mark=s.setMarkers; s.setMarkers=function(m){
      var w=0; try{ w=R.c.timeScale().options().barSpacing; }catch(e){} var q=m; try{ q=words(m,E.times,w); E.marks=q.said; q=q.marks; soon(R); }catch(e){ q=m; } return mark.call(s,q); }; }
    s.createPriceLine=function(o){ return line(R,E,o); };
    s.removePriceLine=function(pl){ E.lines=E.lines.filter(function(L){ return L.pl!==pl; }); soon(R); return E.raw.removePriceLine.call(s,pl); };
    return s;
  }
  /* the axis says who its boxes are: the names near the pointer, in the order they stand there */
  function axis(R){
    var tip=null, off=0;
    function hide(){ if(tip) tip.style.display="none"; }
    function near(ev,tap){
      var b=R.el.getBoundingClientRect(), w=0; try{ w=R.c.priceScale("right").width(); }catch(e){}
      if(!(w>0)||ev.clientX<b.right-w||ev.clientX>b.right) return hide();
      var y=ev.clientY-b.top, hit=[];
      rows(R).forEach(function(r){ var q=null; if(r.value==null) return; try{ q=r.s.priceToCoordinate(r.value); }catch(e){} if(num(q)&&Math.abs(q-y)<=34) hit.push([q,r]); });
      if(!hit.length) return hide();
      hit.sort(function(p,q){ return p[0]-q[0]; }); css();
      if(!tip){ tip=document.createElement("div"); tip.className="jhkey-t"; R.el.appendChild(tip); if(getComputedStyle(R.el).position==="static") R.el.style.position="relative"; }
      tip.textContent=""; hit.forEach(function(h){ var d=document.createElement("div"), i=document.createElement("i"); i.style.background=h[1].color; d.appendChild(i); d.appendChild(document.createTextNode(h[1].name+(h[1].text?" "+h[1].text:""))); tip.appendChild(d); });
      tip.style.display="block"; tip.style.right=(w+6)+"px"; tip.style.top=Math.max(2,Math.min(y-tip.offsetHeight/2,b.height-tip.offsetHeight-2))+"px";
      clearTimeout(off); if(tap) off=setTimeout(hide,3500);
    }
    R.el.addEventListener("mousemove",function(ev){ near(ev,false); },{passive:true});
    R.el.addEventListener("mouseleave",hide);
    R.el.addEventListener("click",function(ev){ near(ev,true); });
  }
  /* on the library's own chart class, once, so this stays the innermost layer: the year-ago views and everything else wrap around it */
  var hooked=false;
  function hook(c){
    if(hooked) return; hooked=true; var P=Object.getPrototypeOf(c), rm=P.removeSeries, end=P.remove;
    ADD.forEach(function(m){ var f=P[m]; if(typeof f!=="function") return; P[m]=function(o){ var s=f.call(this,without(o)), R=this.__jhLabels; return R?wrap(R,s,o&&o.title):s; }; });
    P.removeSeries=function(s){ var R=this.__jhLabels; if(R){ R.series=R.series.filter(function(E){ return E.s!==s; }); soon(R); } return rm.apply(this,arguments); };
    P.remove=function(){ var R=this.__jhLabels; if(R){ R.dead=true; if(R.box) R.box.remove(); charts=charts.filter(function(x){ return x!==R; }); } return end.apply(this,arguments); };
  }
  /* Words that studies write on the price chart themselves (patterns, zones, sweeps): over the newest bars a short tag steps above or under
     them and a long one moves left, so the last 12 bars stay in view. b = {x, hi, lo} per bar in pixels, t = {l, r, t, b} of one text. */
  function away(t,b,zone,taken){
    var hi=Infinity, lo=-Infinity, h=t.b-t.t, w=t.r-t.l, cut=false, i;
    for(i=0;i<b.length;i++) if(b[i].x>=zone&&b[i].x>=t.l-3&&b[i].x<=t.r+3){ hi=Math.min(hi,b[i].hi); lo=Math.max(lo,b[i].lo); if(b[i].hi<t.b&&b[i].lo>t.t) cut=true; }
    if(!cut) return null;
    function free(y){ return !taken.some(function(q){ return q.l<t.r&&q.r>t.l&&q.t<y+h&&q.b>y; }); }
    if(w<=90){ for(i=0;i<5;i++){ var up=hi-3-h-i*(h+1), dn=lo+3+i*(h+1), a=Math.abs(up-t.t), z=Math.abs(dn-t.t), one=up>2&&free(up)?up:null, two=free(dn)?dn:null; if(one!=null&&(two==null||a<=z)) return {x:0,y:one-t.t}; if(two!=null) return {x:0,y:two-t.t}; } return {x:0,y:hi-3-h-t.t}; }
    return {x:Math.max(-t.l+2,zone-6-t.r),y:0};
  }
  function clear(svg,ctx){
    try{
      var d=ctx.bars||[], n=d.length, near=d.slice(-12), b=[], i; if(!svg||n<20) return 0;
      for(i=0;i<near.length;i++){ var H=ctx.xy(near[i].time,near[i].high), L=ctx.xy(near[i].time,near[i].low); if(H&&L) b.push({x:H.x,hi:H.y,lo:L.y}); }
      if(!b.length) return 0;
      var end=b[b.length-1].x, zone=Math.min(b[0].x,end-60), all=svg.querySelectorAll("text"), taken=[], n2=0;
      for(i=0;i<all.length;i++){ var e=all[i], x=parseFloat(e.getAttribute("x")); if(!(x>zone-460)||x>end+3) continue; var q=e.getBBox(); if(!q.width||q.x+q.width<zone) continue;
        var t={l:q.x,r:q.x+q.width,t:q.y,b:q.y+q.height}, m=away(t,b,zone,taken); if(m){ var mv="translate("+m.x.toFixed(1)+" "+m.y.toFixed(1)+")", box=e.previousElementSibling; e.setAttribute("transform",mv); if(box&&box.tagName==="rect"&&Math.abs(+box.getAttribute("height")-q.height)<12&&Math.abs(+box.getAttribute("x")-q.x)<10) box.setAttribute("transform",mv); t={l:t.l+m.x,r:t.r+m.x,t:t.t+m.y,b:t.b+m.y}; n2++; }
        taken.push(t); }
      return n2;
    }catch(e){ return 0; }
  }
  function adopt(c,el){
    var R={c:c,el:el,series:[],raf:0,key:"[]",at:null,box:null,dead:false}; c.__jhLabels=R; hook(c); charts.push(R);
    try{ c.subscribeCrosshairMove(function(p){ var at=p&&p.time!=null?p.seriesData:null; if(!at&&!R.at) return; R.at=at; soon(R); }); }catch(e){}
    try{ axis(R); }catch(e){}
    return c;
  }
  var make=LC.createChart, mine=function(el){ var c=make.apply(this,arguments), box=typeof el==="string"?document.getElementById(el):el; try{ return box?adopt(c,box):c; }catch(e){ return c; } };
  /* the library's own object is frozen, so the page gets a copy whose createChart is ours */
  var copy={}; Object.keys(LC).forEach(function(k){ copy[k]=LC[k]; }); copy.createChart=mine; W.LightweightCharts=copy;
  W.JHLabels={version:VERSION,words:words,clear:clear,away:away,charts:function(){ return charts; },rows:function(c){ return c&&c.__jhLabels?rows(c.__jhLabels):[]; },repaint:function(){ charts.forEach(function(R){ R.key=null; soon(R); }); }};
})();
