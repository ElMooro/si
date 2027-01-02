/* jh-chart-revx.js 1.0.0 (2026-12-28) jh-reskin-skip (signal colours are meaning, not theme)
   Seven popular trend reversal tools for chart.html, each with its own test since 1996 on its hover.
   Khalid, 2026-12-27 23:32 UTC: "add any more trend reversal tools and also add any popular chart tools you see necessary".

   Tested on daily bars of the S&P 500 and 80 stocks, funds, metals and bitcoin (aws/ops/reports/8011-pattern-bars.json.gz):
   rules as published by their authors, signals looked at on 1996-2010 and checked on 2011-2026, the next month's and next
   three months' change after each signal against any day, and the share of random days that did as well (luck check).
     xcrsi  Connors RSI (3, 2, 100)            under 10 = short-term washout. TESTED EDGE in both periods.
     xwt    WaveTrend (10, 21)                 cross up below -53 / down above 53. No steady edge (good late, poor early).
     xstc   Schaff Trend Cycle (23, 50, 10)    up through 25 / down through 75. No edge.
     xspk   Pring's Special K (daily)          crosses of zero. Too few S&P 500 signals; no edge across markets.
     xelder Elder Impulse (EMA 13 + MACD)      turns green / red. No edge.
     xqqe   QQE (14, 5, 4.236)                 cross up below 50 / down above 50. No edge.
     xlag   Laguerre RSI (gamma 0.5)           up through 20 / down through 80. No edge.
   Popular tools with no edge are kept as reference, as on the Proven tools page. Drawn from the chart's own bars by the
   engine's "revx" pane branch, which loads this file the first time one of these panes is switched on. */
(function(){
  "use strict";
  var VERSION="1.0.0";
  var IDS=["xcrsi","xwt","xstc","xspk","xelder","xqqe","xlag"];
  var UP="#26a69a", DN="#ef5350", MID="#42a5f5", GUIDE="rgba(120,123,134,.55)";
  /* per tool: buy / sell; spx and all (80 markets); train 1996-2010, test 2011-2026:
     [signals, 1m %, 1m up %, 1m any day %, 3m %, 3m up %, 3m any day %, 3m any day up %, 10% dip within 3m %, any day %] */
  var REC={"markets":80,
    "crsi":{"buy":{"spx":{"train":[63,2.16,78,0.54,5.13,79,1.59,62,14,19],"test":[65,2.13,74,1.0,4.98,78,3.04,75,14,12]},"all":{"train":[3573,2.39,60,1.3,5.49,62,3.89,59,38,37],"test":[5203,1.69,58,1.32,4.75,62,4.06,60,32,31]}},
            "sell":{"spx":{"train":[44,1.0,66,0.54,2.84,68,1.59,62,16,19],"test":[47,1.14,72,1.0,3.84,78,3.04,75,11,12]},"all":{"train":[3455,1.13,55,1.3,4.12,59,3.89,59,37,37],"test":[5399,1.52,57,1.32,3.93,59,4.06,60,31,31]}}},
    "wt":{"buy":{"spx":{"train":[19,0.46,68,0.54,0.63,53,1.59,62,42,19],"test":[17,2.92,71,1.0,7.97,88,3.04,75,12,12]},"all":{"train":[1251,1.67,57,1.3,3.8,57,3.89,59,45,37],"test":[1596,1.84,57,1.32,5.46,63,4.06,60,34,31]}},
          "sell":{"spx":{"train":[35,1.0,66,0.54,2.92,69,1.59,62,9,19],"test":[44,0.85,66,1.0,1.98,75,3.04,75,7,12]},"all":{"train":[2017,1.47,57,1.3,4.12,59,3.89,59,34,37],"test":[3002,1.01,55,1.32,3.86,59,4.06,60,29,31]}}},
    "stc":{"buy":{"spx":{"train":[95,0.34,64,0.54,1.43,62,1.59,62,18,19],"test":[109,1.21,69,1.0,2.87,76,3.04,75,11,12]},"all":{"train":[5697,1.11,56,1.3,3.78,58,3.89,59,37,37],"test":[8068,1.23,56,1.32,3.9,60,4.06,60,32,31]}},
           "sell":{"spx":{"train":[98,0.59,58,0.54,1.76,63,1.59,62,21,19],"test":[110,0.73,65,1.0,3.01,77,3.04,75,11,12]},"all":{"train":[5691,1.52,56,1.3,4.08,59,3.89,59,37,37],"test":[7989,1.11,55,1.32,4.05,60,4.06,60,31,31]}}},
    "spk":{"buy":{"spx":{"train":[5,1.01,60,0.54,2.75,60,1.59,62,0,19],"test":[3,5.87,100,1.0,10.15,100,3.04,75,0,12]},"all":{"train":[453,0.6,52,1.3,2.74,57,3.89,59,34,37],"test":[583,0.9,57,1.32,3.95,61,4.06,60,27,31]}},
           "sell":{"spx":{"train":[6,-0.04,50,0.54,2.21,50,1.59,62,33,19],"test":[3,11.57,100,1.0,20.34,100,3.04,75,0,12]},"all":{"train":[444,0.78,53,1.3,2.96,58,3.89,59,40,37],"test":[584,1.56,61,1.32,5.6,63,4.06,60,29,31]}}},
    "elder":{"buy":{"spx":{"train":[140,0.4,61,0.54,1.31,63,1.59,62,19,19],"test":[153,0.77,67,1.0,2.76,74,3.04,75,13,12]},"all":{"train":[8008,1.14,55,1.3,3.57,59,3.89,59,37,37],"test":[11286,1.18,56,1.32,3.72,60,4.06,60,32,31]}},
             "sell":{"spx":{"train":[135,1.12,64,0.54,2.03,63,1.59,62,21,19],"test":[126,1.01,67,1.0,3.27,76,3.04,75,14,12]},"all":{"train":[7678,1.52,56,1.3,3.92,59,3.89,59,37,37],"test":[10495,1.14,56,1.32,3.93,60,4.06,60,32,31]}}},
    "qqe":{"buy":{"spx":{"train":[60,0.47,58,0.54,0.71,62,1.59,62,28,19],"test":[49,0.91,63,1.0,4.07,75,3.04,75,19,12]},"all":{"train":[3475,0.99,55,1.3,3.56,58,3.89,59,39,37],"test":[4849,1.44,56,1.32,4.45,61,4.06,60,33,31]}},
           "sell":{"spx":{"train":[78,0.75,63,0.54,2.35,65,1.59,62,12,19],"test":[96,0.39,64,1.0,1.86,68,3.04,75,14,12]},"all":{"train":[4396,1.41,56,1.3,4.24,59,3.89,59,34,37],"test":[6199,0.85,54,1.32,3.62,59,4.06,60,31,31]}}},
    "lag":{"buy":{"spx":{"train":[130,0.01,56,0.54,1.16,62,1.59,62,23,19],"test":[128,0.98,65,1.0,2.98,70,3.04,75,18,12]},"all":{"train":[8297,1.08,55,1.3,3.6,58,3.89,59,38,37],"test":[11462,1.35,56,1.32,4.01,60,4.06,60,33,31]}},
           "sell":{"spx":{"train":[165,1.17,65,0.54,2.05,64,1.59,62,18,19],"test":[166,0.73,64,1.0,2.87,76,3.04,75,13,12]},"all":{"train":[9024,1.49,56,1.3,4.03,59,3.89,59,36,37],"test":[12512,1.09,55,1.32,4.05,60,4.06,60,31,31]}}}};
  /* luck check: share of random days (same count, same market, same years) that did as well as Connors RSI under 10 */
  var LUCK={crsi:{spx:{m1:[0.7,2.3],m3:[0,0.6]},all:{m1:[0,0.3],m3:[0,0]}}};
  var TOOLS={
    xcrsi:{key:"crsi",name:"Connors RSI",verdict:"edge",buy:"under 10",sell:"over 90",
      what:"Connors RSI (3, 2, 100): the average of a 3-day RSI, a 2-day RSI of the up/down streak and where today's change ranks among the last 100 days. Under 10 is a short-term washout.",
      end:"Verdict: tested edge for buying short-term washouts on the S&P 500 and across markets, in both periods. It does not keep you out of deeper falls, and over 90 is no sell signal."},
    xwt:{key:"wt",name:"WaveTrend",verdict:"none",buy:"crosses up below -53",sell:"crosses down above 53",
      what:"WaveTrend (10, 21), the LazyBear oscillator: how far the typical price is from its average, in units of its usual swing, and a 4-bar signal line.",
      end:"Verdict: no steady edge. Its S&P 500 buys did well in 2011-2026 but worse than any day in 1996-2010, with more 10% dips."},
    xstc:{key:"stc",name:"Schaff Trend Cycle",verdict:"none",buy:"rises through 25",sell:"falls through 75",
      what:"Schaff Trend Cycle (23, 50, 10): a MACD (23, 50) run twice through a 10-bar stochastic and smoothed, so it swings between 0 and 100.",
      end:"Verdict: no edge; read it as a picture of the cycle turning."},
    xspk:{key:"spk",name:"Special K",verdict:"none",buy:"crosses above 0",sell:"crosses below 0",
      what:"Martin Pring's Special K (daily): twelve rates of change from 10 to 530 days, each smoothed and weighted, short and long cycles in one line, with a 10-bar average.",
      end:"Verdict: too few S&P 500 signals to trust, and no edge across markets."},
    xelder:{key:"elder",name:"Elder Impulse",verdict:"none",buy:"turns green",sell:"turns red",
      what:"Elder Impulse: green when the 13-bar EMA and the MACD histogram both rise, red when both fall, blue otherwise. Shown as the MACD (12, 26, 9) histogram in those colours.",
      end:"Verdict: no edge for timing; it was meant as a filter (no buying on red, no selling on green)."},
    xqqe:{key:"qqe",name:"QQE",verdict:"none",buy:"crosses up below 50",sell:"crosses down above 50",
      what:"QQE (14, 5, 4.236): a smoothed RSI and a trailing line set from how much that RSI usually moves.",
      end:"Verdict: no edge."},
    xlag:{key:"lag",name:"Laguerre RSI",verdict:"none",buy:"rises through 20",sell:"falls through 80",
      what:"Laguerre RSI (gamma 0.5), John Ehlers' fast RSI built on a four-step Laguerre filter, from 0 to 100.",
      end:"Verdict: no edge."}
  };
  function num(x){ return typeof x==="number"&&isFinite(x); }
  function f1(x){ return (x>=0?"+":"")+x.toFixed(1); }
  /* ---------- maths (same as the study: scripts in the task notes) ---------- */
  function ema(x,n,alpha){ var a=alpha||2/(n+1), o=new Array(x.length), v=NaN, i;
    for(i=0;i<x.length;i++){ var xi=x[i]; if(!num(xi)){ o[i]=v; continue; } v=num(v)?v+a*(xi-v):xi; o[i]=v; } return o; }
  function sma(x,n){ var o=new Array(x.length), s=0, k=0, i;
    for(i=0;i<x.length;i++){ o[i]=NaN; if(num(x[i])){ s+=x[i]; k++; } if(i>=n){ if(num(x[i-n])){ s-=x[i-n]; k--; } } if(i>=n-1&&k===n) o[i]=s/n; } return o; }
  function roc(c,n){ var o=new Array(c.length), i; for(i=0;i<c.length;i++) o[i]=i>=n&&num(c[i])&&num(c[i-n])&&c[i-n]?(c[i]/c[i-n]-1)*100:NaN; return o; }
  function rsi(c,n){ var up=new Array(c.length), dn=new Array(c.length), i; up[0]=NaN; dn[0]=NaN;
    for(i=1;i<c.length;i++){ var d=c[i]-c[i-1]; if(!num(d)){ up[i]=NaN; dn[i]=NaN; continue; } up[i]=d>0?d:0; dn[i]=d<0?-d:0; }
    var au=ema(up,0,1/n), ad=ema(dn,0,1/n), o=new Array(c.length);
    for(i=0;i<c.length;i++) o[i]=num(au[i])&&num(ad[i])?100-100/(1+au[i]/(ad[i]===0?1e-12:ad[i])):NaN; return o; }
  function connors(c){
    var r3=rsi(c,3), st=[0], i, j;
    for(i=1;i<c.length;i++){ var p=st[i-1]; st[i]=c[i]>c[i-1]?(p>0?p+1:1):(c[i]<c[i-1]?(p<0?p-1:-1):0); }
    var rs=rsi(st,2), r1=roc(c,1), o=new Array(c.length);
    for(i=0;i<c.length;i++){ o[i]=NaN; if(i<101||!num(r3[i])||!num(rs[i])||!num(r1[i])) continue;
      var below=0, ok=true; for(j=i-100;j<i;j++){ if(!num(r1[j])){ ok=false; break; } if(r1[j]<r1[i]) below++; }
      if(ok) o[i]=(r3[i]+rs[i]+below)/3; }
    return o; }
  function stochOf(x,n){ var o=new Array(x.length), i, j;
    for(i=0;i<x.length;i++){ o[i]=NaN; if(i<n-1) continue; var lo=Infinity, hi=-Infinity, ok=true;
      for(j=i-n+1;j<=i;j++){ if(!num(x[j])){ ok=false; break; } if(x[j]<lo) lo=x[j]; if(x[j]>hi) hi=x[j]; }
      if(!ok) continue; o[i]=hi>lo?(x[i]-lo)/(hi-lo)*100:(i>0&&num(o[i-1])?o[i-1]:50); }
    return o; }
  function schaff(c){ var a=ema(c,23), b=ema(c,50), m=a.map(function(v,i){ return v-b[i]; });
    var d1=ema(stochOf(m,10),0,0.5); return ema(stochOf(d1,10),0,0.5); }
  function wavetrend(h,l,c){ var ap=c.map(function(v,i){ return (h[i]+l[i]+v)/3; }), esa=ema(ap,10);
    var d=ema(ap.map(function(v,i){ return Math.abs(v-esa[i]); }),10);
    var ci=ap.map(function(v,i){ return (v-esa[i])/(0.015*d[i]); }), w1=ema(ci,21); return {wt1:w1, wt2:sma(w1,4)}; }
  var SPK=[[10,10,1],[15,10,2],[20,10,3],[30,15,4],[40,50,1],[65,65,2],[75,75,3],[100,100,4],[195,130,1],[265,130,2],[390,130,3],[530,195,4]];
  function specialK(c){ var s=c.map(function(){ return 0; });
    SPK.forEach(function(p){ var r=sma(roc(c,p[0]),p[1]); for(var i=0;i<c.length;i++) s[i]+=r[i]*p[2]; }); return s; }
  function macd(c){ var a=ema(c,12), b=ema(c,26), m=a.map(function(v,i){ return v-b[i]; }), sg=ema(m,9);
    return {m:m, sig:sg, h:m.map(function(v,i){ return v-sg[i]; })}; }
  function sign(x){ return num(x)?(x>0?1:(x<0?-1:0)):NaN; }
  function elder(c){ var e=ema(c,13), h=macd(c).h, o=new Array(c.length); o[0]=NaN;
    for(var i=1;i<c.length;i++) o[i]=sign(e[i]-e[i-1])+sign(h[i]-h[i-1]); return {imp:o, h:h}; }
  function qqe(c){ var r=rsi(c,14), rm=ema(r,5), atr=new Array(c.length), i; atr[0]=NaN;
    for(i=1;i<c.length;i++) atr[i]=Math.abs(rm[i]-rm[i-1]);
    var wp=27, ma=ema(ema(atr,0,1/wp),0,1/wp).map(function(v){ return v*4.236; }), tl=new Array(c.length); tl[0]=NaN;
    for(i=1;i<c.length;i++){ tl[i]=NaN; if(!num(rm[i])||!num(ma[i])) continue;
      var p=num(tl[i-1])?tl[i-1]:rm[i], pr=rm[i-1], lo=rm[i]-ma[i], hi=rm[i]+ma[i];
      if(pr>p&&rm[i]>p) tl[i]=Math.max(p,lo); else if(pr<p&&rm[i]<p) tl[i]=Math.min(p,hi); else if(rm[i]>p) tl[i]=lo; else tl[i]=hi; }
    return {rm:rm, tl:tl}; }
  function laguerre(c,g){ g=g==null?0.5:g; var L=null, o=new Array(c.length), i;
    for(i=0;i<c.length;i++){ var x=c[i]; if(!L) L=[x,x,x,x];
      var l0=(1-g)*x+g*L[0], l1=-g*l0+L[0]+g*L[1], l2=-g*l1+L[1]+g*L[2], l3=-g*l2+L[2]+g*L[3];
      var cu=Math.max(l0-l1,0)+Math.max(l1-l2,0)+Math.max(l2-l3,0), cd=Math.max(l1-l0,0)+Math.max(l2-l1,0)+Math.max(l3-l2,0);
      o[i]=cu+cd>0?cu/(cu+cd)*100:(i?o[i-1]:50); L=[l0,l1,l2,l3]; }
    return o; }
  /* ---------- signals (same rules and spacing as the study) ---------- */
  function crossUp(a,b,i){ return num(a[i])&&num(a[i-1])&&num(b[i])&&num(b[i-1])&&a[i]-b[i]>0&&a[i-1]-b[i-1]<=0; }
  function crossDn(a,b,i){ return num(a[i])&&num(a[i-1])&&num(b[i])&&num(b[i-1])&&a[i]-b[i]<0&&a[i-1]-b[i-1]>=0; }
  function flat(n,v){ var o=new Array(n); for(var i=0;i<n;i++) o[i]=v; return o; }
  function spaced(test,n,gap){ var out=[], last=-1e9; for(var i=1;i<n;i++) if(test(i)&&i-last>=gap){ out.push(i); last=i; } return out; }
  function calc(id, bars){
    var c=bars.map(function(b){ return +b.close; }), h=bars.map(function(b){ return num(+b.high)?+b.high:+b.close; }),
        l=bars.map(function(b){ return num(+b.low)?+b.low:+b.close; }), n=c.length, r={lines:{}, buy:[], sell:[]};
    if(id==="xcrsi"){ var cr=connors(c); r.lines.v=cr; r.buy=spaced(function(i){ return cr[i]<10; },n,5); r.sell=spaced(function(i){ return cr[i]>90; },n,5); r.now=cr[n-1]; }
    else if(id==="xwt"){ var w=wavetrend(h,l,c); r.lines.v=w.wt1; r.lines.s=w.wt2;
      r.buy=spaced(function(i){ return crossUp(w.wt1,w.wt2,i)&&w.wt1[i]<-53; },n,21); r.sell=spaced(function(i){ return crossDn(w.wt1,w.wt2,i)&&w.wt1[i]>53; },n,21); r.now=w.wt1[n-1]; }
    else if(id==="xstc"){ var s=schaff(c), a25=flat(n,25), a75=flat(n,75); r.lines.v=s;
      r.buy=spaced(function(i){ return crossUp(s,a25,i); },n,21); r.sell=spaced(function(i){ return crossDn(s,a75,i); },n,21); r.now=s[n-1]; }
    else if(id==="xspk"){ var k=specialK(c), z=flat(n,0); r.lines.v=k; r.lines.s=sma(k,10);
      r.buy=spaced(function(i){ return crossUp(k,z,i); },n,21); r.sell=spaced(function(i){ return crossDn(k,z,i); },n,21); r.now=k[n-1]; }
    else if(id==="xelder"){ var e=elder(c), g=flat(n,1.5), rd=flat(n,-1.5); r.lines.h=e.h; r.lines.imp=e.imp;
      r.buy=spaced(function(i){ return crossUp(e.imp,g,i); },n,21); r.sell=spaced(function(i){ return crossDn(e.imp,rd,i); },n,21); r.now=e.imp[n-1]; }
    else if(id==="xqqe"){ var q=qqe(c); r.lines.v=q.rm; r.lines.s=q.tl;
      r.buy=spaced(function(i){ return crossUp(q.rm,q.tl,i)&&q.rm[i]<50; },n,10); r.sell=spaced(function(i){ return crossDn(q.rm,q.tl,i)&&q.rm[i]>50; },n,10); r.now=q.rm[n-1]; }
    else if(id==="xlag"){ var lg=laguerre(c), b20=flat(n,20), b80=flat(n,80); r.lines.v=lg;
      r.buy=spaced(function(i){ return crossUp(lg,b20,i); },n,10); r.sell=spaced(function(i){ return crossDn(lg,b80,i); },n,10); r.now=lg[n-1]; }
    return r; }
  /* ---------- record on hover ---------- */
  function one(lbl, x){ return lbl+" "+x[0]+" times: a month later "+f1(x[1])+"% (up "+x[2]+"% of the time) vs "+f1(x[3])+"% any day; three months "+f1(x[4])+"% vs "+f1(x[6])+"%"; }
  function tipText(id){
    var T=TOOLS[id]; if(!T) return ""; var R=REC[T.key];
    var s=T.what+"\nTested since 1996 on daily bars (rules set on 1996-2010, checked on 2011-2026).\n"+
      "Buy, "+T.buy+": S&P 500 "+one("1996-2010",R.buy.spx.train)+"; "+one("2011-2026",R.buy.spx.test)+".\n"+
      REC.markets+" markets (stocks, funds, metals, bitcoin): a month later "+f1(R.buy.all.train[1])+"% and "+f1(R.buy.all.test[1])+"% vs "+f1(R.buy.all.train[3])+"% and "+f1(R.buy.all.test[3])+"% any day.\n"+
      "Sell, "+T.sell+": S&P 500 a month later "+f1(R.sell.spx.train[1])+"% and "+f1(R.sell.spx.test[1])+"% vs "+f1(R.sell.spx.train[3])+"% and "+f1(R.sell.spx.test[3])+"% any day.\n";
    if(T.key==="crsi") s+="Luck check: random days did as well "+LUCK.crsi.spx.m1[0]+" and "+LUCK.crsi.spx.m1[1]+" times in 100 on the S&P 500 a month later ("+LUCK.crsi.spx.m3[0]+" and "+LUCK.crsi.spx.m3[1]+" three months later). A 10% dip within 3 months came "+R.buy.spx.train[8]+"% and "+R.buy.spx.test[8]+"% of the time (any day "+R.buy.spx.train[9]+"% and "+R.buy.spx.test[9]+"%).\n";
    return s+T.end; }
  function narrow(){ try{ return (window.innerWidth||1200)<=620; }catch(e){ return false; } }
  function readout(ctx, text, short, tip){
    var ve=ctx.head&&ctx.head.querySelector&&ctx.head.querySelector(".osc-v");
    if(ve){ ve.textContent=narrow()?short:text; ve.title=tip?text+"\n\n"+tip:text;
      if(ve.style){ ve.style.whiteSpace="nowrap"; ve.style.overflow="hidden"; ve.style.textOverflow="ellipsis"; ve.style.minWidth="0"; } }
    if(ctx.head&&tip) ctx.head.title=tip; }
  function day(t){ var s=typeof t==="number"?t:(t&&t.year?Date.UTC(t.year,t.month-1,t.day)/1000:Date.parse(t)/1000);
    try{ return new Date(s*1000).toLocaleDateString("en-US",{month:"short",day:"numeric",year:"numeric",timeZone:"UTC"}); }catch(e){ return ""; } }
  var NEED={xcrsi:105, xwt:40, xstc:80, xspk:730, xelder:40, xqqe:60, xlag:10};
  /* ---------- pane ---------- */
  function draw(ctx){
    if(!ctx||!ctx.c||!ctx.o) return null;
    var id=ctx.o.id, T=TOOLS[id]; if(!T) return null;
    var d=(ctx.d||[]).filter(function(b){ return b&&b.time!=null&&num(+b.close); });
    ctx.out=ctx.out||[];
    if(d.length<NEED[id]){ readout(ctx,T.name+" needs "+NEED[id]+" bars"+(id==="xspk"?" (about 3 years of daily bars; try weekly)":""),"needs "+NEED[id]+" bars",tipText(id)); return null; }
    var r=calc(id,d), c=ctx.c, i, main=[], sec=[], pts=[];
    function series(arr){ var o=[]; for(var k=0;k<d.length;k++) if(num(arr[k])) o.push({time:d[k].time,value:arr[k]}); return o; }
    function guide(v,col){ var g=c.addLineSeries({color:col||GUIDE,lineWidth:1,lineStyle:2,lastValueVisible:false,priceLineVisible:false,crosshairMarkerVisible:false,title:""});
      g.setData(d.map(function(b){ return {time:b.time,value:v}; })); ctx.out.push(g); }
    var host;
    if(id==="xelder"){
      var hist=[]; for(i=0;i<d.length;i++) if(num(r.lines.h[i])) hist.push({time:d[i].time,value:r.lines.h[i],color:r.lines.imp[i]>=2?UP:(r.lines.imp[i]<=-2?DN:MID)});
      host=c.addHistogramSeries({priceLineVisible:false,lastValueVisible:true,title:"Impulse"}); host.setData(hist); ctx.out.push(host); pts=hist.map(function(p){ return {time:p.time,value:p.value}; });
    } else {
      if(id==="xcrsi"){ guide(10,"rgba(38,166,154,.8)"); guide(90,"rgba(239,83,80,.8)"); guide(50); }
      else if(id==="xwt"){ guide(53,"rgba(239,83,80,.7)"); guide(-53,"rgba(38,166,154,.7)"); guide(0); }
      else if(id==="xstc"){ guide(25,"rgba(38,166,154,.8)"); guide(75,"rgba(239,83,80,.8)"); }
      else if(id==="xspk"||id==="xqqe"){ guide(id==="xqqe"?50:0); }
      else if(id==="xlag"){ guide(20,"rgba(38,166,154,.8)"); guide(80,"rgba(239,83,80,.8)"); }
      main=series(r.lines.v);
      if(r.lines.s){ sec=series(r.lines.s); var ss=c.addLineSeries({color:"rgba(240,180,41,.9)",lineWidth:1,lastValueVisible:false,priceLineVisible:false,crosshairMarkerVisible:false,title:""}); ss.setData(sec); ctx.out.push(ss); }
      host=c.addLineSeries({color:ctx.o.c||UP,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:T.name,crosshairMarkerVisible:true,crosshairMarkerRadius:3});
      host.setData(main); ctx.out.push(host); pts=main;
    }
    var marks=[];
    r.buy.forEach(function(k){ marks.push({time:d[k].time,position:"belowBar",color:UP,shape:"arrowUp",size:1}); });
    r.sell.forEach(function(k){ marks.push({time:d[k].time,position:"aboveBar",color:DN,shape:"arrowDown",size:1}); });
    marks.sort(function(a,b){ return (typeof a.time==="number"?a.time:0)-(typeof b.time==="number"?b.time:0); });
    if(marks.length&&host.setMarkers){ try{ host.setMarkers(marks.slice(-200)); }catch(eM){} }
    var lastB=r.buy.length?r.buy[r.buy.length-1]:-1, lastS=r.sell.length?r.sell[r.sell.length-1]:-1;
    var now=r.now, nowTxt=id==="xelder"?(now>=2?"green":(now<=-2?"red":"blue")):(num(now)?(Math.abs(now)>=100?now.toFixed(0):now.toFixed(1)):"—");
    var last=lastB<0&&lastS<0?"no signal yet":(lastB>lastS?"last buy "+day(d[lastB].time):"last sell "+day(d[lastS].time));
    var tag=T.verdict==="edge"?"tested edge":"no edge, reference";
    var text=T.name+" "+nowTxt+(id==="xcrsi"&&num(now)&&now<10?" · WASHOUT":"")+" · "+last+" · "+tag;
    var short=T.name+" "+nowTxt+" · "+(T.verdict==="edge"?"edge":"ref");
    readout(ctx,text,short,tipText(id));
    return pts.length?pts.map(function(p){ return {time:p.time,value:p.value}; }):null;
  }
  var api={version:VERSION, ids:IDS, tools:TOOLS, record:REC, luck:LUCK, tipText:tipText, calc:calc, draw:draw,
    math:{ema:ema,sma:sma,roc:roc,rsi:rsi,connors:connors,stochOf:stochOf,schaff:schaff,wavetrend:wavetrend,specialK:specialK,macd:macd,elder:elder,qqe:qqe,laguerre:laguerre}};
  if(typeof window!=="undefined") window.JHRevX=api;
  if(typeof module!=="undefined" && module.exports) module.exports=api;
})();
