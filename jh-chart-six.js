/* jh-chart-six.js 1.1.0 (2026-12-18, calibrated against history) jh-reskin-skip (green / red are meaning, not theme)
   The core six chart indicators: Run, Volatility, Choppiness, Spread, Price vs effort, Trend.
   Pure math (window.JHSix.calc) plus a painter for chart.html's oscillator panes (window.JHSix.draw).
   Every reading is point in time: a bar's value uses only that bar and the bars before it,
   and every percentile ranks a value against the symbol's own record up to that bar.

   Methods (standard desk methods, picked for being comparable across assets and decades):
   1 Run            distance of the close from its 50-bar base (simple average) in ATR(14) units, plus the % gap.
                     Bands = the symbol's own 2.5th / 10th / 90th / 97.5th percentiles of that distance.
                     RALLY IN DOWNTREND = 95th pct+ while below the 200-bar average.
   2 Volatility     Yang-Zhang 20-bar volatility (uses open, high, low, close), annualised with the
                     symbol's own bars per year; dashed line = its 1-year average; regime by own percentile;
                     blue dashed = HAR-style forecast of the next 21 bars' volatility.
   3 Choppiness     Choppiness Index 14 (Dreiss; 61.8 choppy, 38.2 trending) plus noise =
                     100 x (1 - Kaufman efficiency ratio 14), the share of movement that went nowhere.
   4 Spread         candle range high-low (with wicks) and body |close-open| (without wicks), both as % of the
                     prior close; line = 20-bar average range; blue dashed = forecast of the next 5 bars' average range.
                     NR7 / WR7 = narrowest / widest range of 7 bars.
   5 Price vs effort Wyckoff effort vs result: effort = volume / its 20-bar average, result = range / its
                     20-bar average, scaled down when the body is small (long wicks = less net result).
                     Bars = log2(effort / net result): above 0 the market worked harder than it moved.
                     Flag "big effort, small result" when volume >= 1.25x average and the range is <= 0.75x
                     average or the body is <= 35% of the range (small candle, big wick): absorbing after a 10-bar fall
                     closing in the bottom fifth of the 20-bar range, at highs after a 10-bar rise closing in the top fifth.
   6 Trend          price against its 20, 50 and 200-bar averages and their slopes: +1 above a rising average,
                     -1 below a falling one, 0 otherwise. Score -3..+3; +2 or more = UP, -2 or less = DOWN, else
                     SIDEWAYS (also SIDEWAYS when Choppiness > 61.8 and the score is not a full 3). Slopes over 10, 20
                     and 40 bars. A new state needs 10 bars in a row (about 5 changes a year on the S&P 500 since 2013). Strength = ADX 14.
   Each pane's hover text gives that state's record on the symbol on screen: what followed over the next 21 bars. */
(function(){
  "use strict";
  var VERSION="1.1.0";
  var IDS=["xrun","xvol","xchop","xspr","xpve","xtrend"];
  var NAMES={xrun:"Run",xvol:"Volatility",xchop:"Choppiness",xspr:"Spread",xpve:"Price vs effort",xtrend:"Trend"};
  var FWD=21;
  /* calibration of Dec 18 2026 (85 assets: S&P 500, Dow, Nasdaq 100, 61 large stocks, 20 funds, bitcoin; daily bars;
     tuned on 1996-2012, checked on 2013-2026). VOLFC / SPRFC are the fitted forecast weights; CAL holds the tested record. */
  var VOLFC=[0.2174,0.1234,0.3599,0.13,0.311];
  var SPRFC=[0.0167,0.0908,0.2947,0.3009,0.2101,0.0692];
  var CAL={
    run:["S&P 500, extreme down (lowest 2.5%): higher 21 bars later 77% of the time in both 1996-2012 and 2013-2026, against 61% and 67% for any day; 3.6 and 4.4 points better than an average 21 bars (173 days in all).",
      "All 85 assets, extreme down: 3.0 points better than an average 21 bars in 1996-2012, 1.1 points in 2013-2026. Stretched down (2.5-10%) carried a smaller lift (0.3 and 0.6 points); the old 10-20% tier carried none and was dropped.",
      "Stretched or extreme up: no reliable edge either way (extreme up 0.4 points worse than average). Rally in downtrend: 2.4 points worse in 1996-2012 and 6.1 points worse in 2013-2026, higher only 48% and 32% of the time (about 250 cases each).",
      "Other coins (checked on the chart's own bars since 2014-2020): the deep-down bounce held on Ethereum (68% higher 21 bars later against 51%) and Cardano (57% against 45%) but failed on Solana (30% against 49%) and had too few cases on XRP and Dogecoin, so treat it with care outside bitcoin."],
    vol:["Forecast of next month's volatility, typical miss: S&P 500 36% against 40% using today's 20-bar reading (2013-2026); all assets 31% against 35%; bitcoin 38% against 49%.",
      "Within 25% of what happened: all assets 56% of the time against 52%; S&P 500 64% against 57% in 1996-2012 and about even (50%) in 2013-2026.",
      "Other coins: the forecast missed less than today's reading on all five checked (Ethereum 33% against 44%, Solana 28% against 42%, XRP 49% against 74%, Dogecoin 47% against 81%, Cardano 33% against 41%)."],
    chop:["Choppy and trending readings did not tell what the next month would do: they were right about 48-50% of the time, a coin toss, and choppiness this month did not carry into next month. Use it to describe the tape, not to forecast it."],
    spread:["After NR7 the next 5 bars averaged 0.93x the usual range and were wider than usual only 33% of the time (45% after any bar): narrow days tend to be followed by more narrow days on daily charts. After WR7: 1.17x, wider 60% of the time.",
      "Forecast of the next 5 bars' average range, typical miss 2013-2026: all assets 24% against 27% using the 20-bar average; S&P 500 31% against 37%."],
    pve:["Absorbing flags (all 85 assets): the 10-bar fall before them turned up over the next 10 bars 54% of the time in 1996-2012 and 58% in 2013-2026, against 50% for any fall; 21 bars later 0.8 and 0.6 points better than average (about 4,700-4,800 cases each).",
      "At-highs flags: the rise before them went on 55% of the time, so they are not a top signal. Mid-range flags carried no edge and were dropped; the volume bar for a flag was lowered from 1.5x to 1.25x average, which kept the edge and doubled the cases."],
    trend:["S&P 500 2013-2026: after DOWN the next 21 bars averaged +3.6% against +0.8% after UP, but swings were 1.8x as wide (22% against 13% a year) and dips deeper (-3.7% against -2.7%).",
      "Holding the S&P 500 only while Trend was not DOWN: worst fall -14% against -34% holding throughout, return per unit of risk 0.69 against 0.49 with the old 5-bar rule. Needing 10 bars cut state changes from 7.4 to 4.7 a year."]
  };

  function num(x){ return typeof x==="number" && isFinite(x); }
  function tsec(t){
    if(typeof t==="number") return t>1e12?Math.floor(t/1000):t;
    if(typeof t==="string") return Math.floor(Date.parse(t.length<=10?t+"T00:00:00Z":t)/1000);
    if(t && typeof t==="object" && t.year) return Math.floor(Date.UTC(t.year,(t.month||1)-1,t.day||1)/1000);
    return NaN;
  }
  function dayStr(t){ var s=tsec(t); return num(s)?new Date(s*1000).toISOString().slice(0,10):""; }
  var MON=["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];
  function niceDay(t){ var s=tsec(t); if(!num(s)) return ""; var d=new Date(s*1000); return MON[d.getUTCMonth()]+" "+d.getUTCDate()+" '"+String(d.getUTCFullYear()).slice(2); }

  /* ---------- building blocks ---------- */
  function sma(a,n){ var out=new Array(a.length).fill(null), s=0, k=0, q=[]; for(var i=0;i<a.length;i++){ var v=a[i]; q.push(v); if(num(v)){ s+=v; k++; } if(q.length>n){ var o=q.shift(); if(num(o)){ s-=o; k--; } } if(q.length===n && k===n) out[i]=s/n; } return out; }
  /* average of the n values before i (current bar left out) */
  function smaPrior(a,n){ var m=sma(a,n), out=new Array(a.length).fill(null); for(var i=1;i<a.length;i++) out[i]=m[i-1]; return out; }
  function trueRange(d){ var out=[]; for(var i=0;i<d.length;i++){ var b=d[i], pc=i?d[i-1].close:b.close; out.push(Math.max(b.high-b.low, Math.abs(b.high-pc), Math.abs(b.low-pc))); } return out; }
  function wilder(a,n){ var out=new Array(a.length).fill(null), s=0, prev=null; for(var i=0;i<a.length;i++){ if(i<n){ s+=a[i]; if(i===n-1){ prev=s/n; out[i]=prev; } } else { prev=(prev*(n-1)+a[i])/n; out[i]=prev; } } return out; }
  function atr(d,n){ return wilder(trueRange(d),n||14); }
  function adx(d,n){
    n=n||14; var L=d.length, pdm=[], ndm=[], i;
    for(i=0;i<L;i++){ if(!i){ pdm.push(0); ndm.push(0); continue; } var up=d[i].high-d[i-1].high, dn=d[i-1].low-d[i].low; pdm.push(up>dn&&up>0?up:0); ndm.push(dn>up&&dn>0?dn:0); }
    var tr=wilder(trueRange(d),n), sp=wilder(pdm,n), sn=wilder(ndm,n), dx=new Array(L).fill(null);
    for(i=0;i<L;i++){ if(tr[i]>0 && sp[i]!=null){ var pdi=100*sp[i]/tr[i], ndi=100*sn[i]/tr[i]; dx[i]=(pdi+ndi)>0?100*Math.abs(pdi-ndi)/(pdi+ndi):0; } }
    var out=new Array(L).fill(null), first=-1; for(i=0;i<L;i++) if(dx[i]!=null){ first=i; break; }
    if(first<0) return out;
    var s=0, cnt=0, prev=null;
    for(i=first;i<L;i++){ if(cnt<n){ s+=dx[i]; cnt++; if(cnt===n){ prev=s/n; out[i]=prev; } } else { prev=(prev*(n-1)+dx[i])/n; out[i]=prev; } }
    return out;
  }
  /* rank of a[i] among a[0..i] in percent (point in time), after minN values */
  function expandingPct(a,minN){
    minN=minN||250; var out=new Array(a.length).fill(null), sorted=[];
    for(var i=0;i<a.length;i++){
      var v=a[i]; if(!num(v)) continue;
      var lo=0, hi=sorted.length; while(lo<hi){ var mid=(lo+hi)>>1; if(sorted[mid]<v) lo=mid+1; else hi=mid; }
      var below=lo, lo2=lo, hi2=sorted.length; while(lo2<hi2){ var m2=(lo2+hi2)>>1; if(sorted[m2]<=v) lo2=m2+1; else hi2=m2; }
      var eq=lo2-lo;
      if(sorted.length>=minN) out[i]=100*(below+0.5*eq)/sorted.length;
      sorted.splice(lo,0,v);
    }
    return out;
  }
  /* value at a given percentile of a[0..i] (point in time) */
  function expandingQuantiles(a,qs,minN){
    minN=minN||250; var outs=qs.map(function(){ return new Array(a.length).fill(null); }), sorted=[];
    for(var i=0;i<a.length;i++){
      var v=a[i];
      if(num(v)){ var lo=0, hi=sorted.length; while(lo<hi){ var mid=(lo+hi)>>1; if(sorted[mid]<v) lo=mid+1; else hi=mid; } sorted.splice(lo,0,v); }
      if(sorted.length>=minN) for(var q=0;q<qs.length;q++){ var pos=qs[q]/100*(sorted.length-1), f=Math.floor(pos), c=Math.min(sorted.length-1,f+1); outs[q][i]=sorted[f]+(sorted[c]-sorted[f])*(pos-f); }
    }
    return outs;
  }
  function barsPerYear(d){
    var L=d.length; if(L<3) return 252;
    var from=Math.max(0,L-2000), t0=tsec(d[from].time), t1=tsec(d[L-1].time);
    var yrs=(t1-t0)/(365.25*86400); if(!(yrs>0)) return 252;
    var bpy=(L-1-from)/yrs;
    return bpy>0?bpy:252;
  }
  function pctTxt(p){ if(!num(p)) return "—"; var r=Math.round(p); var s=(r%100>=11&&r%100<=13)?"th":({1:"st",2:"nd",3:"rd"}[r%10]||"th"); return r+s+" pct"; }
  function sgn(x,dp){ return (x>=0?"+":"")+x.toFixed(dp==null?1:dp); }

  /* forward record: for bars where pick(i) is true, the change over the next h bars */
  function fwdRecord(d,pick,h,what){
    h=h||FWD; var n=0, up=0, sum=0, abs=0, all=0, allSum=0, allUp=0, allAbs=0;
    for(var i=0;i+h<d.length;i++){
      var r=what?what(i,h):(d[i+h].close/d[i].close-1)*100; if(!num(r)) continue;
      all++; allSum+=r; allAbs+=Math.abs(r); if(r>0) allUp++;
      if(pick(i)){ n++; sum+=r; abs+=Math.abs(r); if(r>0) up++; }
    }
    return {n:n, avg:n?sum/n:null, up:n?100*up/n:null, size:n?abs/n:null, all:all, allAvg:all?allSum/all:null, allUp:all?100*allUp/all:null, allSize:all?allAbs/all:null, h:h};
  }
  function recTxt(label,r,unit){
    unit=unit||"%";
    if(!r||!r.n) return label+": no cases yet in this record.";
    return label+": "+r.n+" bars, next "+r.h+" bars "+sgn(r.avg,2)+unit+" on average ("+Math.round(r.up)+"% higher, typical swing "+r.size.toFixed(1)+unit+") vs "+sgn(r.allAvg,2)+unit+" ("+Math.round(r.allUp)+"% higher, swing "+r.allSize.toFixed(1)+unit+") for any bar.";
  }

  /* ---------- 1 Run ---------- */
  function run(d,o){
    o=o||{}; var base=o.p||50, an=14, L=d.length, c=d.map(function(b){ return b.close; });
    var ma=sma(c,base), m200=sma(c,200), a=atr(d,an), x=new Array(L).fill(null), pct=new Array(L).fill(null);
    for(var i=0;i<L;i++) if(ma[i]!=null && a[i]>0){ x[i]=(c[i]-ma[i])/a[i]; pct[i]=(c[i]/ma[i]-1)*100; }
    /* calibrated Dec 18 2026 on 85 assets since 1996: only the deepest 2.5% of readings carried a real bounce;
       stretched up below the 200-bar average (a rally inside a downtrend) was the one up reading that tended to fade */
    var q=expandingQuantiles(x,[2.5,10,90,97.5],250), rk=expandingPct(x,250);
    var state=x.map(function(v,i){ var p=rk[i]; if(!num(v)) return null; if(num(p)){
      if(p>=95&&m200[i]!=null&&c[i]<m200[i]) return "RALLY IN DOWNTREND";
      if(p>=97.5) return "EXTREME UP"; if(p>=90) return "STRETCHED UP"; if(p<=2.5) return "EXTREME DOWN"; if(p<=10) return "STRETCHED DOWN"; } return "NEAR BASE"; });
    return {x:x, pct:pct, lo:q[0], lo10:q[1], hi10:q[2], hi:q[3], rank:rk, state:state, base:base};
  }

  /* ---------- 2 Volatility (Yang-Zhang) ---------- */
  function vol(d,o){
    o=o||{}; var n=o.p||20, L=d.length, bpy=barsPerYear(d), out=new Array(L).fill(null), i, k;
    var hasOpen=d.every(function(b){ return num(b.open) && b.open>0; });
    var ro=[], rc=[], rs=[];
    for(i=0;i<L;i++){
      var b=d[i], pc=i?d[i-1].close:null;
      if(hasOpen && pc>0){ ro.push(Math.log(b.open/pc)); var oc=Math.log(b.close/b.open); rc.push(oc); var u=Math.log(b.high/b.open), dd=Math.log(b.low/b.open); rs.push(u*(u-oc)+dd*(dd-oc)); }
      else { ro.push(null); rc.push(pc>0?Math.log(b.close/pc):null); rs.push(null); }
    }
    var kz=0.34/(1.34+(n+1)/(n-1));
    for(i=n;i<L;i++){
      if(hasOpen){
        var mo=0, mc=0, srs=0, ok=true;
        for(k=i-n+1;k<=i;k++){ if(ro[k]==null){ ok=false; break; } mo+=ro[k]; mc+=rc[k]; srs+=rs[k]; }
        if(!ok) continue; mo/=n; mc/=n;
        var vo=0, vc=0; for(k=i-n+1;k<=i;k++){ vo+=(ro[k]-mo)*(ro[k]-mo); vc+=(rc[k]-mc)*(rc[k]-mc); }
        vo/=(n-1); vc/=(n-1); var vrs=srs/n;
        var v2=vo+kz*vc+(1-kz)*vrs; out[i]=v2>0?Math.sqrt(v2*bpy)*100:0;
      } else {
        var m=0, cnt=0; for(k=i-n+1;k<=i;k++){ if(rc[k]!=null){ m+=rc[k]; cnt++; } } if(cnt<n-1) continue; m/=cnt;
        var v=0; for(k=i-n+1;k<=i;k++) if(rc[k]!=null) v+=(rc[k]-m)*(rc[k]-m);
        out[i]=Math.sqrt(v/(cnt-1)*bpy)*100;
      }
    }
    /* forecast of the next 21 bars' volatility: blend of 5, 63 and 252-bar realised volatility and the 20-bar
       Yang-Zhang reading, fitted in logs on 85 assets 1996-2012 and checked on 2013-2026 (HAR style) */
    var r2=new Array(L).fill(null); for(i=1;i<L;i++){ var pc2=d[i-1].close; if(pc2>0&&d[i].close>0){ var lr=Math.log(d[i].close/pc2); r2[i]=lr*lr; } }
    var m5=sma(r2,5), m63=sma(r2,63), m252=sma(r2,252), fc=new Array(L).fill(null), H=VOLFC;
    for(i=0;i<L;i++){
      if(!(out[i]>0) || !(m5[i]>0) || !(m63[i]>0)) continue;
      var rv5=Math.sqrt(m5[i]*bpy)*100, rv63=Math.sqrt(m63[i]*bpy)*100, rv252=m252[i]>0?Math.sqrt(m252[i]*bpy)*100:rv63;
      fc[i]=Math.exp(H[0]+H[1]*Math.log(rv5)+H[2]*Math.log(rv63)+H[3]*Math.log(rv252)+H[4]*Math.log(out[i]));
    }
    var yr=Math.max(20,Math.min(Math.round(bpy),L)), avg=sma(out,yr), rk=expandingPct(out,250);
    var regime=out.map(function(v,i){ var p=rk[i]; if(!num(v)) return null; if(!num(p)) return "—"; if(p>=95) return "EXTREME"; if(p>=80) return "HIGH"; if(p<20) return "CALM"; return "NORMAL"; });
    return {v:out, avg:avg, fc:fc, rank:rk, regime:regime, bpy:bpy, method:hasOpen?"Yang-Zhang":"close to close"};
  }

  /* ---------- 3 Choppiness ---------- */
  function chop(d,o){
    o=o||{}; var n=o.p||14, L=d.length, tr=trueRange(d), ci=new Array(L).fill(null), noise=new Array(L).fill(null), i, k;
    for(i=n;i<L;i++){
      var s=0, hi=-Infinity, lo=Infinity; for(k=i-n+1;k<=i;k++){ s+=tr[k]; if(d[k].high>hi) hi=d[k].high; if(d[k].low<lo) lo=d[k].low; }
      ci[i]=(hi>lo&&s>0)?100*Math.log(s/(hi-lo))/Math.log(n):50;
      var path=0; for(k=i-n+1;k<=i;k++) path+=Math.abs(d[k].close-d[k-1].close);
      noise[i]=path>0?100*(1-Math.abs(d[i].close-d[i-n].close)/path):100;
    }
    var state=ci.map(function(v){ return v==null?null:v>61.8?"CHOPPY":v<38.2?"TRENDING":"MIXED"; });
    return {ci:ci, noise:noise, state:state};
  }

  /* ---------- 4 Spread ---------- */
  function spread(d,o){
    o=o||{}; var n=o.p||20, L=d.length, rng=new Array(L).fill(null), body=new Array(L).fill(null), i;
    for(i=0;i<L;i++){ var b=d[i], ref=i?d[i-1].close:b.open; if(!(ref>0)) ref=b.close; if(!(ref>0)) continue; rng[i]=(b.high-b.low)/ref*100; body[i]=Math.abs(b.close-(num(b.open)?b.open:(i?d[i-1].close:b.close)))/ref*100; }
    var avg=smaPrior(rng,n), tag=new Array(L).fill(null);
    for(i=6;i<L;i++){
      if(rng[i]==null) continue; var mn=true, mx=true;
      for(var k=i-6;k<i;k++){ if(rng[k]==null) continue; if(rng[k]<=rng[i]) mn=false; if(rng[k]>=rng[i]) mx=false; }
      tag[i]=mn?"NR7":mx?"WR7":null;
    }
    var rk=expandingPct(rng,250);
    /* forecast of the average range of the next 5 bars: ranges cluster, so it leans on the last week and month
       (fitted in logs on 85 assets 1996-2012, checked on 2013-2026) */
    var lr2=rng.map(function(v){ return v==null?null:Math.max(v,1e-4); }), a5=sma(lr2,5), a20=sma(lr2,20), a60=sma(lr2,60), a250=sma(lr2,250), fc=new Array(L).fill(null), S=SPRFC;
    for(i=0;i<L;i++){ if(lr2[i]==null||a5[i]==null||a20[i]==null||a60[i]==null) continue; var lng=a250[i]!=null?a250[i]:a60[i];
      fc[i]=Math.exp(S[0]+S[1]*Math.log(lr2[i])+S[2]*Math.log(a5[i])+S[3]*Math.log(a20[i])+S[4]*Math.log(a60[i])+S[5]*Math.log(lng)); }
    return {range:rng, body:body, avg:avg, fc:fc, tag:tag, rank:rk};
  }

  /* ---------- 5 Price vs effort ---------- */
  function hasVolume(d){ var k=0; for(var i=Math.max(0,d.length-60);i<d.length;i++) if(num(d[i].volume)&&d[i].volume>0) k++; return k>=40; }
  function pve(d,o){
    o=o||{}; var n=o.p||20, L=d.length, effMin=o.effort||1.25, i;
    if(!hasVolume(d)) return {none:true};
    var v=d.map(function(b){ return num(b.volume)&&b.volume>0?b.volume:null; }), rg=d.map(function(b){ return b.high-b.low; });
    var vAvg=smaPrior(v,n), rAvg=smaPrior(rg,n), eff=new Array(L).fill(null), res=new Array(L).fill(null), div=new Array(L).fill(null), flag=new Array(L).fill(null);
    for(i=n+1;i<L;i++){
      if(v[i]==null || !(vAvg[i]>0) || !(rAvg[i]>0)) continue;
      eff[i]=v[i]/vAvg[i]; res[i]=rg[i]/rAvg[i];
      var bodyShare=num(d[i].open)&&rg[i]>0?Math.abs(d[i].close-d[i].open)/rg[i]:1;
      /* net result: a wide bar that closes near its open (long wicks) moved price less than its range says */
      var net=res[i]*(0.25+0.75*bodyShare);
      div[i]=Math.log(Math.max(eff[i],0.05)/Math.max(net,0.05))/Math.LN2;
      var narrow=res[i]<=0.75, wicky=num(d[i].open)&&bodyShare<=0.35&&Math.abs(d[i].close-d[i].open)/rAvg[i]<=0.5;
      /* calibrated Dec 18 2026: the flag only carried an edge after a 10-bar fall with the close in the bottom fifth of the
         20-bar range (selling soaked up: the fall reversed more often than usual). At the top after a rise the same bar
         did not mark a top: the rise went on slightly more often than usual, so it is shown as "at highs", not as a sell. */
      if(eff[i]>=effMin && (narrow||wicky) && i>=10 && d[i-10].close>0){
        var hi=-Infinity, lo=Infinity; for(var k=i-n+1;k<=i;k++){ if(d[k].high>hi) hi=d[k].high; if(d[k].low<lo) lo=d[k].low; }
        var where=hi>lo?(d[i].close-lo)/(hi-lo):0.5, p10=d[i].close/d[i-10].close-1;
        var kind=p10<0&&where<=0.2?"absorbing":p10>0&&where>=0.8?"at highs":null;
        if(kind) flag[i]={kind:kind, why:narrow?"narrow range":"small body, big wick", eff:eff[i], res:res[i]};
      }
    }
    return {effort:eff, result:res, div:div, flag:flag};
  }

  /* ---------- 6 Trend ---------- */
  function trend(d,o){
    o=o||{}; var L=d.length, c=d.map(function(b){ return b.close; }), lens=[20,50,200], slopeN={20:10,50:20,200:40};
    var mas=lens.map(function(n){ return sma(c,n); }), ch=chop(d,{p:14}).ci, ax=adx(d,14);
    var score=new Array(L).fill(null), raw=new Array(L).fill(null), state=new Array(L).fill(null), since=new Array(L).fill(null), i;
    for(i=0;i<L;i++){
      var t=0, have=0;
      for(var j=0;j<lens.length;j++){ var m=mas[j], sN=slopeN[lens[j]]; if(m[i]==null || i<sN || m[i-sN]==null) continue; have++; var rising=m[i]>m[i-sN], falling=m[i]<m[i-sN]; if(c[i]>m[i]&&rising) t++; else if(c[i]<m[i]&&falling) t--; }
      if(have<2) continue;
      score[i]=t;
      var r=t>=2?"UP":t<=-2?"DOWN":"SIDEWAYS";
      if(r!=="SIDEWAYS" && ch[i]!=null && ch[i]>61.8 && Math.abs(t)<3) r="SIDEWAYS";
      raw[i]=r;
    }
    var cur=null, start=null, cand=null, cnt=0, hold=o.hold||10;
    for(i=0;i<L;i++){
      if(raw[i]==null){ continue; }
      if(cur==null){ cur=raw[i]; start=i; }
      else if(raw[i]!==cur){ if(raw[i]===cand) cnt++; else { cand=raw[i]; cnt=1; } if(cnt>=hold){ cur=cand; start=i-hold+1; cand=null; cnt=0; } }
      else { cand=null; cnt=0; }
      state[i]=cur; since[i]=start;
    }
    return {score:score, state:state, since:since, adx:ax};
  }

  function calc(d,o){ return {run:run(d,o), vol:vol(d,o), chop:chop(d,o), spread:spread(d,o), pve:pve(d,o), trend:trend(d,o)}; }

  /* ---------- painting in chart.html's oscillator pane ---------- */
  var GREEN="#26a69a", GREEN2="rgba(38,166,154,.45)", RED="#ef5350", RED2="rgba(239,83,80,.45)", GREY="rgba(150,154,166,.55)", AMBER="#f0b429", BLUE="#2962ff", VIOLET="#ab47bc";
  function pts(d,a,fn){ var out=[]; for(var i=0;i<d.length;i++){ var v=a[i]; if(num(v)) out.push(fn?fn(i,v):{time:d[i].time,value:v}); } return out; }
  function line(ctx,data,color,opts){ opts=opts||{}; var s=ctx.c.addLineSeries({color:color,lineWidth:opts.w||1,lineStyle:opts.dash||0,lastValueVisible:opts.last!==false,priceLineVisible:false,title:opts.title||"",crosshairMarkerVisible:opts.cross!==false,crosshairMarkerRadius:3}); s.setData(data); ctx.out.push(s); return s; }
  function hist(ctx,data,color,title){ var s=ctx.c.addHistogramSeries({color:color||GREY,priceLineVisible:false,lastValueVisible:true,title:title||""}); s.setData(data); ctx.out.push(s); return s; }
  function flat(ctx,v,color,title){ return line(ctx,ctx.d.map(function(b){ return {time:b.time,value:v}; }),color,{dash:2,title:title||"",last:false,cross:false}); }
  /* phones: first and last part of the read only, kept on one line (full read on hover / long press) */
  function shortRead(text){ var p=String(text).split(" · "); return p.length>2?p[0]+" · "+p[p.length-1]:String(text); }
  function narrow(){ return typeof window!=="undefined"&&window.innerWidth>0&&window.innerWidth<760; }
  function readout(ctx,text,tip){
    var ve=ctx.head&&ctx.head.querySelector&&ctx.head.querySelector(".osc-v");
    if(ve){
      ve.textContent=narrow()?shortRead(text):text; ve.title=tip?text+"\n\n"+tip:text;
      if(ve.style){ ve.style.whiteSpace="nowrap"; ve.style.overflow="hidden"; ve.style.textOverflow="ellipsis"; ve.style.minWidth="0"; }
    }
    if(ctx.head&&tip) ctx.head.title=tip;
  }
  function last(a){ for(var i=a.length-1;i>=0;i--) if(a[i]!=null) return i; return -1; }
  function marks(s,list){ if(s&&s.setMarkers&&list.length){ list.sort(function(a,b){ return tsec(a.time)-tsec(b.time); }); try{ s.setMarkers(list.slice(-80)); }catch(e){} } }

  function calTxt(lines){ return "\nTested on history (85 assets: S&P 500, Dow, Nasdaq 100, 61 large stocks, 20 funds, bitcoin; tuned on 1996-2012, checked on 2013-2026):\n"+lines.join("\n"); }
  function drawRun(ctx){
    var d=ctx.d, r=run(d,ctx.o), i=last(r.x);
    var data=pts(d,r.x,function(k,v){ var rising=k>0&&num(r.x[k-1])&&v>=r.x[k-1]; return {time:d[k].time,value:v,color:v>=0?(rising?GREEN:GREEN2):(rising?RED2:RED)}; });
    var hs=hist(ctx,data,GREEN,"Run");
    line(ctx,pts(d,r.hi),"rgba(239,83,80,.75)",{dash:2,title:"97.5th",last:false,cross:false});
    line(ctx,pts(d,r.hi10),"rgba(239,83,80,.35)",{dash:3,title:"90th",last:false,cross:false});
    line(ctx,pts(d,r.lo10),"rgba(38,166,154,.35)",{dash:3,title:"10th",last:false,cross:false});
    line(ctx,pts(d,r.lo),"rgba(38,166,154,.75)",{dash:2,title:"2.5th",last:false,cross:false});
    var mk=[]; for(var k=Math.max(1,d.length-400);k<d.length;k++){ var s=r.state[k]; if(s!==r.state[k-1]&&(s==="EXTREME DOWN"||s==="RALLY IN DOWNTREND")) mk.push({time:d[k].time,position:s==="EXTREME DOWN"?"belowBar":"aboveBar",color:s==="EXTREME DOWN"?"#26c6da":"#ff6d00",shape:s==="EXTREME DOWN"?"arrowUp":"arrowDown",text:s==="EXTREME DOWN"?"deep":"fade?"}); }
    marks(hs,mk);
    if(i<0){ readout(ctx,"needs "+r.base+" bars"); return data; }
    var st=function(name){ return fwdRecord(d,function(k){ return r.state[k]===name; }); };
    readout(ctx, sgn(r.x[i],1)+" ATR · "+sgn(r.pct[i],1)+"% vs "+r.base+"-bar base · "+pctTxt(r.rank[i])+" · "+r.state[i],
      "Run: how far the close sits from its "+r.base+"-bar average, in ATR(14) units, ranked against this symbol's own record up to each bar. EXTREME = lowest / highest 2.5% of its record, STRETCHED = lowest / highest 10%. RALLY IN DOWNTREND = 95th pct or higher while still below the 200-bar average.\n"+
      "On this symbol: "+recTxt("Extreme down",st("EXTREME DOWN"))+"\n"+recTxt("Stretched down",st("STRETCHED DOWN"))+"\n"+recTxt("Rally in downtrend",st("RALLY IN DOWNTREND"))+"\n"+recTxt("Extreme up",st("EXTREME UP"))+
      calTxt(CAL.run));
    return data;
  }
  function drawVol(ctx){
    var d=ctx.d, r=vol(d,ctx.o), i=last(r.v);
    var data=pts(d,r.v);
    line(ctx,data,ctx.o.c||AMBER,{w:2,title:"Vol"});
    line(ctx,pts(d,r.avg),"rgba(150,154,166,.8)",{dash:2,title:"1y avg",cross:false});
    line(ctx,pts(d,r.fc),"rgba(41,182,246,.85)",{dash:1,title:"next month",cross:false});
    if(i<0){ readout(ctx,"needs 21 bars"); return data; }
    var f=r.fc[i];
    readout(ctx, r.v[i].toFixed(1)+"% a year · 1y avg "+(num(r.avg[i])?r.avg[i].toFixed(1)+"%":"—")+" · "+pctTxt(r.rank[i])+" · "+r.regime[i]+(num(f)?" · next month ≈ "+f.toFixed(1)+"%":""),
      "Volatility: "+r.method+" 20-bar volatility, annualised at "+Math.round(r.bpy)+" bars a year; regime by this symbol's own percentile. Blue dashed line = forecast of the next 21 bars' volatility, a blend of the last week, quarter and year of moves and today's reading (volatility drifts back toward its longer average).\n"+
      "On this symbol: "+recTxt("High or extreme (80th pct+)",fwdRecord(d,function(k){ return num(r.rank[k])&&r.rank[k]>=80; }))+"\n"+recTxt("Calm (below 20th pct)",fwdRecord(d,function(k){ return num(r.rank[k])&&r.rank[k]<20; }))+
      calTxt(CAL.vol));
    return data;
  }
  function drawChop(ctx){
    var d=ctx.d, r=chop(d,ctx.o), i=last(r.ci);
    var data=pts(d,r.ci);
    line(ctx,pts(d,r.noise),"rgba(150,154,166,.75)",{title:"Noise",cross:false});
    line(ctx,data,ctx.o.c||VIOLET,{w:2,title:"CI"});
    flat(ctx,61.8,"rgba(239,83,80,.55)","choppy"); flat(ctx,38.2,"rgba(38,166,154,.55)","trending");
    if(i<0){ readout(ctx,"needs 15 bars"); return data; }
    var run0=i; while(run0>0 && r.state[run0-1]===r.state[i]) run0--;
    var absMove=function(k,h){ return Math.abs(d[k+h].close/d[k].close-1)*100; };
    var recC=fwdRecord(d,function(k){ return r.state[k]==="CHOPPY"; },FWD,absMove), recT=fwdRecord(d,function(k){ return r.state[k]==="TRENDING"; },FWD,absMove);
    readout(ctx,"CI "+r.ci[i].toFixed(1)+" · noise "+Math.round(r.noise[i])+"% · "+r.state[i]+" "+(i-run0+1)+" bars",
      "Choppiness Index 14: above 61.8 the price has been chopping sideways, below 38.2 it has been trending. Noise = share of the last 14 bars' movement that went nowhere (1 - efficiency ratio). It describes the recent past; it is not a forecast.\n"+
      "On this symbol, size of the next "+FWD+"-bar move (up or down) after choppy readings: "+(recC.n?recC.avg.toFixed(2)+"% over "+recC.n+" bars":"no cases")+"; after trending readings: "+(recT.n?recT.avg.toFixed(2)+"% over "+recT.n+" bars":"no cases")+"; any bar "+(recC.all?recC.allAvg.toFixed(2)+"%":"—")+"."+
      calTxt(CAL.chop));
    return data;
  }
  function drawSpread(ctx){
    var d=ctx.d, r=spread(d,ctx.o), i=last(r.range);
    var rd=pts(d,r.range,function(k,v){ return {time:d[k].time,value:v,color:"rgba(120,144,200,.45)"}; });
    hist(ctx,rd,"rgba(120,144,200,.45)","Range");
    var bd=pts(d,r.body,function(k,v){ return {time:d[k].time,value:v,color:d[k].close>=d[k].open?GREEN:RED}; });
    var bs=hist(ctx,bd,GREEN,"Body");
    line(ctx,pts(d,r.avg),"rgba(240,180,41,.9)",{title:"20 avg",cross:false});
    line(ctx,pts(d,r.fc),"rgba(41,182,246,.85)",{dash:1,title:"next 5",cross:false});
    var mk=[]; for(var k=Math.max(0,d.length-160);k<d.length;k++){ if(r.tag[k]) mk.push({time:d[k].time,position:"aboveBar",color:r.tag[k]==="NR7"?"#26c6da":"#ff6d00",shape:"circle",text:r.tag[k]}); }
    marks(bs,mk);
    if(i<0){ readout(ctx,"needs bars"); return rd; }
    var share=r.range[i]>0?100*(1-r.body[i]/r.range[i]):0, x=num(r.avg[i])&&r.avg[i]>0?r.range[i]/r.avg[i]:null, f=r.fc[i];
    /* next 5 bars' average range against the 20-bar average range at the time */
    var vsAvg=function(k,h){ if(!(r.avg[k]>0)) return null; var s=0,cnt=0; for(var j=k+1;j<=Math.min(d.length-1,k+5);j++){ if(r.range[j]!=null){ s+=r.range[j]; cnt++; } } return cnt?s/cnt/r.avg[k]:null; };
    var recNR=fwdRecord(d,function(k){ return r.tag[k]==="NR7"; },5,vsAvg), recWR=fwdRecord(d,function(k){ return r.tag[k]==="WR7"; },5,vsAvg);
    var rt=function(lab,q){ return q.n?lab+" ("+q.n+" cases): next 5 bars averaged "+q.avg.toFixed(2)+"x the usual range, against "+q.allAvg.toFixed(2)+"x after any bar.":lab+": no cases yet."; };
    readout(ctx,"range "+r.range[i].toFixed(2)+"%"+(x!=null?" ("+x.toFixed(1)+"x avg)":"")+" · body "+r.body[i].toFixed(2)+"% · wicks "+Math.round(share)+"%"+(r.tag[i]?" · "+r.tag[i]:"")+(x!=null?(x>=1.5?" · WIDE":x<=0.6?" · NARROW":""):"")+(num(f)?" · next 5 ≈ "+f.toFixed(2)+"%":""),
      "Spread: full candle range high to low (with wicks, blue) and body open to close (without wicks, green up / red down), both as % of the prior close; amber = 20-bar average range; blue dashed = forecast of the next 5 bars' average range (wide and narrow days come in clusters). NR7 / WR7 = narrowest / widest range of the last 7 bars.\n"+
      "On this symbol: "+rt("After NR7",recNR)+"\n"+rt("After WR7",recWR)+
      calTxt(CAL.spread));
    return rd;
  }
  var PVC={absorbing:"#26c6da","at highs":"#ff6d00"};
  function drawPve(ctx){
    var d=ctx.d, r=pve(d,ctx.o);
    if(r.none){ readout(ctx,"no volume for this symbol","Price vs effort needs traded volume; this symbol has none on this chart."); flat(ctx,0,GREY,""); return null; }
    var data=pts(d,r.div,function(k,v){ return {time:d[k].time,value:v,color:r.flag[k]?PVC[r.flag[k].kind]:(v>=0?"rgba(240,180,41,.45)":"rgba(38,166,154,.35)")}; });
    var hs=hist(ctx,data,AMBER,"Effort vs result");
    line(ctx,pts(d,r.effort),"rgba(150,154,166,.7)",{title:"Volume x",cross:false});
    flat(ctx,0,"rgba(150,154,166,.4)","");
    var mk=[], lastF=-1;
    for(var k=0;k<d.length;k++){ var f=r.flag[k]; if(!f) continue; lastF=k; if(k>=d.length-250){ var ab=f.kind==="absorbing"; mk.push({time:d[k].time,position:ab?"belowBar":"aboveBar",color:PVC[f.kind],shape:ab?"arrowUp":"circle",text:ab?"absorb":"at highs"}); } }
    marks(hs,mk);
    var i=last(r.div); if(i<0){ readout(ctx,"needs 22 bars"); return data; }
    /* a bar still forming (almost no volume yet) reads like huge result for no effort: read the last full bar instead */
    /* (also the chart's latest coin bars can carry volume in other units than the history: walk back up to 3 bars) */
    var early=0; while(early<3&&i>0&&num(r.effort[i])&&r.effort[i]<0.05&&num(r.div[i-1])){ i--; early++; }
    var recA=fwdRecord(d,function(k){ return r.flag[k]&&r.flag[k].kind==="absorbing"; }), recH=fwdRecord(d,function(k){ return r.flag[k]&&r.flag[k].kind==="at highs"; });
    var lf=lastF>=0?r.flag[lastF]:null;
    readout(ctx,"effort "+r.effort[i].toFixed(1)+"x · result "+r.result[i].toFixed(1)+"x"+(r.flag[i]?" · BIG EFFORT, SMALL RESULT ("+r.flag[i].kind+")":"")+(lf&&lastF!==i?" · last flag "+niceDay(d[lastF].time)+" "+lf.kind:"")+(early?" · last full bar":""),
      "Price vs effort (Wyckoff): effort = volume / 20-bar average, result = candle range / 20-bar average. Bars above 0 mean the market worked harder than it moved. Flags mark big effort, small result (volume 1.25x+ with a narrow range or a small body and big wick) in the two places where history gave them meaning: absorbing = after a 10-bar fall, closing in the bottom fifth of the 20-bar range (selling soaked up); at highs = after a 10-bar rise, closing in the top fifth (heavy buying met; not a sell signal by itself).\n"+
      "On this symbol: "+recTxt("Absorbing flags",recA)+"\n"+recTxt("At-highs flags",recH)+
      calTxt(CAL.pve));
    return data;
  }
  function drawTrend(ctx){
    var d=ctx.d, r=trend(d,ctx.o), i=last(r.score);
    var data=pts(d,r.score,function(k,v){ var s=r.state[k]; return {time:d[k].time,value:v===0?0.15:v,color:s==="UP"?GREEN:s==="DOWN"?RED:GREY}; });
    var hs=hist(ctx,data,GREY,"Trend");
    flat(ctx,2,"rgba(38,166,154,.45)",""); flat(ctx,-2,"rgba(239,83,80,.45)","");
    var mk=[]; for(var k=1;k<d.length;k++){ if(r.state[k]&&r.state[k-1]&&r.state[k]!==r.state[k-1]){ var s=r.state[k]; mk.push({time:d[k].time,position:s==="DOWN"?"aboveBar":"belowBar",color:s==="UP"?GREEN:s==="DOWN"?RED:"#9598a1",shape:s==="UP"?"arrowUp":s==="DOWN"?"arrowDown":"circle",text:s==="SIDEWAYS"?"side":s.toLowerCase()}); } }
    marks(hs,mk);
    if(i<0){ readout(ctx,"needs 50 bars"); return data; }
    var st=r.state[i], since=r.since[i], ax=r.adx[i];
    var sw=function(k,h){ var s=0,n=0; for(var j=k+1;j<=k+h;j++){ var x=Math.log(d[j].close/d[j-1].close); s+=x*x; n++; } return n?Math.sqrt(s/n*barsPerYear(d))*100:null; };
    var risk=function(name){ return fwdRecord(d,function(k){ return r.state[k]===name; },FWD,sw); };
    var rk={UP:risk("UP"),DOWN:risk("DOWN"),SIDEWAYS:risk("SIDEWAYS")};
    var rl=function(name){ var q=rk[name]; return q.n?name+": volatility over the next "+FWD+" bars "+q.avg.toFixed(1)+"% a year ("+q.n+" bars)":name+": no cases"; };
    var recs={UP:fwdRecord(d,function(k){ return r.state[k]==="UP"; }),DOWN:fwdRecord(d,function(k){ return r.state[k]==="DOWN"; }),SIDEWAYS:fwdRecord(d,function(k){ return r.state[k]==="SIDEWAYS"; })};
    readout(ctx,st+" since "+niceDay(d[since].time)+" ("+(i-since+1)+" bars) · score "+sgn(r.score[i],0)+" of 3"+(num(ax)?" · ADX "+Math.round(ax)+(ax>=25?" strong":ax<20?" weak":""):""),
      "Trend: price against its 20, 50 and 200-bar averages and their slopes. +2 or more = UP, -2 or less = DOWN, else SIDEWAYS (also sideways when Choppiness is above 61.8 and the score is not a full 3). A new state needs 10 bars in a row. ADX 14 = strength. Read it as a risk gauge: DOWN has meant wider swings and deeper dips ahead, not reliably lower prices.\n"+
      "On this symbol: "+rl("UP")+"; "+rl("DOWN")+"; "+rl("SIDEWAYS")+".\n"+
      recTxt("UP",recs.UP)+"\n"+recTxt("DOWN",recs.DOWN)+"\n"+recTxt("SIDEWAYS",recs.SIDEWAYS)+
      calTxt(CAL.trend));
    return data;
  }
  var DRAW={xrun:drawRun,xvol:drawVol,xchop:drawChop,xspr:drawSpread,xpve:drawPve,xtrend:drawTrend};
  function draw(ctx){
    if(!ctx||!ctx.c||!ctx.o||!DRAW[ctx.o.id]) return null;
    ctx.d=(ctx.d||[]).filter(function(b){ return b&&num(b.close)&&num(b.high)&&num(b.low); });
    ctx.out=ctx.out||[];
    if(ctx.d.length<3){ readout(ctx,"needs more bars"); return null; }
    var res=DRAW[ctx.o.id](ctx);
    return Array.isArray(res)?res.map(function(p){ return {time:p.time,value:p.value}; }):null;
  }
  /* one-line read of all six for a bar list (used by tests and by anything that wants a summary) */
  function summary(d){
    d=(d||[]).filter(function(b){ return b&&num(b.close)&&num(b.high)&&num(b.low); });
    if(d.length<60) return null;
    var c=calc(d,{}), i=d.length-1, pv=c.pve, lf=-1;
    if(!pv.none) for(var k=d.length-1;k>=0;k--) if(pv.flag[k]){ lf=k; break; }
    return {
      date:dayStr(d[i].time),
      run:{atr:c.run.x[i], pct:c.run.pct[i], rank:c.run.rank[i], state:c.run.state[i]},
      vol:{v:c.vol.v[i], avg:c.vol.avg[i], rank:c.vol.rank[i], regime:c.vol.regime[i], nextMonth:c.vol.fc[i]},
      chop:{ci:c.chop.ci[i], noise:c.chop.noise[i], state:c.chop.state[i]},
      spread:{range:c.spread.range[i], body:c.spread.body[i], avg:c.spread.avg[i], tag:c.spread.tag[i], next5:c.spread.fc[i]},
      pve:pv.none?null:{effort:pv.effort[i], result:pv.result[i], flag:pv.flag[i], lastFlag:lf>=0?{date:dayStr(d[lf].time),kind:pv.flag[lf].kind,why:pv.flag[lf].why}:null},
      trend:{state:c.trend.state[i], since:c.trend.since[i]!=null?dayStr(d[c.trend.since[i]].time):null, score:c.trend.score[i], adx:c.trend.adx[i]}
    };
  }
  /* "Show all six" in the Indicators menu */
  function bindMenu(){
    if(typeof document==="undefined"||!document.addEventListener) return;
    document.addEventListener("click",function(ev){
      var b=ev.target&&ev.target.closest&&ev.target.closest("[data-six-all]"); if(!b) return;
      ev.preventDefault(); ev.stopPropagation();
      var tog=window.jhToggleIndicator, isOn=window.jhIndicatorOn; if(typeof tog!=="function") return;
      var allOn=IDS.every(function(id){ return isOn&&isOn(id); });
      IDS.forEach(function(id){ tog(id,!allOn); });
      var again=document.getElementById("btn-ind"); if(again&&!allOn&&again.click){ /* menu re-renders on next open */ }
      var m=document.getElementById("menu"); if(m&&m.classList) m.classList.remove("on");
    },true);
    /* keep CORE SIX at the top of the Indicators menu, right under the search box, above any favourites */
    function lift(menu){
      var labs=menu.querySelectorAll(".lab"), lab=null;
      for(var i=0;i<labs.length;i++) if((labs[i].textContent||"").trim()==="CORE SIX"){ lab=labs[i]; break; }
      if(!lab||lab.parentNode!==menu) return;
      var part=[lab], n=lab.nextElementSibling;
      while(n){ part.push(n); if(n.hasAttribute&&n.hasAttribute("data-six-all")) break; if(n.classList&&n.classList.contains("lab")){ part.pop(); break; } n=n.nextElementSibling; }
      var bar=menu.querySelector("[data-jh-findbar]"), at=bar&&bar.parentNode===menu?bar.nextSibling:menu.firstChild;
      if(at===lab) return;
      for(var k=0;k<part.length;k++) menu.insertBefore(part[k],at);
    }
    function watch(){
      var menu=document.getElementById("menu"); if(!menu||menu.getAttribute("data-six-watch")||typeof MutationObserver==="undefined") return !!menu;
      menu.setAttribute("data-six-watch","1");
      new MutationObserver(function(){ try{ lift(menu); }catch(e){} }).observe(menu,{childList:true});
      return true;
    }
    if(!watch()){ var tries=0, t=setInterval(function(){ if(watch()||++tries>120) clearInterval(t); },500); }
  }
  var api={version:VERSION, ids:IDS, names:NAMES, shortRead:shortRead, calc:calc, run:run, vol:vol, chop:chop, spread:spread, pve:pve, trend:trend, adx:adx, atr:atr, barsPerYear:barsPerYear, expandingPct:expandingPct, fwdRecord:fwdRecord, draw:draw, summary:summary};
  if(typeof window!=="undefined"){ window.JHSix=api; bindMenu(); }
  if(typeof module!=="undefined" && module.exports) module.exports=api;
})();
