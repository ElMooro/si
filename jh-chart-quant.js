/* jh-chart-quant.js 1.2.0 (2026-12-19; 1.1.0 adds the second batch: volatility risk premium, correlation & crash link, CUSUM breaks, credit spread trend, drawdown & Ulcer, fragility; 1.2.0 adds xpick, the hedge fund picking models' ranks of an S&P 500 stock) jh-reskin-skip (state colours are meaning, not theme)
   "Quant": eight tools hedge funds and institutions use every day, each tested on history since 1996.
   Khalid, 2026-12-19: "Any other mathematical tools worth adding to my system? Focus on the widely used by hedge funds and
   institutional invetsors first" ... "Test and add all 8".

   Panes for chart.html (QUANT block in Indicators, and the Quant icon line under the Turns icons):
     xmom    12-1 momentum      price change from 12 months ago to 1 month ago (the trend signal of AQR / Man AHL style funds)
     xvt     Vol target size    how much to hold so the position carries its normal risk: normal volatility / GARCH forecast
     xgarch  GARCH volatility   GARCH(1,1) forecast of the next 21 trading days' volatility, with last month's actual
     xreg    Market regime      calm / stressed / crisis from a hidden Markov model on S&P 500 daily moves (engine file)
     xhurst  Hurst exponent     trending (above 0.55) or snapping back (below 0.45), last 252 bars
     xcarry  Carry              currencies: interest rate gap with the dollar; Treasuries: 10-year minus the 3-month bill;
                                anything else: the currency carry basket (long the 4 highest payers, short the 4 lowest)
     xcvar   CVaR               average loss on the worst 5% of days (expected shortfall), filtered historical simulation
     kalm    Kalman trend line  local linear trend Kalman filter on the price (overlay), green while its slope is up
   Per-symbol tools are computed from the chart's own bars (daily, weekly or monthly; tested on daily bars). The regime and
   carry panes read the daily engine justhodl-quant-tools (/data/quant-tools/regime.json, /data/quant-tools/carry.json).
   RECORD is the engine's qt_records.RECORD (tests/chart-quant.test.js checks they are equal). Rules and settings were picked
   on 1996-2010 and checked on 2011-2026; every hover says plainly what worked and what did not. */
(function(){
  "use strict";
  var VERSION="1.2.0";
  var RECORD={"garch":{"verdict":"edge","what":"next 21 trading days' volatility","markets":{"train":67,"test":82},"qlike":{"train":{"garch":0.243,"ewma":0.253,"last_month":0.314,"last_3m":0.252,"last_year":0.33},"test":{"garch":0.304,"ewma":0.38,"last_month":0.461,"last_3m":0.396,"last_year":0.393}},"beats":{"train":{"last_month":97,"ewma":67},"test":{"last_month":100,"ewma":99}},"miss_pts":{"test":{"garch":3.5,"ewma":3.6,"last_month":3.9}},"miss_pct":{"test":{"garch":35,"ewma":31,"last_month":33}}},"cvar":{"verdict":"edge","what":"1-day 95% value at risk and expected shortfall (CVaR)","days":{"train":166645,"test":309493},"fhs":{"train":{"breach":4.98,"es":1.0},"test":{"breach":5.07,"es":1.01}},"hist":{"train":{"breach":5.47,"es":1.05},"test":{"breach":5.25,"es":1.04}},"normal":{"train":{"breach":4.42,"es":1.12},"test":{"breach":4.35,"es":1.17}}},"voltarget":{"verdict":"risk","what":"size = the market's own normal volatility / GARCH forecast (capped at 2x), against holding the same average amount","markets":{"train":67,"test":82},"sharpe_better_pct":{"train":70,"test":48},"drawdown_better_pct":{"train":85,"test":74},"median":{"train":{"sharpe":[0.39,0.47],"mdd":[-68.9,-59.6],"cvar":[4.95,3.88]},"test":{"sharpe":[0.5,0.49],"mdd":[-55.5,-52.2],"cvar":[4.04,3.6]}},"spx":{"train":{"hold":{"cagr":3.9,"vol":22.5,"sharpe":0.28,"mdd":-59.1},"vt":{"cagr":3.9,"vol":17.3,"sharpe":0.31,"mdd":-50.9}},"test":{"hold":{"cagr":11.1,"vol":16.9,"sharpe":0.71,"mdd":-33.5},"vt":{"cagr":8.8,"vol":12.9,"sharpe":0.72,"mdd":-17.4}}}},"momentum":{"verdict":"risk","what":"12-1 month momentum (price change from 12 months ago to 1 month ago), month end","next_month":{"train":{"up":1.4,"down":0.74},"test":{"up":1.06,"down":1.11}},"spx_next_month":{"train":{"up":1.02,"down":-0.77,"down_n":52},"test":{"up":0.87,"down":1.54,"down_n":27}},"long_flat":{"train":{"sharpe":[0.45,0.44],"mdd":[-47.3,-67.8]},"test":{"sharpe":[0.37,0.5],"mdd":[-38.2,-46.8]}},"portfolio":{"markets":32,"train":{"long_short":1.11,"long_flat":1.17,"hold":0.81,"mdd":[-9.2,-6.2,-13.8]},"test":{"long_short":0.2,"long_flat":0.24,"hold":0.18,"mdd":[-10.3,-9.1,-13.1]}}},"regime":{"verdict":"risk","what":"3-state hidden Markov model on S&P 500 daily moves (calm, stressed, crisis), fitted on 1990-2010","states":{"calm":{"ret":18.2,"vol":9.3},"stressed":{"ret":2.2,"vol":18.2},"crisis":{"ret":-43.6,"vol":44.2}},"rule":{"calm":1.0,"stressed":0.5,"crisis":0.25},"spx":{"train":{"hold":{"cagr":4.9,"sharpe":0.33,"mdd":-56.8},"rule":{"cagr":3.5,"sharpe":0.38,"mdd":-35.8}},"test":{"hold":{"cagr":11.7,"sharpe":0.73,"mdd":-33.9},"rule":{"cagr":7.1,"sharpe":0.74,"mdd":-13.7}}},"dip5":{"train":{"calm":7,"stressed":20,"crisis":53},"test":{"calm":10,"stressed":21,"crisis":45}}},"hurst":{"verdict":"none","what":"Hurst exponent on the last 252 days (variance scaling): above 0.5 trending, below mean-reverting","median_h":{"train":0.45,"test":0.47},"trend_payoff":{"train":{"above_055":0.12,"all":0.05},"test":{"above_055":0.01,"all":0.04}},"revert_payoff":{"train":{"below_045":0.01,"all":0.014},"test":{"below_045":0.017,"all":0.009}}},"carry":{"verdict":"edge","what":"currency carry: long the 4 currencies paying the most interest over the dollar, short the 4 paying the least, monthly (9 major + 5 emerging)","basket":{"train":{"sharpe":0.77,"cagr":7.5,"mdd":-17.4},"test":{"sharpe":0.5,"cagr":3.7,"mdd":-17.5}},"g10_only":{"train":0.62,"test":0.35},"single":{"train":{"pos":0.49,"neg":-0.14},"test":{"pos":-0.02,"neg":-0.16}},"bond_curve":{"train":{"rule":0.32,"hold":0.35},"test":{"rule":0.07,"hold":0.04,"mdd":[-23.8,-32.6]}},"no_data":"commodity carry needs futures curves; no free history, so it is left out"},"kalman":{"verdict":"risk","what":"local linear trend Kalman filter on log prices; trend up when the filtered slope is above 0","spx":{"train":{"kalman":{"sharpe":0.39,"mdd":-35.5,"switches":4.3},"sma200":{"sharpe":0.49,"mdd":-28.3,"switches":8.5},"hold":{"sharpe":0.33,"mdd":-56.8}},"test":{"kalman":{"sharpe":0.73,"mdd":-22.4,"switches":4.2},"sma200":{"sharpe":0.65,"mdd":-19.7,"switches":8.4},"hold":{"sharpe":0.71,"mdd":-33.9}}},"markets":{"train":{"kalman":0.29,"sma200":0.31,"hold":0.42},"test":{"kalman":0.37,"sma200":0.37,"hold":0.5}},"lag_days":{"kalman":26,"sma200":34,"cross50_200":74},"q_ratio":0.003}};
  var IDS=["xmom","xvt","xgarch","xreg","xhurst","xcarry","xcvar"];
  var URLS={reg:"/data/quant-tools/regime.json", carry:"/data/quant-tools/carry.json"};
  var COL={up:"#26a69a", dn:"#ef5350", amber:"#ffb300", blue:"#42a5f5", cyan:"#00e5ff", grey:"#9598a1", calm:"#26a69a", stressed:"#ffb300", crisis:"#ef5350"};
  var GUIDE="rgba(120,123,134,.55)";
  var DAY=86400;
  var D={reg:{doc:null,state:"idle",at:0,err:""}, carry:{doc:null,state:"idle",at:0,err:""}};

  function num(x){ return typeof x==="number" && isFinite(x); }
  function tsec(t){
    if(typeof t==="number") return t>1e12?Math.floor(t/1000):t;
    if(typeof t==="string") return Math.floor(Date.parse(t.length<=10?t+"T00:00:00Z":t)/1000);
    if(t && typeof t==="object" && t.year) return Math.floor(Date.UTC(t.year,(t.month||1)-1,t.day||1)/1000);
    return NaN;
  }
  function val(b){ return b&&num(b.close)?b.close:(b&&num(b.value)?b.value:NaN); }
  function lastAtOrBefore(keys, k){ var lo=0, hi=keys.length-1, a=-1; while(lo<=hi){ var m=(lo+hi)>>1; if(keys[m]<=k){ a=m; lo=m+1; } else hi=m-1; } return a; }
  function medianGap(ts){ var g=[]; for(var i=Math.max(1,ts.length-80);i<ts.length;i++){ var x=ts[i]-ts[i-1]; if(x>0) g.push(x); } if(!g.length) return DAY; g.sort(function(a,b){return a-b;}); return g[g.length>>1]; }
  function perYear(gap){ if(gap>=25*DAY) return 12; if(gap>=5*DAY) return 52; if(gap>=0.8*DAY) return 252; return 0; }
  function monthsBack(s, k){ var d=new Date(s*1000); d.setUTCMonth(d.getUTCMonth()-k); return Math.floor(d.getTime()/1000); }
  function iso(s){ return new Date(s*1000).toISOString().slice(0,10); }
  function stdev(a){ var n=0, m=0, q=0, i; for(i=0;i<a.length;i++){ if(!num(a[i])) continue; n++; var dl=a[i]-m; m+=dl/n; q+=dl*(a[i]-m); } return n>1?Math.sqrt(q/(n-1)):NaN; }

  /* ------------------------------------------------------------- math (same as the engine's qt_math.py) */
  function logReturns(px){ var r=[NaN], i; for(i=1;i<px.length;i++) r.push(px[i-1]>0&&px[i]>0?Math.log(px[i]/px[i-1]):NaN); return r; }
  function garchFilter(r, om, a, b, v0){
    var n=r.length, h=new Array(n), xs=[], i, ll=0, v;
    for(i=0;i<n&&xs.length<250;i++) if(num(r[i])) xs.push(r[i]);
    if(!xs.length) return {h:h, ll:-Infinity};
    if(num(v0)) v=v0; else { v=0; for(i=0;i<xs.length;i++) v+=xs[i]*xs[i]; v/=xs.length; }
    for(i=0;i<n;i++){
      h[i]=v; var x=r[i];
      if(num(x)){ ll-=0.5*(Math.log(2*Math.PI)+Math.log(v)+x*x/v); v=om+a*x*x+b*v; }
      if(v<=1e-12) v=1e-12;
    }
    return {h:h, ll:ll};
  }
  function nelderMead(f, x0, step, iters){
    var n=x0.length, pts=[x0.slice()], i, k;
    for(i=0;i<n;i++){ var p=x0.slice(); p[i]+=step[i]; pts.push(p); }
    var vals=pts.map(f);
    for(var it=0;it<iters;it++){
      var ord=[]; for(k=0;k<=n;k++) ord.push(k); ord.sort(function(a,b){ return vals[a]-vals[b]; });
      pts=ord.map(function(k){ return pts[k]; }); vals=ord.map(function(k){ return vals[k]; });
      if(Math.abs(vals[n]-vals[0])<1e-9*(1+Math.abs(vals[0]))) break;
      var cen=[]; for(i=0;i<n;i++){ var s=0; for(k=0;k<n;k++) s+=pts[k][i]; cen.push(s/n); }
      var xr=cen.map(function(c,i){ return c+(c-pts[n][i]); }), fr=f(xr);
      if(fr<vals[0]){ var xe=cen.map(function(c,i){ return c+2*(c-pts[n][i]); }), fe=f(xe); if(fe<fr){ pts[n]=xe; vals[n]=fe; } else { pts[n]=xr; vals[n]=fr; } }
      else if(fr<vals[n-1]){ pts[n]=xr; vals[n]=fr; }
      else { var xc=cen.map(function(c,i){ return c+0.5*(pts[n][i]-c); }), fc=f(xc);
        if(fc<vals[n]){ pts[n]=xc; vals[n]=fc; }
        else for(k=1;k<=n;k++){ pts[k]=pts[k].map(function(v,i){ return pts[0][i]+0.5*(v-pts[0][i]); }); vals[k]=f(pts[k]); } }
    }
    var best=0; for(k=1;k<=n;k++) if(vals[k]<vals[best]) best=k;
    return {x:pts[best], f:vals[best]};
  }
  function garchFit(r){
    var xs=r.filter(num); if(xs.length<500) return null;
    var vr=0, i; for(i=0;i<xs.length;i++) vr+=xs[i]*xs[i]; vr/=xs.length;
    function unpack(p){ var persist=Math.min(1/(1+Math.exp(-p[0])),0.9995), share=1/(1+Math.exp(-p[1])), a=persist*share; return [vr*(1-persist), a, persist-a]; }
    var res=nelderMead(function(p){ var u=unpack(p); return -garchFilter(xs,u[0],u[1],u[2],vr).ll; }, [Math.log(0.98/0.02), Math.log(0.08/0.92)], [0.8,0.8], 300);
    var u=unpack(res.x);
    return {omega:u[0], alpha:u[1], beta:u[2], vr:vr, persist:u[1]+u[2], half:u[1]+u[2]<1?Math.log(0.5)/Math.log(u[1]+u[2]):NaN, n:xs.length};
  }
  function horizonVar(hNext, om, a, b, k){ var p=a+b, lr=p<1?om/(1-p):hNext, tot=0, hh=hNext; for(var i=0;i<k;i++){ tot+=hh; hh=lr+p*(hh-lr); } return tot; }
  function hurstVR(r){
    var xs=r.filter(num), n=xs.length, lags=[1,2,4,8,16]; if(n<64) return NaN;
    var m=0, i; for(i=0;i<n;i++) m+=xs[i]; m/=n;
    var pre=[0]; for(i=0;i<n;i++) pre.push(pre[i]+xs[i]-m);
    var lx=[], ly=[];
    lags.forEach(function(q){ var s=0, c=0; for(var j=0;j+q<=n;j++){ var d=pre[j+q]-pre[j]; s+=d*d; c++; } if(c&&s>0){ lx.push(Math.log(q)); ly.push(Math.log(s/c)); } });
    if(lx.length<3) return NaN;
    var mx=0, my=0; for(i=0;i<lx.length;i++){ mx+=lx[i]; my+=ly[i]; } mx/=lx.length; my/=lx.length;
    var sxx=0, sxy=0; for(i=0;i<lx.length;i++){ sxx+=(lx[i]-mx)*(lx[i]-mx); sxy+=(lx[i]-mx)*(ly[i]-my); }
    return sxx?sxy/sxx/2:NaN;
  }
  function kalman(y, qL, qS, rO){
    var n=y.length, lev=new Array(n), slo=new Array(n), x0=null, x1=0, P=null, t;
    for(t=0;t<n;t++){
      var v=y[t];
      if(x0===null){ if(num(v)){ x0=v; x1=0; P=[[rO,0],[0,qS*100]]; lev[t]=x0; slo[t]=x1; } continue; }
      var p0=x0+x1, p1=x1, P00=P[0][0]+2*P[0][1]+P[1][1]+qL, P01=P[0][1]+P[1][1], P11=P[1][1]+qS;
      if(num(v)){ var S=P00+rO, k0=P00/S, k1=P01/S, e=v-p0; x0=p0+k0*e; x1=p1+k1*e; P=[[(1-k0)*P00,(1-k0)*P01],[P01-k1*P00,P11-k1*P01]]; }
      else { x0=p0; x1=p1; P=[[P00,P01],[P01,P11]]; }
      lev[t]=x0; slo[t]=x1;
    }
    return {lev:lev, slo:slo};
  }
  function varCvar(xs, q){
    var a=xs.filter(num).sort(function(x,y){ return x-y; }); if(a.length<20) return [NaN,NaN];
    var k=Math.max(1,Math.floor(a.length*q)), s=0; for(var i=0;i<k;i++) s+=a[i];
    return [-a[k-1], -s/k];
  }

  /* ------------------------------------------------------------- per-symbol calc from the chart's bars */
  function series(d){
    var ts=[], px=[], i;
    for(i=0;i<d.length;i++){ var v=val(d[i]), t=tsec(d[i].time); if(num(v)&&v>0&&num(t)){ ts.push(t); px.push(v); } }
    return {ts:ts, px:px, gap:medianGap(ts)};
  }
  var CACHE={key:"", out:null};
  function calc(d){
    var S=series(d), n=S.px.length, k=S.ts.length?S.ts[0]+":"+S.ts[n-1]+":"+n+":"+S.px[n-1]:"";
    if(CACHE.key===k&&CACHE.out) return CACHE.out;
    var ppy=perYear(S.gap), out={n:n, ppy:ppy, ts:S.ts, px:S.px};
    if(!ppy||n<120){ CACHE={key:k,out:out}; return out; }
    var r=logReturns(S.px), i;
    /* 12-1 momentum by calendar: price a month back over price twelve months back */
    var mom=new Array(n);
    for(i=0;i<n;i++){ var a=lastAtOrBefore(S.ts, monthsBack(S.ts[i],12)), b=lastAtOrBefore(S.ts, monthsBack(S.ts[i],1));
      mom[i]=(a>=0&&b>a&&S.ts[i]-S.ts[a]<400*DAY)?S.px[b]/S.px[a]-1:NaN; }
    out.mom=mom;
    /* GARCH(1,1) on all bars, then 21-day forecast (in bars of this chart: 21 days, 4 weeks or 1 month) */
    var fit=n>=520?garchFit(r):null, H=ppy===252?21:(ppy===52?4:1);
    if(fit){
      var g=garchFilter(r, fit.omega, fit.alpha, fit.beta).h, f21=new Array(n), real=new Array(n), size=new Array(n), hist=[];
      for(i=1;i<n;i++){
        var hn=fit.omega+fit.alpha*(num(r[i])?r[i]*r[i]:g[i])+fit.beta*g[i];
        f21[i]=Math.sqrt(horizonVar(hn, fit.omega, fit.alpha, fit.beta, H)/H*ppy);
        if(i>=H){ var s2=0, c=0; for(var j=i-H+1;j<=i;j++) if(num(r[j])){ s2+=r[j]*r[j]; c++; } real[i]=c?Math.sqrt(s2/c*ppy):NaN; }
        hist.push(f21[i]);
      }
      /* size = the market's normal volatility so far (median of its forecasts to that bar) / today's forecast, capped at 2 */
      var sorted=[], med;
      for(i=1;i<n;i++){
        if(!num(f21[i])) continue;
        var lo=0, hi=sorted.length; while(lo<hi){ var m=(lo+hi)>>1; if(sorted[m]<f21[i]) lo=m+1; else hi=m; } sorted.splice(lo,0,f21[i]);
        med=sorted[sorted.length>>1];
        size[i]=sorted.length>=60?Math.min(2,med/f21[i]):NaN;
      }
      out.fit=fit; out.h=g; out.vol=f21; out.real=real; out.size=size; out.med=med; out.lr=Math.sqrt(fit.vr*ppy);
      var cur=f21[n-1], below=0; for(i=0;i<hist.length;i++) if(hist[i]<=cur) below++; out.volPct=hist.length?100*below/hist.length:NaN;
      /* CVaR: returns over their own GARCH volatility, last 500 bars, scaled to the next bar's forecast; every 3rd bar */
      var cv=new Array(n), vr=new Array(n), last=null;
      for(i=Math.min(n-1,400);i<n;i++){
        if((n-1-i)%3!==0&&i!==n-1&&last){ cv[i]=last[1]; vr[i]=last[0]; continue; }
        var zs=[]; for(var z=Math.max(1,i-499);z<=i;z++) if(num(r[z])&&g[z]>0) zs.push(r[z]/Math.sqrt(g[z]));
        if(zs.length<300) continue;
        var q=varCvar(zs,0.05), hn2=i+1<n?g[i+1]:fit.omega+fit.alpha*(num(r[i])?r[i]*r[i]:g[i])+fit.beta*g[i], sd=Math.sqrt(hn2);
        last=[1-Math.exp(-q[0]*sd), 1-Math.exp(-q[1]*sd)]; vr[i]=last[0]; cv[i]=last[1];
      }
      out.cvar=cv; out.var=vr;
      var hn3=fit.omega+fit.alpha*(num(r[n-1])?r[n-1]*r[n-1]:g[n-1])+fit.beta*g[n-1];
      out.cvarH=1-Math.exp(-2.063*Math.sqrt(horizonVar(hn3, fit.omega, fit.alpha, fit.beta, H)));
    }
    /* Hurst on the last 252 bars, every 5th bar (carried in between) */
    var hu=new Array(n), lastH=NaN, W=ppy===252?252:(ppy===52?104:60);
    for(i=W;i<n;i++){ if((n-1-i)%5===0||i===n-1) lastH=hurstVR(r.slice(i-W+1,i+1)); hu[i]=lastH; }
    out.hurst=hu; out.hurstW=W;
    /* Kalman trend on log price */
    var sd2=Math.pow(stdev(r),2), y=S.px.map(function(v){ return Math.log(v); }), kq=RECORD.kalman.q_ratio;
    var KF=kalman(y, sd2*1e-4, kq*kq*sd2, sd2); out.klev=KF.lev; out.kslo=KF.slo;
    CACHE={key:k,out:out};
    return out;
  }
  function kalmanLine(d){
    var c=calc(d), out=[], i, j=0;
    if(!c.klev) return out;
    for(i=0;i<d.length;i++){
      var t=tsec(d[i].time); while(j<c.ts.length&&c.ts[j]<t) j++;
      if(j<c.ts.length&&c.ts[j]===t&&num(c.klev[j])&&i>=20) out.push({time:d[i].time, value:Math.exp(c.klev[j]), color:c.kslo[j]>0?COL.up:COL.dn});
    }
    return out;
  }

  /* ------------------------------------------------------------- engine files (regime, carry) */
  function load(which){
    var S=D[which];
    if(S.state==="loading"||(S.state==="ok"&&Date.now()-S.at<30*60*1000)) return;
    if(typeof fetch!=="function") return;
    S.state="loading";
    fetch(URLS[which],{cache:"no-store"}).then(function(r){ if(!r.ok) throw new Error("HTTP "+r.status); return r.json(); })
      .then(function(doc){ if(!doc) throw new Error("empty"); S.doc=doc; S.state="ok"; S.at=Date.now(); (REDRAW[which]||[]).forEach(redraw); })
      .catch(function(e){ S.state="err"; S.err=String(e&&e.message||e); S.at=Date.now(); (REDRAW[which]||[]).forEach(redraw); });
  }
  function redraw(id){ if(typeof window!=="undefined"&&window.jhIndicatorOn&&window.jhIndicatorOn(id)&&window.jhToggleIndicator) window.jhToggleIndicator(id,true); }

  /* carry for a chart symbol: a currency pair, a Treasury, or nothing (then the basket) */
  var CUR={EUR:1,JPY:1,GBP:1,CHF:1,AUD:1,CAD:1,NOK:1,NZD:1,SEK:1,BRL:1,MXN:1,ZAR:1,INR:1,KRW:1};
  function carryKind(sym){
    var s=String(sym||"").toUpperCase().replace(/^(FX:|FX_IDC:|OANDA:|C:)/,"").replace(/=X$/,"").replace(/[^A-Z0-9^]/g,"");
    if(/^(TLT|IEF|IEI|VGLT|VGIT|SPTL|GOVT|ZN1!|ZB1!|US10Y|US30Y|US05Y|^TNX|TNX|^TYX|DGS10|UST10Y|TYX)$/.test(s)) return {k:"term"};
    var m=s.match(/^([A-Z]{3})([A-Z]{3})$/);
    if(m){ if(m[2]==="USD"&&CUR[m[1]]) return {k:"fx", cur:m[1], sign:1}; if(m[1]==="USD"&&CUR[m[2]]) return {k:"fx", cur:m[2], sign:-1}; }
    if(/^(FXE|FXY|FXB|FXF|FXA|FXC)$/.test(s)) return {k:"fx", cur:{FXE:"EUR",FXY:"JPY",FXB:"GBP",FXF:"CHF",FXA:"AUD",FXC:"CAD"}[s], sign:1};
    return {k:"basket"};
  }

  /* ------------------------------------------------------------- words */
  function pc(x,nd){ return num(x)?(x>=0?"+":"\u2212")+Math.abs(x*100).toFixed(nd==null?1:nd)+"%":"\u2014"; }
  function p0(x){ return num(x)?Math.round(x*100)+"%":"\u2014"; }
  function f2(x){ return num(x)?x.toFixed(2):"\u2014"; }
  function verdictWord(v){ return v==="edge"?"Verdict: a tested edge.":(v==="risk"?"Verdict: cuts risk; it does not add return.":"Verdict: no tested edge; shown for reference."); }
  function tip(id){
    var R=RECORD, t="";
    if(id==="xmom"){ var m=R.momentum;
      t="12-1 momentum: the price change from 12 months ago to 1 month ago (the last month is skipped because it tends to reverse). Above 0 = trend up, the signal trend-following funds use.\n"+
        "Tested on 85 markets, month ends: the next month averaged "+m.next_month.train.up+"% after an up signal vs "+m.next_month.train.down+"% after a down one in 1996-2010, but "+m.next_month.test.up+"% vs "+m.next_month.test.down+"% in 2011-2026. "+
        "S&P 500: "+m.spx_next_month.train.up+"% vs "+m.spx_next_month.train.down+"% before 2011, "+m.spx_next_month.test.up+"% vs "+m.spx_next_month.test.down+"% after ("+m.spx_next_month.test.down_n+" down months, quick rebounds).\n"+
        "Holding only while it is up, cash otherwise: worst drop "+m.long_flat.train.mdd[0]+"% vs "+m.long_flat.train.mdd[1]+"% (1996-2010) and "+m.long_flat.test.mdd[0]+"% vs "+m.long_flat.test.mdd[1]+"% (2011-2026), return per unit of risk "+m.long_flat.test.sharpe[0]+" vs "+m.long_flat.test.sharpe[1]+" after 2010.\n"+
        "Across "+m.portfolio.markets+" index, commodity, currency and Treasury markets (the hedge fund version) it scored "+m.portfolio.train.long_short+" (Sharpe) in 1996-2010 vs "+m.portfolio.train.hold+" for holding, then "+m.portfolio.test.long_short+" vs "+m.portfolio.test.hold+".\n"+verdictWord(m.verdict); }
    else if(id==="xvt"){ var v=R.voltarget;
      t="Volatility target size: how much of a normal position to hold so it carries its usual risk = the market's normal volatility (median so far) / GARCH's forecast for the next 21 days, capped at 2x. 0.5x means risk is about double normal.\n"+
        "Tested on "+v.markets.test+" markets against holding the same average amount: worst drop smaller on "+v.drawdown_better_pct.train+"% of markets (1996-2010) and "+v.drawdown_better_pct.test+"% (2011-2026); median worst drop "+v.median.test.mdd[1]+"% vs "+v.median.test.mdd[0]+"%; average loss on the worst 5% of days "+v.median.test.cvar[1]+"% vs "+v.median.test.cvar[0]+"%. "+
        "Return per unit of risk better on "+v.sharpe_better_pct.train+"% before 2011 but only "+v.sharpe_better_pct.test+"% after.\n"+
        "S&P 500 2011-2026: worst drop "+v.spx.test.vt.mdd+"% vs "+v.spx.test.hold.mdd+"%, "+v.spx.test.vt.cagr+"% a year vs "+v.spx.test.hold.cagr+"% at "+v.spx.test.vt.vol+"% vs "+v.spx.test.hold.vol+"% volatility (Sharpe "+v.spx.test.vt.sharpe+" vs "+v.spx.test.hold.sharpe+").\n"+verdictWord(v.verdict); }
    else if(id==="xgarch"){ var g=R.garch;
      t="GARCH(1,1) volatility forecast for the next 21 trading days (yearly %), the standard model banks use; thin line = last month's actual volatility; dashed = its long-run level.\n"+
        "Tested on "+g.markets.test+" markets, refitted each year on data before that year: forecast error (QLIKE, lower is better) "+g.qlike.test.garch+" vs "+g.qlike.test.last_month+" for last month's volatility, "+g.qlike.test.last_3m+" for the last 3 months and "+g.qlike.test.ewma+" for the exponential average (RiskMetrics) in 2011-2026; "+
        "it beat last month's volatility on "+g.beats.test.last_month+"% of markets and the exponential average on "+g.beats.test.ewma+"% (1996-2010: "+g.beats.train.last_month+"% and "+g.beats.train.ewma+"%). "+
        "Its typical miss is "+g.miss_pct.test.garch+"% of the actual (exponential average "+g.miss_pct.test.ewma+"%): in long calm spells it expects volatility back sooner.\n"+verdictWord(g.verdict); }
    else if(id==="xreg"){ var q=R.regime;
      t="Market regime: a 3-state hidden Markov model on S&P 500 daily moves sorts each day into calm, stressed or crisis (fitted on 1990-2010: calm "+q.states.calm.vol+"% volatility, stressed "+q.states.stressed.vol+"%, crisis "+q.states.crisis.vol+"%). Bars = chance of the most likely state, coloured by it. Same reading on every symbol.\n"+
        "A dip of more than 5% within a month came "+q.dip5.train.crisis+"% of the time in the crisis state vs "+q.dip5.train.calm+"% when calm (1996-2010) and "+q.dip5.test.crisis+"% vs "+q.dip5.test.calm+"% (2011-2026).\n"+
        "Holding the S&P 500 at 100% when calm, 50% stressed, 25% crisis (picked on 1996-2010): worst drop "+q.spx.test.rule.mdd+"% vs "+q.spx.test.hold.mdd+"% in 2011-2026 (Sharpe "+q.spx.test.rule.sharpe+" vs "+q.spx.test.hold.sharpe+", "+q.spx.test.rule.cagr+"% vs "+q.spx.test.hold.cagr+"% a year); 1996-2010 "+q.spx.train.rule.mdd+"% vs "+q.spx.train.hold.mdd+"%.\n"+verdictWord(q.verdict); }
    else if(id==="xhurst"){ var h=R.hurst;
      t="Hurst exponent over the last 252 bars (variance scaling): above 0.55 moves tend to continue (trending), below 0.45 they tend to snap back, near 0.5 a random walk. Daily readings sit around "+h.median_h.train+"-"+h.median_h.test+".\n"+
        "Tested on 85 markets, month ends: following the last 3 months' trend paid "+h.trend_payoff.train.above_055+" (risk-scaled) when Hurst was above 0.55 vs "+h.trend_payoff.train.all+" in any month in 1996-2010, but "+h.trend_payoff.test.above_055+" vs "+h.trend_payoff.test.all+" in 2011-2026: the effect flipped. Fading 5-day moves when below 0.45 did no better than usual.\n"+verdictWord(h.verdict); }
    else if(id==="xcarry"){ var c=R.carry;
      t="Carry: the yield you collect for holding. Currencies: the currency's short-term interest rate minus the dollar's (OECD 3-month and call rates). Treasuries: 10-year yield minus the 3-month bill. Anything else: the currency carry basket, long the 4 currencies paying the most over the dollar, short the 4 paying the least (9 major + 5 emerging), monthly.\n"+
        "Basket record: Sharpe "+c.basket.train.sharpe+" ("+c.basket.train.cagr+"% a year, worst drop "+c.basket.train.mdd+"%) in 1996-2010 and "+c.basket.test.sharpe+" ("+c.basket.test.cagr+"%, "+c.basket.test.mdd+"%) in 2011-2026; major currencies alone "+c.g10_only.train+" and "+c.g10_only.test+". "+
        "Holding the 10-year only while the curve slopes up: Sharpe "+c.bond_curve.test.rule+" vs "+c.bond_curve.test.hold+" after 2010 (worst drop "+c.bond_curve.test.mdd[0]+"% vs "+c.bond_curve.test.mdd[1]+"%). Commodity carry needs futures curves with no free history, so it is left out.\n"+verdictWord(c.verdict); }
    else if(id==="xcvar"){ var v2=R.cvar;
      t="CVaR (expected shortfall): the average loss on the worst 5% of days, here filtered historical simulation (the last 500 days' moves divided by their own GARCH volatility, scaled to tomorrow's). Thin line = value at risk (the loss passed on 1 day in 20).\n"+
        "Tested on 85 markets, "+Math.round((v2.days.train+v2.days.test)/1000)+"k market-days: losses went past the VaR on "+v2.fhs.train.breach+"% (1996-2010) and "+v2.fhs.test.breach+"% (2011-2026) of days (right = 5%), and the average loss on those days was "+v2.fhs.test.es+"x the forecast CVaR (right = 1). "+
        "Plain history: "+v2.hist.test.breach+"% and "+v2.hist.test.es+"x; the normal curve: "+v2.normal.test.breach+"% and "+v2.normal.test.es+"x (it understates tail losses).\n"+verdictWord(v2.verdict); }
    else if(id==="kalm"){ var k=R.kalman;
      t="Kalman trend line: a local linear trend Kalman filter on the price, green while its slope is up. It lags less than moving averages: after the 8 big S&P 500 tops and bottoms since 2000 it turned in "+k.lag_days.kalman+" trading days (median) vs "+k.lag_days.sma200+" for the 200-day average and "+k.lag_days.cross50_200+" for the 50/200 cross.\n"+
        "S&P 500 holding only while it is up, 2011-2026: Sharpe "+k.spx.test.kalman.sharpe+" vs "+k.spx.test.hold.sharpe+" holding, worst drop "+k.spx.test.kalman.mdd+"% vs "+k.spx.test.hold.mdd+"%, "+k.spx.test.kalman.switches+" switches a year vs "+k.spx.test.sma200.switches+" for the 200-day average. On 72 single markets it did no better than holding ("+k.markets.test.kalman+" vs "+k.markets.test.hold+").\n"+verdictWord(k.verdict); }
    return t;
  }
  function narrow(){ return typeof window!=="undefined"&&window.innerWidth>0&&window.innerWidth<760; }
  function readout(ctx, text, short, t){
    var ve=ctx.head&&ctx.head.querySelector&&ctx.head.querySelector(".osc-v");
    if(ve){ ve.textContent=narrow()?short:text; ve.title=t?text+"\n\n"+t:text;
      if(ve.style){ ve.style.whiteSpace="nowrap"; ve.style.overflow="hidden"; ve.style.textOverflow="ellipsis"; ve.style.minWidth="0"; } }
    if(ctx.head&&t) ctx.head.title=t;
  }
  function guide(c, ctx, pts, v, title, style){
    var s=c.addLineSeries({color:GUIDE,lineWidth:1,lineStyle:style==null?2:style,lastValueVisible:false,priceLineVisible:false,crosshairMarkerVisible:false,title:title||""});
    s.setData(pts.map(function(p){ return {time:p.time, value:v}; })); ctx.out.push(s); return s;
  }
  function mapToBars(d, c, arr){ /* calc arrays are on the filtered series; map them back to the chart's bars by time */
    var out=[], j=0, i;
    for(i=0;i<d.length;i++){ var t=tsec(d[i].time); while(j<c.ts.length&&c.ts[j]<t) j++; out.push(j<c.ts.length&&c.ts[j]===t&&num(arr[j])?arr[j]:NaN); }
    return out;
  }
  function needDaily(ctx, c){
    if(!c.ppy){ readout(ctx,"needs daily, weekly or monthly bars (tested on daily bars)","needs daily bars"); return true; }
    if(c.n<520){ readout(ctx,"needs about 2 years of bars","needs more bars"); return true; }
    return false;
  }

  /* ------------------------------------------------------------- panes */
  function drawMom(ctx, d, c){
    if(needDaily(ctx,c)) return null;
    var m=mapToBars(d,c,c.mom), pts=[], i;
    for(i=0;i<d.length;i++) if(num(m[i])) pts.push({time:d[i].time, value:m[i]*100, color:m[i]>=0?COL.up:COL.dn});
    if(!pts.length){ readout(ctx,"needs a year of bars","needs a year"); return null; }
    guide(ctx.c, ctx, pts, 0, "");
    var s=ctx.c.addHistogramSeries({color:COL.up,priceLineVisible:false,lastValueVisible:true,title:"12-1 mom %",base:0}); s.setData(pts); ctx.out.push(s);
    var L=pts[pts.length-1].value/100;
    readout(ctx, "12-1 momentum "+pc(L)+" \u00b7 "+(L>=0?"trend UP: trend funds are long":"trend DOWN: trend funds are short or out")+" \u00b7 tested: cuts drawdowns, no return edge since 2011",
      "12-1 mom "+pc(L)+" \u00b7 "+(L>=0?"up":"down"), tip("xmom"));
    return pts.map(function(p){ return {time:p.time, value:p.value}; });
  }
  function drawVt(ctx, d, c){
    if(needDaily(ctx,c)) return null;
    if(!c.size){ readout(ctx,"GARCH could not be fitted","no fit"); return null; }
    var m=mapToBars(d,c,c.size), pts=[], i;
    for(i=0;i<d.length;i++) if(num(m[i])) pts.push({time:d[i].time, value:m[i], color:m[i]>=1?COL.up:(m[i]>=0.6?COL.amber:COL.dn)});
    if(!pts.length) return null;
    guide(ctx.c, ctx, pts, 1, "1x");
    var s=ctx.c.addLineSeries({color:COL.blue,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"size x"}); s.setData(pts); ctx.out.push(s);
    var L=pts[pts.length-1].value, v=c.vol[c.vol.length-1];
    readout(ctx, "Size "+f2(L)+"x of normal \u00b7 risk "+p0(v)+" a year vs normal "+p0(c.med)+(L<0.75?" \u00b7 hold less than usual":(L>1.25?" \u00b7 calmer than usual":" \u00b7 near normal")),
      "Size "+f2(L)+"x \u00b7 risk "+p0(v), tip("xvt"));
    return pts.map(function(p){ return {time:p.time, value:p.value}; });
  }
  function drawGarch(ctx, d, c){
    if(needDaily(ctx,c)) return null;
    if(!c.vol){ readout(ctx,"GARCH could not be fitted","no fit"); return null; }
    var fv=mapToBars(d,c,c.vol), rv=mapToBars(d,c,c.real), a=[], b=[], i;
    for(i=0;i<d.length;i++){ if(num(fv[i])) a.push({time:d[i].time, value:fv[i]*100}); if(num(rv[i])) b.push({time:d[i].time, value:rv[i]*100}); }
    if(!a.length) return null;
    var rs=ctx.c.addLineSeries({color:"rgba(149,152,161,.7)",lineWidth:1,lastValueVisible:false,priceLineVisible:false,title:"actual"}); rs.setData(b); ctx.out.push(rs);
    var fs=ctx.c.addLineSeries({color:COL.amber,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"GARCH 21d %"}); fs.setData(a); ctx.out.push(fs);
    try{ fs.createPriceLine({price:c.lr*100,color:GUIDE,lineWidth:1,lineStyle:2,axisLabelVisible:true,title:"long run"}); }catch(e){}
    var L=a[a.length-1].value/100, f=c.fit;
    readout(ctx, "GARCH: next 21 days "+p0(L)+" a year \u00b7 "+Math.round(c.volPct)+"th pct of its history \u00b7 long run "+p0(c.lr)+" \u00b7 shocks fade by half in "+(num(f.half)?Math.round(f.half)+" bars":"\u2014"),
      "GARCH 21d "+p0(L)+" \u00b7 "+Math.round(c.volPct)+"th pct", tip("xgarch"));
    return a;
  }
  function drawHurst(ctx, d, c){
    if(needDaily(ctx,c)) return null;
    var m=mapToBars(d,c,c.hurst), pts=[], i;
    for(i=0;i<d.length;i++) if(num(m[i])) pts.push({time:d[i].time, value:m[i], color:m[i]>0.55?COL.up:(m[i]<0.45?COL.blue:COL.grey)});
    if(!pts.length) return null;
    guide(ctx.c, ctx, pts, 0.55, "0.55"); guide(ctx.c, ctx, pts, 0.45, "0.45"); guide(ctx.c, ctx, pts, 0.5, "", 3);
    var s=ctx.c.addLineSeries({color:COL.grey,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"Hurst"}); s.setData(pts); ctx.out.push(s);
    var L=pts[pts.length-1].value, w=L>0.55?"trending":(L<0.45?"snapping back (mean-reverting)":"random walk");
    readout(ctx, "Hurst "+L.toFixed(2)+" \u00b7 "+w+" \u00b7 no tested edge (shown for reference)", "Hurst "+L.toFixed(2)+" \u00b7 "+(L>0.55?"trending":(L<0.45?"mean-reverting":"random")), tip("xhurst"));
    return pts.map(function(p){ return {time:p.time, value:p.value}; });
  }
  function drawCvar(ctx, d, c){
    if(needDaily(ctx,c)) return null;
    if(!c.cvar){ readout(ctx,"GARCH could not be fitted","no fit"); return null; }
    var cv=mapToBars(d,c,c.cvar), vr=mapToBars(d,c,c["var"]), a=[], b=[], i;
    for(i=0;i<d.length;i++){ if(num(cv[i])) a.push({time:d[i].time, value:-cv[i]*100}); if(num(vr[i])) b.push({time:d[i].time, value:-vr[i]*100}); }
    if(!a.length){ readout(ctx,"needs about 2 years of bars","needs more bars"); return null; }
    var vs=ctx.c.addLineSeries({color:"rgba(239,83,80,.55)",lineWidth:1,lastValueVisible:false,priceLineVisible:false,title:"VaR 95%"}); vs.setData(b); ctx.out.push(vs);
    var cs=ctx.c.addLineSeries({color:COL.dn,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"CVaR %"}); cs.setData(a); ctx.out.push(cs);
    var L=-a[a.length-1].value/100, V=b.length?-b[b.length-1].value/100:NaN, hz=c.ppy===252?"21 days":(c.ppy===52?"4 weeks":"1 month");
    readout(ctx, "CVaR: worst 5% of bars average \u2212"+(L*100).toFixed(1)+"% \u00b7 VaR \u2212"+(V*100).toFixed(1)+"% \u00b7 over "+hz+" about \u2212"+(c.cvarH*100).toFixed(0)+"% \u00b7 tested well calibrated",
      "CVaR \u2212"+(L*100).toFixed(1)+"% \u00b7 VaR \u2212"+(V*100).toFixed(1)+"%", tip("xcvar"));
    return a;
  }
  function dayKeys(d){ var gap=medianGap(d.map(function(b){ return tsec(b.time); })), intra=gap<20*3600; return d.map(function(b){ var s=tsec(b.time); return iso(intra?s-5*3600:s); }); }
  function drawReg(ctx, d){
    var S=D.reg;
    if(S.state!=="ok"){ load("reg"); readout(ctx, S.state==="err"?"could not load ("+S.err+")":"loading\u2026", S.state==="err"?"could not load":"loading\u2026"); return null; }
    var doc=S.doc, keys=dayKeys(d), pts=[], i, NAMES=doc.states||["calm","stressed","crisis"];
    for(i=0;i<d.length;i++){
      var j=lastAtOrBefore(doc.d, keys[i]); if(j<0) continue;
      var p=doc.p[j], s=0; if(!p) continue; if(p[1]>p[s]) s=1; if(p[2]>p[s]) s=2;
      pts.push({time:d[i].time, value:p[s], color:COL[NAMES[s]]});
    }
    if(!pts.length){ readout(ctx,"no regime reading for these dates (history starts "+doc.d[0]+")","no data here"); return null; }
    var hs=ctx.c.addHistogramSeries({color:COL.calm,priceLineVisible:false,lastValueVisible:false,title:"regime %",base:0}); hs.setData(pts); ctx.out.push(hs);
    var nw=doc.now||{}, pp=nw.p||[];
    readout(ctx, "Market regime "+String(nw.state||"").toUpperCase()+" ("+(nw.days||0)+" days) \u00b7 calm "+p0(pp[0])+", stressed "+p0(pp[1])+", crisis "+p0(pp[2])+" \u00b7 tested stock exposure "+p0(nw.exposure)+" \u00b7 data to "+(doc.as_of||"?"),
      "Regime "+String(nw.state||"").toUpperCase()+" \u00b7 exposure "+p0(nw.exposure), tip("xreg"));
    return pts.map(function(p){ return {time:p.time, value:p.value}; });
  }
  function staleNote(rows, keys, cur){
    var lm=rows.length?String(rows[rows.length-1][0]).slice(0,7):"", lb=keys.length?String(keys[keys.length-1]).slice(0,7):"";
    if(!lm||!lb) return "";
    var gapM=(+lb.slice(0,4)-(+lm.slice(0,4)))*12+(+lb.slice(5,7)-(+lm.slice(5,7)));
    return gapM>3?" \u00b7 latest "+cur+" rate on file is from "+lm+", so this gap is that month's":"";
  }
  function drawCarry(ctx, d){
    var S=D.carry;
    if(S.state!=="ok"){ load("carry"); readout(ctx, S.state==="err"?"could not load ("+S.err+")":"loading\u2026", S.state==="err"?"could not load":"loading\u2026"); return null; }
    var doc=S.doc, kind=carryKind(ctx.sym), keys=dayKeys(d), rows, title, i, pts=[], cum=null;
    if(kind.k==="fx"&&doc.gap&&doc.gap[kind.cur]){ rows=doc.gap[kind.cur]; title=kind.cur+" rate gap"; }
    else if(kind.k==="term"&&doc.term&&doc.term.length){ rows=doc.term; title="10y \u2212 3m bill"; }
    else { kind={k:"basket"}; title="carry basket %"; var acc=1; rows=[]; (doc.basket||[]).forEach(function(x){ acc*=1+x[1]; rows.push([x[0], (acc-1)*100]); }); cum=true; }
    var mk=rows.map(function(x){ return x[0]; });
    for(i=0;i<d.length;i++){
      var j=lastAtOrBefore(mk, keys[i].slice(0,7)); if(j<0) continue;
      var v=rows[j][1]*(kind.k==="fx"?kind.sign:1); if(!num(v)) continue;
      pts.push({time:d[i].time, value:v, color:cum?COL.cyan:(v>=0?COL.up:COL.dn)});
    }
    if(!pts.length){ readout(ctx,"no carry history for these dates","no data here"); return null; }
    if(!cum) guide(ctx.c, ctx, pts, 0, "");
    var s=cum?ctx.c.addLineSeries({color:COL.cyan,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:title})
             :ctx.c.addHistogramSeries({color:COL.up,priceLineVisible:false,lastValueVisible:true,title:title,base:0});
    s.setData(pts); ctx.out.push(s);
    var L=pts[pts.length-1].value, text, short;
    if(kind.k==="fx"){ var gp=L*kind.sign; text=kind.cur+" short rate "+(gp>=0?Math.abs(gp).toFixed(2)+" pts above":Math.abs(gp).toFixed(2)+" pts below")+" the dollar's \u00b7 holding this pair earns "+(L>=0?"+":"\u2212")+Math.abs(L).toFixed(2)+" pts a year in carry"+(kind.sign<0?" (quoted in "+kind.cur+" per dollar, so you hold dollars)":"")+staleNote(rows, keys, kind.cur); short="carry "+(L>=0?"+":"\u2212")+Math.abs(L).toFixed(2)+" pts"; }
    else if(kind.k==="term"){ text="Curve carry: 10-year minus 3-month bill "+(L>=0?"+":"")+L.toFixed(2)+" pts \u00b7 "+(L>0?"you are paid to hold duration":"inverted: bills pay more than the 10-year"); short="10y\u22123m "+(L>=0?"+":"")+L.toFixed(2); }
    else { var nw=(doc.now||[]).filter(function(x){ return x.side==="long"; }).map(function(x){ return x.cur; }), sh=(doc.now||[]).filter(function(x){ return x.side==="short"; }).map(function(x){ return x.cur; });
      text="Currency carry basket "+(L>=0?"+":"")+L.toFixed(0)+"% since 1996 \u00b7 long "+nw.join(" ")+" \u00b7 short "+sh.join(" ")+" \u00b7 (no carry data for this symbol; carry unwinds hit risk assets)"; short="carry basket "+(L>=0?"+":"")+L.toFixed(0)+"%"; }
    readout(ctx, text, short, tip("xcarry"));
    return pts.map(function(p){ return {time:p.time, value:p.value}; });
  }

  /* ============================================================= 1.1.0: second batch (2026-12-19)
     Khalid, 2026-12-19 04:49 UTC: "I loveeeee these mathematical formulas keep adding whatever ones that you think would
     improve my system". Same test rule (settings picked on 1996-2010, checked on 2011-2026); RECORD_MORE is the engine's
     qt_records.RECORD_MORE word for word. Maths = the engine's qt_more.py.
       xvrp    Volatility risk premium   VIX minus GARCH's 21-day forecast for the S&P 500 (engine file market.json)
       xcorr   Correlation & crash link  next 3 months' correlation with the S&P 500 (lambda 0.99, 20% 10-year) and the
                                         move on the S&P's worst 5% of days (S&P closes from the engine file spx.json)
       xcusum  Trend breaks (CUSUM)      daily moves over their GARCH volatility, summed until they pass 12 sd either way
       xcred   Credit spread trend       Baa corporate yield minus the 10-year, against its 1-year average (market.json)
       xpain   Drawdown & Ulcer          drawdown from the high, Ulcer index, Martin / Sortino / Calmar over 3 years
       xfrag   Fragility                 absorption ratio shift (41 large US stocks) and turbulence (13 markets), market.json */
  var RECORD_MORE={"vrp":{"verdict":"edge","what":"volatility risk premium: VIX squared minus GARCH's 21-day variance forecast for the S&P 500 (implied minus expected)","spx":{"train":{"hold":{"cagr":4.9,"sharpe":0.33,"mdd":-56.8},"rule":{"cagr":8.1,"sharpe":0.51,"mdd":-51.9},"invested":90},"test":{"hold":{"cagr":11.7,"sharpe":0.73,"mdd":-33.9},"rule":{"cagr":11.3,"sharpe":0.79,"mdd":-20.3},"invested":84}},"next_3m":{"train":{"top":5.4,"bottom":-1.5,"all":1.6},"test":{"top":4.9,"bottom":4.5,"all":3.0}},"below_zero_pct":{"train":10.5,"test":15.5}},"corr":{"verdict":"edge","what":"correlation with the S&P 500 over the next 3 months: exponential average of daily moves (lambda 0.99) blended 80/20 with the 10-year correlation","markets":{"train":69,"test":73},"miss":{"train":{"forecast":0.118,"last_year":0.125,"last_3y":0.139},"test":{"forecast":0.139,"last_year":0.148,"last_3y":0.152}},"beats_last_year_pct":{"train":81,"test":96},"capture_rank":{"train":{"capture":0.73,"beta":0.75,"corr":0.53},"test":{"capture":0.83,"beta":0.84,"corr":0.61}},"capture_thirds":{"train":{"low":0.34,"high":1.23},"test":{"low":0.18,"high":1.21}},"lam":0.99,"blend":0.2},"cusum":{"verdict":"risk","what":"two-sided CUSUM on daily moves over their own GARCH volatility: a break is flagged when the moves since the last flag add up to 12 standard deviations","markets":{"train":64,"test":64},"sharpe_better_pct":{"train":58,"test":30},"drawdown_better_pct":{"train":97,"test":95},"median_mdd_cut":{"train":13.8,"test":9.1},"switches":{"train":1.2,"test":1.3},"spx":{"train":{"hold":{"cagr":4.9,"sharpe":0.33,"mdd":-56.8},"rule":{"cagr":6.1,"sharpe":0.46,"mdd":-36.5}},"test":{"hold":{"cagr":11.7,"sharpe":0.73,"mdd":-33.9},"rule":{"cagr":8.8,"sharpe":0.73,"mdd":-23.2}}},"k":0.0,"h":12.0},"credit":{"verdict":"risk","what":"credit spread trend: Moody's Baa corporate yield minus the 10-year Treasury, against its own 1-year average (above = widening)","spx":{"train":{"hold":{"cagr":4.9,"sharpe":0.33,"mdd":-56.8},"rule":{"cagr":5.9,"sharpe":0.49,"mdd":-33.1},"invested":75},"test":{"hold":{"cagr":11.7,"sharpe":0.73,"mdd":-33.9},"rule":{"cagr":9.0,"sharpe":0.77,"mdd":-21.3},"invested":80}},"dip5":{"train":{"widening":18.6,"all":12.0},"test":{"widening":10.6,"all":7.6}}},"pain":{"verdict":"none","what":"drawdown from the high, Ulcer index (root mean square drawdown over a year), and the Martin, Sortino and Calmar ratios over 3 years","markets":74,"predict_drawdown":{"train":{"ulcer":0.45,"volatility":0.67},"test":{"ulcer":0.57,"volatility":0.72}},"rank_next_year":{"train":{"martin":[15.3,26.4],"sortino":[16.4,26.4],"calmar":[16.5,26.4]},"test":{"martin":[15.3,13.8],"sortino":[15.4,13.7],"calmar":[15.1,13.7]}},"stepdown":{"train":{"sharpe_better_pct":31,"median_mdd_cut":17.5},"test":{"sharpe_better_pct":18,"median_mdd_cut":6.7}}},"fragility":{"verdict":"none","what":"absorption ratio (share of the risk of 41 large US stocks in their top fifth of eigenvectors, shift of 15 days against a year) and financial turbulence (how unusual 13 markets' moves are)","absorb":{"train":{"hold":{"cagr":4.9,"sharpe":0.33,"mdd":-56.8},"rule":{"cagr":6.6,"sharpe":0.5,"mdd":-35.4}},"test":{"hold":{"cagr":11.7,"sharpe":0.73,"mdd":-33.9},"rule":{"cagr":9.4,"sharpe":0.68,"mdd":-27.0}},"dip5":{"train":{"signal":20.8,"all":12.0},"test":{"signal":7.5,"all":7.6}}},"turb":{"train":{"hold":{"cagr":4.5,"sharpe":0.31,"mdd":-53.0},"rule":{"cagr":4.8,"sharpe":0.37,"mdd":-49.6}},"test":{"hold":{"cagr":11.3,"sharpe":0.71,"mdd":-33.9},"rule":{"cagr":8.0,"sharpe":0.62,"mdd":-26.4}},"dip5_top10":{"train":{"signal":16.0,"all":12.5},"test":{"signal":4.8,"all":7.7}},"r2_vol":{"train":[0.541,0.554],"test":[0.282,0.287]}}},"left_out":{"kelly":"half-Kelly sizing (expected return shrunk halfway to 5% a year over GARCH variance, capped at 1x): return per unit of risk below volatility targeting on 67% of markets after 2010 (91% when allowed up to 2x), so it adds nothing to the vol target size already on the Quant line"}};
  var IDS_MORE=["xvrp","xcorr","xcusum","xcred","xpain","xfrag"];
  URLS.mkt="/data/quant-tools/market.json"; URLS.spx="/data/quant-tools/spx.json";
  D.mkt={doc:null,state:"idle",at:0,err:""}; D.spx={doc:null,state:"idle",at:0,err:""};
  var REDRAW={reg:["xreg"], carry:["xcarry"], mkt:["xvrp","xcred","xfrag"], spx:["xcorr"]};

  function ulcer(px, w){
    var n=px.length, dd=new Array(n), out=new Array(n), q=[], h=0, i, s=0;
    for(i=0;i<n;i++){
      while(q.length>h&&q[h]<=i-w) h++;
      while(q.length>h&&px[q[q.length-1]]<=px[i]) q.pop();
      q.push(i); if(h>q.length) h=q.length;
      dd[i]=px[i]/px[q[h]]-1;
    }
    for(i=0;i<n;i++){ s+=dd[i]*dd[i]; if(i>=w) s-=dd[i-w]*dd[i-w]; out[i]=i>=w-1?Math.sqrt(Math.max(0,s)/w):NaN; }
    return out;
  }
  function drawdownArr(px){ var out=[], pk=null; for(var i=0;i<px.length;i++){ var v=px[i]; if(num(v)&&v>0){ pk=pk===null||v>pk?v:pk; out.push(v/pk-1); } else out.push(NaN); } return out; }
  function painStats(px, ppy, years){
    var n=px.length; if(n<ppy+2) return null;
    var dd=drawdownArr(px), hi=0, i; for(i=1;i<n;i++) if(px[i]>px[hi]) hi=i;
    var u1=ulcer(px,ppy)[n-1], w=Math.min(n-1, years*ppy), seg=px.slice(n-1-w), yrs=w/ppy, ret=Math.pow(seg[seg.length-1]/seg[0],1/yrs)-1;
    var lr=[]; for(i=1;i<seg.length;i++) lr.push(Math.log(seg[i]/seg[i-1]));
    var ds=0; for(i=0;i<lr.length;i++){ var m=Math.min(0,lr[i]); ds+=m*m; } var dsd=Math.sqrt(ds/lr.length)*Math.sqrt(ppy);
    var sdd=drawdownArr(seg), u3=0, mdd3=0, mdd=0; for(i=0;i<sdd.length;i++){ u3+=sdd[i]*sdd[i]; if(sdd[i]<mdd3) mdd3=sdd[i]; } u3=Math.sqrt(u3/sdd.length);
    for(i=0;i<n;i++) if(num(dd[i])&&dd[i]<mdd) mdd=dd[i];
    return {dd:dd[n-1], high_i:hi, mdd:mdd, ulcer:u1, ret3:ret, ulcer3:u3, mdd3:mdd3, martin:u3>0?ret/u3:NaN, sortino:dsd>0?ret/dsd:NaN, calmar:mdd3<0?ret/-mdd3:NaN, dd_arr:dd};
  }
  function ewmaCorr(x, y, lam){
    var out=new Array(x.length), sxx=null, syy=0, sxy=0;
    for(var i=0;i<x.length;i++){ var a=x[i], b=y[i];
      if(num(a)&&num(b)){ if(sxx===null){ sxx=a*a+1e-10; syy=b*b+1e-10; sxy=a*b; } else { sxx=lam*sxx+(1-lam)*a*a; syy=lam*syy+(1-lam)*b*b; sxy=lam*sxy+(1-lam)*a*b; } }
      out[i]=(sxx!==null&&sxx>0&&syy>0)?sxy/Math.sqrt(sxx*syy):NaN; }
    return out;
  }
  function rollingCorr(x, y, w){
    var out=new Array(x.length), buf=[], h=0, s0=0,s1=0,s2=0,s3=0,s4=0;
    for(var i=0;i<x.length;i++){ var a=x[i], b=y[i];
      if(num(a)&&num(b)){ buf.push([a,b]); s0+=a; s1+=b; s2+=a*a; s3+=b*b; s4+=a*b;
        if(buf.length-h>w){ var o=buf[h++]; s0-=o[0]; s1-=o[1]; s2-=o[0]*o[0]; s3-=o[1]*o[1]; s4-=o[0]*o[1]; } }
      var m=buf.length-h; out[i]=NaN;
      if(m>=Math.min(w,500)*0.7&&m>60){ var va=s2-s0*s0/m, vb=s3-s1*s1/m; if(va>0&&vb>0) out[i]=(s4-s0*s1/m)/Math.sqrt(va*vb); } }
    return out;
  }
  function corrForecast(x, y){
    var e=ewmaCorr(x,y,RECORD_MORE.corr.lam), lt=rollingCorr(x,y,2520), b=RECORD_MORE.corr.blend;
    return e.map(function(v,i){ return num(v)&&num(lt[i])?(1-b)*v+b*lt[i]:v; });
  }
  function crashLink(x, y, w, q){
    w=w||756; q=q||0.05;
    var a=[], b=[], i; for(i=0;i<x.length;i++) if(num(x[i])&&num(y[i])){ a.push(x[i]); b.push(y[i]); }
    a=a.slice(-w); b=b.slice(-w); if(a.length<w*0.6) return null;
    var k=Math.max(5,Math.floor(b.length*q)), qb=b.slice().sort(function(u,v){return u-v;})[k-1], qa=a.slice().sort(function(u,v){return u-v;})[k-1];
    var worst=[]; for(i=0;i<b.length;i++) if(b[i]<=qb) worst.push(i);
    var sa=0, sb=0, tl=0; worst.forEach(function(j){ sa+=a[j]; sb+=b[j]; if(a[j]<=qa) tl++; });
    function beta(ix){ var mx=0,my=0; ix.forEach(function(j){ mx+=a[j]; my+=b[j]; }); mx/=ix.length; my/=ix.length; var vy=0,cv=0; ix.forEach(function(j){ vy+=(b[j]-my)*(b[j]-my); cv+=(a[j]-mx)*(b[j]-my); }); return vy>0?cv/vy:NaN; }
    var all=[], dn=[]; for(i=0;i<b.length;i++){ all.push(i); if(b[i]<0) dn.push(i); }
    return {capture:(sa/worst.length)/(sb/worst.length), tail:tl/worst.length, dbeta:beta(dn), beta:beta(all), days:b.length};
  }
  function cusumState(z, k, h){
    k=k==null?RECORD_MORE.cusum.k:k; h=h==null?RECORD_MORE.cusum.h:h;
    var sp=0, sn=0, st=1, S=[], P=[], N=[];
    for(var i=0;i<z.length;i++){ var x=z[i];
      if(num(x)){ sp=Math.max(0,sp+x-k); sn=Math.min(0,sn+x+k); if(sn<-h){ st=-1; sp=0; sn=0; } else if(sp>h){ st=1; sp=0; sn=0; } }
      S.push(st); P.push(sp); N.push(sn); }
    return {state:S, up:P, down:N};
  }
  function loadMore(which){ return load(which); }

  function tipMore(id){
    var R=RECORD_MORE, t="";
    if(id==="xvrp"){ var v=R.vrp;
      t="Volatility risk premium: the VIX (the volatility options price in for the S&P 500) minus GARCH's forecast of the next 21 days' volatility. Green bars = options price in more risk than the model expects (normal, investors pay for insurance); red = less.\n"+
        "Holding the S&P 500 only while it is above 0 (cash otherwise), rule picked on 1996-2010: "+v.spx.train.rule.cagr+"% a year vs "+v.spx.train.hold.cagr+"% holding (Sharpe "+v.spx.train.rule.sharpe+" vs "+v.spx.train.hold.sharpe+") in 1996-2010, and "+v.spx.test.rule.cagr+"% vs "+v.spx.test.hold.cagr+"% in 2011-2026 while invested "+v.spx.test.invested+"% of the time (Sharpe "+v.spx.test.rule.sharpe+" vs "+v.spx.test.hold.sharpe+", worst drop "+v.spx.test.rule.mdd+"% vs "+v.spx.test.hold.mdd+"%).\n"+
        "S&P 500 over the next 3 months: top fifth of the premium +"+v.next_3m.train.top+"% (1996-2010) and +"+v.next_3m.test.top+"% (2011-2026) vs "+v.next_3m.train.all+"% and "+v.next_3m.test.all+"% on any day; the bottom fifth was "+v.next_3m.train.bottom+"% before 2011 but +"+v.next_3m.test.bottom+"% after (panic lows that bounced).\n"+verdictWord(v.verdict); }
    else if(id==="xcorr"){ var c=R.corr;
      t="Correlation with the S&P 500 over the next 3 months: an exponential average of daily moves (lambda "+c.lam+") blended 80/20 with the 10-year correlation, the DCC-style forecast risk desks use. Thin line = last year's plain correlation.\n"+
        "Tested on "+c.markets.test+" markets: average miss "+c.miss.test.forecast+" vs "+c.miss.test.last_year+" for last year's correlation and "+c.miss.test.last_3y+" for 3 years in 2011-2026 ("+c.miss.train.forecast+" vs "+c.miss.train.last_year+" in 1996-2010); better than last year's on "+c.beats_last_year_pct.test+"% of markets ("+c.beats_last_year_pct.train+"% in 1996-2010).\n"+
        "Crash link: the move on the S&P 500's worst 5% of days over the S&P's own move, last 3 years (1.0 = falls as much, below 0 = rises). It ranked next year's crash-day losses well (rank correlation "+c.capture_rank.test.capture+" after 2010; the lowest third fell "+c.capture_thirds.test.low+"x as much the next year, the highest "+c.capture_thirds.test.high+"x) but no better than plain beta ("+c.capture_rank.test.beta+").\n"+verdictWord(c.verdict); }
    else if(id==="xcusum"){ var u=R.cusum;
      t="Trend breaks (CUSUM): each day's move is divided by its own GARCH volatility and added up; when the sum since the last flag passes "+u.h+" standard deviations down (red line) a break DOWN is flagged, up (green line) a break UP. Page's CUSUM test, the classic way to spot a change in a series.\n"+
        "Half a position after a break down until a break up, tested on "+u.markets.test+" markets: worst drop smaller on "+u.drawdown_better_pct.train+"% (1996-2010) and "+u.drawdown_better_pct.test+"% (2011-2026) of markets, by a median "+u.median_mdd_cut.test+" pts after 2010; return per unit of risk better on only "+u.sharpe_better_pct.test+"% after 2010 ("+u.sharpe_better_pct.train+"% before). About "+u.switches.test+" switches a year.\n"+
        "S&P 500 2011-2026: worst drop "+u.spx.test.rule.mdd+"% vs "+u.spx.test.hold.mdd+"%, Sharpe "+u.spx.test.rule.sharpe+" vs "+u.spx.test.hold.sharpe+", "+u.spx.test.rule.cagr+"% vs "+u.spx.test.hold.cagr+"% a year.\n"+verdictWord(u.verdict); }
    else if(id==="xcred"){ var cr=R.credit;
      t="Credit spread trend: Moody's Baa corporate bond yield minus the 10-year Treasury (FRED), against its own 1-year average. Red bars = the spread is above its average (credit getting worse), green = below. Same reading on every symbol.\n"+
        "Holding the S&P 500 at half while it is widening, rule picked on 1996-2010: worst drop "+cr.spx.train.rule.mdd+"% vs "+cr.spx.train.hold.mdd+"% (1996-2010) and "+cr.spx.test.rule.mdd+"% vs "+cr.spx.test.hold.mdd+"% (2011-2026), Sharpe "+cr.spx.test.rule.sharpe+" vs "+cr.spx.test.hold.sharpe+", "+cr.spx.test.rule.cagr+"% vs "+cr.spx.test.hold.cagr+"% a year (invested "+cr.spx.test.invested+"% on average).\n"+
        "A dip of more than 5% within a month came "+cr.dip5.test.widening+"% of the time while widening vs "+cr.dip5.test.all+"% on any day after 2010 ("+cr.dip5.train.widening+"% vs "+cr.dip5.train.all+"% before).\n"+verdictWord(cr.verdict); }
    else if(id==="xpain"){ var p=R.pain;
      t="Drawdown and Ulcer: red = how far below its high the price is; amber line = Ulcer index (root mean square of the drawdowns over the last year, Peter Martin's measure of how deep and long the pain is). Readout: Martin ratio (3-year yearly return over the Ulcer), Sortino (over downside volatility), Calmar (over the worst drop).\n"+
        "Tested on "+p.markets+" markets: the Ulcer index ranked next year's worst drops (rank correlation "+p.predict_drawdown.train.ulcer+" in 1996-2010, "+p.predict_drawdown.test.ulcer+" in 2011-2026) but plain volatility did better ("+p.predict_drawdown.train.volatility+" and "+p.predict_drawdown.test.volatility+"). The top third by Martin ratio made "+p.rank_next_year.train.martin[0]+"% the next year vs "+p.rank_next_year.train.martin[1]+"% for the bottom third in 1996-2010 and "+p.rank_next_year.test.martin[0]+"% vs "+p.rank_next_year.test.martin[1]+"% in 2011-2026. "+
        "Cutting the position as the drawdown deepens (half below 20%, a quarter below 35%) cut the worst drop by a median "+p.stepdown.test.median_mdd_cut+" pts in 2011-2026 but lowered return per unit of risk on "+(100-p.stepdown.test.sharpe_better_pct)+"% of markets.\n"+verdictWord(p.verdict); }
    else if(id==="xfrag"){ var f=R.fragility;
      t="Fragility: purple line = absorption ratio shift (Kritzman, Li, Page and Rigobon): how much more of the risk of 41 large US stocks is carried by a few common factors over the last 15 days than over the last year, in standard deviations; above 1 = markets tightly coupled. Grey bars = financial turbulence (Kritzman and Li): how unusual the last 10 days' moves across 13 markets are, as a percentile of its history.\n"+
        "Half the S&P 500 when the shift is 1 or more: Sharpe "+f.absorb.train.rule.sharpe+" vs "+f.absorb.train.hold.sharpe+" (1996-2010) but "+f.absorb.test.rule.sharpe+" vs "+f.absorb.test.hold.sharpe+" (2011-2026); dips of more than 5% came "+f.absorb.dip5.test.signal+"% of the time after a signal vs "+f.absorb.dip5.test.all+"% on any day after 2010. "+
        "Half when turbulence is in its top 20%: Sharpe "+f.turb.test.rule.sharpe+" vs "+f.turb.test.hold.sharpe+" after 2010; it explains next month's volatility no better than last month's volatility alone.\n"+verdictWord(f.verdict); }
    return t;
  }
  var tipFirst=tip;
  tip=function(id){ return IDS_MORE.indexOf(id)>=0?tipMore(id):tipFirst(id); };

  function mktRows(ctx, d, key){
    var S=D.mkt;
    if(S.state!=="ok"){ load("mkt"); readout(ctx, S.state==="err"?"could not load ("+S.err+")":"loading\u2026", S.state==="err"?"could not load":"loading\u2026"); return null; }
    var doc=S.doc, keys=dayKeys(d), out=[], i;
    for(i=0;i<d.length;i++){ var j=lastAtOrBefore(doc.d, keys[i]); if(j<0) continue; out.push({i:i, j:j}); }
    if(!out.length){ readout(ctx,"no reading for these dates (history starts "+doc.d[0]+")","no data here"); return null; }
    return {doc:doc, idx:out};
  }
  function lastOf(arr){ for(var i=arr.length-1;i>=0;i--) if(num(arr[i])) return arr[i]; return NaN; }
  function drawVrp(ctx, d){
    var M=mktRows(ctx, d); if(!M) return null;
    var doc=M.doc, pts=[];
    M.idx.forEach(function(x){ var v=doc.vix[x.j], g=doc.garch21[x.j]; if(num(v)&&num(g)) pts.push({time:d[x.i].time, value:v-g, color:v>=g?COL.up:COL.dn}); });
    if(!pts.length){ readout(ctx,"no VIX reading for these dates","no data here"); return null; }
    guide(ctx.c, ctx, pts, 0, "");
    var s=ctx.c.addHistogramSeries({color:COL.up,priceLineVisible:false,lastValueVisible:true,title:"VIX \u2212 GARCH",base:0}); s.setData(pts); ctx.out.push(s);
    var nw=(doc.now||{}).vrp||{}, gap=num(nw.vix)&&num(nw.garch21)?nw.vix-nw.garch21:NaN;
    readout(ctx, "Volatility risk premium "+(gap>=0?"+":"\u2212")+Math.abs(gap).toFixed(1)+" pts \u00b7 VIX "+f2(nw.vix)+" vs GARCH "+f2(nw.garch21)+" \u00b7 "+(gap>=0?"options price in more risk than expected: tested rule holds the S&P 500":"options price in less risk than GARCH expects: tested rule steps out")+" \u00b7 data to "+(doc.as_of||"?"),
      "VRP "+(gap>=0?"+":"\u2212")+Math.abs(gap).toFixed(1)+" \u00b7 "+(gap>=0?"hold":"step out"), tip("xvrp"));
    return pts.map(function(p){ return {time:p.time, value:p.value}; });
  }
  function drawCred(ctx, d){
    var M=mktRows(ctx, d); if(!M) return null;
    var doc=M.doc, pts=[];
    M.idx.forEach(function(x){ var v=doc.spread_vs_1y[x.j]; if(num(v)) pts.push({time:d[x.i].time, value:v, color:v>0?COL.dn:COL.up}); });
    if(!pts.length){ readout(ctx,"no credit reading for these dates","no data here"); return null; }
    guide(ctx.c, ctx, pts, 0, "");
    var s=ctx.c.addHistogramSeries({color:COL.up,priceLineVisible:false,lastValueVisible:true,title:"Baa spread vs 1y avg",base:0}); s.setData(pts); ctx.out.push(s);
    var nw=(doc.now||{}).credit||{};
    readout(ctx, "Credit spread "+f2(nw.spread)+" pts (Baa minus 10-year) \u00b7 "+(nw.widening?"above":"below")+" its 1-year average by "+Math.abs(nw.vs_1y||0).toFixed(2)+" \u00b7 "+(nw.widening?"WIDENING: tested rule holds half":"not widening: tested rule holds all")+" \u00b7 data to "+(doc.as_of||"?"),
      "Credit "+(nw.widening?"widening":"calm")+" \u00b7 "+f2(nw.spread), tip("xcred"));
    return pts.map(function(p){ return {time:p.time, value:p.value}; });
  }
  function drawFrag(ctx, d){
    var M=mktRows(ctx, d); if(!M) return null;
    var doc=M.doc, a=[], b=[];
    M.idx.forEach(function(x){ var v=(doc.ar_shift||[])[x.j], t=(doc.turb_pct||[])[x.j]; if(num(v)) a.push({time:d[x.i].time, value:v}); if(num(t)) b.push({time:d[x.i].time, value:t, color:t>=80?"rgba(239,83,80,.45)":"rgba(149,152,161,.35)"}); });
    if(!a.length&&!b.length){ readout(ctx,"no fragility reading for these dates","no data here"); return null; }
    if(b.length){ var hs=ctx.c.addHistogramSeries({color:"rgba(149,152,161,.35)",priceLineVisible:false,lastValueVisible:false,title:"turbulence pct",base:0,priceScaleId:"qtturb"}); hs.setData(b); ctx.out.push(hs);
      try{ ctx.c.priceScale("qtturb").applyOptions({scaleMargins:{top:0.55,bottom:0},visible:false}); }catch(e){} }
    if(a.length){ guide(ctx.c, ctx, a, 1, "1"); guide(ctx.c, ctx, a, 0, "", 3);
      var ls=ctx.c.addLineSeries({color:"#ab47bc",lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"absorption shift"}); ls.setData(a); ctx.out.push(ls); }
    var nw=(doc.now||{}).fragility||{};
    readout(ctx, "Fragility: absorption shift "+f2(nw.ar_shift)+" sd"+(num(nw.ar_shift)&&nw.ar_shift>=1?" (tightly coupled)":"")+" \u00b7 absorption ratio "+p0(nw.ar)+" of the risk in the top fifth of "+(nw.markets||41)+" stocks' factors \u00b7 turbulence "+(num(nw.turb_pct)?Math.round(nw.turb_pct)+"th pct":"\u2014")+" \u00b7 no tested edge (reference)",
      "Fragility "+f2(nw.ar_shift)+" sd \u00b7 turb "+(num(nw.turb_pct)?Math.round(nw.turb_pct):"\u2014"), tip("xfrag"));
    return (a.length?a:b).map(function(p){ return {time:p.time, value:p.value}; });
  }
  function drawPain(ctx, d, c){
    if(needDaily(ctx,c)) return null;
    var P=painStats(c.px, c.ppy, 3); if(!P){ readout(ctx,"needs more than a year of bars","needs more bars"); return null; }
    var W=c.ppy===252?252:(c.ppy===52?52:12), U=ulcer(c.px, W), dd=mapToBars(d,c,P.dd_arr), ul=mapToBars(d,c,U), a=[], b=[], i;
    for(i=0;i<d.length;i++){ if(num(dd[i])) a.push({time:d[i].time, value:dd[i]*100, color:dd[i]<-0.2?"rgba(239,83,80,.85)":(dd[i]<-0.1?"rgba(255,179,0,.7)":"rgba(239,83,80,.35)")}); if(num(ul[i])) b.push({time:d[i].time, value:-ul[i]*100}); }
    if(!a.length) return null;
    var hs=ctx.c.addHistogramSeries({color:COL.dn,priceLineVisible:false,lastValueVisible:true,title:"drawdown %",base:0}); hs.setData(a); ctx.out.push(hs);
    if(b.length){ var ls=ctx.c.addLineSeries({color:COL.amber,lineWidth:2,lastValueVisible:false,priceLineVisible:false,title:"Ulcer (\u2212)"}); ls.setData(b); ctx.out.push(ls); }
    var hiDay=iso(c.ts[P.high_i]);
    readout(ctx, "Drawdown "+pc(P.dd)+" from the high of "+hiDay+" \u00b7 Ulcer "+(P.ulcer*100).toFixed(1)+"% \u00b7 3 years: "+pc(P.ret3)+" a year, Martin "+f2(P.martin)+", Sortino "+f2(P.sortino)+", Calmar "+f2(P.calmar)+" \u00b7 worst drop "+pc(P.mdd)+" \u00b7 no tested edge (reference)",
      "DD "+pc(P.dd)+" \u00b7 Ulcer "+(P.ulcer*100).toFixed(1)+"%", tip("xpain"));
    return a.map(function(p){ return {time:p.time, value:p.value}; });
  }
  function drawCusum(ctx, d, c){
    if(needDaily(ctx,c)) return null;
    if(!c.h){ readout(ctx,"GARCH could not be fitted","no fit"); return null; }
    var r=logReturns(c.px), z=r.map(function(x,i){ return num(x)&&c.h[i]>0?x/Math.sqrt(c.h[i]):NaN; }), K=cusumState(z);
    var up=mapToBars(d,c,K.up), dn=mapToBars(d,c,K.down), st=mapToBars(d,c,K.state), a=[], b=[], s=[], i, H=RECORD_MORE.cusum.h;
    for(i=0;i<d.length;i++){ if(num(up[i])) a.push({time:d[i].time, value:up[i]}); if(num(dn[i])) b.push({time:d[i].time, value:dn[i]}); if(num(st[i])) s.push({time:d[i].time, value:st[i]>0?H:-H, color:st[i]>0?"rgba(38,166,154,.12)":"rgba(239,83,80,.14)"}); }
    if(!a.length) return null;
    var bg=ctx.c.addHistogramSeries({color:"rgba(38,166,154,.12)",priceLineVisible:false,lastValueVisible:false,title:"",base:0}); bg.setData(s); ctx.out.push(bg);
    guide(ctx.c, ctx, a, H, String(H)); guide(ctx.c, ctx, a, -H, "\u2212"+H); guide(ctx.c, ctx, a, 0, "", 3);
    var us=ctx.c.addLineSeries({color:COL.up,lineWidth:2,lastValueVisible:false,priceLineVisible:false,title:"up sum"}); us.setData(a); ctx.out.push(us);
    var ds=ctx.c.addLineSeries({color:COL.dn,lineWidth:2,lastValueVisible:false,priceLineVisible:false,title:"down sum"}); ds.setData(b); ctx.out.push(ds);
    var n=K.state.length, cur=K.state[n-1], k=0; for(i=n-1;i>0&&K.state[i]===cur;i--) k++;
    var since=iso(c.ts[Math.max(0,n-1-k)]);
    readout(ctx, "CUSUM: last break "+(cur>0?"UP":"DOWN")+" on "+since+" ("+k+" bars ago) \u00b7 sums now +"+K.up[n-1].toFixed(1)+" / \u2212"+Math.abs(K.down[n-1]).toFixed(1)+" of "+H+" \u00b7 "+(cur>0?"tested rule: full position":"tested rule: half position")+" \u00b7 cuts drawdowns, no return edge",
      "CUSUM "+(cur>0?"UP":"DOWN")+" since "+since, tip("xcusum"));
    return s.map(function(p){ return {time:p.time, value:p.value}; });
  }
  function drawCorr(ctx, d, c){
    if(needDaily(ctx,c)) return null;
    if(c.ppy!==252){ readout(ctx,"needs daily bars (correlation is measured on daily moves)","needs daily bars"); return null; }
    var S=D.spx;
    if(S.state!=="ok"){ load("spx"); readout(ctx, S.state==="err"?"could not load ("+S.err+")":"loading\u2026", S.state==="err"?"could not load":"loading\u2026"); return null; }
    var doc=S.doc, sd=doc.d, sc=doc.c, n=sd.length, keys=c.ts.map(function(t){ return iso(t); }), j=-1, px=new Array(n), i;
    for(i=0;i<n;i++){ while(j+1<keys.length&&keys[j+1]<=sd[i]) j++; px[i]=(j>=0&&(Date.parse(sd[i])-Date.parse(keys[j]))<=5*864e5)?c.px[j]:NaN; }
    var x=[NaN], y=[NaN]; for(i=1;i<n;i++){ x.push(px[i]>0&&px[i-1]>0?Math.log(px[i]/px[i-1]):NaN); y.push(sc[i]>0&&sc[i-1]>0?Math.log(sc[i]/sc[i-1]):NaN); }
    var cf=corrForecast(x,y), y1=rollingCorr(x,y,252), lk=crashLink(x,y), a=[], b=[], ix=0;
    var mp={}; for(i=0;i<n;i++) mp[sd[i]]=i;
    for(i=0;i<d.length;i++){ var k=mp[iso(tsec(d[i].time))]; if(k==null) continue; if(num(cf[k])) a.push({time:d[i].time, value:cf[k]}); if(num(y1[k])) b.push({time:d[i].time, value:y1[k]}); }
    if(!a.length){ readout(ctx,"no overlap with S&P 500 days","no overlap"); return null; }
    guide(ctx.c, ctx, a, 0, "", 3);
    var ys=ctx.c.addLineSeries({color:"rgba(149,152,161,.7)",lineWidth:1,lastValueVisible:false,priceLineVisible:false,title:"last year"}); ys.setData(b); ctx.out.push(ys);
    var fs=ctx.c.addLineSeries({color:COL.cyan,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"corr forecast"}); fs.setData(a); ctx.out.push(fs);
    var L=a[a.length-1].value;
    readout(ctx, "Correlation with the S&P 500 next 3 months "+f2(L)+(lk?" \u00b7 on the S&P's worst 5% of days it moved "+f2(lk.capture)+"x as much \u00b7 downside beta "+f2(lk.dbeta)+" \u00b7 also in its own worst 5% on "+p0(lk.tail)+" of them":"")+" \u00b7 tested: beats last year's correlation",
      "Corr "+f2(L)+(lk?" \u00b7 crash "+f2(lk.capture)+"x":""), tip("xcorr"));
    return a;
  }

  /* 1.2.0 (2026-12-19 06:27 UTC, Khalid: "Next batch is hedge funds and institutional investors tools to pick up stock and etfs
     and different asset classes"): xpick = where an S&P 500 stock ranks on the picking models of the justhodl-pick-models engine
     (/data/pick-models/s/<T>.json, month by month since 1996 plus today; records from /data/pick-models.json). Green = value +
     momentum + quality blend (tested edge), blue = defensive blend (cuts risk), 0-100 against the other members of that month. */
  URLS.pm="/data/pick-models.json"; D.pm={doc:null,state:"idle",at:0,err:""}; REDRAW.pm=["xpick"];
  var PS={};
  function pickSym(sym){ return String(sym||"").toUpperCase().replace(/^[A-Z_]+:/,"").replace(/\./g,"-").replace(/[^A-Z0-9-]/g,""); }
  function loadPick(t){
    var S=PS[t]||(PS[t]={doc:null,state:"idle",at:0,err:""});
    if(S.state==="loading"||((S.state==="ok"||S.state==="none")&&Date.now()-S.at<30*60*1000)) return S;
    if(typeof fetch!=="function") return S;
    S.state="loading";
    fetch("/data/pick-models/s/"+encodeURIComponent(t)+".json",{cache:"no-store"}).then(function(r){ if(r.status===404||r.status===403) return null; if(!r.ok) throw new Error("HTTP "+r.status); return r.json(); })
      .then(function(doc){ S.doc=doc; S.state=doc&&doc.rows?"ok":"none"; S.at=Date.now(); redraw("xpick"); })
      .catch(function(e){ S.state="err"; S.err=String(e&&e.message||e); S.at=Date.now(); redraw("xpick"); });
    return S;
  }
  function pickModel(id){ var ms=(D.pm.doc&&D.pm.doc.models)||[]; for(var i=0;i<ms.length;i++) if(ms[i].id===id) return ms[i]; return null; }
  function pickTip(){
    var v=pickModel("vmq"), df=pickModel("def"), lines=["Picking models: where this stock ranks against the other S&P 500 members each month since 1996 (100 = best), from the justhodl-pick-models engine."];
    function rec(m, label){ if(!m) return; var e=m.record.early||{}, l=m.record.late||{};
      lines.push(label+" ("+m.how+"): top fifth held a month made "+(100*(e.cagr||0)).toFixed(1)+"% a year vs "+(100*(e.cagr_all||0)).toFixed(1)+"% for all members in 1996-2010 and "+(100*(l.cagr||0)).toFixed(1)+"% vs "+(100*(l.cagr_all||0)).toFixed(1)+"% in 2011-2026; worst fall since 2011 "+(100*(l.mdd||0)).toFixed(0)+"% vs "+(100*(l.mdd_all||0)).toFixed(0)+"%. "+verdictWord(m.verdict)); }
    rec(v, "Green, value + momentum + quality"); rec(df, "Blue, defensive");
    lines.push("All 17 models, their records and today's stock, ETF, country, commodity and bond rankings: /pick-models.html");
    return lines.join("\n");
  }
  function drawPick(ctx, d){
    var t=pickSym(ctx.sym), S=loadPick(t);
    if(D.pm.state!=="ok") load("pm");
    if(S.state==="none"){ readout(ctx, t+" is not ranked: the picking models rank S&P 500 members (ETFs, countries, commodities and bonds are on /pick-models.html)", "not an S&P 500 member", pickTip()); return null; }
    if(S.state!=="ok"){ readout(ctx, S.state==="err"?"could not load ("+S.err+")":"loading\u2026", S.state==="err"?"could not load":"loading\u2026"); return null; }
    var rows=S.doc.rows||[], keys=rows.map(function(r){ return r[0]; }), dk=dayKeys(d), a=[], b=[], i;
    for(i=0;i<d.length;i++){ var j=lastAtOrBefore(keys, dk[i]); if(j<0) continue; var r=rows[j];
      if(j===rows.length-1&&S.doc.now){ r=[r[0], S.doc.now.vmq, S.doc.now.def]; }
      if(num(r[1])) a.push({time:d[i].time, value:r[1]}); if(num(r[2])) b.push({time:d[i].time, value:r[2]}); }
    if(!a.length&&!b.length){ readout(ctx,"no rank for these dates (history starts "+(keys[0]||"?")+")","no data here",pickTip()); return null; }
    var base=a.length?a:b;
    guide(ctx.c, ctx, base, 80, "80"); guide(ctx.c, ctx, base, 20, "20"); guide(ctx.c, ctx, base, 50, "", 3);
    if(b.length){ var bs=ctx.c.addLineSeries({color:COL.blue,lineWidth:1,lastValueVisible:true,priceLineVisible:false,title:"defensive"}); bs.setData(b); ctx.out.push(bs); }
    if(a.length){ var as=ctx.c.addLineSeries({color:COL.up,lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"V+M+Q"}); as.setData(a); ctx.out.push(as); }
    var lastRow=rows[rows.length-1]||[], nw=S.doc.now||{vmq:lastRow[1], def:lastRow[2]}, v=pickModel("vmq"), traps=(nw.traps||[]).map(function(x){ return x==="altman"?"Altman Z distress":"Beneish M flag"; });
    readout(ctx, "Picking models: value + momentum + quality "+(num(nw.vmq)?Math.round(nw.vmq):"\u2014")+"/100"+(nw.rank?" (rank "+nw.rank+" of "+nw.of+")":"")+" \u00b7 defensive "+(num(nw.def)?Math.round(nw.def):"\u2014")+"/100"+(traps.length?" \u00b7 traps: "+traps.join(", "):"")+(v?" \u00b7 blend "+(v.verdict==="edge"?"has a tested edge":(v.verdict==="risk"?"cuts risk":"has no tested edge")):"")+" \u00b7 "+(S.doc.as_of?"prices to "+S.doc.as_of:"month end "+(S.doc.month_end||lastRow[0]||"?")),
      "Picks "+(num(nw.vmq)?Math.round(nw.vmq):"\u2014")+"/100 \u00b7 def "+(num(nw.def)?Math.round(nw.def):"\u2014"), pickTip());
    return base;
  }
  var tipPrev=tip;
  tip=function(id){ return id==="xpick"?pickTip():tipPrev(id); };

  function draw(ctx){
    if(!ctx||!ctx.c||!ctx.o) return null;
    var d=(ctx.d||[]).filter(function(b){ return b&&b.time!=null&&num(val(b)); });
    ctx.out=ctx.out||[];
    var id=ctx.o.id;
    if(id==="xreg") return drawReg(ctx, d);
    if(id==="xcarry") return drawCarry(ctx, d);
    if(id==="xvrp") return drawVrp(ctx, d);
    if(id==="xcred") return drawCred(ctx, d);
    if(id==="xfrag") return drawFrag(ctx, d);
    if(id==="xpick") return drawPick(ctx, d);
    if(d.length<30){ readout(ctx,"needs bars","needs bars"); return null; }
    var c=calc(d);
    if(id==="xmom") return drawMom(ctx, d, c);
    if(id==="xvt") return drawVt(ctx, d, c);
    if(id==="xgarch") return drawGarch(ctx, d, c);
    if(id==="xhurst") return drawHurst(ctx, d, c);
    if(id==="xcvar") return drawCvar(ctx, d, c);
    if(id==="xpain") return drawPain(ctx, d, c);
    if(id==="xcusum") return drawCusum(ctx, d, c);
    if(id==="xcorr") return drawCorr(ctx, d, c);
    return null;
  }
  var api={version:VERSION, ids:IDS.concat(IDS_MORE,["xpick"]), ids_more:IDS_MORE, pickSym:pickSym, record:RECORD, record_more:RECORD_MORE, calc:calc, draw:draw, kalmanLine:kalmanLine, tip:tip, carryKind:carryKind, load:load,
    math:{logReturns:logReturns, garchFit:garchFit, garchFilter:garchFilter, horizonVar:horizonVar, hurstVR:hurstVR, kalman:kalman, varCvar:varCvar,
      ulcer:ulcer, painStats:painStats, ewmaCorr:ewmaCorr, rollingCorr:rollingCorr, corrForecast:corrForecast, crashLink:crashLink, cusumState:cusumState},
    state:function(){ return {reg:D.reg.state, carry:D.carry.state, mkt:D.mkt.state, spx:D.spx.state, reg_as_of:D.reg.doc&&D.reg.doc.as_of, regime:D.reg.doc&&D.reg.doc.now, market:D.mkt.doc&&D.mkt.doc.now, mkt_as_of:D.mkt.doc&&D.mkt.doc.as_of}; },
    _set:function(which, doc){ D[which].doc=doc; D[which].state=doc?"ok":"idle"; D[which].at=Date.now(); },
    _setPick:function(t, doc){ PS[t]={doc:doc, state:doc?"ok":"none", at:Date.now(), err:""}; }};
  if(typeof window!=="undefined") window.JHQuant=api;
  if(typeof module!=="undefined" && module.exports) module.exports=api;
})();
