/* jh-chart-more.js 1.0.0 (2027-01-01) jh-reskin-skip (signal colours are meaning, not theme)
   Five indicator windows for chart.html that were missing and held up in both halves since 1996, for how rough the next weeks get.
   Khalid, 2027-01-01 17:00 UTC: "review all the indicators and see if you can improve any . If any need added also add".

     xstr   distance from the 200-day average, with the 5% and 95% lines of its own past (only what was known on each bar)
     xsmi   Stochastic Momentum Index (William Blau, 10 3 3)
     xrvix  Relative Volatility Index (Donald Dorsey, 10 14)
     xyz    Yang-Zhang volatility (2000), 20 bars, beside the close-to-close kind
     xcta   the signal trend funds trade on (Baz and others, Man AHL, 2015: averages 8/24, 16/48 and 32/96)

   Eighteen candidates were tested (scripts/indicator_record/more.js). None says which way a price goes next. The first three, when weak,
   came before more falls of 10% in both halves, on the S&P 500 and across 83 markets; Yang-Zhang was closer to the next month's volatility.
   Left out because nothing held: Clenow's slope, one-year Sharpe, negative volume index, Klinger, Mansfield strength, price impact,
   ALMA, zero-lag and Ehlers averages. The line turns red while the weak state is on; nothing is drawn over it. */
(function(){
  "use strict";
  var VERSION="1.0.0", RED="#ef5350", GUIDE="rgba(120,123,134,.55)";
  function num(x){ return typeof x==="number"&&isFinite(x); }
  function nan(n){ var o=new Array(n); for(var i=0;i<n;i++) o[i]=NaN; return o; }
  function col(d,k){ return d.map(function(b){ return b[k]!=null&&num(+b[k])?+b[k]:+b.close; }); }
  function ema(x,n,alpha){ var a=alpha||2/(n+1), o=nan(x.length), v=NaN, i, s=0, k=0; for(i=0;i<x.length;i++){ if(!num(x[i])){ o[i]=v; continue; } if(!num(v)){ s+=x[i]; k++; if(k>=(alpha?1:n)){ v=s/k; o[i]=v; } continue; } v+=a*(x[i]-v); o[i]=v; } return o; }
  function sma(x,n){ var o=nan(x.length), s=0, k=0, i; for(i=0;i<x.length;i++){ if(num(x[i])){ s+=x[i]; k++; } if(i>=n&&num(x[i-n])){ s-=x[i-n]; k--; } if(k===n) o[i]=s/n; } return o; }
  function sd(x,n){ var o=nan(x.length), i, j; for(i=n-1;i<x.length;i++){ var m=0, v=0, ok=true; for(j=i-n+1;j<=i;j++){ if(!num(x[j])){ ok=false; break; } m+=x[j]; } if(!ok) continue; m/=n; for(j=i-n+1;j<=i;j++) v+=(x[j]-m)*(x[j]-m); o[i]=Math.sqrt(v/(n-1)); } return o; }
  function rmax(x,n){ var o=nan(x.length), q=[], i; for(i=0;i<x.length;i++){ while(q.length&&x[q[q.length-1]]<=x[i]) q.pop(); q.push(i); if(q[0]<=i-n) q.shift(); if(i>=n-1) o[i]=x[q[0]]; } return o; }
  function rmin(x,n){ return rmax(x.map(function(v){ return -v; }),n).map(function(v){ return -v; }); }
  function stretch(d,n){ var c=col(d,"close"), m=sma(c,n||200); return c.map(function(v,i){ return m[i]?100*(v/m[i]-1):NaN; }); }
  /* where the value stands in everything seen before it: [share of the past below it, its 5% line, its 95% line], from 500 readings on */
  function past(x){ var s=[], o=x.map(function(v){ var r=[NaN,NaN,NaN], lo=0, hi=s.length, m; if(!num(v)) return r; while(lo<hi){ m=(lo+hi)>>1; if(s[m]<v) lo=m+1; else hi=m; } if(s.length>=500) r=[100*lo/s.length,s[Math.floor(0.05*(s.length-1))],s[Math.floor(0.95*(s.length-1))]]; s.splice(lo,0,v); return r; }); return o; }
  function smi(d,n){ n=n||10; var H=rmax(col(d,"high"),n), L=rmin(col(d,"low"),n), c=col(d,"close"), a=ema(ema(c.map(function(v,i){ return v-(H[i]+L[i])/2; }),3),3), b=ema(ema(H.map(function(v,i){ return v-L[i]; }),3),3); return a.map(function(v,i){ return b[i]>0?200*v/b[i]:NaN; }); }
  function dorsey(d){ var c=col(d,"close"), s=sd(c,10), u=ema(c.map(function(v,i){ return i&&num(s[i])?(v>c[i-1]?s[i]:0):NaN; }),14), w=ema(c.map(function(v,i){ return i&&num(s[i])?(v<=c[i-1]?s[i]:0):NaN; }),14); return u.map(function(v,i){ return v+w[i]>0?100*v/(v+w[i]):NaN; }); }
  function hv(d,n,ann){ var c=col(d,"close"); return sd(c.map(function(v,i){ return i&&c[i-1]>0&&v>0?Math.log(v/c[i-1]):NaN; }),n||20).map(function(v){ return 100*v*Math.sqrt(ann||252); }); }
  function yz(d,n,ann){ n=n||20; ann=ann||252; var O=col(d,"open"), H=col(d,"high"), L=col(d,"low"), C=col(d,"close"), o=nan(d.length), i, j, k=0.34/(1.34+(n+1)/(n-1));
    for(i=n;i<d.length;i++){ var a=0, b=0, r=0, a2=0, b2=0, ok=true;
      for(j=i-n+1;j<=i;j++){ var x=Math.log(O[j]/C[j-1]), y=Math.log(C[j]/O[j]), u=Math.log(H[j]/O[j]), w=Math.log(L[j]/O[j]); if(!num(x)||!num(y)||!num(u)||!num(w)){ ok=false; break; } a+=x; a2+=x*x; b+=y; b2+=y*y; r+=u*(u-y)+w*(w-y); }
      if(ok) o[i]=100*Math.sqrt(Math.max(0,(a2-a*a/n)/(n-1)+k*(b2-b*b/n)/(n-1)+(1-k)*r/n)*ann); }
    return o; }
  function cta(d){ var c=col(d,"close"), sp=sd(c,63), P=[[8,24],[16,48],[32,96]].map(function(p){ var a=ema(c,0,1/p[0]), b=ema(c,0,1/p[1]), y=c.map(function(v,i){ return i>=p[1]&&sp[i]>0?(a[i]-b[i])/sp[i]:NaN; }), s=sd(y,252); return y.map(function(v,i){ var z=s[i]>0?v/s[i]:NaN; return z*Math.exp(-z*z/4)/0.89; }); });
    return c.map(function(v,i){ return (P[0][i]+P[1][i]+P[2][i])/3; }); }
  /* falls = of 100 days in the weak state, how many saw a 10% fall within three months, against any day: [S&P 1996-2010, any, S&P since 2011, any, 83 markets 1996-2010, any, since 2011, any] */
  var REC=/*REC*/{xstr:[46,23,30,14,49,42,39,35],xsmi:[35,23,23,14,46,42,38,35],xrvix:[33,23,24,14,45,42,38,35],xcta:[52,23,21,14,50,42,39,35],xyz:[25,28,32,38,29,29,33,34]}/*REC*/;
  function falls(id){ var r=REC[id]; return "S&P 500: a 10% fall came within three months "+r[0]+" times in 100 in 1996-2010 (any day "+r[1]+") and "+r[2]+" since 2011 (any day "+r[3]+"). Across 83 markets: "+r[4]+" against "+r[5]+", then "+r[6]+" against "+r[7]+". "; }
  var TOOLS={
    xstr:{name:"From the 200-day",need:210,weak:function(v){ return v<0; },what:"How far the price stands from its 200-day average, in percent. The dotted lines are the 5% and 95% marks of its own past up to each day.",
      end:function(){ return "Below the average (red): "+falls("xstr")+"Held up in both halves as a warning of rough months, not of direction: after 2011 the average return from there was better than usual."; }},
    xsmi:{name:"SMI",need:30,weak:function(v){ return v<-40; },what:"Stochastic Momentum Index (William Blau): where the close sits against the middle of the last 10 bars' range, smoothed twice, from -100 to +100. The orange line is its 10-bar average.",
      end:function(){ return "Under -40 (red): "+falls("xsmi")+"Oversold here means rougher weeks ahead, not a bargain."; }},
    xrvix:{name:"Relative Volatility Index",need:40,weak:function(v){ return v<40; },what:"Relative Volatility Index (Donald Dorsey): an RSI of the swings. Over 50, the big swings come on rising days; under 50, on falling days.",
      end:function(){ return "Under 40 (red): "+falls("xrvix")+"It says how rough, not which way."; }},
    xyz:{name:"Yang-Zhang volatility",need:25,weak:null,what:"Volatility over 20 bars, in percent a year, from the night gap, the day's move and the day's range together (Yang and Zhang, 2000). The gray line uses closes alone.",
      end:function(){ var v=REC.xyz; return "As a guess for the next month's volatility it missed the S&P 500 by "+v[0]+"% in 1996-2010 (closes alone "+v[1]+"%) and "+v[2]+"% since 2011 ("+v[3]+"%). Across 83 markets "+v[4]+"% against "+v[5]+"%, then "+v[6]+"% against "+v[7]+"%: better on the index, about even on single stocks."; }},
    xcta:{name:"Trend funds' signal",need:360,weak:function(v){ return v<-0.3; },what:"What a trend-following fund would hold here: +1 is fully long, -1 fully short. Three pairs of averages (8 and 24, 16 and 48, 32 and 96 bars), each in units of its own swings; a trend that has run very far counts less (Man AHL's published recipe).",
      end:function(){ return "Under -0.3 (red): "+falls("xcta")+"Leans right, not proven since 2011. Following it up or down did not beat any other day."; }}
  };
  function tipText(id){ var T=TOOLS[id]; return T?T.what+"\n\nTested since 1996. "+T.end():""; }
  function calc(id,d,ann){ if(id==="xstr"){ var v=stretch(d), p=past(v); return {v:v,lo:p.map(function(x){ return x[1]; }),hi:p.map(function(x){ return x[2]; }),p:p[p.length-1][0]}; }
    if(id==="xsmi"){ var s=smi(d); return {v:s,s:ema(s,10)}; } if(id==="xrvix") return {v:dorsey(d)}; if(id==="xyz") return {v:yz(d,20,ann),s:hv(d,20,ann)}; if(id==="xcta") return {v:cta(d)}; return null; }
  function draw(ctx){
    var id=ctx.o.id, T=TOOLS[id], c=ctx.c; if(!T) return null;
    var d=(ctx.d||[]).filter(function(b){ return b&&b.time!=null&&num(+b.close); }), ve=ctx.head&&ctx.head.querySelector&&ctx.head.querySelector(".osc-v"), tip=tipText(id);
    if(ctx.head) ctx.head.title=tip;
    function say(t){ if(ve){ ve.textContent=t; ve.title=tip; } }
    if(d.length<T.need){ say("needs "+T.need+" bars"); return null; }
    var r=calc(id,d,ctx.ann), base=ctx.o.c||"#4fc3f7";
    function pts(a,f){ var o=[]; for(var i=0;i<d.length;i++) if(num(a[i])){ var p={time:d[i].time,value:a[i]}; if(f&&f(a[i])) p.color=RED; o.push(p); } return o; }
    function line(a,color,w,style,title,f){ var s=c.addLineSeries({color:color,lineWidth:w,lineStyle:style||0,lastValueVisible:!!title,priceLineVisible:false,crosshairMarkerVisible:!!title,title:title||""}), q=pts(a,f); s.setData(q); ctx.out.push(s); return q; }
    function level(v){ line(d.map(function(){ return v; }),GUIDE,1,2); }
    if(id==="xstr"){ level(0); line(r.lo,GUIDE,1,1); line(r.hi,GUIDE,1,1); } else if(id==="xsmi"){ level(40); level(-40); line(r.s,"#ff6d00",1); } else if(id==="xrvix"){ level(60); level(40); } else if(id==="xcta"){ level(0.3); level(0); level(-0.3); } else if(id==="xyz") line(r.s,"rgba(150,160,175,.8)",1,0,"Closes");
    var main=line(r.v,base,2,0,id==="xstr"?"Distance":T.name,T.weak), last=main.length?main[main.length-1].value:null, weak=last!=null&&T.weak&&T.weak(last), more=" · rough months more likely";
    if(last==null) say("no reading yet");
    else if(id==="xstr") say((last>=0?"+":"")+last.toFixed(1)+"%"+(num(r.p)?", above "+Math.round(r.p)+" of 100 past days":"")+(weak?more:""));
    else if(id==="xyz") say(last.toFixed(1)+"% a year, closes alone "+(num(r.s[d.length-1])?r.s[d.length-1].toFixed(1)+"%":"n/a"));
    else if(id==="xcta") say((last>=0?"+":"")+last.toFixed(2)+(last>0.3?" long":last<-0.3?" short":" flat")+(weak?more:""));
    else say(last.toFixed(1)+(weak?more:""));
    return main.map(function(p){ return {time:p.time,value:p.value}; });
  }
  /* ---- on-chain windows that went stale when CryptoQuant stopped answering in November 2026: the same measures from Coin Metrics' free
     community data (daily, credit Coin Metrics, CC BY-NC 4.0), already kept by justhodl-coinmetrics. Only measures that are the same thing. */
  function minus(a,b){ return a.map(function(v,i){ return num(v)&&num(b[i])?v-b[i]:NaN; }); }
  function over(a,b){ return a.map(function(v,i){ return num(v)&&num(b[i])&&b[i]!==0?v/b[i]:NaN; }); }
  function mean(a,n){ return sma(a,n); }
  var FREE={
    exchange_netflow:[["FlowInExNtv","FlowOutExNtv"],minus,"coins into less out of exchanges; a one-day jump is often an exchange moving its own coins"], exchange_inflow:[["FlowInExNtv"],null,"coins sent to exchanges"], exchange_outflow:[["FlowOutExNtv"],null,"coins taken from exchanges; a one-day jump is often an exchange moving its own coins"],
    exchange_reserve:[["SplyExNtv"],null,"coins held on exchanges; a jump and its return is an exchange changing addresses"], exchange_supply_ratio:[["SplyExNtv","SplyCur"],over,"share of all coins held on exchanges"], mvrv:[["CapMVRVCur"],null,"market value over what was paid"],
    nupl:[["CapMVRVCur"],function(m){ return m.map(function(v){ return v>0?1-1/v:NaN; }); },"unrealized profit as a share of value"], realized_price:[["PriceUSD","CapMVRVCur"],over,"average price paid, in dollars"],
    puell:[["IssTotUSD"],function(a){ return over(a,mean(a,365)); },"miners' new coins in dollars against their year"], stock_to_flow:[["SplyCur","IssTotNtv"],function(a,b){ return over(a,mean(b,30).map(function(v){ return v*365; })); },"all coins over a year of new ones"],
    tx_count:[["TxCnt"],null,"transactions a day"], addresses_active:[["AdrActCnt"],null,"active addresses"], fees_total:[["FeeTotNtv"],null,"fees paid, in coins"], fees_tx_mean:[["FeeTotNtv","TxCnt"],over,"average fee, in coins"],
    hashrate:[["HashRate"],null,"terahashes a second"], supply_total:[["SplyCur"],null,"coins in existence"] };
  /* the ones Coin Metrics does not give away: the same measure from another free source that the system already keeps every day, read through the data library */
  var BV="Bitview", LL="DefiLlama", CD="our crypto pages";
  var LIB={
    btc_sopr:[["bitview/sopr_24h"],null,"price at which coins were sold over what was paid",BV], btc_sopr_ratio:[["bitview/lth_sopr_24h","bitview/sth_sopr_24h"],over,"long-term holders' SOPR over short-term holders'",BV],
    btc_nvt:[["bitview/nvt"],null,"market value over a day's transfers",BV], btc_velocity:[["bitview/velocity_btc"],null,"times a coin moved in a year",BV], btc_difficulty:[["bitview/difficulty"],null,"mining difficulty",BV],
    btc_blockreward:[["bitview/coinbase"],null,"coins paid to miners in a day, with fees",BV],
    btc_ssr:[["cm/CapMrktCurUSD","defillama/stablecoins.total"],over,"Bitcoin's value over that of all stablecoins","Coin Metrics and DefiLlama"],
    btc_tokens_transferred:[["bitview/transfer_volume"],null,"coins moved in a day",BV],
    stablecoin_supply_total:[["defillama/stablecoins.total"],null,"all stablecoins, in dollars",LL], stablecoin_exchange_reserve:[["cryptodesk/exchange_stablecoins"],null,"stablecoins held on exchanges, in dollars",CD],
    btc_funding_rates:[["cryptodesk/funding_btc"],null,"what buyers pay sellers on futures, percent a year",CD], eth_funding_rates:[["cryptodesk/funding_eth"],null,"what buyers pay sellers on futures, percent a year",CD] };
  function onchainFrom(key,bank){
    var m=/^(btc|eth)_(.+)$/.exec(String(key||"")), F=LIB[key]||m&&FREE[m[2]]; if(!LIB[key]&&(!F||m[1]==="eth"&&/hashrate|puell|stock_to_flow/.test(m[2]))||!F||!bank||!bank.m) return null;
    var maps=F[0].map(function(k){ var o={}; (bank.m[k]||[]).forEach(function(r){ if(r&&r[1]!=null&&num(+r[1])) o[String(r[0]).slice(0,10)]=+r[1]; }); return o; }), days=Object.keys(maps[0]).sort(); if(days.length<30) return null;
    var cols=maps.map(function(o){ return days.map(function(d){ return num(o[d])?o[d]:NaN; }); }), v=F[1]?F[1].apply(null,cols):cols[0], out=[];
    days.forEach(function(d,i){ if(num(v[i])) out.push({time:Date.parse(d+"T00:00:00Z")/1000,value:v[i]}); });
    return out.length>30?{pts:out,what:F[2],from:F[3]||"Coin Metrics"}:null;
  }
  var banks={};
  function bank(coin){
    if(banks[coin]) return banks[coin];
    var path="data/warm/coinmetrics/a/"+coin+".json.gz", hosts=["https://justhodl-dashboard-live.s3.amazonaws.com/","/"];
    function get(i){ return fetch(hosts[i]+path).then(function(r){ if(!r.ok) throw new Error(r.status); return r.arrayBuffer(); }).then(function(b){ var u=new Uint8Array(b); if(u[0]===0x1f&&u[1]===0x8b) return new Response(new Blob([b]).stream().pipeThrough(new DecompressionStream("gzip"))).text(); return new TextDecoder().decode(u); }).then(JSON.parse).catch(function(e){ if(i+1<hosts.length) return get(i+1); throw e; }); }
    banks[coin]=get(0).catch(function(){ delete banks[coin]; return null; }); return banks[coin];
  }
  function lib(id){ if(/^cm\//.test(id)) return bank("btc").then(function(b){ return b&&b.m&&b.m[id.slice(3)]||[]; });
    return fetch("https://justhodl-data-proxy.raafouis.workers.dev/series?id="+encodeURIComponent("lib:"+id)).then(function(r){ return r.ok?r.json():null; }).then(function(j){ return j&&Array.isArray(j.obs)?j.obs:[]; }).catch(function(){ return []; }); }
  /* a promise of {pts, what, from} for a CryptoQuant key that has a free twin, null for the others */
  function onchain(key){ var m=/^(btc|eth)_(.+)$/.exec(String(key||"")); if(LIB[key]) return Promise.all(LIB[key][0].map(lib)).then(function(a){ var M={}; LIB[key][0].forEach(function(id,i){ M[id]=a[i]; }); return onchainFrom(key,{m:M}); });
    if(!m||!FREE[m[2]]) return Promise.resolve(null); return bank(m[1]).then(function(b){ return onchainFrom(key,b); }); }
  var api={version:VERSION,onchain:onchain,onchainFrom:onchainFrom,onchainKeys:Object.keys(FREE),libKeys:Object.keys(LIB),ids:Object.keys(TOOLS),tools:TOOLS,record:REC,tipText:tipText,calc:calc,draw:draw,math:{ema:ema,sma:sma,sd:sd,stretch:stretch,past:past,smi:smi,dorsey:dorsey,hv:hv,yz:yz,cta:cta}};
  if(typeof window!=="undefined") window.JHMore=api;
  if(typeof module!=="undefined"&&module.exports) module.exports=api;
})();
