/* JustHodl Chart engine v12.41 — fullscreen chart, synced verticals, pane S/R. */
(function () {
  if (window.__jhChartEngineV1239) return;
  window.__jhChartEngineV1239 = true;
  window.__jhChartEngineV1238 = true;
  window.__jhChartEngineV1237 = true;
  window.__jhChartEngineV1236 = true;
  window.__jhChartEngineV1235 = true;
  window.__jhChartEngineV1234 = true;
  window.__jhChartEngineV1233 = true;
  window.__jhChartEngineV1232 = true;
  window.__jhChartEngineV1231 = true;
  window.__jhChartEngineV1230 = true;
  window.__jhChartEngineV1229 = true;
  window.__jhChartEngineV1228 = true;
  window.__jhChartEngineV1227 = true;
  window.__jhChartEngineV1226 = true;
  window.__jhChartEngineV1225 = true;
  window.__jhChartEngineV1224 = true;
  window.__jhChartEngineV1223 = true;
  window.__jhChartEngineV1222 = true;
  window.__jhChartEngineV1221 = true;
  window.__jhChartEngineV1220 = true;
  window.__jhChartEngineV1219 = true;
  window.__jhChartEngineV1218 = true;
  window.__jhChartEngineV1217 = true;
  window.__jhChartEngineV1216 = true;
  window.__jhChartEngineV1215 = true;
  window.__jhChartEngineV1214 = true;
  window.__jhChartEngineV1213 = true;
  window.__jhChartEngineV1212 = true;
  window.__jhChartEngineV1211 = true;
  window.__jhChartEngineV1210 = true;
  window.__jhChartEngineV129 = true;
  var PROXY = "https://justhodl-data-proxy.raafouis.workers.dev";
  var LIVE = "https://justhodl.ai";
  var TFS = [["1s","1s","1m","1d"],["1m","1m","1m","5d"],["3m","3m","5m","1mo"],["5m","5m","5m","1mo"],["15m","15m","15m","3mo"],["30m","30m","30m","6mo"],["45m","45m","60m","6mo"],["1h","1h","60m","2y"],["2h","2h","60m","2y"],["4h","4h","60m","2y"],["12h","12h","60m","2y"],["1d","D","1d","max"],["2d","2D","1d","max"],["3d","3D","1d","max"],["5d","5D","1d","max"],["1w","W","1wk","max"],["2w","2W","1wk","max"],["1M","M","1mo","max"],["3M","3M","3mo","max"]];
  var CHG = [["price","Price"],["dod","DoD"],["wow","WoW"],["mom","MoM"],["qoq","QoQ"],["yoy","YoY"],["yoyd","Chg from yr ago"],["pch","% Chg"],["chg","Change"],["ytd","YTD"],["fromhigh","From High"],["fromlow","From Low"],["vsspy","vs SPX"],["_rev","Early reversal"],["accel","Momentum accel"],["vel","Velocity"],["updn","Up vs down volume"],["macdh","MACD histogram"],["rsi","RSI 14"],["stretch","Stretch (z-score)"],["vs50","vs 50-bar avg"],["vs200","vs 200-bar avg"]];
  /* 2026-12-16 Khalid: FRED-style Units and Frequency beside the ticker (jh-fred-ui.js registers them in JHChartTransforms.DEF with
     fred:true). chgLabel names any change mode, those included; fredDef returns that entry or null. */
  function fredDef(m){ var TXf=window.JHChartTransforms; return TXf&&TXf.DEF&&TXf.DEF[m]&&TXf.DEF[m].fred?TXf.DEF[m]:null; }
  function chgLabel(m){ var t=CHG.filter(function(x){return x[0]===m;})[0]; if(t) return t[1]; var fd=fredDef(m); return fd&&fd.label?fd.label:m; }
  var REVM={accel:1,vel:1,updn:1,macdh:1,rsi:1,stretch:1,vs50:1,vs200:1}, REVN={rsi:1,stretch:1,vel:1}, REVH={accel:1,vel:1,updn:1,macdh:1};
  var BARS = { dod:1, wow:5, mom:21, qoq:63, yoy:252 };
  var TABS = ["SPY","QQQ","IWM","AAPL","MSFT","NVDA","AMZN","META","TSLA","XLE","TLT","GLD"];
  var ISHARES = ["GSG","COMT","EWZS","CMDY","EWZ","LOCK","IAT","IVV","IWM","EEM","LQD","HYG","TLT","IEI"];
  var KINDS = [["candles","Candles"],["hollow","Hollow"],["bars","Bars"],["line","Line"],["area","Area"],["baseline","Baseline"],["heikin","Heikin"],["columns","Columns"],["step","Step"],["hlc","HLC"],["volcandle","Vol candles"],["renko","Renko"],["kagi","Kagi"],["linebreak","Line break"],["pnf","Point & Figure"],["range","Range"],["points","Source points"]];
  var SCALES = [["0","Linear"],["1","Log"],["2","Percent"],["3","Index"]];
  var TZS = [["UTC",0],["New York",-4],["London",1],["Tokyo",9],["Hong Kong",8]];
  var COLORS = ["#2962ff","#089981","#f23645","#ff6d00","#ab47bc","#26c6da","#e91e63","#7e57c2","#131722","#f0b429"];
  var GROUPS = [
    {id:"cur",n:"Cursors",g:"+",tools:[["cursor","+","Cursor"],["cross","✚","Crosshair"],["dot","•","Dot"],["eraser","⌫","Eraser"],["zoom","▣","Zoom"]]},
    {id:"tr",n:"Trend",g:"/",tools:[["trend","/","Trend Alt+T"],["ray","↗","Ray"],["infoline","ℹ","Info line"],["extended","↔","Extended"],["hline","—","Horiz Alt+H"],["hray","→","Horiz ray"],["vline","|","Vert Alt+V"],["crossline","+","Cross line"],["angle","∠","Trend angle"]]},
    {id:"ch",n:"Channels",g:"//",tools:[["channel","//","Parallel"],["disjoint","⫽","Disjoint"],["flattop","⊏","Flat top/bottom"],["regtrend","R","Regression trend"]]},
    {id:"fk",n:"Pitchfork",g:"Ψ",tools:[["pitchfork","Ψ","Andrews"],["schiff","⋔","Schiff"]]},
    {id:"fib",n:"Fib / Gann",g:"Fib",tools:[["fib","Fib","Retracement Alt+F"],["fibext","Ext","Extension"],["fibfan","Fan","Fan"],["fibtz","TZ","Time zones"],["fibarc","Arc","Arcs"],["fibch","Ch","Channel"],["gannfan","G","Gann fan"],["gannbox","□","Gann box"]]},
    {id:"geo",n:"Shapes",g:"▢",tools:[["rect","▢","Rect"],["rrect","▭","Rotated rect"],["ellipse","◯","Ellipse"],["circle","○","Circle"],["triangle","△","Triangle"],["polyline","⌇","Polyline"],["arc","⌒","Arc"],["rtop","◠","Rounding top"],["rbot","◡","Rounding bottom"],["resz","▤","Resistance area"],["supz","▥","Support area"]]},
    {id:"ann",n:"Annotate",g:"T",tools:[["text","T","Text"],["callout","💬","Callout"],["pricelbl","P","Price label"],["note","N","Note"],["flag","⚑","Flag"],["arrow","→","Arrow"],["arrowmark","➤","Arrow marker"],["sticker","☺","Smile sticker"]]},
    {id:"ms",n:"Measure",g:"Δ",tools:[["measure","Δ","Measure"],["prange","↕","Price range"],["drange","↔","Date range"],["dprange","⇲","Date and price range"],["longpos","L","Long position"],["shortpos","S","Short position"],["frvp","VP","Fixed range volume profile"]]},
    {id:"br",n:"Brush",g:"~",tools:[["brush","~","Brush"],["highlight","H","Highlighter"]]},
    {id:"pt",n:"Patterns",g:"X",tools:[["xabcd","X","XABCD"],["hs","HS","Head & Shoulders"],["elliott","E","Elliott impulse"],["gartley","Gart","Gartley"],["abcd","AB","ABCD"]]},
    {id:"ex",n:"Extras",g:"★",tools:[["avwap","VW","Anchored VWAP"],["cyclic","⊙","Cyclic lines"],["path","~","Path"],["curve","∽","Curve"],["buy","B","Buy"],["sell","S","Sell"],["fibwedge","W","Fib wedge"]]}
  ];
  var INDS = [
    {id:"sma9",n:"SMA 9",c:"#26c6da",on:0,k:"sma",p:9,cat:"MA"},
    {id:"sma20",n:"SMA 20",c:"#26c6da",on:0,k:"sma",p:20,cat:"MA"},
    {id:"sma50",n:"SMA 50",c:"#2962ff",on:0,k:"sma",p:50,cat:"MA"},
    {id:"sma100",n:"SMA 100",c:"#7e57c2",on:0,k:"sma",p:100,cat:"MA"},
    {id:"sma200",n:"SMA 200",c:"#ff6d00",on:0,k:"sma",p:200,cat:"MA"},
    {id:"sma250",n:"SMA 250",c:"#e91e63",on:0,k:"sma",p:250,cat:"MA"},
    {id:"ema9",n:"EMA 9",c:"#26a69a",on:0,k:"ema",p:9,cat:"MA"},
    {id:"ema21",n:"EMA 21",c:"#42a5f5",on:0,k:"ema",p:21,cat:"MA"},
    {id:"ema50",n:"EMA 50",c:"#5c6bc0",on:0,k:"ema",p:50,cat:"MA"},
    {id:"ema200",n:"EMA 200",c:"#8d6e63",on:0,k:"ema",p:200,cat:"MA"},
    {id:"ema250",n:"EMA 250",c:"#089981",on:0,k:"ema",p:250,cat:"MA"},
    {id:"wma20",n:"WMA 20",c:"#78909c",on:0,k:"wma",p:20,cat:"MA"},
    {id:"hull20",n:"Hull 20",c:"#00897b",on:0,k:"hull",p:20,cat:"MA"},
    {id:"vwma20",n:"VWMA 20",c:"#42a5f5",on:0,k:"vwma",p:20,cat:"MA"},
    {id:"vwap",n:"VWAP (day or year)",c:"#ab47bc",on:0,k:"vwap",cat:"Volume"},
    {id:"bb",n:"Bollinger Bands",c:"#2962ff",c2:"#26c6da",on:0,k:"bb",p:20,mult:2,cat:"Channel"},
    {id:"kalm",n:"Kalman trend line",c:"#00e5ff",on:0,k:"kalm",cat:"Quant",w:2},
    {id:"kc",n:"Keltner 20",c:"#5c6bc0",on:0,k:"kc",cat:"Channel"},
    {id:"dc",n:"Donchian 20",c:"#00897b",on:0,k:"dc",cat:"Channel"},
    {id:"env",n:"Envelopes 20",c:"#ff7043",on:0,k:"env",cat:"Channel"},
    {id:"st",n:"Supertrend",c:"#26a69a",on:0,k:"st",cat:"Trend"},
    {id:"sar",n:"Parabolic SAR",c:"#ef6c00",on:0,k:"sar",cat:"Trend"},
    {id:"ich",n:"Ichimoku",c:"#5c6bc0",on:0,k:"ich",cat:"Trend"},
    {id:"piv",n:"Pivots (classic)",c:"#546e7a",on:0,k:"piv",cat:"Levels"},
    {id:"allig",n:"Alligator",c:"#43a047",on:0,k:"allig",cat:"Trend"},
    {id:"zz",n:"ZigZag 5%",c:"#6d4c41",on:0,k:"zz",cat:"Trend"},
    {id:"linreg",n:"LinReg 20",c:"#3949ab",on:0,k:"linreg",p:20,cat:"Trend"},
    {id:"pc",n:"Prev close",c:"#787b86",on:0,k:"pc",cat:"Levels"},
    {id:"dema20",n:"DEMA 20",c:"#00838f",on:0,k:"dema",p:20,cat:"MA"},
    {id:"tema20",n:"TEMA 20",c:"#6a1b9a",on:0,k:"tema",p:20,cat:"MA"},
    {id:"t3",n:"T3 8",c:"#ef6c00",on:0,k:"t3",p:8,cat:"MA"},
    {id:"mcg",n:"McGinley 14",c:"#2e7d32",on:0,k:"mcg",p:14,cat:"MA"},
    {id:"avwap",n:"Session VWAP",c:"#6a1b9a",on:0,k:"svwap",cat:"Volume"},
    {id:"frac",n:"Fractals",c:"#455a64",on:0,k:"frac",cat:"Trend"},
    {id:"sqz",n:"Squeeze",c:"#c62828",on:0,k:"sqz",cat:"Volatility"},
    {id:"pat",n:"Candle patterns",c:"#37474f",on:0,k:"pat",cat:"Patterns"},
    {id:"ce",n:"Chandelier 22",c:"#00897b",on:0,k:"ce",cat:"Trend"},
    {id:"vwapb",n:"VWAP bands 2σ",c:"#6a1b9a",on:0,k:"vwapb",cat:"Volume"},
    {id:"cam",n:"Camarilla pivots",c:"#5d4037",on:0,k:"cam",cat:"Levels"},
    {id:"kama",n:"Kaufman AMA 10",c:"#00838f",on:0,k:"kama",p:10,cat:"MA"},
    {id:"wilder",n:"Wilder MA 14",c:"#6a1b9a",on:0,k:"wilder",p:14,cat:"MA"},
    {id:"avgdev",n:"Avg & Deviation",c:"#2962ff",on:0,k:"avgdev",p:20,mult:2,cat:"Stats"},
    {id:"seb",n:"Std Error Bands",c:"#5c6bc0",on:0,k:"seb",p:20,mult:2,cat:"Channel"},
    {id:"atrb",n:"ATR Bands",c:"#00897b",on:0,k:"atrb",p:20,mult:2,cat:"Channel"},
    {id:"ribbon",n:"EMA Ribbon",c:"#26c6da",on:0,k:"ribbon",cat:"MA"},
    {id:"gmma",n:"GMMA",c:"#ff6d00",on:0,k:"gmma",cat:"MA"},
    {id:"twapov",n:"TWAP",c:"#ab47bc",on:0,k:"twap",cat:"Volume"},
    {id:"fibpiv",n:"Fib Pivots",c:"#7e57c2",on:0,k:"fibpiv",cat:"Levels"},
    {id:"woodie",n:"Woodie Pivots",c:"#8d6e63",on:0,k:"woodie",cat:"Levels"},
    {id:"demark",n:"DeMark Pivots",c:"#546e7a",on:0,k:"demark",cat:"Levels"},
    {id:"gdx",n:"Golden / Death Cross",c:"#f0b429",on:0,k:"gdx",cat:"Trend"},
    {id:"hilo52",n:"52-week High/Low",c:"#787b86",on:0,k:"hilo52",cat:"Levels"},
    {id:"fibauto",n:"Auto Fibonacci",c:"#e91e63",on:0,k:"fibauto",p:252,cat:"Levels"},
    {id:"livermore",n:"Livermore pivots",c:"#2962ff",on:0,k:"livermore",cat:"Tape"},
    {id:"wyckoff",n:"Wyckoff phases",c:"#ab47bc",on:0,k:"wyckoff",cat:"Tape"},
    {id:"accum",n:"Accumulation",c:"#089981",on:0,k:"accum",cat:"Tape"},
    {id:"distrib",n:"Distribution",c:"#f23645",on:0,k:"distrib",cat:"Tape"},
    {id:"vsa",n:"VSA Tape",c:"#ff9800",on:0,k:"vsa",cat:"Tape"},
    {id:"voltape",n:"Volume Tape",c:"#f0b429",on:0,k:"voltape",cat:"Volume"},
    {id:"keylv",n:"Key Levels",c:"#787b86",on:0,k:"keylv",cat:"Levels"},
    {id:"gaps",n:"Unfilled Gaps",c:"#26c6da",on:0,k:"gaps",cat:"Levels"},
    {id:"pvwap",n:"Period VWAP",c:"#f0b429",on:0,k:"pvwap",cat:"Volume"},
    {id:"athln",n:"All-Time High",c:"#f0b429",on:0,k:"athln",cat:"Levels"},
    {id:"htfma",n:"Weekly SMA 10/40",c:"#2962ff",c2:"#ff6d00",on:0,k:"htfma",cat:"MA"},
    {id:"struct",n:"Market Structure",c:"#d1d4dc",on:0,k:"struct",cat:"Trend"},
    {id:"rsidiv",n:"Divergence",c:"#f0b429",on:0,k:"rsidiv",cat:"Momentum"},
    {id:"svwaps",n:"Swing VWAP",c:"#26c6da",on:0,k:"svwaps",cat:"Volume"},
    {id:"earn",n:"Earnings / Events",c:"#ab47bc",on:0,k:"earn",cat:"Events"},
    {id:"news",n:"News (CN)",c:"#2962ff",on:0,k:"news",cat:"Events"},
    {id:"dvd",n:"Dividends (DVD)",c:"#089981",on:0,k:"dvd",cat:"Events"},
    {id:"split",n:"Splits (CACS)",c:"#ff6d00",on:0,k:"split",cat:"Events"},
    {id:"sess",n:"RTH session (GIP)",c:"#2962ff",on:0,k:"sess",cat:"Events"},
    {id:"pats",n:"Chart Patterns",c:"#26c6da",on:0,k:"pats",cat:"Patterns"},
    {id:"sdmd",n:"Supply & Demand",c:"#089981",on:0,k:"sdmd",cat:"Patterns"},
    {id:"sr",n:"Support & Resistance",c:"#f23645",on:0,k:"sr",cat:"Levels"},
    {id:"resarea",n:"Resistance area",c:"#ff1744",on:0,k:"area",cat:"Levels"},
    {id:"suparea",n:"Support area",c:"#39ff14",on:0,k:"area",cat:"Levels"},
    {id:"sweep",n:"Liquidity Sweep",c:"#ff6d00",on:0,k:"sweep",cat:"SMC"},
    {id:"oblock",n:"Order Blocks",c:"#7e57c2",on:0,k:"oblock",cat:"SMC"},
    {id:"hvn",n:"HVN / LVN",c:"#f0b429",on:0,k:"hvn",cat:"Volume"},
    {id:"fvg",n:"Fair Value Gaps",c:"#26c6da",on:0,k:"fvg",cat:"SMC"},
    {id:"eqh",n:"Equal Highs / Lows",c:"#f0b429",on:0,k:"eqh",cat:"SMC"},
    {id:"or15",n:"Opening Range 15/30",c:"#2962ff",on:0,k:"or",cat:"Session"},
    {id:"ib",n:"Initial Balance",c:"#7e57c2",on:0,k:"ib",cat:"Session"},
    {id:"onhl",n:"Overnight H/L",c:"#ff6d00",on:0,k:"onhl",cat:"Session"},
    {id:"adr",n:"ADR 20 range",c:"#089981",on:0,k:"adr",cat:"Levels"},
    {id:"lrch",n:"LinReg Channel 2σ",c:"#3949ab",on:0,k:"lrch",p:100,cat:"Channel"},
    {id:"xrng",n:"Expected range (vol cone)",c:"#ffb300",on:0,k:"xrng",cat:"Channel"},
    {id:"anrt",n:"Analyst price target",c:"#00e5ff",on:0,k:"anrt",cat:"Levels"},
    {id:"eavwap",n:"AVWAP from earnings",c:"#ab47bc",on:0,k:"eavwap",cat:"Volume"},
    {id:"gsess",n:"Asia / London / NY",c:"#2962ff",on:0,k:"gsess",cat:"Session"},
    {id:"sep",n:"Session separators",c:"#787b86",on:0,k:"sep",cat:"Session"},
    {id:"ins",n:"Insider clusters",c:"#089981",on:0,k:"ins",cat:"Events"},
    {id:"buyb",n:"Buybacks",c:"#2962ff",on:0,k:"buyb",cat:"Events"},
    /* 2026-12-16 Top / Bottom / Trend reversal studies (jh-chart-turns.js, each tested since 1996; the menus show the record) */
    {id:"tftd",n:"Follow-through day",c:"#39ff14",on:0,k:"turn",cat:"Reversal"},
    {id:"twrsi",n:"Weekly RSI washout",c:"#39ff14",on:0,k:"turn",cat:"Reversal"},
    {id:"tvixs",n:"VIX spike reversal",c:"#39ff14",on:0,k:"turn",cat:"Reversal"},
    {id:"tvixt",n:"VIX term structure flip",c:"#39ff14",on:0,k:"turn",cat:"Reversal"},
    {id:"tcredb",n:"Credit relief",c:"#39ff14",on:0,k:"turn",cat:"Reversal"},
    {id:"tcredt",n:"Credit warning",c:"#ff1744",on:0,k:"turn",cat:"Reversal"},
    {id:"tewd",n:"Equal-weight breadth divergence",c:"#ff1744",on:0,k:"turn",cat:"Reversal"},
    {id:"tfaber",n:"10-month trend switch",c:"#ffd600",on:0,k:"turn",cat:"Reversal"},
    {id:"troct",n:"ROC trend switch",c:"#ffd600",on:0,k:"turn",cat:"Reversal"},
    {id:"erev",n:"Early reversal radar",c:"#f0b429",on:0,k:"erev",cat:"Reversal"},
    {id:"tdseq",n:"TD Sequential 9 / 13",c:"#f0b429",on:0,k:"tdseq",cat:"Reversal"},
    {id:"choch",n:"Change of character",c:"#26c6da",on:0,k:"choch",cat:"Reversal"},
    {id:"tdcombo",n:"TD Combo 13",c:"#f0b429",on:0,k:"tdcombo",cat:"Reversal"},
    {id:"tdst",n:"TD Lines (TDST)",c:"#f0b429",on:0,k:"tdst",cat:"Reversal"}
  ];
  var OSC = [
    {id:"rsi",n:"RSI 14",on:0,cat:"Momentum",p:14,ob:70,os:30,c:"#f0b429"},
    {id:"stoch",n:"Stochastic 14,3",on:0,cat:"Momentum"},
    {id:"stochrsi",n:"Stoch RSI",on:0,cat:"Momentum"},
    {id:"macd",n:"MACD 12,26,9",on:0,cat:"Momentum",p:12,p2:26,p3:9,c:"#2962ff",c2:"#ff6d00"},
    {id:"cci",n:"CCI 20",on:0,cat:"Momentum"},
    {id:"willr",n:"Williams %R",on:0,cat:"Momentum"},
    {id:"mfi",n:"MFI 14",on:0,cat:"Volume"},
    {id:"obv",n:"OBV",on:0,cat:"Volume"},
    {id:"ad",n:"A/D",on:0,cat:"Volume"},
    {id:"cmf",n:"CMF 20",on:0,cat:"Volume"},
    {id:"atr",n:"ATR 14",on:0,cat:"Volatility"},
    {id:"adx",n:"DMI / ADX 14",on:0,cat:"Trend",p:14},
    {id:"ao",n:"Awesome Osc",on:0,cat:"Momentum"},
    {id:"mom",n:"Momentum 10",on:0,cat:"Momentum"},
    {id:"roc",n:"ROC 12",on:0,cat:"Momentum"},
    {id:"aroon",n:"Aroon 25",on:0,cat:"Trend"},
    {id:"uo",n:"Ultimate Osc",on:0,cat:"Momentum"},
    {id:"trix",n:"TRIX 15",on:0,cat:"Momentum"},
    {id:"chaikin",n:"Chaikin Osc",on:0,cat:"Volume"},
    {id:"force",n:"Force Index",on:0,cat:"Volume"},
    {id:"ppo",n:"PPO",on:0,cat:"Momentum"},
    {id:"tsi",n:"TSI",on:0,cat:"Momentum"},
    {id:"dpo",n:"DPO 20",on:0,cat:"Momentum"},
    {id:"vortex",n:"Vortex 14",on:0,cat:"Trend"},
    {id:"eld",n:"Elder Ray",on:0,cat:"Trend"},
    {id:"kst",n:"Know Sure Thing",on:0,cat:"Momentum"},
    {id:"fisher",n:"Fisher 10",on:0,cat:"Momentum"},
    {id:"rvi",n:"RVI 10",on:0,cat:"Momentum"},
    {id:"cmo",n:"CMO 14",on:0,cat:"Momentum"},
    {id:"mass",n:"Mass Index",on:0,cat:"Volatility"},
    {id:"copp",n:"Coppock (bars)",on:0,cat:"Momentum"},
    {id:"cvd",n:"CVD (est.)",on:0,cat:"Volume"},
    {id:"rvol",n:"RVOL 20",on:0,cat:"Volume",p:20,c:"#2962ff"},
    {id:"voldd",n:"Relative Volume",on:0,cat:"Volume",p:50,mult:2,c:"#787b86",c2:"#2962ff",c3:"#ff6d00"},
    {id:"pspread",n:"Price Spread",on:0,cat:"Volatility",p:20,mult:1.5,c:"#2962ff",c2:"#ff6d00",c3:"#26c6da"},
    {id:"relvol",n:"Relative Volatility",on:0,cat:"Volatility",p:20,c:"#ff6d00"},
    {id:"bbw",n:"BB Width",on:0,cat:"Volatility",p:20,mult:2},
    {id:"bbsqz",n:"BB Squeeze",on:0,cat:"Volatility",p:20,mult:2},
    {id:"bbp",n:"Bollinger %B",on:0,cat:"Volatility",p:20,mult:2,ob:80,os:20},
    {id:"hv",n:"Hist Vol 20",on:0,cat:"Volatility",p:20},
    {id:"zscore",n:"Z-Score 20",on:0,cat:"Stats",p:20},
    {id:"beta",n:"Beta vs SPY",on:0,cat:"Stats",p:60},
    {id:"rsline",n:"RS line vs SPY (rollover)",on:0,cat:"Stats",p:63},
    {id:"rsl",n:"RS Line",on:0,cat:"Stats",p:63},
    {id:"corrspy",n:"Corr vs SPY",on:0,cat:"Stats",p:60},
    {id:"volosc",n:"Volume Osc 5,20",on:0,cat:"Volume",p:5,p2:20},
    {id:"eom",n:"Ease of Movement",on:0,cat:"Volume",p:14},
    {id:"chv",n:"Chaikin Vol",on:0,cat:"Volatility",p:10},
    {id:"ulcer",n:"Ulcer Index",on:0,cat:"Volatility",p:14},
    {id:"natr",n:"ATR %",on:0,cat:"Volatility",p:14},
    {id:"ac",n:"Accelerator",on:0,cat:"Momentum"},
    {id:"bop",n:"Balance of Power",on:0,cat:"Momentum"},
    {id:"dem",n:"DeMarker 14",on:0,cat:"Momentum",p:14,ob:70,os:30},
    {id:"ddown",n:"Drawdown",on:0,cat:"Risk"},
    {id:"alpha",n:"Alpha vs SPY",on:0,cat:"Stats",p:60},
    {id:"rngpos",n:"Range Position",on:0,cat:"Stats",p:252,ob:80,os:20},
    {id:"htrsi",n:"Weekly RSI",on:0,cat:"Momentum",p:14,ob:70,os:30,c:"#2962ff"},
    {id:"etfflow",n:"ETF Flow $",on:0,cat:"Flow",c:"#2962ff"},
    {id:"tra",n:"Total return with dividends (100)",on:0,cat:"Stats",c:"#f0b429"},
    {id:"gseas",n:"This year against the usual year",on:0,cat:"Stats",c:"#26c6da"},
    {id:"ratio",n:"Ratio vs SPY",on:0,cat:"Stats",c:"#2962ff"},
    {id:"adrpct",n:"ADR used %",on:0,cat:"Volatility",p:20,ob:100,os:50,c:"#089981"},
    {id:"erevs",n:"Reversal score",on:0,cat:"Reversal",ob:3,c:"#f0b429"},
    {id:"wvf",n:"Williams VIX Fix (bottoms)",on:0,cat:"Reversal",p:22,c:"#26c6da"},
    {id:"velo",n:"Velocity (candle size × volume)",on:0,cat:"Reversal",p:20,c:"#ff9800"},
    {id:"tdrei",n:"TD REI 5",on:0,cat:"Reversal",p:5,ob:40,os:-40,c:"#f0b429"},
    {id:"mao",n:"MA Oscillator 10,30",on:0,cat:"Trend",p:10,p2:30,c:"#2962ff"},
    {id:"vhf",n:"Vertical Horizontal Filter 28",on:0,cat:"Trend",p:28,c:"#26a69a"},
    {id:"chop",n:"Choppiness 14",on:0,cat:"Trend",p:14,c:"#ab47bc"},
    /* 2026-12-18 core six (jh-chart-six.js): Run, Volatility, Choppiness, Spread, Price vs effort, Trend */
    {id:"xrun",n:"Run",on:0,cat:"Core six",k:"six",p:50,c:"#26a69a"},
    {id:"xvol",n:"Volatility",on:0,cat:"Core six",k:"six",p:20,c:"#f0b429"},
    {id:"xchop",n:"Choppiness",on:0,cat:"Core six",k:"six",p:14,c:"#ab47bc"},
    {id:"xspr",n:"Spread",on:0,cat:"Core six",k:"six",p:20,c:"#7890c8"},
    {id:"xpve",n:"Price vs effort",on:0,cat:"Core six",k:"six",p:20,c:"#f0b429"},
    {id:"xtrend",n:"Trend",on:0,cat:"Core six",k:"six",c:"#26a69a"},
    /* 2026-12-18 beta vs leaders (jh-chart-betalead.js): high-beta stocks running while the S&P 500 goes sideways; market reading */
    {id:"xbeta",n:"Beta vs leaders",on:0,cat:"Core six",k:"blead",c:"#4fc3f7"},
    /* 2026-12-18 YoY turn forecast (jh-chart-yoyturn.js): YoY by phase + forecast 3 and 6 months ahead, from the chart's own bars */
    {id:"xyoy",n:"YoY turn forecast",on:0,cat:"Core six",k:"yoyf",c:"#26a69a"},
    {id:"stdev",n:"Std Deviation 20",on:0,cat:"Volatility",p:20,c:"#ff6d00"},
    /* 2026-12-19 quant tools (jh-chart-quant.js): eight hedge fund tools tested since 1996; Kalman is the kalm overlay */
    {id:"xmom",n:"12-1 momentum",on:0,cat:"Quant",k:"quant",c:"#26a69a"},
    {id:"xmomy",n:"12-1 momentum, change on a year",on:0,cat:"Quant",k:"quant",c:"#26a69a"},
    {id:"xvoly",n:"Volume, change on a year",on:0,cat:"Quant",k:"quant",c:"#26a69a"},
    {id:"xspry",n:"Price spread (and its change on a year)",on:0,cat:"Quant",k:"quant",c:"#7890c8"},
    {id:"xvt",n:"Vol target size",on:0,cat:"Quant",k:"quant",c:"#42a5f5"},
    {id:"xgarch",n:"GARCH volatility",on:0,cat:"Quant",k:"quant",c:"#ffb300"},
    {id:"xreg",n:"Market regime (HMM)",on:0,cat:"Quant",k:"quant",c:"#26a69a"},
    {id:"xhurst",n:"Hurst exponent",on:0,cat:"Quant",k:"quant",c:"#9598a1"},
    {id:"xcarry",n:"Carry",on:0,cat:"Quant",k:"quant",c:"#00e5ff"},
    {id:"xcvar",n:"CVaR (expected shortfall)",on:0,cat:"Quant",k:"quant",c:"#ef5350"},
    /* 2026-12-19 quant tools, second batch (jh-chart-quant.js 1.1.0): six more, tested since 1996 */
    {id:"xvrp",n:"Volatility risk premium",on:0,cat:"Quant",k:"quant",c:"#26a69a"},
    {id:"xcorr",n:"Correlation & crash link",on:0,cat:"Quant",k:"quant",c:"#00e5ff"},
    {id:"xcusum",n:"Trend breaks (CUSUM)",on:0,cat:"Quant",k:"quant",c:"#ef5350"},
    {id:"xcred",n:"Credit spread trend",on:0,cat:"Quant",k:"quant",c:"#ef5350"},
    {id:"xpain",n:"Drawdown & Ulcer",on:0,cat:"Quant",k:"quant",c:"#ffb300"},
    {id:"xfrag",n:"Fragility (absorption, turbulence)",on:0,cat:"Quant",k:"quant",c:"#ab47bc"},
    /* 2026-12-19 picking models (jh-chart-quant.js 1.2.0): an S&P 500 stock's ranks on the tested hedge fund picking models */
    {id:"xpick",n:"Picking models (S&P 500 ranks)",on:0,cat:"Quant",k:"quant",c:"#22c55e"},
    /* 2026-12-19 third batch (jh-chart-quant.js 1.3.0): six timing tools hedge funds and institutions watch, tested since 1996 */
    {id:"xcal",n:"Calendar effects (turn of month, FOMC)",on:0,cat:"Quant",k:"quant",c:"#26a69a"},
    {id:"xvts",n:"VIX term structure",on:0,cat:"Quant",k:"quant",c:"#00e5ff"},
    {id:"xskew",n:"SKEW (priced crash risk)",on:0,cat:"Quant",k:"quant",c:"#ab47bc"},
    {id:"xrai",n:"Risk appetite (risk-on / off)",on:0,cat:"Quant",k:"quant",c:"#26a69a"},
    {id:"xval",n:"CAPE valuation",on:0,cat:"Quant",k:"quant",c:"#ffb300"},
    {id:"xliq",n:"Fed net liquidity",on:0,cat:"Quant",k:"quant",c:"#ffb300"},
    /* 2026-12-19 combined score (jh-chart-quant.js 1.4.0): every tested tool blended into one 0-100 read per market */
    {id:"xscore",n:"Combined score (tested tools blended)",on:0,cat:"Quant",k:"quant",c:"#00e5ff"},
    /* 2026-12-19 S&P 500 earnings growth desk (jh-chart-quant.js 1.6.0): earnings breadth and the dollar index against earnings */
    {id:"xeps",n:"S&P 500 earnings breadth and growth",on:0,cat:"Quant",k:"quant",c:"#ffb300"},
    {id:"xdxy",n:"Dollar index vs S&P 500 earnings",on:0,cat:"Quant",k:"quant",c:"#42a5f5"},
    /* 2026-12-20 market regime verdict (jh-chart-quant.js 1.8.0): one call from every engine, risk score with inflation and growth */
    {id:"xrgm",n:"Market regime verdict (every engine)",on:0,cat:"Quant",k:"quant",c:"#f97316"},
    /* 2026-12-28 trend reversal tools (jh-chart-revx.js, loaded on first use): tested since 1996, Connors RSI holds an edge, the rest are reference */
    {id:"xcrsi",n:"Connors RSI (washouts)",on:0,cat:"Reversal",k:"revx",c:"#26a69a"},
    {id:"xwt",n:"WaveTrend",on:0,cat:"Reversal",k:"revx",c:"#4fc3f7"},
    {id:"xstc",n:"Schaff Trend Cycle",on:0,cat:"Reversal",k:"revx",c:"#ab47bc"},
    {id:"xspk",n:"Special K (Pring)",on:0,cat:"Reversal",k:"revx",c:"#ffb300"},
    {id:"xelder",n:"Elder Impulse",on:0,cat:"Reversal",k:"revx",c:"#26a69a"},
    {id:"xqqe",n:"QQE",on:0,cat:"Reversal",k:"revx",c:"#42a5f5"},
    {id:"xlag",n:"Laguerre RSI",on:0,cat:"Reversal",k:"revx",c:"#ff7043"},
    /* 2026-12-28 S&P 500 market breadth since 1998 (jh-chart-breadth.js, loaded on first use): members of each day, from the Sharadar history */
    /* 2027-01-01 indicator review: five that held up in both halves since 1996 for volatility or for falls (jh-chart-more.js, loaded on first use) */
    {id:"xstr",n:"Distance from the 200-day, with its own past",on:0,cat:"Risk",k:"more",c:"#4fc3f7"},
    {id:"xsmi",n:"Stochastic Momentum Index (SMI)",on:0,cat:"Momentum",k:"more",c:"#ab47bc"},
    {id:"xrvix",n:"Relative Volatility Index (Dorsey)",on:0,cat:"Volatility",k:"more",c:"#26c6da"},
    {id:"xyz",n:"Yang-Zhang volatility (nights, days, ranges)",on:0,cat:"Volatility",k:"more",c:"#ffb300"},
    {id:"xcta",n:"Trend funds' signal (CTA)",on:0,cat:"Trend",k:"more",c:"#26a69a"},
    /* 2027-01-02 percent-change tools like Copp and trend reversal tools the chart lacked (jh-chart-turnx.js, loaded on first use); 13 tried since 1996, none beat chance after its turns, kept as reference */
    {id:"xpmo",n:"PMO (DecisionPoint)",on:0,cat:"Momentum",k:"turnx",c:"#4fc3f7"},
    {id:"xrocs",n:"ROC set (1, 3, 6, 12 months)",on:0,cat:"Momentum",k:"turnx",c:"#ffb300"},
    {id:"xsroc",n:"Smoothed ROC (Schutzman)",on:0,cat:"Momentum",k:"turnx",c:"#26a69a"},
    {id:"xram",n:"Risk-adjusted momentum (6 months)",on:0,cat:"Momentum",k:"turnx",c:"#ab47bc"},
    {id:"xrmi",n:"RMI (Altman)",on:0,cat:"Momentum",k:"turnx",c:"#ff7043"},
    {id:"xha",n:"Heikin Ashi turns",on:0,cat:"Reversal",k:"turnx",c:"#26a69a"},
    {id:"xrenko",n:"Renko turns",on:0,cat:"Reversal",k:"turnx",c:"#4fc3f7"},
    {id:"xmasl",n:"200-day slope turns",on:0,cat:"Reversal",k:"turnx",c:"#ffb300"},
    {id:"xfail",n:"Failed breakouts",on:0,cat:"Reversal",k:"turnx",c:"#ef5350"},
    {id:"xtline",n:"Trendline breaks",on:0,cat:"Reversal",k:"turnx",c:"#42a5f5"},
    {id:"xitl",n:"Ehlers instantaneous trendline",on:0,cat:"Reversal",k:"turnx",c:"#ab47bc"},
    {id:"xroof",n:"Ehlers roofing filter",on:0,cat:"Reversal",k:"turnx",c:"#26c6da"},
    {id:"xadxpk",n:"ADX peak (trend tiring)",on:0,cat:"Reversal",k:"turnx",c:"#ff7043"},
    {id:"xbmco",n:"McClellan oscillator (S&P 500 breadth)",on:0,cat:"Breadth",k:"brd",c:"#26a69a"},
    {id:"xbp200",n:"% of S&P 500 above 200-day",on:0,cat:"Breadth",k:"brd",c:"#4fc3f7"},
    {id:"xbp50",n:"% of S&P 500 above 50-day",on:0,cat:"Breadth",k:"brd",c:"#ab47bc"},
    {id:"xbnhl",n:"New highs minus new lows (S&P 500)",on:0,cat:"Breadth",k:"brd",c:"#26a69a"},
    {id:"xbadl",n:"Advance-decline line (S&P 500)",on:0,cat:"Breadth",k:"brd",c:"#42a5f5"},
    {id:"xbtrin",n:"Arms index TRIN (S&P 500)",on:0,cat:"Breadth",k:"brd",c:"#ff7043"},
    {id:"xbzbt",n:"Zweig breadth thrust gauge",on:0,cat:"Breadth",k:"brd",c:"#ffb300"},
    /* 2026-12-30 the S&P 500 drop box (jh-chart-spx.js): profits, valuation, how many stocks, price, credit, financial conditions, Treasury fails, plumbing, risk */
    {id:"spni",n:"S&P 500 total profits, all companies",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"speps",n:"S&P 500 earnings per share",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"sprvt",n:"S&P 500 total sales, all companies",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spnm",n:"S&P 500 net profit margin",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spom",n:"S&P 500 operating margin",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spgm",n:"S&P 500 gross margin",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"sproe",n:"S&P 500 return on equity",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"sprec",n:"S&P 500 companies with record profits",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"sploss",n:"S&P 500 companies losing money",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"sptop",n:"S&P 500 ten biggest earners' share of profits",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spfcf",n:"S&P 500 total free cash flow",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spbb",n:"S&P 500 buybacks and dividends",on:0,cat:"S&P 500",k:"spxb",c:"#42a5f5"},
    {id:"spcapx",n:"S&P 500 investment in plants and equipment",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spnd",n:"S&P 500 net debt against yearly earnings",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spic",n:"S&P 500 interest cover",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spcape",n:"S&P 500 Shiller P/E (CAPE)",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spps",n:"S&P 500 price to sales (P/S)",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"sppb",n:"S&P 500 price to book (P/B)",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spev",n:"S&P 500 company value to EBITDA",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"sppf",n:"S&P 500 price to free cash flow",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spmed",n:"S&P 500 P/E of the middle company",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spdy",n:"S&P 500 dividend yield",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spby",n:"S&P 500 buyback plus dividend yield",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spbuf",n:"US stocks against the economy (Buffett)",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spq",n:"Market value against assets (Tobin's Q)",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spab",n:"S&P 500 stocks above and below their 200-day average",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spab5",n:"S&P 500 stocks above and below their 50-day average",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spath",n:"S&P 500 stocks at an all-time high",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spatl",n:"S&P 500 stocks at an all-time low",on:0,cat:"S&P 500",k:"spxb",c:"#ef5350"},
    {id:"spnear",n:"S&P 500 stocks within 5% of their all-time high",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spbear",n:"S&P 500 stocks down 20% or more",on:0,cat:"S&P 500",k:"spxb",c:"#ef5350"},
    {id:"spfall",n:"S&P 500 fall of the middle stock from its high",on:0,cat:"S&P 500",k:"spxb",c:"#42a5f5"},
    {id:"spup",n:"S&P 500 stocks higher than a year ago",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spgc",n:"S&P 500 stocks in an uptrend (50-day over 200-day)",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spus",n:"All US stocks above their 200-day average",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spush",n:"All US stocks: 52-week highs and lows",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spbeat",n:"S&P 500 companies beating forecasts",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"sprev",n:"S&P 500 sales breadth: growing minus falling",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spsec",n:"S&P 500 sectors with growing earnings",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spmar",n:"Profits of all US companies, % of GDP",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"sperp",n:"S&P 500 earnings yield minus the 10-year",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"sppe",n:"S&P 500 price to earnings (P/E)",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spdd",n:"S&P 500 fall from its record high",on:0,cat:"S&P 500",k:"spxb",c:"#42a5f5"},
    {id:"sp200",n:"S&P 500 distance from its 200-day average",on:0,cat:"S&P 500",k:"spxb",c:"#42a5f5"},
    {id:"speqw",n:"S&P 500 average stock against the index",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spccc",n:"CCC bonds: yield to worst",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"sphy",n:"High yield bonds: yield to worst",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spfci",n:"Financial conditions (Chicago Fed)",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spfsi",n:"Financial stress (St. Louis Fed)",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spfail",n:"US Treasury fails to deliver and to receive",on:0,cat:"S&P 500",k:"spxb",c:"#ef5350"},
    {id:"spplm",n:"Plumbing gauges above normal",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"sprepo",n:"Repo rate over the Fed's target",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spbill",n:"4-week bill against the Fed's target",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spcurve",n:"Treasury market dislocation",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spres",n:"Bank reserve scarcity (New York Fed)",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spliqs",n:"Liquidity strain score",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spvix",n:"VIX",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spstress",n:"Market stress score",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spcri",n:"Crisis score",on:0,cat:"S&P 500",k:"spxb",c:"#ef5350"},
    {id:"spcta",n:"Trend funds' S&P 500 position",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spvct",n:"Volatility control funds' stock share",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spam",n:"Fund managers' net S&P 500 futures",on:0,cat:"S&P 500",k:"spxb",c:"#42a5f5"},
    {id:"splev",n:"Hedge funds' net S&P 500 futures",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spspec",n:"Speculators' net S&P 500 futures",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spdix",n:"Dark pool buying (DIX)",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spgex",n:"Dealers' option hedging (GEX)",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spins",n:"Insiders buying their own stock",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spmgn",n:"Money borrowed to buy stocks, on a year",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spcash",n:"Cash in money funds against stocks",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spalloc",n:"Share of everyone's money in stocks",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spiss",n:"New shares less buybacks",on:0,cat:"S&P 500",k:"spxb",c:"#42a5f5"},
    {id:"spbd",n:"Wall Street dealers' leverage",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spcuts",n:"Central banks cutting less raising",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spfed",n:"Fed rate against a year ago",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spntfs",n:"Fed's own recession curve",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"sp10y3m",n:"10-year less 3-month Treasury yield",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"sp10ch",n:"10-year yield over six months",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"sptp",n:"Extra pay for holding long bonds",on:0,cat:"S&P 500",k:"spxb",c:"#42a5f5"},
    {id:"spm2",n:"Money supply growth after inflation",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spads",n:"US economy day by day (ADS)",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spcfn",n:"US activity, 85 measures (CFNAI)",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spclaim",n:"New jobless claims on a year",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spjob",n:"Jobless rate off its low (Sahm)",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spperm",n:"Building permits on a year",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spphil",n:"New factory orders (Philadelphia Fed)",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spsurp",n:"US data against forecasts",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spmich",n:"Consumer mood (Michigan)",on:0,cat:"S&P 500",k:"spxb",c:"#42a5f5"},
    {id:"spnews",n:"Mood of economic news",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spepu",n:"Policy uncertainty in the news",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spoil",n:"Oil price on a year",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spcycle",n:"Late-cycle risk mix",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spebp",n:"Bond buyers' nerves (excess bond premium)",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spsloos",n:"Banks tightening their loans",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spbaa",n:"Company bond spread over three months",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spsemi",n:"Chip stocks against the S&P 500",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spcyc",n:"Shopping against everyday goods",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spdol",n:"Dollar over six months",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spcuau",n:"Copper against gold",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spgp",n:"Gold against platinum",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"sptran",n:"Transports against industrials",on:0,cat:"S&P 500",k:"spxb",c:"#42a5f5"},
    {id:"spsml",n:"Small companies against the S&P 500",on:0,cat:"S&P 500",k:"spxb",c:"#42a5f5"},
    {id:"spajy",n:"Australian dollar in yen",on:0,cat:"S&P 500",k:"spxb",c:"#4fc3f7"},
    {id:"spworld",n:"World markets in an uptrend",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spmom",n:"S&P 500 momentum, 12 months less the last",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spcop",n:"Coppock curve",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spthr",n:"Breadth thrust: stocks above their 20-day average",on:0,cat:"S&P 500",k:"spxb",c:"#26a69a"},
    {id:"spsea",n:"Season and election cycle",on:0,cat:"S&P 500",k:"spxb",c:"#42a5f5"},
    {id:"spvvix",n:"Swings of the VIX itself (VVIX)",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"spmove",n:"Swings in Treasury bonds (MOVE)",on:0,cat:"S&P 500",k:"spxb",c:"#f0b429"},
    {id:"vsspx",n:"vs S&P 500",on:0,cat:"Stats",c:"#2962ff",h:136}
  ];
  /* 2027-01-01: the settings offered a length for every study and most drawings never read it. These are the lengths each one starts with; src = open, hl2, hlc3 instead of the close. */
  (function(){ var L={kc:20,dc:20,env:20,st:10,zz:5,ce:22,adr:20,stoch:14,stochrsi:14,cci:20,willr:14,mfi:14,cmf:20,atr:14,mom:10,roc:12,aroon:25,trix:15,force:13,dpo:20,vortex:14,eld:13,fisher:10,rvi:10,cmo:14,mass:25,bop:14};
    INDS.concat(OSC).forEach(function(i){ if(i.p==null&&L[i.id]) i.p=L[i.id]; i.p0=i.p; }); })();
  function fromSrc(d,src){ if(!src||src==="close"||!d) return d; return d.map(function(b){ var v=src==="open"?b.open:src==="hl2"?(b.high+b.low)/2:src==="hlc3"?(b.high+b.low+b.close)/3:b.close; return {time:b.time,open:b.open,high:b.high,low:b.low,close:v,volume:b.volume}; }); }
  var cqOscCache={};
  function ensureCqOsc(){
    if(!window.JHChartCatalog || typeof window.JHChartCatalog.cqOscSpecs!=="function") return;
    var specs=window.JHChartCatalog.cqOscSpecs()||[];
    for(var i=0;i<specs.length;i++){
      var s=specs[i];
      if(!s||!s.id) continue;
      if(OSC.some(function(o){ return o.id===s.id; })) continue;
      OSC.push(s);
    }
  }
  function cqOscPoints(key){
    var row=cqOscCache[key];
    if(!row||row==="pending") return [];
    return row;
  }
  /* big numbers on a window's axis in T, B, M or K: written out (1,698,954,390,000.00) they made the axis so wide that the newest bars stood 40 pixels left of the same day on the price chart */
  function shortNumber(v){ var a=Math.abs(v), k=a>=1e12?[1e12,"T"]:a>=1e9?[1e9,"B"]:a>=1e6?[1e6,"M"]:a>=1e3?[1e3,"K"]:null; if(!k) return a>=100||a===0?v.toFixed(0):v.toFixed(2); a=v/k[0]; return a.toFixed(Math.abs(a)>=100?1:2)+k[1]; }
  function shortNumbers(list,pts){
    var top=0, see=function(p){ var a=p&&Math.abs(p.value); if(a>top) top=a; }; (pts||[]).forEach(see); if(!(pts&&pts.length)) list.forEach(function(s){ try{ s.data().forEach(see); }catch(e){} }); if(!(top>=1e5)) return;
    list.forEach(function(s){ try{ s.applyOptions({priceFormat:{type:"custom",minMove:1,formatter:shortNumber}}); }catch(e){} });
  }
  /* a daily measure put on the bars of the chart (the windows slide with the price chart by bar number, so a line that started years earlier or had weekends ran months behind it): the
     reading of the bar's own day, of its last day on weekly and longer bars, of the day before on intraday ones; nothing when the newest reading is over ten days older */
  function onBars(p,d){
    var o=[], k=0, v=null, at=0, i, day=function(t){ return Math.floor(t/86400); }, gaps=d.slice(-40).map(function(b,i,a){ return i?b.time-a[i-1].time:0; }).sort(function(a,b){ return a-b; }), gap=gaps[Math.floor(gaps.length/2)]||86400;
    for(i=0;i<d.length;i++){
      var to=gap<72000?day(d[i].time)-1:gap<5*86400?day(d[i].time):(i+1<d.length?day(d[i+1].time):day(d[i].time+gap))-1;
      while(k<p.length&&day(p[k].time)<=to){ v=p[k].value; at=day(p[k].time); k++; }
      if(v!=null&&to-at<=10) o.push({time:d[i].time,value:v});
    }
    return o;
  }
  function loadCqOsc(key){
    if(!key||cqOscCache[key]) return;
    cqOscCache[key]="pending";
    /* 2027-01-01: CryptoQuant stopped answering in November. The same measure comes from Coin Metrics' free data where there is one (jh-chart-more.js); the old history stays for the rest */
    needMore().then(function(M){ return M&&M.onchain?M.onchain(key):null; }).catch(function(){ return null; }).then(function(r){ if(!r||!r.pts||!r.pts.length) return loadCqOld(key); cqOscCache[key]=r.pts; cqOscCache[key].what=r.what; cqOscCache[key].from=r.from; if(lastBars.length) paint(lastBars); });
  }
  var turnxPromise=null;
  function needTurnX(){ if(window.JHTurnX) return Promise.resolve(window.JHTurnX); if(!turnxPromise) turnxPromise=new Promise(function(ok){ var s=document.createElement("script"); s.src="/jh-chart-turnx.js?v=1"; s.onload=function(){ ok(window.JHTurnX||null); }; s.onerror=function(){ turnxPromise=null; ok(null); }; document.head.appendChild(s); }); return turnxPromise; }
  var morePromise=null;
  function needMore(){ if(window.JHMore) return Promise.resolve(window.JHMore); if(!morePromise) morePromise=new Promise(function(ok){ var s=document.createElement("script"); s.src="/jh-chart-more.js?v=1"; s.onload=function(){ ok(window.JHMore||null); }; s.onerror=function(){ morePromise=null; ok(null); }; document.head.appendChild(s); }); return morePromise; }
  function loadCqOld(key){
    var p=(window.JHChartCatalog && typeof window.JHChartCatalog.klines==="function")
      ? window.JHChartCatalog.klines("CQ:"+key)
      : Promise.resolve(null);
    p.then(function(r){
      cqOscCache[key]=(r&&r.d||[]).map(function(b){ return {time:b.time,value:b.close}; });
      if(lastBars.length) paint(lastBars);
    }).catch(function(){ cqOscCache[key]=[]; });
  }
  var UP="#089981", DN="#f23645", BG="#ffffff", ACC="#2962ff";
  var CUSTOM_KEY="jh-chart-custom-lists", LAY_KEY="jh-chart-v12-tv-layout", ALERT_KEY="jh-chart-alerts", DRAW_KEY="jh-chart-drawings", NOTE_KEY="jh-chart-notes", FLAG_KEY="jh-chart-flags", TPL_KEY="jh-chart-templates", FAV_KEY="jh-chart-favs", PAPER_KEY="jh-chart-paper";
  var active="SPY", tf="1d", mode="price", kind="candles", scaleMode=0; /* default chart type: candles */
  var quotes={}, lists=[], listId="ishares", letter="", filter="", sortCol="sym", sortDir=1;
  var lastBars=[], series=[], spyBars=null, barCache={}, compare=[], mainSeries=null, volSeries=null;
  // Bind identity to the returned array, never to whichever ticker is selected later.
  var barEvidence=new WeakMap();
  var observationAxes=new WeakMap(), obsDisplay="";
  function identifyBars(d,sym,interval,source,observations){
    barEvidence.set(d,{symbol:sym,interval:interval,source:source||"unavailable",bars:d,published_at:new Date().toISOString()});
    if(observations) barEvidence.get(d).observations=observations;
    return d;
  }
  var calCache=null, calAt=0;
  var lastVolShow=false, volTapeEvents=[], lastPatPack=null, lastSdPack=null, lastSrPack=null, lastIch=null;
  var lastFvgPack=null, lastEqhPack=null, lastGSess=null, lastSeps=null, lastOrLv=null, lastOrPack=null, lastAdr=null, lastAtrPts=null, lastHudVwap=null, lastSweepPack=null, lastObPack=null, lastHvnPack=null;
  var lastVsSpx=null, lastSpxDaily=null, lastBenchName="SPX";
  var lastGoodTf="1d", loadGen=0;
  var drawings=[], undo=[], redo=[], tool="cursor", magnet=true, pending=null, objOpen=false, vpOn=true;
  var stayTool=false, hideDraw=false, lockDraw=false, drawColor=ACC, drawW=1;
  var wtab="list", wsub="watch", watchOpen=false, layout=1, gridOn=false, watermark=true, invert=false, invSym="", hiLo=true, crossMode=1;
  var tzOff=0, tzName="UTC", notes={}, flags={}, finCache={}, ssTab="all", ssSel=-1, ssChoice="", ssRows=[], ssProv="", ssFacets=[];
  var replay={on:false,i:0,speed:1,timer:null,full:[]};
  var alerts=[], news=[], toastT=null, selDraw=null, paneCharts=[], paneSyms=[];
  var chart, chart2, chart3, chart4, oscSeries=[];
  var lastSource="—", volOn=true, volHide=false, chartOnly=false, clipDraw=null, typeBuf="", typeT=null, favs=[], syncing=false;
  var overlayMap={}, ghostPt=null, dragState=null, patternsOn=true, newsMarks=true, magnetMode=2;
  var dark=true, liveOn=true, liveT=null, dwinOn=false, miniOn=false, leftOn=false, dockTab="";
  var oscCharts=[], lastTest=null, screenFilt="", paper={cash:100000,positions:{},trades:[],realized:0};
  var preserveView=false;
  var paintSeq=0;
  var lastVP={poc:null,vah:null,val:null};
  var tape={prints:[],src:"",vwap:null,buyVol:0,sellVol:0,delta:0,bid:null,ask:null,bidSz:null,askSz:null,filt:"all",sym:"",note:""};
  var tapeT=null;
  var screenRows=[];
  var recents=[];
  try{ recents=JSON.parse(localStorage.getItem("jh-chart-recent")||"[]"); if(!Array.isArray(recents)) recents=[]; }catch(eR){ recents=[]; }
  try{ var savedCmp=JSON.parse(localStorage.getItem("jh-chart-compare")||"[]"); if(Array.isArray(savedCmp)) compare=savedCmp.filter(Boolean).slice(0,8); }catch(eC){}
  var scaleBeforeCmp=null;
  try{ var sb=sessionStorage.getItem("jh_sc_before_cmp"); if(sb!=null && compare.length) scaleBeforeCmp=+sb; }catch(eS){}
  if(compare.length && scaleMode===0) scaleMode=2;

  function comparingOn(){ return compare.length>0 && mode==="price"; }
  function rightScaleMode(){ if(mode!=="price") return 0; return comparingOn()?2:scaleMode; }
  function rightPriceFormatter(p){
    var diffMode=mode==="chg"||mode==="yoyd";
    if(typeof REVM!=="undefined"&&REVM[mode]&&REVN[mode]){ var pn=Number(p); return isFinite(pn)?((pn>0&&mode!=="rsi"?"+":"")+pn.toFixed(2)):""; } /* early-reversal views that are not percents */
    if(observationId(active)&&(mode==="price"||mode==="vsspy"))return String(p);
    p=Number(p);
    if(!isFinite(p)) return "";
    if(diffMode){ var ap=Math.abs(p); return (p>0?"+":"")+(ap>=1000?fmt(p):ap>=1?p.toFixed(2):ap>=0.01?p.toFixed(4):String(+p.toPrecision(4))); } /* 2026-12-11: short axis labels keep the price axis narrow (was 8 significant digits) */
    var fdA=mode!=="price"?(typeof fredDef==="function"?fredDef(mode):null):null; if(fdA&&!fdA.pct){ var apA=Math.abs(p), tA=apA>=1000?fmt(p):apA>=1?p.toFixed(2):apA>=0.01?p.toFixed(4):String(+p.toPrecision(4)); return (fdA.signed&&p>0?"+":"")+tA; }
    if(mode!=="price" || comparingOn() || scaleMode===2) return (p>=0?"+":"")+p.toFixed(2)+"%";
    if(Math.abs(p)>=1e6){ var aBig=Math.abs(p); return (p<0?"-":"")+(aBig>=1e12?(aBig/1e12).toFixed(2)+"T":aBig>=1e9?(aBig/1e9).toFixed(2)+"B":(aBig/1e6).toFixed(2)+"M"); } /* 2026-12-16 short volume labels keep the price axis flush right (Khalid: the axis was not all the way to the right) */
    return fmt(p);
  }
  function rememberRecent(s, name, extra, type){
    s=chartId(s||"");
    if(!s) return;
    recents=[{s:s,name:name||"",extra:extra||"",type:type||""}].concat(recents.filter(function(r){ return String(r.s).toUpperCase()!==s.toUpperCase(); })).slice(0,24);
    try{ localStorage.setItem("jh-chart-recent", JSON.stringify(recents)); }catch(e){}
  }
  function persistCompare(){ try{ localStorage.setItem("jh-chart-compare", JSON.stringify(compare)); }catch(e){} }
  function addCompareSym(s){
    s=chartId(s);
    if(!s) return false;
    if(s===chartId(active) || s===bare(active) || s===active){ toast(displayTicker(s)+" is the main series"); return false; }
    if(compare.indexOf(s)>=0) return false;
    if(compare.length>=8){ toast("Max 8 compare symbols"); return false; }
    if(!compare.length){
      scaleBeforeCmp=scaleMode;
      try{ sessionStorage.setItem("jh_sc_before_cmp", String(scaleMode)); }catch(e){}
      scaleMode=2;
    }
    compare.push(s);
    rememberRecent(s);
    persistCompare();
    return true;
  }
  function delCompareSym(s){
    compare=compare.filter(function(x){ return x!==s && x!==bare(s); });
    if(!compare.length){
      if(scaleBeforeCmp!=null) scaleMode=scaleBeforeCmp;
      scaleBeforeCmp=null;
      try{ sessionStorage.removeItem("jh_sc_before_cmp"); }catch(e){}
    }
    persistCompare();
  }

  function bare(s){ s=String(s||""); return observationId(s)?s:s.indexOf(":")>=0?s.split(":").pop():s; }
  function yahooSym(s){
    s=bare(s).toUpperCase();
    if(/USDT$/.test(s)) return s.slice(0,-4)+"-USD";
    if(/BUSD$/.test(s)) return s.slice(0,-4)+"-USD";
    if(/USDC$/.test(s)) return s.slice(0,-4)+"-USD";
    return s;
  }
  function isCryptoTape(t, raw){
    if(/crypto-bars/i.test(String((raw&&raw.warehouse_key)||""))) return true;
    t=String(t||"").toUpperCase();
    if(/(USDT|BUSD|USDC)$/.test(t)) return true;
    if(/^(BTC|ETH|SOL|XRP|ADA|DOGE|AVAX|DOT|LINK|LTC|BCH|ATOM|NEAR|APT|SUI|PEPE|SHIB)-USD$/.test(t)) return true;
    if(/^(BTCUSD|ETHUSD)$/.test(t)) return true;
    return false;
  }
  /* 2026-11-21 (Khalid: "i cant pull btc on chart ... i want all my crypto and stocks and etfs to refresh"): the 90 coins with banked daily bars (data/warm/katlin/crypto-bars, ops 6880, 6883).
     The directory's ids for them (X:BTCUSD, X:SOLUSD ...) are those banked bars alone - they end yesterday and have no forming bar - while the coin's tape (BTC-USD) is the same bank
     plus today's bar, so a pick of the directory id opens the tape; so does the pair typed with no venue (SOLUSD), which no feed answers under that name. A stablecoin pair typed
     bare (BTCUSDT) stays as typed. The watchlist router carries the same list (tests/chart-crypto-routes.test.js keeps the two equal). */
  var CRYPTO_TAPE=" AAVE ADA AERO AKT ALGO APE APT ARB ASTR ATOM AVAX AXS BCH BNB BONK BTC CHZ COMP CRV DASH DOGE DOT EGLD EIGEN ENA ENS EOS ETC ETH FET FIL FLOW FLR GALA GRT HBAR HYPE ICP IMX INJ IOTA JTO JUP KAS KAVA LDO LINK LTC MANA MATIC MINA MKR NEAR NEO ONDO OP PENDLE PEPE POL PYTH QNT RENDER RNDR ROSE RUNE SAND SEI SHIB SNX SOL STRK STX SUI TAO THETA TIA TON TRX UNI VET W WIF WLD XLM XMR XRP XTZ ZEC ZK ZRO ";
  function cryptoTapeId(s){
    var m=/^(?:X:)?([A-Z0-9]{1,10})USD$/i.exec(String(s||"").trim());
    return m && CRYPTO_TAPE.indexOf(" "+m[1].toUpperCase()+" ")>=0 ? m[1].toUpperCase()+"-USD" : "";
  }
  /* An outside daily series joins banked bars only when it is the same coin: on the newest 30 days both carry, at least 5 of them, the median distance between closes is within 3%.
     ops 6881: the outside ARB-USD, TON-USD, AERO-USD and JUP-USD are other coins (99% away) and were being joined on as older history and as today's bar. */
  function sameCoinTape(outside, banked){
    var m={}, r=[], i, k;
    for(i=0;i<(banked||[]).length;i++){ k=utcMidnight(banked[i].time); if(k && banked[i].close>0) m[k]=banked[i].close; }
    for(i=(outside||[]).length-1;i>=0 && r.length<30;i--){ k=utcMidnight(outside[i].time); if(k && m[k]>0 && outside[i].close>0) r.push(Math.abs(outside[i].close/m[k]-1)); }
    if(r.length<5) return false;
    r.sort(function(a,b){ return a-b; });
    return r[Math.floor(r.length/2)]<=0.03;
  }
  /* 2026-12-14 spread and formula charts (Khalid's standing ask for pro features like Bloomberg's): XLK/SPY, US10Y - US02Y, (XLY/XLP)*100.
     Each leg loads on its own route, bars line up on the same time (the same day on daily and longer intervals), and every price field
     is worked out from the same field of each leg, so a ratio keeps real candles. Volume is not made up for a formula.
     A minus sign needs spaces around it (BRK-B stays one ticker), or start with "=" to make every sign an operator. */
  var FM_FX=" USD EUR JPY GBP CHF AUD CAD NZD CNY CNH HKD SGD SEK NOK DKK MXN BRL INR KRW ZAR TRY PLN ";
  var FM_PRESETS=[
    ["XLK/SPY","Technology vs the S&P 500"],["SMH/SPY","Semiconductors vs the S&P 500"],["RSP/SPY","Equal weight vs cap weight S&P 500 (breadth)"],
    ["IWM/SPY","Small caps vs large caps"],["QQQ/SPY","Nasdaq 100 vs the S&P 500"],["XLY/XLP","Discretionary vs staples (risk appetite)"],
    ["SPHB/SPLV","High beta vs low volatility"],["HYG/IEF","High yield bonds vs Treasuries (credit appetite)"],["SPY/TLT","Stocks vs long Treasuries"],
    ["CPER/GLD","Copper vs gold (growth vs fear)"],["GLD/SLV","Gold vs silver"],["ETHUSDT/BTCUSDT","Ether vs Bitcoin"],
    ["US10Y - US02Y","10-year minus 2-year Treasury yield (the curve)"],["US30Y - US05Y","30-year minus 5-year Treasury yield"]
  ];
  function fmLex(s, explicit){
    var out=[], i=0, m, rest;
    s=String(s||"");
    while(i<s.length){
      var ch=s.charAt(i);
      if(/\s/.test(ch)){ i++; continue; }
      if("+-*/()".indexOf(ch)>=0){ out.push({op:ch}); i++; continue; }
      rest=s.slice(i);
      m=/^[0-9]+(?:\.[0-9]+)?(?![A-Za-z0-9_.^=!:$&])/.exec(rest);
      if(m){ out.push({num:+m[0]}); i+=m[0].length; continue; }
      m=(explicit?/^[A-Za-z0-9_.^=!:$&]+/:/^[A-Za-z0-9_.^=!:$&]+(?:-[A-Za-z0-9_.^=!:$&]+)*/).exec(rest);
      if(!m) return null;
      out.push({sym:m[0]}); i+=m[0].length;
    }
    return out;
  }
  function fmParse(text){
    var t=String(text||"").trim(), explicit=t.charAt(0)==="=";
    if(explicit) t=t.slice(1).trim();
    if(!t || t.length>160) return null;
    var toks=fmLex(t, explicit);
    if(!toks || !toks.length) return null;
    var p=0, legs=[], ops=0;
    function peek(){ return toks[p]; }
    function expr(){
      var a=term();
      while(a && peek() && (peek().op==="+" || peek().op==="-")){ var o=toks[p++].op, b=term(); if(!b) return null; a={o:o,a:a,b:b}; ops++; }
      return a;
    }
    function term(){
      var a=unary();
      while(a && peek() && (peek().op==="*" || peek().op==="/")){ var o=toks[p++].op, b=unary(); if(!b) return null; a={o:o,a:a,b:b}; ops++; }
      return a;
    }
    function unary(){
      var k=peek();
      if(k && k.op==="-"){ p++; var u=unary(); return u?{u:u}:null; }
      return prim();
    }
    function prim(){
      var k=toks[p++];
      if(!k) return null;
      if(k.num!=null) return {n:k.num};
      if(k.sym){ var s=k.sym.indexOf(":")>=0?k.sym:k.sym.toUpperCase(); if(legs.indexOf(s)<0) legs.push(s); return {s:s}; }
      if(k.op==="("){ var e=expr(), c=toks[p++]; return e && c && c.op===")" ? e : null; }
      return null;
    }
    var tree=expr();
    if(!tree || p!==toks.length || !ops || !legs.length || legs.length>8) return null;
    return {tree:tree, legs:legs, explicit:explicit};
  }
  function fmIs(s){
    s=String(s||"").trim();
    if(!s || s.length>160 || !/[\/*+()=]|\s-\s/.test(s)) return false;
    if(s.charAt(0)!=="="){
      if(!/[\/*+()]/.test(s) && !/\s-\s/.test(s)) return false;
      if(!/\s/.test(s)){
        if(s.indexOf(":")>=0) return false; /* a provider id keeps its own slashes; spaces around the sign make it a formula */
        var fx=/^([A-Za-z]{3})\/([A-Za-z]{3})$/.exec(s);
        if(fx && FM_FX.indexOf(" "+fx[1].toUpperCase()+" ")>=0 && FM_FX.indexOf(" "+fx[2].toUpperCase()+" ")>=0) return false;
      }
    }
    return !!fmParse(s);
  }
  function fmText(node, spaced){
    if(node.n!=null) return String(node.n);
    if(node.s) return node.s;
    if(node.u) return "-"+fmWrap(node.u, 3, spaced);
    var pr=(node.o==="+" || node.o==="-")?1:2, sp=(pr===1 || spaced)?" ":"";
    return fmWrap(node.a, pr, spaced)+sp+node.o+sp+fmWrap(node.b, pr+((node.o==="-" || node.o==="/")?0.5:0), spaced);
  }
  function fmWrap(node, min, spaced){
    var pr=node.o?((node.o==="+" || node.o==="-")?1:2):9, t=fmText(node, spaced);
    return pr<min?"("+t+")":t;
  }
  function fmNorm(s){
    var f=fmParse(s);
    if(!f) return String(s||"").trim();
    var spaced=f.legs.some(function(l){ return l.indexOf(":")>=0; });
    return fmText(f.tree, spaced);
  }
  function fmEval(node, get){
    if(node.n!=null) return node.n;
    if(node.s) return get(node.s);
    if(node.u) return -fmEval(node.u, get);
    var a=fmEval(node.a, get), b=fmEval(node.b, get);
    return node.o==="+"?a+b:node.o==="-"?a-b:node.o==="*"?a*b:a/b;
  }
  function fmKey(t, intraday){
    if(typeof t==="number") return intraday?String(t):new Date(t*1000).toISOString().slice(0,10);
    if(t && typeof t==="object" && t.year) return t.year+"-"+String(t.month).padStart(2,"0")+"-"+String(t.day).padStart(2,"0");
    return String(t).slice(0,10);
  }
  function fmCombine(f, sets, intraday){
    var maps=f.legs.map(function(leg, i){
      var m=new Map();
      (sets[i]||[]).forEach(function(b){ if(b && typeof b.close==="number" && isFinite(b.close)) m.set(fmKey(b.time, intraday), b); });
      return m;
    });
    var out=[], seen={};
    (sets[0]||[]).forEach(function(b0){
      if(!b0) return;
      var k=fmKey(b0.time, intraday), row=[], i;
      if(seen[k]) return;
      for(i=0;i<maps.length;i++){ var b=maps[i].get(k); if(!b) return; row.push(b); }
      function field(name){
        return fmEval(f.tree, function(s){ var b=row[f.legs.indexOf(s)], v=b[name]; return (typeof v==="number" && isFinite(v))?v:b.close; });
      }
      var o=field("open"), h=field("high"), l=field("low"), c=field("close");
      if(!(isFinite(o) && isFinite(h) && isFinite(l) && isFinite(c))) return;
      seen[k]=1;
      out.push({time:maps[0].get(k).time, open:o, high:Math.max(o,h,l,c), low:Math.min(o,h,l,c), close:c, volume:null});
    });
    return out;
  }
  async function formulaBars(sym, tfId, quiet){
    var f=fmParse(sym);
    if(!f) return [];
    var sets=await Promise.all(f.legs.map(function(leg){ return Promise.resolve(klines(leg, tfId, true)).catch(function(){ return []; }); }));
    var intraday=!/^(1d|2d|3d|5d|1w|2w|1M|3M)$/.test(spec(tfId)[0]);
    var d=fmCombine(f, sets, intraday);
    var src="Formula "+fmNorm(sym)+" · "+f.legs.map(function(leg, i){
      var ev=sets[i] && sets[i].length ? barEvidence.get(sets[i]) : null;
      return leg+": "+(sets[i] && sets[i].length ? ((ev && ev.source) || "loaded") : "no bars");
    }).join(" · ")+" · bars kept only where every leg has one; no volume for a formula";
    if(!quiet) lastSource=src;
    if(d.length<8) return [];
    return identifyBars(d, sym, tfId, src);
  }
  window.addEventListener("jh-chart-open", function(e){
    var s=e && e.detail && e.detail.symbol;
    if(s) goSymbol(String(s), "chart");
  });
  /* Khalid, Dec 14: "when i add any indicator it should pull under volume so i can close it" -- the legend lists drawings too
     (jh-chart-legend-plus.js), so it needs a handle on them; and the TOP panel lists the ready-made spreads. */
  window.jhFormulaPresets=FM_PRESETS;
  window.jhRenderLegend=function(){ try{ renderLegend(null); }catch(e){} };
  window.jhKlines=function(sym, tfId){ return klines(sym, tfId||"1d", true); };
  window.jhDrawApi={
    list:function(){ return drawings.map(function(d){ return {id:d.id, name:toolName(d.kind), color:d.color||"", hide:!!d.hide}; }); },
    toggle:function(id){ var d=drawings.filter(function(x){ return x.id===id; })[0]; if(!d) return; d.hide=!d.hide; saveDraw(); drawSVG(); try{ renderObj(); }catch(e){} },
    remove:function(id){ if(lockDraw){ toast("Drawings locked"); return; } drawings=drawings.filter(function(x){ return x.id!==id; }); if(selDraw===id) selDraw=null; saveDraw(); drawSVG(); try{ renderProps(); renderObj(); }catch(e){} }
  };
  klines=(function(orig){ return function(sym, tfId, quiet){ return fmIs(sym) ? formulaBars(sym, tfId, quiet) : orig.apply(this, arguments); }; })(klines);
  goSymbol=(function(orig){ return function(s){ if(!fmIs(s)) return orig.apply(this, arguments); var cat=window.JHChartCatalog, g=cat&&cat.go; if(g) cat.go=function(){ return false; }; try{ return orig.apply(this, arguments); } finally { if(g) cat.go=g; } }; })(goSymbol);
  chartId=(function(orig){ return function(s){ var t=String(s||"").trim(); return fmIs(t) ? fmNorm(t) : orig.apply(this, arguments); }; })(chartId);
  function resolveSym(raw, classificationOnly){
    var orig=String(raw||"").trim();
    if(window.JHChartCatalog && window.JHChartCatalog.isWarehouse && window.JHChartCatalog.isWarehouse(orig) && !/^(CQ|CISS|DESK|DATA):/i.test(orig)){
      var p0=orig.split(":")[0];
      return {raw:orig, venue:p0, ticker:orig, yahoo:orig.split(":").pop(), engine:"series"};
    }
    var s=orig.toUpperCase(), venue="", ticker=s;
    var ALIAS={
      /* 2026-10-21 (Khalid: "why is us10y 2 days old"): the market yield symbols route to a market source - CBOE's yield indices
         through Yahoo (^TNX 10y, ^FVX 5y, ^TYX 30y; live, OHLC) or Treasury's own par curve where no index exists (2y, 20y) -
         not to FRED, whose H.15 copy prints the next business day. FRED:DGS* stays FRED when asked for by name. */
      "US10Y":"^TNX","TVC:US10Y":"^TNX","DGS10":"FRED:DGS10","US10":"^TNX",
      "US02Y":"ustpar:2Y","TVC:US02Y":"ustpar:2Y","DGS2":"FRED:DGS2","US2Y":"ustpar:2Y",
      "US05Y":"^FVX","TVC:US05Y":"^FVX","DGS5":"FRED:DGS5","US5Y":"^FVX",
      "US30Y":"^TYX","TVC:US30Y":"^TYX","DGS30":"FRED:DGS30",
      "US20Y":"ustpar:20Y","TVC:US20Y":"ustpar:20Y",
      "T10Y2Y":"FRED:T10Y2Y","US10Y2Y":"FRED:T10Y2Y",
      "VIX":"^VIX","TVC:VIX":"^VIX","CBOE:VIX":"^VIX",
      "DXY":"DX-Y.NYB","TVC:DXY":"DX-Y.NYB",
      "GOLD":"GC=F","TVC:GOLD":"GC=F","XAU":"GC=F",
      "USOIL":"CL=F","TVC:USOIL":"CL=F","WTI":"CL=F","CRUDE":"CL=F",
      "SPX":"^GSPC","SP500":"^GSPC","NDX":"^NDX","RUT":"^RUT",
      /* 2026-11-19 (Khalid: "Fix all of them"): the search directory pins the Polygon index ids (I:SPX for "spx" and "s&p 500", I:NDX, I:DJI ...) and TradingView's first answer for
         "ndx" is NASDAQ:NDX; their banked copies stop weeks back or fail the candle check ("No bars for I:SPX"). They are the same indices this table already serves live. */
      "I:SPX":"^GSPC","I:NDX":"^NDX","I:DJI":"^DJI","I:RUT":"^RUT","I:VIX":"^VIX","I:COMP":"^IXIC","NASDAQ:NDX":"^NDX","DJ:DJI":"^DJI","DJI":"^DJI"
    };
    if(ALIAS[s]) s=ALIAS[s];
    if(/^ustpar:/i.test(s)) return {raw:s, venue:"ustpar", ticker:s, yahoo:s.split(":").pop(), engine:"series"}; /* Treasury par tenors are warehouse scalars (2026-10-21) */
    if(s.indexOf(":")>=0){ venue=s.split(":")[0]; ticker=s.split(":").pop(); }
    else ticker=s;
    if(ALIAS[ticker] && ALIAS[ticker]!==s && (!venue || venue==="TVC")){
      s=ALIAS[ticker];
      if(s.indexOf(":")>=0){ venue=s.split(":")[0]; ticker=s.split(":").pop(); }
      else { venue=""; ticker=s; }
    }
    if(venue==="INDEX"){
      if(ticker==="SPX"||ticker==="SP500"||ticker==="SPXUSD") ticker="^GSPC";
      else if(ticker==="NDX"||ticker==="NDXUSD") ticker="^NDX";
      else if(ticker==="DJI"||ticker==="DJIUSD") ticker="^DJI";
      else if(ticker==="VIX") ticker="^VIX";
      else if(ticker==="DXY") ticker="DX-Y.NYB";
      else if(ticker==="BTCUSD") ticker="BTCUSDT";
      else ticker="^"+ticker.replace(/^\^/,"");
    }
    if(venue==="CBOE" && ticker==="VIX") ticker="^VIX";
    if(venue==="TVC" && (ticker==="DXY"||ticker==="DXYUSD")) ticker="DX-Y.NYB";
    if(venue==="TVC" && ticker==="SPX") ticker="^GSPC";
    if(venue==="TVC" && ticker==="US10Y") { venue=""; ticker="^TNX"; s="^TNX"; }
    if(ticker==="BTCUSD") ticker="BTCUSDT";
    if(ticker==="ETHUSD") ticker="ETHUSDT";
    /* 2026-12-16 (Khalid: "i dont think all the other [time frames] work"): a currency pair (EURUSD, FX:EURUSD, OANDA:GBPJPY ...) drew nothing on any
       interval (ops 8094). Yahoo names it EURUSD=X for the daily bars; the data proxy answers its intraday bars from FMP. */
    var FX_CCY=" USD EUR JPY GBP AUD NZD CAD CHF SEK NOK DKK HKD SGD CNY CNH MXN ZAR TRY PLN HUF CZK INR KRW BRL ILS THB TWD IDR PHP MYR CLP COP PEN SAR AED ", fxm=/^([A-Z]{3})([A-Z]{3})$/.exec(ticker);
    if(fxm && fxm[1]!==fxm[2] && FX_CCY.indexOf(" "+fxm[1]+" ")>=0 && FX_CCY.indexOf(" "+fxm[2]+" ")>=0 && (!venue || /^(FX|OANDA|FX_IDC|FOREXCOM|SAXO|PEPPERSTONE|ICMARKETS|FXCM|CAPITALCOM|EIGHTCAP|TVC)$/.test(venue))){
      return {raw:s, venue:"", ticker:ticker, yahoo:ticker+"=X", engine:"equity", fx:true};
    }
    if(venue==="FRED"){
      var FRED_MKT={
        DGS10:{ yahoo:"^TNX", tv:"TVC:US10Y", ust:"ustpar:10Y" },
        DGS2:{ tv:"TVC:US02Y", ust:"ustpar:2Y" },
        DGS5:{ yahoo:"^FVX", tv:"TVC:US05Y", ust:"ustpar:5Y" },
        DGS20:{ tv:"TVC:US20Y", ust:"ustpar:20Y" },
        DGS30:{ yahoo:"^TYX", tv:"TVC:US30Y", ust:"ustpar:30Y" }
      };
      /* 2026-10-21: ^IRX is the 13-week bill, never the 2-year; ust = Treasury's own par curve (the series FRED's H.15 mirrors a day later). */
      var mkt=FRED_MKT[ticker]||{};
      return {raw:"FRED:"+ticker, venue:"FRED", ticker:"FRED:"+ticker, yahoo:mkt.yahoo||ticker, engine:"fred", tv:mkt.tv||null, ust:mkt.ust||null};
    }
    if(venue==="CQ" || venue==="CISS" || venue==="DESK" || venue==="DATA" || venue==="CQSNAP" || venue==="CQARM" || venue==="CQDOC"){
      return {raw:s, venue:venue, ticker:s, yahoo:ticker, engine:venue.toLowerCase()};
    }
    // Classification must not re-enter bare() through yahooSym().
    if(classificationOnly)return {engine:"equity"};
    var ys=yahooSym(ticker);
    if(/^\^/.test(ticker) || ticker==="DX-Y.NYB") ys=ticker;
    return {raw:s, venue:venue, ticker:ticker, yahoo:ys, engine:"equity"};
  }
  function nyOffset(){
    try{
      var f=new Intl.DateTimeFormat("en-US",{timeZone:"America/New_York", timeZoneName:"shortOffset"});
      var p=f.formatToParts(new Date()).find(function(x){ return x.type==="timeZoneName"; });
      var m=/GMT([+-]?\d+)/.exec((p&&p.value)||"");
      if(m) return parseInt(m[1],10);
    }catch(e){}
    return -4;
  }
  function tickSize(px){
    var a=Math.abs(+px||0);
    if(!isFinite(a) || a<=0) return 0.01;
    if(a>=1) return 0.01;
    if(a>=0.01) return 0.0001;
    var exp=Math.floor(Math.log(a)/Math.LN10)-4;
    var t=Math.pow(10, exp);
    if(!isFinite(t) || t<=0) t=1e-12;
    if(t<1e-12) t=1e-12;
    return t;
  }
  function tickFromBars(d){
    if(!d||!d.length) return 0.01;
    return tickSize(d[d.length-1].close);
  }
  function tickPrec(t){
    if(!t) return 2;
    if(t>=1) return 0;
    var p=Math.round(-Math.log(t)/Math.LN10);
    if(!isFinite(p)||p<0) p=2;
    return Math.min(12, p);
  }
  function roundTick(p, t){
    if(p==null||!isFinite(+p)) return p;
    var pos=+p>0, neg=+p<0;
    t=t||tickSize(p);
    if(!t) return +p;
    var n=Math.round(+p/t)*t;
    n=+n.toFixed(Math.min(12, tickPrec(t)));
    if(pos && n<=0) n=t;
    if(neg && n>=0) n=-t;
    return n;
  }
  function pxFormat(d){
    var t=tickFromBars(d);
    return {type:"price", precision:tickPrec(t), minMove:t};
  }

  function reportedVolume(value){return typeof value==="number"&&Number.isFinite(value)&&value>=0?value:null;}
  function volumeTotal(a,b){
    a=reportedVolume(a);b=reportedVolume(b);if(a===null||b===null)return null;
    var total=a+b;
    return Number.isFinite(total)&&!(a>0&&b>0&&(total===a||total===b))?total:null;
  }
  function volumeFields(row){
    var names=["volume","v","vol","Volume"],value=null,seen=false;
    for(var i=0;i<names.length;i++){
      if(!Object.prototype.hasOwnProperty.call(row,names[i]))continue;
      var next=reportedVolume(row[names[i]]);
      if(next===null||(seen&&next!==value))return null;
      value=next;seen=true;
    }
    return seen?value:null;
  }
  function completeVolumes(d){return Array.isArray(d)&&d.length>0&&d.every(function(b){return b&&reportedVolume(b.volume)!==null;});}
  function volumeMean(d,from,to){
    if(!Array.isArray(d)||!Number.isInteger(from)||!Number.isInteger(to)||from<0||to<from||to>=d.length)return null;
    var total=0;
    for(var i=from;i<=to;i++){total=volumeTotal(total,d[i]&&d[i].volume);if(total===null)return null;}
    var value=total/(to-from+1);return Number.isFinite(value)&&!(total>0&&value===0)?value:null;
  }
  function roundBar(b, t){
    t=t||tickSize(b&&b.close);
    var o=roundTick(b.open,t), c=roundTick(b.close,t), h=roundTick(b.high,t), l=roundTick(b.low,t);
    if(!isFinite(o)) o=c; if(!isFinite(c)) c=o;
    if(!isFinite(h) || h<Math.max(o,c)) h=Math.max(o,c);
    if(!isFinite(l) || l>Math.min(o,c) || (l<=0 && c>0)) l=Math.min(o,c);
    if(h<l){ var x=h; h=l; l=x; }
    return {time:b.time, open:o, high:h, low:l, close:c, volume:reportedVolume(b.volume)};
  }
  function roundBars(rows){
    if(!rows||!rows.length) return rows||[];
    var t=tickFromBars(rows);
    return rows.map(function(b){ return roundBar(b, t); });
  }
  function rvolAt(d, i, n){
    n=n===undefined?20:n;
    if(!Array.isArray(d)||!Number.isInteger(i)||!Number.isInteger(n)||n<1||i<n||i>=d.length)return null;
    var latest=d[i]&&d[i].volume,total=0,j,value;
    if(typeof latest!=="number"||!Number.isFinite(latest)||latest<0)return null;
    for(j=i-n;j<i;j++){
      value=d[j]&&d[j].volume;
      if(typeof value!=="number"||!Number.isFinite(value)||value<0)return null;
      total+=value;
    }
    var mean=total/n;
    if(!Number.isFinite(mean)||mean<=0)return null;
    var ratio=latest/mean;
    return Number.isFinite(ratio)&&!(ratio===0&&latest!==0)?ratio:null;
  }
  function hollowPaint(b, bg){
    var up=b.close>=b.open;
    return {time:b.time,open:b.open,high:b.high,low:b.low,close:b.close, color:up?bg:DN, borderColor:up?UP:DN, wickColor:up?UP:DN};
  }
  function volCandlePaint(b, r){
    var known=typeof r==="number"&&Number.isFinite(r)&&r>=0;
    var up=b.close>=b.open, hot=known&&r>=2.5, busy=known&&r>=1.6, thin=known&&r<0.65, body, edge;
    if(up){
      if(hot){ body="#00c896"; edge="#14e0aa"; }
      else if(busy){ body="#0b9e86"; edge="#089981"; }
      else if(thin){ body="rgba(8,153,129,0.32)"; edge="rgba(8,153,129,0.62)"; }
      else { body=UP; edge=UP; }
    } else {
      if(hot){ body="#ff2d44"; edge="#ff5a6a"; }
      else if(busy){ body="#e04452"; edge="#f23645"; }
      else if(thin){ body="rgba(242,54,69,0.32)"; edge="rgba(242,54,69,0.62)"; }
      else { body=DN; edge=DN; }
    }
    return {time:b.time,open:b.open,high:b.high,low:b.low,close:b.close, color:body, borderColor:edge, wickColor:edge};
  }
  function commas2(p){
    /* rounds the shortest decimal text half up, as Intl does (1000.005 -> 1,000.01) */
    var a=Math.abs(p), t=String(a);
    if(/e/i.test(t)) return p.toLocaleString("en-US",{minimumFractionDigits:2,maximumFractionDigits:2});
    var d=t.indexOf("."), w=d<0?t:t.slice(0,d), f=d<0?"":t.slice(d+1), up=f.length>2&&f.charCodeAt(2)>=53;
    f=(f+"00").slice(0,2);
    if(up){
      var g=(w+f).split(""), k=g.length-1;
      while(k>=0){ if(g[k]==="9"){ g[k]="0"; k--; } else { g[k]=String(+g[k]+1); break; } }
      if(k<0) g.unshift("1");
      w=g.slice(0,-2).join(""); f=g.slice(-2).join("");
    }
    var o="";
    while(w.length>3){ o=","+w.slice(-3)+o; w=w.slice(0,-3); }
    return (p<0?"-":"")+w+o+"."+f;
  }
  function fmt(p){
    if(p==null||!isFinite(p)) return "—";
    p=roundTick(p, tickSize(p));
    var a=Math.abs(p);
    if(a>=1000) return commas2(p); /* 2026-12-16 (ops 8111): same text as toLocaleString("en-US", 2 decimals) without Intl, the price axis asks this ~100k times while panning */
    if(a>=1) return p.toFixed(2);
    if(a>=0.01) return p.toFixed(4);
    if(a>=0.0001) return p.toFixed(6);
    var prec=Math.min(12, Math.max(6, tickPrec(tickSize(p))));
    return p.toFixed(prec).replace(/0+$/,"").replace(/\.$/,"");
  }
  function fmtXs(x){
    if(x==null||!isFinite(x)) return "—";
    var p=x*100;
    var s=(p>=0?"+":"")+p.toFixed(Math.abs(p)>=100?1:2)+"%";
    return s;
  }
  function crossedAlert(prev, px, ap){
    if(px==null||!isFinite(+px)||!isFinite(+ap)) return false;
    px=+px; ap=+ap;
    if(prev==null||!isFinite(+prev)) return px===ap;
    prev=+prev;
    if(prev===px) return px===ap;
    return (prev-ap)*(px-ap) <= 0;
  }
  function retCal(d, days){
    if(!d||d.length<2||!days) return null;
    var last=d[d.length-1];
    if(!last||!last.close) return null;
    var t0=last.time-days*86400, b=null, i;
    for(i=0;i<d.length;i++) if(d[i].time>=t0){ b=d[i]; break; }
    if(!b||!b.close) return null;
    return (last.close/b.close-1)*100;
  }
  function escHtml(s){
    return String(s==null?"":s).replace(/&/g,"&"+"amp;").replace(/</g,"&"+"lt;").replace(/>/g,"&"+"gt;").replace(/"/g,"&"+"quot;").replace(/'/g,"&"+"#39;");
  }
  function safeHref(u){
    u=String(u||"").trim();
    if(/^https?:\/\//i.test(u)) return u;
    return "";
  }
  function fmtVol(v){ if(typeof v!=="number"||!Number.isFinite(v))return "Unavailable"; if(v>=1e12) return (v/1e12).toFixed(2)+"T"; if(v>=1e9) return (v/1e9).toFixed(2)+"B"; if(v>=1e6) return (v/1e6).toFixed(2)+"M"; if(v>=1e3) return (v/1e3).toFixed(1)+"K"; return String(v); }
  function toast(m){ var el=document.getElementById("toast"); el.textContent=m; el.className="on"; clearTimeout(toastT); toastT=setTimeout(function(){ el.className=""; }, 2800); }
  function uid(){ return "d"+Math.random().toString(36).slice(2,8); }
  function spec(tfId){ for(var i=0;i<TFS.length;i++) if(TFS[i][0]===tfId) return TFS[i]; return TFS.filter(function(t){return t[0]==="1d";})[0]||TFS[0]; }
  function medianGap(d){
    if(!d||d.length<3) return 0;
    var g=[], i, n=Math.min(d.length-1, 80);
    for(i=d.length-n;i<d.length;i++) if(i>0) g.push(d[i].time-d[i-1].time);
    g.sort(function(a,b){ return a-b; });
    return g[Math.floor(g.length/2)]||0;
  }
  function expectedGap(tfId){
    var id=spec(tfId)[0];
    if(id==="1s") return 1;
    if(id==="1m") return 60;
    if(id==="3m") return 180;
    if(id==="5m") return 300;
    if(id==="15m") return 900;
    if(id==="30m") return 1800;
    if(id==="45m") return 2700;
    if(id==="1h") return 3600;
    if(id==="2h") return 7200;
    if(id==="4h") return 14400;
    if(id==="12h") return 43200;
    if(id==="1d") return 86400;
    if(id==="2d") return 2*86400;
    if(id==="3d") return 3*86400;
    if(id==="5d") return 5*86400;
    if(id==="1w") return 5*86400;
    if(id==="2w") return 10*86400;
    if(id==="1M") return 20*86400;
    if(id==="3M") return 60*86400;
    return 86400;
  }
  function barsFitTf(d, tfId){
    if(!d||d.length<2) return false;
    var id=spec(tfId)[0], g=medianGap(d);
    if(/^(1s|1m|3m|5m|15m|30m|45m|1h|2h|4h|12h)$/.test(id)){
      if(!g) return false;
      var exp=expectedGap(id);
      return g <= exp*6 && g < 20*3600;
    }
    return true;
  }
  /* 2026-12-16 (ops 8098): a stock trades one 12h bar a session, so its 12h (and, with no extended hours, 4h) bars are spaced like daily
     bars and the spacing test above refused them whenever the data proxy answered from FMP: the view stayed on the previous interval.
     The proxy's /ohlc names the span and size it built; bars it says are hourly, at most a weekend apart, are the asked bars. */
  function provenIntraday(raw, ws, url, d){
    return !!(raw && ws && ws.span!=="day" && String(url||"").indexOf(PROXY+"/ohlc?")===0 && raw.span===ws.span && Number(raw.mult)===ws.mult && medianGap(d)>0 && medianGap(d)<=4*86400);
  }
  function resampleToTf(d, tfId){
    var scalar=!!(d&&d.length&&d.every(function(b){return Array.isArray(b.observation_ordinals);}));
    if(!d || (d.length<2&&!scalar)) return d||[];
    var id=spec(tfId)[0];
    if(!/^(2d|3d|5d|1w|2w|1M|3M)$/.test(id)) return d;
    var step=0, i0;
    if(d.length>=3){
      var gaps=[], n0=Math.min(d.length-1, 80);
      for(i0=d.length-n0;i0<d.length;i0++) if(i0>0) gaps.push(d[i0].time-d[i0-1].time);
      gaps.sort(function(a,b){ return a-b; });
      step=gaps[Math.floor(gaps.length/2)]||0;
    }
    var need=id==="1w"?5*86400: id==="2w"?10*86400: id==="1M"?20*86400: id==="3M"?70*86400: id==="2d"?1.5*86400: id==="3d"?2.5*86400: id==="5d"?4*86400: 0;
    if(!scalar && need && step>=need) return d;
    function weekMon(t){
      var dt=new Date(t*1000), day=dt.getUTCDay(), diff=(day+6)%7;
      dt.setUTCDate(dt.getUTCDate()-diff); dt.setUTCHours(0,0,0,0);
      return Math.floor(dt.getTime()/1000);
    }
    function bucket(t){
      var dt=new Date(t*1000);
      if(id==="1w") return weekMon(t);
      if(id==="2w"){ var w=weekMon(t); return scalar?345600+Math.floor((w-345600)/1209600)*1209600:w-((Math.floor(w/86400)%14)*86400); }
      if(id==="1M" || id==="3M"){dt.setUTCDate(1);if(id==="3M")dt.setUTCMonth(Math.floor(dt.getUTCMonth()/3)*3);dt.setUTCHours(0,0,0,0);return Math.floor(dt.getTime()/1000);}
      var n=parseInt(id,10)||1;
      return Math.floor(t/(n*86400))*(n*86400);
    }
    var map={}, order=[], i;
    for(i=0;i<d.length;i++){
      var b=d[i], k=bucket(b.time);
      if(!map[k]){ map[k]={time:k,open:b.open,high:b.high,low:b.low,close:b.close,volume:b.observation_ordinals?null:reportedVolume(b.volume)}; if(b.observation_ordinals)map[k].observation_ordinals=b.observation_ordinals.slice(); order.push(k); }
      else {
        var x=map[k];
        if(b.high>x.high) x.high=b.high;
        if(b.low<x.low) x.low=b.low;
        x.close=b.close;
        if(x.observation_ordinals && b.observation_ordinals)x.observation_ordinals=x.observation_ordinals.concat(b.observation_ordinals);
        else x.volume=volumeTotal(x.volume,b.volume);
      }
    }
    var grouped=order.map(function(k){ return map[k]; });
    // Scalar calendars can precede the Unix epoch; market-bar validation rejects them.
    return d.every(function(b){return Array.isArray(b.observation_ordinals);}) ? grouped.sort(function(a,b){return a.time-b.time;}) : uniq(grouped);
  }
  function loadJSON(k, fb){ try{ if(window.jhWatchlistStore && [CUSTOM_KEY,FAV_KEY,FLAG_KEY].indexOf(k)>=0){var saved=window.jhWatchlistStore.read(k);return k===FLAG_KEY?Object.assign(Object.create(null),saved):saved;} var x=JSON.parse(localStorage.getItem(k)||""); return x||fb; }catch(e){ return fb; } }
  function saveJSON(k,v){ try{ localStorage.setItem(k, JSON.stringify(v)); }catch(e){} }
  function allTools(){ var a=[]; GROUPS.forEach(function(g){ a=a.concat(g.tools); }); return a; }
  function toolName(k){ var t=allTools().filter(function(x){return x[0]===k;})[0]; return t?t[2]:k; }
  function needPts(k){
    if(/^(hline|vline|hray|text|pricelbl|note|flag|arrowmark|sticker|buy|sell|avwap)$/.test(k)) return 1;
    if(/^(channel|disjoint|flattop|pitchfork|schiff|triangle|rtop|rbot)$/.test(k)) return 3;
    if(k==="xabcd"||k==="gartley") return 5; if(k==="elliott") return 6; if(k==="abcd") return 4; if(k==="hs") return 7;
    if(k==="polyline"||k==="brush"||k==="highlight"||k==="path"||k==="curve") return 99;
    if(k==="cursor"||k==="cross"||k==="dot"||k==="eraser") return 0;
    return 2;
  }

  function sma(d,n){ var o=[],s=0; for(var i=0;i<d.length;i++){ s+=d[i].close; if(i>=n)s-=d[i-n].close; if(i>=n-1)o.push({time:d[i].time,value:s/n}); } return o; }
  function ema(d,n){
    if(!d||!d.length||n<1) return [];
    var o=[], k=2/(n+1), i, p, s=0;
    if(d.length<n){
      p=d[0].close;
      for(i=0;i<d.length;i++){ p=d[i].close*k+p*(1-k); }
      o.push({time:d[d.length-1].time,value:p});
      return o;
    }
    for(i=0;i<n;i++) s+=d[i].close;
    p=s/n;
    o.push({time:d[n-1].time,value:p});
    for(i=n;i<d.length;i++){ p=d[i].close*k+p*(1-k); o.push({time:d[i].time,value:p}); }
    return o;
  }
  function wma(d,n){ var o=[],i,j; for(i=0;i<d.length;i++){ if(i+1<n)continue; var s=0,w=0; for(j=0;j<n;j++){ var ww=j+1; s+=d[i-n+1+j].close*ww; w+=ww; } o.push({time:d[i].time,value:s/w}); } return o; }
  function hull(d,n){ var n2=Math.max(1,Math.round(n/2)), ns=Math.max(1,Math.round(Math.sqrt(n))); var e1=wma(d,n2), e2=wma(d,n), map={},i; for(i=0;i<e2.length;i++) map[e2[i].time]=e2[i].value; var raw=[]; for(i=0;i<e1.length;i++) if(map[e1[i].time]!=null) raw.push({time:e1[i].time,close:2*e1[i].value-map[e1[i].time]}); return wma(raw,ns); }
  function vwma(d,n){
    if(!completeVolumes(d))return []; var o=[],i,j; for(i=0;i<d.length;i++){ if(i+1<n)continue; var pv=0,vv=0; for(j=i-n+1;j<=i;j++){ pv+=d[j].close*d[j].volume; vv+=d[j].volume; } if(vv)o.push({time:d[i].time,value:pv/vv}); } return o; }
  /* VWAP, its bands and TWAP start again where a trader would start them: each day on minute and hour charts, each January on daily charts; weeks and longer run from the first bar */
  function anchorOf(d){ return dayBars(d)?(barGap(d)<6*86400?"year":"all"):"day"; }
  function vwap(d){ return periodVwap(d, anchorOf(d)); }
  function twap(d){ var o=[],s=0,c=0,i,a=anchorOf(d),dl=dayBars(d),key=null; for(i=0;i<d.length;i++){ var k=periodKey(d[i].time,a,dl); if(k!==key){ key=k; s=0; c=0; } s+=(d[i].high+d[i].low+d[i].close)/3; c++; o.push({time:d[i].time,value:s/c}); } return o; }
  function cvd(d){
    if(!completeVolumes(d))return []; var o=[],v=0,i; for(i=0;i<d.length;i++){ var hl=d[i].high-d[i].low; var buy=hl? ((d[i].close-d[i].low)/hl)*d[i].volume : d[i].volume*0.5; v+= buy-(d[i].volume-buy); o.push({time:d[i].time,value:v}); } return o; }
  function rvolSeries(d,n){
    if(!Array.isArray(d))return [];
    var out=[],i,value;
    for(i=0;i<d.length;i++){
      if(!d[i]||typeof d[i].time!=="number"||!Number.isFinite(d[i].time)||(i&&d[i].time<=d[i-1].time))return [];
      value=rvolAt(d,i,n);
      out.push(value===null?{time:d[i].time}:{time:d[i].time,value:value});
    }
    return out;
  }
  /* 2027-01-01 indicator review (Khalid: "review all the indicators and see if you can improve any"): each formula below was held against
     its author's rule and TA-Lib on real bars (tests/chart-indicator-math.test.js). Bars of a day or longer keep their own UTC date. */
  function barGap(d){ var g=[],i,n=(d||[]).length; for(i=Math.max(1,n-60);i<n;i++) g.push(d[i].time-d[i-1].time); g.sort(function(a,b){return a-b;}); return g.length?g[g.length>>1]:86400; }
  function dayBars(d){ return barGap(d)>=20*3600; }
  function barsPerYear(d){
    var g=barGap(d), n=(d||[]).length, i, w=0, c=0, yrs;
    if(g>=80*86400) return 4; if(g>=25*86400) return 12; if(g>=6*86400) return 52;
    if(g>=20*3600){ for(i=Math.max(0,n-60);i<n;i++){ c++; if(new Date(d[i].time*1000).getUTCDay()%6===0) w++; } return w>c/7?365:252; }
    i=Math.max(0,n-5001); yrs=n>1?(d[n-1].time-d[i].time)/31557600:0;
    return yrs>0.02?(n-1-i)/yrs:252*23400/Math.max(1,g);
  }
  function nextTimes(d,k){
    var g=barGap(d), t=d[d.length-1].time, o=[], five=g>=20*3600&&g<6*86400&&barsPerYear(d)===252, x;
    while(o.length<k){
      if(g>=25*86400){ x=new Date(t*1000); x.setUTCDate(1); x.setUTCMonth(x.getUTCMonth()+(g>=80*86400?3:1)); t=Math.floor(x.getTime()/1000); }
      else { t+=g; if(five) while(new Date(t*1000).getUTCDay()%6===0) t+=86400; }
      o.push(t);
    }
    return o;
  }
  function wilderOf(a,n){ var o=new Array(a.length), s=0, i; for(i=0;i<a.length;i++){ if(i<n){ s+=a[i]; o[i]=i===n-1?(s/=n):null; } else o[i]=s=(s*(n-1)+a[i])/n; } return o; }
  function trOf(d){ return d.map(function(b,i){ var p=i?d[i-1].close:b.close; return Math.max(b.high-b.low, Math.abs(b.high-p), Math.abs(b.low-p)); }); }
  function asClose(a){ return a.map(function(p){ return {time:p.time,close:p.value}; }); }
  function atr(d,n){ var w=wilderOf(trOf(d),n), o=[], i; for(i=n-1;i<d.length;i++) o.push({time:d[i].time,value:w[i]}); return o; }
  function rsi(d,n){ var o=[],g=0,l=0,i; for(i=1;i<d.length;i++){ var ch=d[i].close-d[i-1].close, gv=Math.max(ch,0), lv=Math.max(-ch,0); if(i<=n){ g+=gv; l+=lv; if(i===n){ g/=n; l/=n; o.push({time:d[i].time,value:l?100-100/(1+g/l):100}); } } else { g=(g*(n-1)+gv)/n; l=(l*(n-1)+lv)/n; o.push({time:d[i].time,value:l?100-100/(1+g/l):100}); } } return o; }
  function macd(d,fast,slow,sig){
    fast=fast||12; slow=slow||26; sig=sig||9;
    var e12=ema(d,fast), e26=ema(d,slow), m=[], map={},i;
    for(i=0;i<e26.length;i++) map[e26[i].time]=e26[i].value;
    for(i=0;i<e12.length;i++) if(map[e12[i].time]!=null) m.push({time:e12[i].time,value:e12[i].value-map[e12[i].time]});
    var sigL=ema(m.map(function(p){return {time:p.time,close:p.value};}),sig), sm={};
    for(i=0;i<sigL.length;i++) sm[sigL[i].time]=sigL[i].value;
    var hist=[];
    for(i=0;i<m.length;i++) if(sm[m[i].time]!=null) hist.push({time:m[i].time, macd:m[i].value, signal:sm[m[i].time], hist:m[i].value-sm[m[i].time]});
    return hist;
  }
  function stoch(d,n,k,dper){ k=k||3; var kv=[],i,j; for(i=0;i<d.length;i++){ if(i+1<n) continue; var hi=-1e99,lo=1e99; for(j=i-n+1;j<=i;j++){ if(d[j].high>hi)hi=d[j].high; if(d[j].low<lo)lo=d[j].low; } kv.push({time:d[i].time,value:hi===lo?50:((d[i].close-lo)/(hi-lo))*100}); } return sma(kv.map(function(p){return {time:p.time,close:p.value};}),k); }
  function stochRsi(d,n){ n=n||14; var r=rsi(d,n); return stoch(r.map(function(p){return {time:p.time,high:p.value,low:p.value,close:p.value};}),n,3); }
  function heikin(d){ var o=[],i; for(i=0;i<d.length;i++){ var b=d[i], hc=(b.open+b.high+b.low+b.close)/4, ho=i? (o[i-1].open+o[i-1].close)/2 : (b.open+b.close)/2; o.push({time:b.time,open:ho,high:Math.max(b.high,ho,hc),low:Math.min(b.low,ho,hc),close:hc,volume:b.volume}); } return o; }
  function supertrend(d,n,m){ n=n||10; m=m||3; var a=atr(d,n), o=[],i,map={}; for(i=0;i<a.length;i++) map[a[i].time]=a[i].value; var up=null,dn=null,dir=1; for(i=0;i<d.length;i++){ var at=map[d[i].time]; if(at==null) continue; var mid=(d[i].high+d[i].low)/2, bu=mid+m*at, bd=mid-m*at, pc=i?d[i-1].close:d[i].close; up=up==null||bd>up||pc<up?bd:up; dn=dn==null||bu<dn||pc>dn?bu:dn; if(d[i].close>dn) dir=1; else if(d[i].close<up) dir=-1; o.push({time:d[i].time,value:dir>0?up:dn,dir:dir,color:dir>0?UP:DN}); } return o; }
  function ichimoku(d){
    function mid(len,i){ if(i<len-1) return null; var hi=-1e99,lo=1e99,j; for(j=i-len+1;j<=i;j++){ if(d[j].high>hi)hi=d[j].high; if(d[j].low<lo)lo=d[j].low; } return (hi+lo)/2; }
    var conv=[],base=[],spanA=[],spanB=[],chikou=[],i, off=25, nx=d&&d.length?nextTimes(d,off):[];
    for(i=0;i<(d||[]).length;i++){
      var c=mid(9,i), b=mid(26,i), q=mid(52,i), t=i+off<d.length?d[i+off].time:nx[i+off-d.length];
      if(c!=null) conv.push({time:d[i].time,value:c});
      if(b!=null){ base.push({time:d[i].time,value:b}); spanA.push({time:t,value:(c+b)/2}); }
      if(q!=null) spanB.push({time:t,value:q});
      if(i>=off) chikou.push({time:d[i-off].time,value:d[i].close});
    }
    return {conv:conv,base:base,spanA:spanA,spanB:spanB,chikou:chikou};
  }
  function sar(d,af0,afm){ af0=af0||0.02; afm=afm||0.2; if(d.length<3) return []; var o=[], up=d[1].close>=d[0].close, ep=up?d[1].high:d[1].low, af=af0, s=up?d[0].low:d[0].high, i; o.push({time:d[0].time,value:s}); for(i=1;i<d.length;i++){ s=s+af*(ep-s); s=up?Math.min(s,d[i-1].low,d[Math.max(0,i-2)].low):Math.max(s,d[i-1].high,d[Math.max(0,i-2)].high); if(up){ if(d[i].low<s){ up=false; s=Math.max(ep,d[i].high); ep=d[i].low; af=af0; } else { if(d[i].high>ep){ ep=d[i].high; af=Math.min(afm,af+af0); } } } else { if(d[i].high>s){ up=true; s=Math.min(ep,d[i].low); ep=d[i].high; af=af0; } else { if(d[i].low<ep){ ep=d[i].low; af=Math.min(afm,af+af0); } } } o.push({time:d[i].time,value:s}); } return o; }
  function bbands(d,n,k){ n=n||20; k=k||2; var m=sma(d,n), up=[],dn=[],i,j; for(i=n-1;i<d.length;i++){ var ss=0, mv=m[i-(n-1)].value; for(j=0;j<n;j++){ var dv=d[i-j].close-mv; ss+=dv*dv; } var sd=Math.sqrt(ss/n); up.push({time:d[i].time,value:mv+k*sd}); dn.push({time:d[i].time,value:mv-k*sd}); } return {m:m,up:up,dn:dn}; }
  function keltner(d,n){ n=n||20; var m=ema(d,n), a=atr(d,n), map={},i,up=[],dn=[]; for(i=0;i<a.length;i++) map[a[i].time]=a[i].value; for(i=0;i<m.length;i++){ var at=map[m[i].time]; if(at==null) continue; up.push({time:m[i].time,value:m[i].value+2*at}); dn.push({time:m[i].time,value:m[i].value-2*at}); } return {m:m,up:up,dn:dn}; }
  function donchian(d,n){ n=n||20; var up=[],dn=[],mid=[],i,j; for(i=0;i<d.length;i++){ if(i+1<n) continue; var hi=-1e99,lo=1e99; for(j=i-n+1;j<=i;j++){ if(d[j].high>hi)hi=d[j].high; if(d[j].low<lo)lo=d[j].low; } up.push({time:d[i].time,value:hi}); dn.push({time:d[i].time,value:lo}); mid.push({time:d[i].time,value:(hi+lo)/2}); } return {m:mid,up:up,dn:dn}; }
  function envelope(d,n,pct){ n=n||20; pct=pct||0.025; var m=sma(d,n), up=[],dn=[],i; for(i=0;i<m.length;i++){ up.push({time:m[i].time,value:m[i].value*(1+pct)}); dn.push({time:m[i].time,value:m[i].value*(1-pct)}); } return {m:m,up:up,dn:dn}; }
  /* the day, week or month just finished: on minute and hour charts the day before, not the bar before */
  function lastSession(d){
    var n=d.length, last=d[n-1], i, k, kp=null, o=null, op=last.open;
    if(dayBars(d)) return {b:d[n-2],open:last.open};
    k=periodKey(last.time,"day");
    for(i=n-1;i>=0;i--){ var q=periodKey(d[i].time,"day"); if(q===k){ op=d[i].open; continue; } if(kp==null){ kp=q; o={high:d[i].high,low:d[i].low,close:d[i].close,open:d[i].open}; } if(q!==kp) break; o.high=Math.max(o.high,d[i].high); o.low=Math.min(o.low,d[i].low); o.open=d[i].open; }
    return {b:o,open:op};
  }
  function pivots(d){ if(d.length<2) return []; var b=lastSession(d).b; if(!b) return []; var pp=(b.high+b.low+b.close)/3, r1=2*pp-b.low, s1=2*pp-b.high, r2=pp+(b.high-b.low), s2=pp-(b.high-b.low); var t=d[d.length-1].time; return {pp:{time:t,value:pp},r1:{time:t,value:r1},s1:{time:t,value:s1},r2:{time:t,value:r2},s2:{time:t,value:s2}}; }
  function alligator(d){ var mid=d.map(function(b){ return (b.high+b.low)/2; }); function smma(n,shift){ var w=wilderOf(mid,n), o=[], i; for(i=n-1+shift;i<d.length;i++) o.push({time:d[i].time,value:w[i-shift]}); return o; } return {jaw:smma(13,8),teeth:smma(8,5),lips:smma(5,3)}; }
  function zigzag(d,pct){ /* turns stand on the real high or low; a turn is certain only once price has moved pct back from it, so the last leg can still move */
    pct=pct||0.05; var o=[], n=(d||[]).length, dir=0, hi=0, lo=0, i; if(!n) return o;
    function put(i,v){ if(o.length&&o[o.length-1].time===d[i].time) return; o.push({time:d[i].time,value:v}); }
    for(i=1;i<n;i++){
      if(dir>=0&&d[i].high>=d[hi].high) hi=i;
      if(dir<=0&&d[i].low<=d[lo].low) lo=i;
      if(dir>=0&&hi<i&&d[i].low<=d[hi].high*(1-pct)){ if(!o.length&&lo<hi) put(lo,d[lo].low); put(hi,d[hi].high); dir=-1; lo=i; }
      else if(dir<=0&&lo<i&&d[i].high>=d[lo].low*(1+pct)){ if(!o.length&&hi<lo) put(hi,d[hi].high); put(lo,d[lo].low); dir=1; hi=i; }
    }
    if(dir>0) put(hi,d[hi].high); else if(dir<0) put(lo,d[lo].low); else put(0,d[0].close);
    put(n-1,d[n-1].close);
    return o;
  }
  function linreg(d,n){ n=n||20; var o=[],i,j; for(i=0;i<d.length;i++){ if(i+1<n) continue; var sx=0,sy=0,sxy=0,sx2=0; for(j=0;j<n;j++){ sx+=j; sy+=d[i-n+1+j].close; sxy+=j*d[i-n+1+j].close; sx2+=j*j; } var den=n*sx2-sx*sx, sl=den?(n*sxy-sx*sy)/den:0, ic=(sy-sl*sx)/n; o.push({time:d[i].time,value:ic+sl*(n-1)}); } return o; }
  function cci(d,n){ n=n||20; var tp=d.map(function(b){return {time:b.time,close:(b.high+b.low+b.close)/3};}), m=sma(tp,n), o=[],i,j,map={}; for(i=0;i<m.length;i++) map[m[i].time]=m[i].value; for(i=n-1;i<d.length;i++){ var mean=map[d[i].time], md=0; for(j=0;j<n;j++) md+=Math.abs(tp[i-n+1+j].close-mean); md/=n; o.push({time:d[i].time,value:md? (tp[i].close-mean)/(0.015*md):0}); } return o; }
  function willr(d,n){ n=n||14; var o=[],i,j; for(i=0;i<d.length;i++){ if(i+1<n) continue; var hi=-1e99,lo=1e99; for(j=i-n+1;j<=i;j++){ if(d[j].high>hi)hi=d[j].high; if(d[j].low<lo)lo=d[j].low; } o.push({time:d[i].time,value:hi===lo?0: -100*(hi-d[i].close)/(hi-lo)}); } return o; }
  function mfi(d,n){
    if(!completeVolumes(d))return []; n=n||14; var o=[],pos=[],neg=[],i; for(i=1;i<d.length;i++){ var tp=(d[i].high+d[i].low+d[i].close)/3, ptp=(d[i-1].high+d[i-1].low+d[i-1].close)/3, mf=tp*d[i].volume; pos.push(tp>ptp?mf:0); neg.push(tp<ptp?mf:0); if(i>=n){ var ps=0,ng=0,j; for(j=i-n;j<i;j++){ ps+=pos[j]; ng+=neg[j]; } o.push({time:d[i].time,value:ng?100-100/(1+ps/ng):100}); } } return o; }
  function obv(d){
    if(!Array.isArray(d))return [];
    var out=[],total=0,broken=false,i,b,step,next;
    for(i=0;i<d.length;i++){
      b=d[i];
      if(!b||typeof b.time!=="number"||!Number.isFinite(b.time)||(i&&b.time<=d[i-1].time))return [];
      if(typeof b.close!=="number"||!Number.isFinite(b.close))broken=true;
      // The first point is an explicit zero anchor, not signed first-bar volume.
      if(i&&!broken){
        if(typeof b.volume!=="number"||!Number.isFinite(b.volume)||b.volume<0)broken=true;
        else{
          step=b.close>d[i-1].close?b.volume:b.close<d[i-1].close?-b.volume:0;
          next=total+step;
          if(!Number.isFinite(next)||(step!==0&&next===total))broken=true;
          else total=next;
        }
      }
      out.push(broken?{time:b.time}:{time:b.time,value:total});
    }
    return out;
  }
  function adline(d){
    if(!completeVolumes(d))return []; var o=[],v=0,i; for(i=0;i<d.length;i++){ var hl=d[i].high-d[i].low; v+= hl? ((d[i].close-d[i].low)-(d[i].high-d[i].close))/hl*d[i].volume : 0; o.push({time:d[i].time,value:v}); } return o; }
  function cmf(d,n){
    if(!completeVolumes(d))return []; n=n||20; var o=[],i,j; for(i=0;i<d.length;i++){ if(i+1<n) continue; var mf=0,vol=0; for(j=i-n+1;j<=i;j++){ var hl=d[j].high-d[j].low; mf+= hl? ((d[j].close-d[j].low)-(d[j].high-d[j].close))/hl*d[j].volume : 0; vol+=d[j].volume; } o.push({time:d[i].time,value:vol?mf/vol:0}); } return o; }
  function adx(d,n){ return dmi(d,n).map(function(p){ return {time:p.time,value:p.adx}; }); }
  function ao(d){ var mid=d.map(function(b){return {time:b.time,close:(b.high+b.low)/2};}); var f=sma(mid,5), s=sma(mid,34), map={},i,o=[]; for(i=0;i<s.length;i++) map[s[i].time]=s[i].value; for(i=0;i<f.length;i++) if(map[f[i].time]!=null) o.push({time:f[i].time,value:f[i].value-map[f[i].time]}); return o; }
  function mom(d,n){ n=n||10; var o=[],i; for(i=n;i<d.length;i++) o.push({time:d[i].time,value:d[i].close-d[i-n].close}); return o; }
  function roc(d,n){ n=n||12; var o=[],i; for(i=n;i<d.length;i++) if(d[i-n].close) o.push({time:d[i].time,value:(d[i].close/d[i-n].close-1)*100}); return o; }
  function aroon(d,n){ return aroonFull(d,n).up; }
  function uo(d){ var bp=[0],tr=[0],i,o=[],k=[7,14,28],s=[[0,0],[0,0],[0,0]]; for(i=1;i<d.length;i++){ var mn=Math.min(d[i].low,d[i-1].close); bp.push(d[i].close-mn); tr.push(Math.max(d[i].high,d[i-1].close)-mn); k.forEach(function(n,j){ s[j][0]+=bp[i]; s[j][1]+=tr[i]; if(i>n){ s[j][0]-=bp[i-n]; s[j][1]-=tr[i-n]; } }); if(i>=28){ var r=s.map(function(x){ return x[1]>0?x[0]/x[1]:0; }); o.push({time:d[i].time,value:100*(4*r[0]+2*r[1]+r[2])/7}); } } return o; }
  function trix(d,n){ n=n||15; var e1=ema(d,n), e2=ema(e1.map(function(p){return {time:p.time,close:p.value};}),n), e3=ema(e2.map(function(p){return {time:p.time,close:p.value};}),n), o=[],i; for(i=1;i<e3.length;i++) if(e3[i-1].value) o.push({time:e3[i].time,value:(e3[i].value-e3[i-1].value)/e3[i-1].value*100}); return o; }
  function chaikin(d){ var ad=adline(d); var e3=ema(ad.map(function(p){return {time:p.time,close:p.value};}),3), e10=ema(ad.map(function(p){return {time:p.time,close:p.value};}),10), map={},i,o=[]; for(i=0;i<e10.length;i++) map[e10[i].time]=e10[i].value; for(i=0;i<e3.length;i++) if(map[e3[i].time]!=null) o.push({time:e3[i].time,value:e3[i].value-map[e3[i].time]}); return o; }
  function force(d,n){
    if(!completeVolumes(d))return []; n=n||13; var raw=[],i; for(i=1;i<d.length;i++) raw.push({time:d[i].time,close:(d[i].close-d[i-1].close)*d[i].volume}); return ema(raw,n); }
  function ppo(d){ var e12=ema(d,12), e26=ema(d,26), map={},i,o=[]; for(i=0;i<e26.length;i++) map[e26[i].time]=e26[i].value; for(i=0;i<e12.length;i++) if(map[e12[i].time]) o.push({time:e12[i].time,value:(e12[i].value-map[e12[i].time])/map[e12[i].time]*100}); return o; }
  function tsi(d){ var mom=[],i; for(i=1;i<d.length;i++) mom.push({time:d[i].time,close:d[i].close-d[i-1].close}); var again=function(x){ return ema(ema(x,25).map(function(p){return {time:p.time,close:p.value};}),13); }; /* 2026-12-22: the second smoothing was given lines without closes, so TSI drew nothing */ var ds=again(mom), abs=again(mom.map(function(p){return {time:p.time,close:Math.abs(p.close)};})), map={},o=[]; for(i=0;i<abs.length;i++) map[abs[i].time]=abs[i].value; for(i=0;i<ds.length;i++) if(map[ds[i].time]) o.push({time:ds[i].time,value:100*ds[i].value/map[ds[i].time]}); return o; }
  function dpo(d,n){ n=n||20; var m=sma(d,n), shift=Math.floor(n/2)+1, o=[],i; for(i=0;i<m.length;i++){ var idx=i+(n-1)-shift; if(idx>=0 && idx<d.length) o.push({time:d[idx].time,value:d[idx].close-m[i].value}); } return o; }
  function dema(d,n){ var e1=ema(d,n), e2=ema(e1.map(function(p){return {time:p.time,close:p.value};}),n), map={},i,o=[]; for(i=0;i<e2.length;i++) map[e2[i].time]=e2[i].value; for(i=0;i<e1.length;i++) if(map[e1[i].time]!=null) o.push({time:e1[i].time,value:2*e1[i].value-map[e1[i].time]}); return o; }
  function tema(d,n){ var e1=ema(d,n), e2=ema(e1.map(function(p){return {time:p.time,close:p.value};}),n), e3=ema(e2.map(function(p){return {time:p.time,close:p.value};}),n), m2={},m3={},i,o=[]; for(i=0;i<e2.length;i++) m2[e2[i].time]=e2[i].value; for(i=0;i<e3.length;i++) m3[e3[i].time]=e3[i].value; for(i=0;i<e1.length;i++) if(m2[e1[i].time]!=null&&m3[e1[i].time]!=null) o.push({time:e1[i].time,value:3*e1[i].value-3*m2[e1[i].time]+m3[e1[i].time]}); return o; }
  function t3ma(d,n,v){ v=v==null?0.7:v; var e=[ema(d,n)], k, m=[], i, o=[]; for(k=1;k<6;k++) e.push(ema(asClose(e[k-1]),n)); for(k=2;k<6;k++){ m[k]={}; for(i=0;i<e[k].length;i++) m[k][e[k][i].time]=e[k][i].value; } var c1=-v*v*v, c2=3*v*v+3*v*v*v, c3=-6*v*v-3*v-3*v*v*v, c4=1+3*v+v*v*v+3*v*v; for(i=0;i<e[5].length;i++){ var t=e[5][i].time; if(m[2][t]!=null&&m[3][t]!=null&&m[4][t]!=null) o.push({time:t,value:c1*m[5][t]+c2*m[4][t]+c3*m[3][t]+c4*m[2][t]}); } return o; }
  function mcginley(d,n){ n=n||14; if(!d.length) return []; var o=[], md=d[0].close, i; for(i=0;i<d.length;i++){ var k=n*Math.pow(d[i].close/(md||1e-12),4); md=md+(d[i].close-md)/Math.max(k,1); if(i>=n-1) o.push({time:d[i].time,value:md}); } return o; }
  function fractals(d){ var up=[],dn=[],i; for(i=2;i<d.length-2;i++){ if(d[i].high>d[i-1].high&&d[i].high>d[i-2].high&&d[i].high>d[i+1].high&&d[i].high>d[i+2].high) up.push({time:d[i].time,value:d[i].high}); if(d[i].low<d[i-1].low&&d[i].low<d[i-2].low&&d[i].low<d[i+1].low&&d[i].low<d[i+2].low) dn.push({time:d[i].time,value:d[i].low}); } return {up:up,dn:dn}; }
  function squeeze(d,n,bbMult,kcMult){
    n=n||20; bbMult=bbMult||2; kcMult=kcMult||1.5;
    var bb=bbands(d,n,bbMult);
    var tr=[],i,prev;
    for(i=0;i<d.length;i++){
      prev=i?d[i-1].close:d[i].close;
      tr.push({time:d[i].time,close:Math.max(d[i].high-d[i].low, Math.abs(d[i].high-prev), Math.abs(d[i].low-prev))});
    }
    var ma=sma(d,n), rangema=sma(tr,n), rm={}, mm={};
    rangema.forEach(function(p){ rm[p.time]=p.value; });
    ma.forEach(function(p){ mm[p.time]=p.value; });
    var o=[];
    for(i=0;i<bb.up.length;i++){
      var t=bb.up[i].time;
      if(rm[t]==null||mm[t]==null) continue;
      var uk=mm[t]+kcMult*rm[t], lk=mm[t]-kcMult*rm[t];
      o.push({time:t,value:(bb.dn[i].value>lk && bb.up[i].value<uk)?1:0});
    }
    return o;
  }
  function ttmSqueeze(d,n,bbMult,kcMult){
    n=n||20; bbMult=bbMult||2; kcMult=kcMult||1.5;
    var sq=squeeze(d,n,bbMult,kcMult);
    var mom=[], i, j;
    for(i=n;i<d.length;i++){
      var hi=-1e99, lo=1e99, s=0;
      for(j=i-n+1;j<=i;j++){ if(d[j].high>hi)hi=d[j].high; if(d[j].low<lo)lo=d[j].low; s+=d[j].close; }
      var mid=((hi+lo)/2 + s/n)/2;
      mom.push({time:d[i].time, close:d[i].close-mid});
    }
    var lr=linreg(mom, n);
    var sm={}; sq.forEach(function(p){ sm[p.time]=p.value; });
    return lr.map(function(p){ return {time:p.time, value:p.value, squeeze: sm[p.time]?1:0}; });
  }
  function bbWidthAvg(bw,n){
    n=n||20; var o=[], s=0, i;
    for(i=0;i<bw.length;i++){ s+=bw[i].value; if(i>=n) s-=bw[i-n].value; if(i>=n-1) o.push({time:bw[i].time,value:s/n}); }
    return o;
  }
  function bbWidthSeries(d,n,k){
    var bb=bbands(d,n||20,k||2), o=[],i, mmap={};
    (bb.m||[]).forEach(function(p){ mmap[p.time]=p.value; });
    for(i=0;i<bb.up.length;i++){
      var t=bb.up[i].time, mid=mmap[t];
      if(mid==null) mid=(bb.up[i].value+bb.dn[i].value)/2;
      o.push({time:t,value:mid?100*(bb.up[i].value-bb.dn[i].value)/Math.abs(mid):0});
    }
    return o;
  }
  function bbTight(bw,n){ /* the 15th percentile of the last n widths, worked out with what was known on each bar */
    var w=[], o=[], i, at=function(v){ var lo=0, hi=w.length; while(lo<hi){ var m=(lo+hi)>>1; if(w[m]<v) lo=m+1; else hi=m; } return lo; };
    for(i=0;i<bw.length;i++){ w.splice(at(bw[i].value),0,bw[i].value); if(i>=n) w.splice(at(bw[i-n].value),1); o.push({time:bw[i].time,value:w[Math.floor((w.length-1)*0.15)]}); }
    return o;
  }
  function vortex(d,n){ n=n||14; var o=[],i,j; for(i=n;i<d.length;i++){ var vp=0,vm=0,tr=0; for(j=i-n+1;j<=i;j++){ vp+=Math.abs(d[j].high-d[j-1].low); vm+=Math.abs(d[j].low-d[j-1].high); tr+=Math.max(d[j].high-d[j].low, Math.abs(d[j].high-d[j-1].close), Math.abs(d[j].low-d[j-1].close)); } o.push({time:d[i].time,value:tr?vp/tr:0}); } return o; }
  function elder(d,n){ n=n||13; var e=ema(d,n), map={},i,o=[]; for(i=0;i<e.length;i++) map[e[i].time]=e[i].value; for(i=0;i<d.length;i++) if(map[d[i].time]!=null) o.push({time:d[i].time,value:d[i].high-map[d[i].time]}); return o; }
  function kst(d){ function sm(n,k){ var m={}; sma(asClose(roc(d,n)),k).forEach(function(p){ m[p.time]=p.value; }); return m; } var a=sm(10,10), b=sm(15,10), c=sm(20,10), e=sm(30,15), o=[]; d.forEach(function(x){ var t=x.time; if(a[t]!=null&&b[t]!=null&&c[t]!=null&&e[t]!=null) o.push({time:t,value:a[t]+2*b[t]+3*c[t]+4*e[t]}); }); return o; }
  function fisher(d,n){ n=n||10; var o=[],i,j,v=0,f=0,mid=d.map(function(b){ return (b.high+b.low)/2; }); for(i=n-1;i<d.length;i++){ var hi=-1e99,lo=1e99; for(j=i-n+1;j<=i;j++){ if(mid[j]>hi)hi=mid[j]; if(mid[j]<lo)lo=mid[j]; } v=0.66*((hi>lo?(mid[i]-lo)/(hi-lo):0.5)-0.5)+0.67*v; v=Math.max(-0.999,Math.min(0.999,v)); f=0.5*Math.log((1+v)/(1-v))+0.5*f; o.push({time:d[i].time,value:f}); } return o; }
  function rvi(d,n){ n=n||10; function sw(g){ return d.map(function(b,i){ return i<3?null:(g(d[i])+2*g(d[i-1])+2*g(d[i-2])+g(d[i-3]))/6; }); } var a=sw(function(b){ return b.close-b.open; }), h=sw(function(b){ return b.high-b.low; }), o=[], x=0, y=0, i; for(i=3;i<d.length;i++){ x+=a[i]; y+=h[i]; if(i>=n+3){ x-=a[i-n]; y-=h[i-n]; } if(i>=n+2) o.push({time:d[i].time,value:y>0?x/y:0}); } return o; }
  function swmaOf(a){ var o=[], i; for(i=3;i<a.length;i++) o.push({time:a[i].time,value:(a[i].value+2*a[i-1].value+2*a[i-2].value+a[i-3].value)/6}); return o; }
  function cmo(d,n){ n=n||14; var o=[],i; for(i=n;i<d.length;i++){ var up=0,dn=0,j; for(j=0;j<n;j++){ var ch=d[i-j].close-d[i-j-1].close; if(ch>0) up+=ch; else dn-=ch; } o.push({time:d[i].time,value:(up+dn)?100*(up-dn)/(up+dn):0}); } return o; }
  function massIndex(d,n){ n=n||25; var hl=d.map(function(b){return {time:b.time,close:b.high-b.low};}); var e1=ema(hl,9), e2=ema(e1.map(function(p){return {time:p.time,close:p.value};}),9), ratio=[],i,map={}; for(i=0;i<e2.length;i++) map[e2[i].time]=e2[i].value; for(i=0;i<e1.length;i++) if(map[e1[i].time]) ratio.push({time:e1[i].time,value:e1[i].value/map[e1[i].time]}); var o=[],s=0; for(i=0;i<ratio.length;i++){ s+=ratio[i].value; if(i>=n) s-=ratio[i-n].value; if(i>=n-1) o.push({time:ratio[i].time,value:s}); } return o; }
  function coppock(d){ var r14=roc(d,14), r11=roc(d,11), map={},i,sum=[]; for(i=0;i<r11.length;i++) map[r11[i].time]=r11[i].value; for(i=0;i<r14.length;i++) if(map[r14[i].time]!=null) sum.push({time:r14[i].time,close:r14[i].value+map[r14[i].time]}); return wma(sum,10); }
  function chandelier(d,n,m){ /* the stop of the side that is on: under the highest high in a rise, over the lowest low in a fall; it only moves the trend's way until price closes through it */
    n=n||22; m=m||3; var w=wilderOf(trOf(d),n), o=[], i, j, up=null, dn=null, dir=1; for(i=n-1;i<d.length;i++){ var hi=-1e99, lo=1e99, pc=i?d[i-1].close:d[i].close; for(j=i-n+1;j<=i;j++){ if(d[j].high>hi) hi=d[j].high; if(d[j].low<lo) lo=d[j].low; } var a=hi-m*w[i], b=lo+m*w[i], pu=up, pd=dn; up=up!=null&&pc>up?Math.max(a,up):a; dn=dn!=null&&pc<dn?Math.min(b,dn):b; if(pd!=null&&d[i].close>pd) dir=1; else if(pu!=null&&d[i].close<pu) dir=-1; o.push({time:d[i].time,value:dir>0?up:dn,dir:dir,color:dir>0?UP:DN}); } return o; }
  function vwapBands(d,n,k){ /* k = volume-weighted standard deviations from the VWAP since its start */
    k=k||2; var mid=[], up=[], dn=[], a=anchorOf(d), dl=dayBars(d), key=null, pv=0, vv=0, p2=0, i; if(!completeVolumes(d)) return {m:mid,up:up,dn:dn};
    for(i=0;i<d.length;i++){ var q=periodKey(d[i].time,a,dl), tp=(d[i].high+d[i].low+d[i].close)/3, v=d[i].volume||0; if(q!==key){ key=q; pv=vv=p2=0; } pv+=tp*v; vv+=v; p2+=tp*tp*v; if(!vv) continue; var w=pv/vv, sd=Math.sqrt(Math.max(0,p2/vv-w*w)), t=d[i].time; mid.push({time:t,value:w}); up.push({time:t,value:w+k*sd}); dn.push({time:t,value:w-k*sd}); }
    return {m:mid,up:up,dn:dn};
  }
  function camarilla(d){ if(d.length<2) return null; var b=lastSession(d).b; if(!b) return null; var r=b.high-b.low, t=d[d.length-1].time; return {r3:{time:t,value:b.close+r*1.1/4}, r4:{time:t,value:b.close+r*1.1/2}, s3:{time:t,value:b.close-r*1.1/4}, s4:{time:t,value:b.close-r*1.1/2}, pp:{time:t,value:(b.high+b.low+b.close)/3}}; }
  function pearson(a,b){ var n=Math.min(a.length,b.length); if(n<8) return null; var sa=0,sb=0,i; for(i=0;i<n;i++){ sa+=a[i]; sb+=b[i]; } var ma=sa/n, mb=sb/n, num=0, da=0, db=0; for(i=0;i<n;i++){ var xa=a[i]-ma, xb=b[i]-mb; num+=xa*xb; da+=xa*xa; db+=xb*xb; } var den=Math.sqrt(da*db); return den?num/den:0; }
  function rets(d){ var o=[],i; for(i=1;i<d.length;i++) if(d[i-1].close) o.push(d[i].close/d[i-1].close-1); return o; }
  function retsByTime(d){
    var o=[], i;
    if(!d||d.length<2) return o;
    for(i=1;i<d.length;i++) if(d[i-1].close && d[i].close) o.push({t:d[i].time, r:d[i].close/d[i-1].close-1});
    return o;
  }
  function alignedRets(a, b, n){
    n=n||120;
    var ma={}, i, xa=[], xb=[];
    if(!a||!b) return [xa, xb];
    for(i=0;i<a.length;i++) ma[a[i].t]=a[i].r;
    for(i=0;i<b.length;i++) if(ma[b[i].t]!=null){ xa.push(ma[b[i].t]); xb.push(b[i].r); }
    if(xa.length>n){ xa=xa.slice(-n); xb=xb.slice(-n); }
    return [xa, xb];
  }
  function maxdd(d){ var peak=-1e99, dd=0, i; for(i=0;i<d.length;i++){ if(d[i].close>peak) peak=d[i].close; var x=peak? d[i].close/peak-1:0; if(x<dd) dd=x; } return dd; }
  function stochFull(d,n,k,dper){
    n=n||14; k=k||3; dper=dper||3;
    var raw=[],i,j;
    for(i=0;i<d.length;i++){
      if(i+1<n) continue;
      var hi=-1e99,lo=1e99;
      for(j=i-n+1;j<=i;j++){ if(d[j].high>hi)hi=d[j].high; if(d[j].low<lo)lo=d[j].low; }
      raw.push({time:d[i].time,close:hi===lo?50:((d[i].close-lo)/(hi-lo))*100});
    }
    var kline=sma(raw,k);
    var dline=sma(kline.map(function(p){return {time:p.time,close:p.value};}),dper);
    return {k:kline,d:dline};
  }
  function dmi(d,n){
    n=n||14;
    var tr=[],pdm=[],mdm=[],i;
    for(i=1;i<d.length;i++){
      var up=d[i].high-d[i-1].high, dn=d[i-1].low-d[i].low;
      pdm.push(up>dn&&up>0?up:0); mdm.push(dn>up&&dn>0?dn:0);
      tr.push(Math.max(d[i].high-d[i].low, Math.abs(d[i].high-d[i-1].close), Math.abs(d[i].low-d[i-1].close)));
    }
    function wild(a,n){ var o=[],s=0,i; for(i=0;i<a.length;i++){ if(i<n){ s+=a[i]; if(i===n-1){ s=s/n; o.push(s); } } else { s=(s*(n-1)+a[i])/n; o.push(s); } } return o; }
    var str=wild(tr,n), sp=wild(pdm,n), sm=wild(mdm,n), dx=[], pdi=[], mdi=[];
    for(i=0;i<str.length;i++){
      var p=str[i]?100*sp[i]/str[i]:0, m=str[i]?100*sm[i]/str[i]:0, sum=p+m;
      pdi.push(p); mdi.push(m); dx.push(sum?100*Math.abs(p-m)/sum:0);
    }
    var ad=wild(dx,n), o=[];
    for(i=0;i<ad.length;i++){
      var tIdx=i+n*2-1, t=d[tIdx]&&d[tIdx].time; if(!t) continue;
      var di=i+n-1;
      o.push({time:t, adx:ad[i], pdi:pdi[di]!=null?pdi[di]:pdi[pdi.length-1], mdi:mdi[di]!=null?mdi[di]:mdi[mdi.length-1]});
    }
    return o;
  }
  function aroonFull(d,n){ /* the window is the last n bars and the one before them, so it runs from 0 to 100 */
    n=n||25; var up=[],dn=[],i,j;
    for(i=n;i<d.length;i++){
      var hi=-1e99,lo=1e99,ih=i,il=i;
      for(j=i-n;j<=i;j++){ if(d[j].high>=hi){hi=d[j].high;ih=j;} if(d[j].low<=lo){lo=d[j].low;il=j;} }
      up.push({time:d[i].time,value:100*(n-(i-ih))/n});
      dn.push({time:d[i].time,value:100*(n-(i-il))/n});
    }
    return {up:up,dn:dn};
  }
  function vortexFull(d,n){
    n=n||14; var vp=[],vm=[],i,j;
    for(i=n;i<d.length;i++){
      var p=0,m=0,tr=0;
      for(j=i-n+1;j<=i;j++){
        p+=Math.abs(d[j].high-d[j-1].low); m+=Math.abs(d[j].low-d[j-1].high);
        tr+=Math.max(d[j].high-d[j].low, Math.abs(d[j].high-d[j-1].close), Math.abs(d[j].low-d[j-1].close));
      }
      vp.push({time:d[i].time,value:tr?p/tr:0}); vm.push({time:d[i].time,value:tr?m/tr:0});
    }
    return {p:vp,m:vm};
  }
  function elderFull(d,n){
    n=n||13; var e=ema(d,n), map={},i, bull=[], bear=[];
    for(i=0;i<e.length;i++) map[e[i].time]=e[i].value;
    for(i=0;i<d.length;i++) if(map[d[i].time]!=null){
      bull.push({time:d[i].time,value:d[i].high-map[d[i].time]});
      bear.push({time:d[i].time,value:d[i].low-map[d[i].time]});
    }
    return {bull:bull,bear:bear};
  }
  function bbPctB(d,n,k){
    var bb=bbands(d,n||20,k||2), cmap={}, i, o=[];
    d.forEach(function(b){ cmap[b.time]=b.close; });
    for(i=0;i<bb.up.length;i++){
      var w=bb.up[i].value-bb.dn[i].value, c=cmap[bb.up[i].time];
      o.push({time:bb.up[i].time,value:w&&c!=null?100*(c-bb.dn[i].value)/w:50});
    }
    return o;
  }
  function histVol(d,n){
    n=n||20; var o=[],i,j,py=Math.sqrt(typeof barsPerYear==='function'?barsPerYear(d):252); /* a year holds 252 trading days, 365 coin days, 52 weeks, 12 months */
    for(i=n;i<d.length;i++){
      var s=0,s2=0,c=0;
      for(j=i-n+1;j<=i;j++){
        if(!d[j-1]||!d[j-1].close||!d[j].close) continue;
        var r=Math.log(d[j].close/d[j-1].close); s+=r; s2+=r*r; c++;
      }
      if(c<2) continue;
      var mean=s/c, v=(s2-c*mean*mean)/(c-1);
      o.push({time:d[i].time,value:Math.sqrt(Math.max(0,v))*py*100});
    }
    return o;
  }
  function priceSpread(d, n){
    n=n||20;
    var raw=[], i;
    for(i=0;i<d.length;i++){
      var c=d[i].close;
      if(!c) continue;
      raw.push({time:d[i].time, close:100*(d[i].high-d[i].low)/c});
    }
    var avg=sma(raw, n), amap={}, out=[];
    for(i=0;i<avg.length;i++) amap[avg[i].time]=avg[i].value;
    for(i=0;i<raw.length;i++){
      var a=amap[raw[i].time];
      var tag="";
      out.push({time:raw[i].time, value:raw[i].close, avg:a, tag:tag});
    }
    return out;
  }
  function volDoD(d, n, mult){
    n=n||50; mult=mult||2;
    var o=[], i, j;
    if(!d||!d.length) return o;
    for(i=0;i<d.length;i++){
      var b=d[i];
      if(!b||b.time==null) continue;
      if(i<n){ o.push({time:b.time}); continue; }
      var r=rvolAt(d, i, n);
      if(r==null){ o.push({time:b.time}); continue; }
      var prev=d[i-1];
      var range=b.high-b.low;
      var loc=range>0?(b.close-b.low)/range:0.5;
      var priorLo=1e99;
      for(j=i-n;j<i;j++) if(d[j].low<priorLo) priorLo=d[j].low;
      var atLow=b.low<=priorLo;
      var down=prev && b.close<prev.close;
      var tag="";
      if(r>=mult && atLow && loc<=0.35 && down) tag="CAPIT";
      else if(r>=mult && atLow && loc>=0.55) tag="STOP";
      else if(r>=mult) tag="OUT";
      o.push({time:b.time, value:r, loc:loc, tag:tag});
    }
    return o;
  }
  function relVolRatio(d, spy, n){
    n=n||20;
    var benchName=(typeof lastBenchName==="string"&&lastBenchName)?lastBenchName:"SPX";
    var ownHv=histVol(d, n);
    var i;
    if(!spy||spy.length<n+5||!d||d.length<n+5) return {ratio:[], ownHv:ownHv, bench:benchName};
    var step=d.length>2?(d[d.length-1].time-d[0].time)/(d.length-1):86400;
    var pairs=[];
    if(step<20*3600){
      var tmap={};
      for(i=0;i<spy.length;i++) if(spy[i].close) tmap[spy[i].time]=spy[i].close;
      for(i=0;i<d.length;i++) if(tmap[d[i].time]&&d[i].close) pairs.push({time:d[i].time, a:d[i].close, s:tmap[d[i].time]});
      if(pairs.length<Math.min(30, d.length*0.3)) pairs=[];
    }
    if(!pairs.length){
      var j=alignSpy(d, spy);
      for(var k=0;k<j.length;k++) pairs.push({time:j[k].time, a:j[k].a, s:j[k].s});
    }
    if(pairs.length<n+5) return {ratio:[], ownHv:ownHv, bench:benchName};
    var nb=pairs.map(function(p){ return {time:p.time, close:p.a}; });
    var bb=pairs.map(function(p){ return {time:p.time, close:p.s}; });
    var hvN=histVol(nb, n), hvB=histVol(bb, n), bmap={}, ratio=[];
    for(i=0;i<hvB.length;i++) bmap[hvB[i].time]=hvB[i].value;
    for(i=0;i<hvN.length;i++){
      var b=bmap[hvN[i].time];
      if(b>0) ratio.push({time:hvN[i].time, value:hvN[i].value/b, own:hvN[i].value, benchV:b});
    }
    return {ratio:ratio, ownHv:ownHv, bench:benchName};
  }
  function zScore(d,n){
    n=n||20; var m=sma(d,n), o=[],i,j;
    for(i=n-1;i<d.length;i++){
      var mv=m[i-(n-1)].value, ss=0;
      for(j=0;j<n;j++){ var dv=d[i-j].close-mv; ss+=dv*dv; }
      var sd=Math.sqrt(ss/n);
      o.push({time:d[i].time,value:sd?(d[i].close-mv)/sd:0});
    }
    return o;
  }
  function avgDev(d,n,k){
    n=n||20; k=k||2; var m=sma(d,n), up1=[],dn1=[],up2=[],dn2=[],i,j;
    for(i=n-1;i<d.length;i++){
      var mv=m[i-(n-1)].value, ss=0;
      for(j=0;j<n;j++){ var dv=d[i-j].close-mv; ss+=dv*dv; }
      var sd=Math.sqrt(ss/n), t=d[i].time;
      up1.push({time:t,value:mv+sd}); dn1.push({time:t,value:mv-sd});
      up2.push({time:t,value:mv+k*sd}); dn2.push({time:t,value:mv-k*sd});
    }
    return {m:m,up1:up1,dn1:dn1,up2:up2,dn2:dn2};
  }
  function seBands(d,n,k){
    n=n||20; k=k||2; var lr=linreg(d,n), up=[],dn=[],i,j;
    for(i=0;i<d.length;i++){
      if(i+1<n) continue;
      var sx=0,sy=0,sxy=0,sx2=0;
      for(j=0;j<n;j++){ sx+=j; sy+=d[i-n+1+j].close; sxy+=j*d[i-n+1+j].close; sx2+=j*j; }
      var den=n*sx2-sx*sx, sl=den?(n*sxy-sx*sy)/den:0, ic=(sy-sl*sx)/n, se=0;
      for(j=0;j<n;j++){ var e=d[i-n+1+j].close-(ic+sl*j); se+=e*e; }
      se=Math.sqrt(se/Math.max(1,n-2)); var y=ic+sl*(n-1);
      up.push({time:d[i].time,value:y+k*se}); dn.push({time:d[i].time,value:y-k*se});
    }
    return {m:lr,up:up,dn:dn};
  }
  function atrBands(d,n,m){
    n=n||20; m=m||2; var mid=sma(d,n), a=atr(d,n), map={},i,up=[],dn=[];
    for(i=0;i<a.length;i++) map[a[i].time]=a[i].value;
    for(i=0;i<mid.length;i++){ var at=map[mid[i].time]; if(at==null) continue; up.push({time:mid[i].time,value:mid[i].value+m*at}); dn.push({time:mid[i].time,value:mid[i].value-m*at}); }
    return {m:mid,up:up,dn:dn};
  }
  function volOsc(d,f,s){
    if(!completeVolumes(d))return [];
    f=f||5; s=s||20;
    var vol=d.map(function(b){return {time:b.time,close:b.volume||0};});
    var a=sma(vol,f), b=sma(vol,s), map={},i,o=[];
    for(i=0;i<b.length;i++) map[b[i].time]=b[i].value;
    for(i=0;i<a.length;i++) if(map[a[i].time]) o.push({time:a[i].time,value:100*(a[i].value-map[a[i].time])/map[a[i].time]});
    return o;
  }
  function eom(d,n){
    if(!completeVolumes(d))return [];
    n=n||14; var raw=[],i;
    for(i=1;i<d.length;i++){
      var dist=((d[i].high+d[i].low)/2)-((d[i-1].high+d[i-1].low)/2);
      var box=(d[i].volume||0)/Math.max(1e-12,d[i].high-d[i].low);
      raw.push({time:d[i].time,close:box?1e8*dist/box:0});
    }
    return sma(raw,n);
  }
  function chaikinVol(d,n){
    n=n||10; var hl=d.map(function(b){return {time:b.time,close:b.high-b.low};});
    var e=ema(hl,n), o=[],i;
    for(i=n;i<e.length;i++) if(e[i-n].value) o.push({time:e[i].time,value:(e[i].value/e[i-n].value-1)*100});
    return o;
  }
  function ulcer(d,n){
    n=n||14; var o=[],i,j;
    for(i=n-1;i<d.length;i++){
      var peak=-1e99, ss=0;
      for(j=i-n+1;j<=i;j++){ if(d[j].close>peak) peak=d[j].close; var dd=peak?100*(d[j].close-peak)/peak:0; ss+=dd*dd; }
      o.push({time:d[i].time,value:Math.sqrt(ss/n)});
    }
    return o;
  }
  function natr(d,n){
    var a=atr(d,n||14), o=[],i,map={};
    for(i=0;i<d.length;i++) map[d[i].time]=d[i].close;
    for(i=0;i<a.length;i++) if(map[a[i].time]) o.push({time:a[i].time,value:100*a[i].value/map[a[i].time]});
    return o;
  }
  function accel(d){
    var a=ao(d), raw=a.map(function(p){return {time:p.time,close:p.value};}), sm=sma(raw,5), map={},i,o=[];
    sm.forEach(function(p){ map[p.time]=p.value; });
    for(i=0;i<a.length;i++) if(map[a[i].time]!=null) o.push({time:a[i].time,value:a[i].value-map[a[i].time]});
    return o;
  }
  function bop(d,n){
    var raw=[],i;
    for(i=0;i<d.length;i++){ var r=d[i].high-d[i].low; raw.push({time:d[i].time,close:r?(d[i].close-d[i].open)/r:0}); }
    return sma(raw,n||14);
  }
  function demarker(d,n){
    n=n||14; var demp=[],demn=[],i,s1=0,s2=0,o=[];
    for(i=1;i<d.length;i++){
      demp.push(d[i].high>d[i-1].high?d[i].high-d[i-1].high:0);
      demn.push(d[i-1].low>d[i].low?d[i-1].low-d[i].low:0);
    }
    for(i=0;i<demp.length;i++){
      s1+=demp[i]; s2+=demn[i];
      if(i>=n){ s1-=demp[i-n]; s2-=demn[i-n]; }
      if(i>=n-1) o.push({time:d[i+1].time,value:(s1+s2)?100*s1/(s1+s2):50});
    }
    return o;
  }
  function fibPivots(d){
    if(d.length<2) return null;
    var b=lastSession(d).b; if(!b) return null;
    var r=b.high-b.low, pp=(b.high+b.low+b.close)/3, t=d[d.length-1].time;
    return {pp:{time:t,value:pp}, r1:{time:t,value:pp+0.382*r}, r2:{time:t,value:pp+0.618*r}, r3:{time:t,value:pp+r}, s1:{time:t,value:pp-0.382*r}, s2:{time:t,value:pp-0.618*r}, s3:{time:t,value:pp-r}};
  }
  function woodiePivots(d){
    if(d.length<2) return null;
    var ls=lastSession(d), b=ls.b, last=d[d.length-1]; if(!b) return null;
    var pp=(b.high+b.low+2*ls.open)/4, r=b.high-b.low, t=last.time;
    return {pp:{time:t,value:pp}, r1:{time:t,value:2*pp-b.low}, s1:{time:t,value:2*pp-b.high}, r2:{time:t,value:pp+r}, s2:{time:t,value:pp-r}};
  }
  function demarkPivots(d){
    if(d.length<2) return null;
    var b=lastSession(d).b, x, t=d[d.length-1].time; if(!b) return null;
    if(b.close<b.open) x=b.high+2*b.low+b.close;
    else if(b.close>b.open) x=2*b.high+b.low+b.close;
    else x=b.high+b.low+2*b.close;
    return {pp:{time:t,value:x/4}, r1:{time:t,value:x/2-b.low}, s1:{time:t,value:x/2-b.high}};
  }
  function fibAuto(d, n){
    if(d.length<20) return [];
    n=n||252;
    var nUse=Math.min(d.length, n), i0=d.length-nUse, hi=-1e99, lo=1e99, i;
    for(i=i0;i<d.length;i++){ if(d[i].high>hi) hi=d[i].high; if(d[i].low<lo) lo=d[i].low; }
    var r=hi-lo, t=d[d.length-1].time, lv=[0,0.236,0.382,0.5,0.618,0.786,1];
    return lv.map(function(p){ return {p:p, time:t, value:hi-p*r}; });
  }
  function wilderMa(d,n){
    n=n||14; if(d.length<n) return [];
    var o=[],s=0,i,p;
    for(i=0;i<n;i++) s+=d[i].close;
    p=s/n; o.push({time:d[n-1].time,value:p});
    for(i=n;i<d.length;i++){ p=(p*(n-1)+d[i].close)/n; o.push({time:d[i].time,value:p}); }
    return o;
  }
  function kama(d,n,fast,slow){
    n=n||10; fast=fast||2; slow=slow||30;
    if(d.length<n+1) return [];
    var o=[],i,j, prev=d[n].close, fastSC=2/(fast+1), slowSC=2/(slow+1);
    o.push({time:d[n].time,value:prev});
    for(i=n+1;i<d.length;i++){
      var change=Math.abs(d[i].close-d[i-n].close), vol=0;
      for(j=i-n+1;j<=i;j++) vol+=Math.abs(d[j].close-d[j-1].close);
      var er=vol?change/vol:0, sc=Math.pow(er*(fastSC-slowSC)+slowSC,2);
      prev=prev+sc*(d[i].close-prev);
      o.push({time:d[i].time,value:prev});
    }
    return o;
  }
  function alignSpy(d, spy){
    if(window.jhInst && window.jhInst.alignExact) return window.jhInst.alignExact(d, spy);
    if(!spy||!spy.length||!d.length) return [];
    var map={}, i, k, o=[];
    function day(ts){
      try{
        var s=new Date(ts*1000).toLocaleString("en-US",{timeZone:"America/New_York",hour12:false});
        var p=s.match(/(\d+)\/(\d+)\/(\d+)/);
        if(p) return p[3]+"-"+p[1]+"-"+p[2];
      }catch(e){}
      return String(Math.floor(ts/86400));
    }
    for(i=0;i<spy.length;i++){ k=day(spy[i].time); if(spy[i].close) map[k]={s:spy[i].close,si:i}; }
    for(i=0;i<d.length;i++){
      k=day(d[i].time);
      if(!map[k]||!d[i].close) continue;
      o.push({time:d[i].time, a:d[i].close, s:map[k].s, ai:i, si:map[k].si});
    }
    return o;
  }
  function rsLine(d, spy){
    var j=alignSpy(d,spy), o=[], i;
    if(j.length<2) return [];
    var a0=j[0].a, s0=j[0].s;
    for(i=0;i<j.length;i++) if(s0&&j[i].s) o.push({time:j[i].time,value:100*(j[i].a/a0)/(j[i].s/s0)});
    return o;
  }
  /* 2026-12-14 (Khalid: "Add this to my indicators", the RS line rolls over): flags the bar where price is still within 5% of its
     n-bar high (default 63, about 3 months of days) while the RS line (stock / SPY) has turned down: at least 2% under its own n-bar
     peak, that peak at least 5 bars back, and lower than 5 bars ago. Only the first bar of a run is marked, and a new run needs 5 clear
     bars first. Built from the plotted bars and SPY closes only. */
  function rsRollover(d, spy, n){
    n=n||63; var j=alignSpy(d,spy), out=[], i, k, on=false, clear=5, last=null, rs=[];
    if(j.length<n+6) return {marks:out,now:false,priceGap:null,rsGap:null};
    for(i=0;i<j.length;i++) rs.push(j[i].s?j[i].a/j[i].s:null);
    for(i=n-1;i<j.length;i++){
      var hi=-Infinity, pk=-Infinity, pki=i;
      for(k=i-n+1;k<=i;k++){ if(j[k].a>hi) hi=j[k].a; if(rs[k]!=null&&rs[k]>pk){ pk=rs[k]; pki=k; } }
      if(rs[i]==null||!(pk>0)||!(hi>0)) continue;
      var pg=(j[i].a/hi-1)*100, rg=(rs[i]/pk-1)*100;
      var flag=pg>=-5&&rg<=-2&&i-pki>=5&&rs[i-5]!=null&&rs[i]<rs[i-5];
      if(flag&&!on&&clear>=5) out.push({time:j[i].time,position:"aboveBar",color:"#f23645",shape:"arrowDown",text:"RS roll"});
      if(flag) clear=0; else clear++;
      on=flag; last={pg:pg,rg:rg,flag:flag};
    }
    return {marks:out,now:!!(last&&last.flag),priceGap:last?last.pg:null,rsGap:last?last.rg:null};
  }
  /* 2026-12-16 RS Line (Khalid: "Check rsline and do deep research ... it should pick every market top perfectly bcs you should start to
     roll over as the price going sideways ... just create a new one call it RS Line"). The old "RS line vs SPY (rollover)" stays as it is.
     Researched on daily closes 1996-2026, rules set on 1996-2010 and checked on 2011-2026: near market tops the broad market (NYSE
     Composite, Dow Transports, KBW Banks, Russell 2000, S&P 400 midcap) lags the S&P 500 while the index holds near its high.
     RS rolling (amber dot) = S&P 500 within 3% of its 1-year closing high and that basket's RS line (geometric mean of the five / S&P 500)
     down 3% or more over 63 days. TOP WARNING (red arrow) = the same while the S&P 500 goes sideways (21-day change +1% or less).
     Amber came before 10 of the 15 S&P 500 drops of 10%+ since 1996 (13 false starts); red before 5 and within 7 days after 4 more
     (9 false starts). A single stock's own RS roll near its high showed no edge in the same test, so the warnings are always the market's;
     the line on a stock chart is that stock vs the S&P 500. Real daily closes only; nothing is filled in when a series is missing. */
  var RSL_BASKET=["^NYA","^DJT","^BKX","^RUT","^MID"], RSL_NAMES={"^NYA":"NYSE Composite","^DJT":"Dow Transports","^BKX":"KBW Banks","^RUT":"Russell 2000","^MID":"S&P 400 midcap"}, rslMkt=null, rslTries=0;
  function rslDay(ts){
    var t=+ts; if(!(t>0)) return "";
    if(t%86400!==0) t-=7200;
    return new Date(t*1000).toISOString().slice(0,10);
  }
  function rslBuild(spx, comps){
    var maps=[], used=[], missing=[], i, k;
    for(k=0;k<RSL_BASKET.length;k++){
      var b=comps[k]||[];
      if(b.length<300){ missing.push(RSL_BASKET[k]); continue; }
      var m={}; for(i=0;i<b.length;i++) if(b[i]&&b[i].close>0) m[rslDay(b[i].time)]=b[i].close;
      maps.push(m); used.push(RSL_BASKET[k]);
    }
    var out={keys:[],times:[],spx:[],rs:[],amber:[],red:[],used:used,missing:missing,startsA:[],startsR:[],last:null};
    if(maps.length<3||!spx||spx.length<300) return out;
    var last=new Array(maps.length);
    for(i=0;i<spx.length;i++){
      var s=spx[i]; if(!s||!(s.close>0)) continue;
      var key=rslDay(s.time), ok=true, lg=0;
      for(k=0;k<maps.length;k++){ var v=maps[k][key]; if(v>0) last[k]=v; if(!(last[k]>0)) ok=false; else lg+=Math.log(last[k]); }
      if(!ok) continue;
      out.keys.push(key); out.times.push(s.time); out.spx.push(s.close); out.rs.push(Math.exp(lg/maps.length)/s.close);
    }
    var n=out.keys.length, P=out.spx, R=out.rs, dq=[], la=-1e9, lr=-1e9;
    for(i=0;i<n;i++){
      while(dq.length&&P[dq[dq.length-1]]<=P[i]) dq.pop();
      dq.push(i); while(dq[0]<=i-252) dq.shift();
      var near=P[i]/P[dq[0]]-1, m63=i>=63?R[i]/R[i-63]-1:null, s21=i>=21?P[i]/P[i-21]-1:null;
      var a=i>=252&&m63!=null&&near>=-0.03&&m63<=-0.03, r=a&&s21!=null&&s21<=0.01;
      out.amber.push(a); out.red.push(r);
      if(a){ if(i-la>21) out.startsA.push(i); la=i; }
      if(r){ if(i-lr>21) out.startsR.push(i); lr=i; }
      out.last={key:out.keys[i],near:near,m63:m63,s21:s21,amber:a,red:r};
    }
    return out;
  }
  function loadRslMkt(){
    if(rslMkt) return;
    rslMkt="pending";
    /* 2026-12-21: a request the browser never answers left this pane on "Loading the broad market" for good. Each one now gets 20 s, and a read without a market line is tried again, three times at most. */
    var rslWait=function(p){ return Promise.race([p.catch(function(){ return []; }), new Promise(function(ok){ setTimeout(function(){ ok([]); }, 20000); })]); };
    Promise.all([rslWait(loadSpxDaily())].concat(RSL_BASKET.map(function(s){ return rslWait(klines(s,"1d",true)); })))
      .then(function(r){ rslMkt=rslBuild(r[0], r.slice(1)); if(!rslMkt.last&&rslTries++<3) setTimeout(function(){ rslMkt=null; loadRslMkt(); }, 5000); if(lastBars.length) paint(lastBars); })
      .catch(function(){ rslMkt={keys:[],rs:[],amber:[],red:[],startsA:[],startsR:[],used:[],missing:RSL_BASKET.slice(),last:null,failed:true}; if(lastBars.length) paint(lastBars); });
  }
  function rslLine(d, M){
    var o=[], i, j=0, base=null, keys=M.keys;
    if(!keys.length) return o;
    for(i=0;i<(d||[]).length;i++){
      var key=rslDay(d[i].time);
      while(j+1<keys.length&&keys[j+1]<=key) j++;
      if(keys[j]>key) continue;
      if(base==null) base=M.rs[j];
      o.push({time:d[i].time,value:100*M.rs[j]/base});
    }
    return o;
  }
  function rslMarks(d, M){
    var bk=[], at={}, i, out=[];
    for(i=0;i<(d||[]).length;i++) bk.push(rslDay(d[i].time));
    if(!bk.length) return out;
    function barFor(key){ var lo=0, hi=bk.length-1, ans=-1; while(lo<=hi){ var mid=(lo+hi)>>1; if(bk[mid]<=key){ ans=mid; lo=mid+1; } else hi=mid-1; } return ans; }
    M.startsA.forEach(function(x){ var b=barFor(M.keys[x]); if(b>=0&&!at[b]) at[b]={time:d[b].time,position:"aboveBar",color:"#ffab00",shape:"circle",text:""}; });
    M.startsR.forEach(function(x){ var b=barFor(M.keys[x]); if(b>=0) at[b]={time:d[b].time,position:"aboveBar",color:"#ff1744",shape:"arrowDown",text:""}; });
    Object.keys(at).map(Number).sort(function(a,b){ return a-b; }).forEach(function(b){ out.push(at[b]); });
    return out;
  }
  function betaVs(d, spy, n){
    n=n||60; var j=alignSpy(d,spy), o=[], i, k;
    if(j.length<n+2) return [];
    var ra=[], rs=[];
    for(i=1;i<j.length;i++){
      ra.push(j[i-1].a?j[i].a/j[i-1].a-1:0);
      rs.push(j[i-1].s?j[i].s/j[i-1].s-1:0);
    }
    for(i=n-1;i<ra.length;i++){
      var sa=0,ss=0,sas=0,ss2=0;
      for(k=0;k<n;k++){ sa+=ra[i-n+1+k]; ss+=rs[i-n+1+k]; }
      var ma=sa/n, ms=ss/n;
      for(k=0;k<n;k++){ var xa=ra[i-n+1+k]-ma, xs=rs[i-n+1+k]-ms; sas+=xa*xs; ss2+=xs*xs; }
      o.push({time:j[i+1].time,value:ss2?sas/ss2:1});
    }
    return o;
  }
  function rollCorr(d, spy, n){
    n=n||60; var j=alignSpy(d,spy), o=[], i, k;
    if(j.length<n+2) return [];
    var ra=[], rs=[];
    for(i=1;i<j.length;i++){
      ra.push(j[i-1].a?j[i].a/j[i-1].a-1:0);
      rs.push(j[i-1].s?j[i].s/j[i-1].s-1:0);
    }
    for(i=n-1;i<ra.length;i++){
      var sa=0,ss=0,num=0,da=0,db=0;
      for(k=0;k<n;k++){ sa+=ra[i-n+1+k]; ss+=rs[i-n+1+k]; }
      var ma=sa/n, ms=ss/n;
      for(k=0;k<n;k++){ var xa=ra[i-n+1+k]-ma, xb=rs[i-n+1+k]-ms; num+=xa*xb; da+=xa*xa; db+=xb*xb; }
      var den=Math.sqrt(da*db);
      o.push({time:j[i+1].time,value:den?num/den:0});
    }
    return o;
  }
  /* 2026-12-16 (ops 8107; Khalid: "4 hour chart is extremely slow to move"): toLocaleString ran once per bar, about 3 s over Bitcoin's 8,700
     4h bars on every paint. New York's offset moves only on the hour, so the date is kept per hour. */
  var nyYMDMemo=new Map();
  function nyYMD(ts){
    var hk=Math.floor(ts/3600), hit=nyYMDMemo.get(hk);
    if(hit) return {y:hit.y, m:hit.m, d:hit.d};
    var s=new Date(hk*3600*1000).toLocaleString("en-US",{timeZone:"America/New_York",hour12:false});
    var p=s.match(/(\d+)\/(\d+)\/(\d+)/);
    var out=p?{y:+p[3], m:+p[1], d:+p[2]}:{y:1970,m:1,d:1};
    if(nyYMDMemo.size>200000) nyYMDMemo.clear();
    nyYMDMemo.set(hk, out);
    return {y:out.y, m:out.m, d:out.d};
  }
  function periodKey(ts, kind, daily){ /* daily: the bar is a day or longer, stamped by its own UTC date (New York's clock would put Monday in the week before) */
    var u=daily?new Date(ts*1000):null, p=u?{y:u.getUTCFullYear(),m:u.getUTCMonth()+1,d:u.getUTCDate()}:nyYMD(ts);
    if(kind==="day") return p.y+"-"+p.m+"-"+p.d;
    if(kind==="month") return p.y+"-"+p.m;
    if(kind==="year") return String(p.y);
    if(kind==="week"){
      var dt=new Date(Date.UTC(p.y, p.m-1, p.d));
      var back=(dt.getUTCDay()+6)%7;
      dt.setUTCDate(dt.getUTCDate()-back);
      return dt.getUTCFullYear()+"-"+String(dt.getUTCMonth()+1)+"-"+dt.getUTCDate();
    }
    return "all";
  }
  function periodVwap(d, kind){
    if(!completeVolumes(d))return [];
    var o=[], pv=0, vv=0, key=null, i, dl=dayBars(d);
    for(i=0;i<d.length;i++){
      var k=periodKey(d[i].time, kind, dl);
      if(k!==key){ key=k; pv=0; vv=0; }
      var tp=(d[i].high+d[i].low+d[i].close)/3;
      pv+=tp*(d[i].volume||0); vv+=d[i].volume||0;
      if(vv) o.push({time:d[i].time,value:pv/vv});
    }
    return o;
  }
  function keyLevels(d){
    if(!d||d.length<2) return null;
    var now=Date.now()/1000, last=d[d.length-1];
    var dl=dayBars(d), ny=nyYMD(now), own=last.time>now||(dl&&last.time>=Date.UTC(ny.y,ny.m-1,ny.d+1)/1000); /* a coin's new day starts before New York's */
    if(own) now=last.time; own=own&&dl;
    var curD=periodKey(now,"day",own), curW=periodKey(now,"week",own), curM=periodKey(now,"month",own);
    var day={hi:-1e99,lo:1e99,c:null}, week={hi:-1e99,lo:1e99,c:null}, month={hi:-1e99,lo:1e99,c:null};
    var cweek={hi:-1e99,lo:1e99,c:null}, cmonth={hi:-1e99,lo:1e99,c:null};
    var prevD=null, prevW=null, prevM=null, i;
    for(i=d.length-1;i>=0;i--){
      var dk=periodKey(d[i].time,"day",dl), wk=periodKey(d[i].time,"week",dl), mk=periodKey(d[i].time,"month",dl);
      if(!prevD && dk!==curD) prevD=dk;
      if(!prevW && wk!==curW) prevW=wk;
      if(!prevM && mk!==curM) prevM=mk;
      if(prevD&&prevW&&prevM) break;
    }
    for(i=0;i<d.length;i++){
      var dk=periodKey(d[i].time,"day",dl), wk=periodKey(d[i].time,"week",dl), mk=periodKey(d[i].time,"month",dl);
      if(dk===prevD){ if(d[i].high>day.hi)day.hi=d[i].high; if(d[i].low<day.lo)day.lo=d[i].low; day.c=d[i].close; }
      if(wk===prevW){ if(d[i].high>week.hi)week.hi=d[i].high; if(d[i].low<week.lo)week.lo=d[i].low; week.c=d[i].close; }
      if(mk===prevM){ if(d[i].high>month.hi)month.hi=d[i].high; if(d[i].low<month.lo)month.lo=d[i].low; month.c=d[i].close; }
      if(wk===curW){ if(d[i].high>cweek.hi)cweek.hi=d[i].high; if(d[i].low<cweek.lo)cweek.lo=d[i].low; cweek.c=d[i].close; }
      if(mk===curM){ if(d[i].high>cmonth.hi)cmonth.hi=d[i].high; if(d[i].low<cmonth.lo)cmonth.lo=d[i].low; cmonth.c=d[i].close; }
    }
    function ok(x){ return x && isFinite(x.hi) && x.hi>-1e90 && isFinite(x.lo) && x.lo<1e90 && x.c!=null; }
    var wOpen=null, mOpen=null;
    for(i=0;i<d.length;i++){
      var wk=periodKey(d[i].time,"week",dl), mk=periodKey(d[i].time,"month",dl);
      if(wk===curW && wOpen==null) wOpen=d[i].open;
      if(mk===curM && mOpen==null) mOpen=d[i].open;
    }
    return {day:ok(day)?day:null, week:ok(week)?week:null, month:ok(month)?month:null, cweek:ok(cweek)?cweek:null, cmonth:ok(cmonth)?cmonth:null, wOpen:wOpen, mOpen:mOpen};
  }
  function unfilledGaps(d){
    if(!d||d.length<3) return [];
    var gaps=[], i, j;
    for(i=1;i<d.length;i++){
      var ref=Math.abs(d[i-1].close)||1;
      if(d[i].low>d[i-1].high && (d[i].low-d[i-1].high)/ref>=0.0005) gaps.push({t:d[i].time, lo:d[i-1].high, hi:d[i].low, dir:1});
      else if(d[i].high<d[i-1].low && (d[i-1].low-d[i].high)/ref>=0.0005) gaps.push({t:d[i].time, lo:d[i].high, hi:d[i-1].low, dir:-1});
    }
    var out=[];
    for(i=0;i<gaps.length;i++){
      var g=gaps[i], filled=false;
      for(j=0;j<d.length;j++){
        if(d[j].time<=g.t) continue;
        if(g.dir>0 && d[j].low<=g.lo){ filled=true; break; }
        if(g.dir<0 && d[j].high>=g.hi){ filled=true; break; }
      }
      if(!filled) out.push(g);
    }
    return out.slice(-6);
  }
  function runningAth(d){
    var o=[], peak=-1e99, i;
    for(i=0;i<d.length;i++){ if(d[i].high>peak) peak=d[i].high; o.push({time:d[i].time,value:peak}); }
    return o;
  }
  function avwapFromAth(d){
    if(!completeVolumes(d))return [];
    if(!d||!d.length) return [];
    var peak=-1e99, i0=0, i;
    for(i=0;i<d.length;i++){ if(d[i].high>=peak){ peak=d[i].high; i0=i; } }
    var o=[], pv=0, vv=0;
    for(i=i0;i<d.length;i++){
      var tp=(d[i].high+d[i].low+d[i].close)/3;
      pv+=tp*(d[i].volume||0); vv+=d[i].volume||0;
      if(vv) o.push({time:d[i].time,value:pv/vv});
    }
    return o;
  }
  /* 100 on the first bar, every dividend put back into the shares on its day. cash = [[day, dollars a share in today's shares]]; without any it is the price alone */
  function totalReturn100(d,cash){
    if(!d||!d.length||!d[0].close) return [];
    var o=[], i, u=1, k=0, c=(cash||[]).filter(function(x){ return x[0]>d[0].time&&x[1]>0; }).sort(function(a,b){ return a[0]-b[0]; });
    for(i=0;i<d.length;i++){ while(i&&k<c.length&&c[k][0]<=d[i].time){ if(c[k][1]<0.5*d[i].close) u*=1+c[k][1]/d[i].close; k++; } o.push({time:d[i].time,value:100*u*d[i].close/d[0].close}); }
    return o;
  }
  function cashPaid(pack){ /* dollars a share on each ex-day, in today's shares (splits after it taken out) */
    var sp=((pack&&pack.splits)||[]).map(function(r){ return [Date.parse(String(r.execution_date||r.ex_date||r.date||"").slice(0,10)+"T00:00:00Z")/1000, r.split_to&&r.split_from?r.split_to/r.split_from:0]; }).filter(function(x){ return x[0]>0&&x[1]>0; });
    return ((pack&&pack.div)||[]).map(function(r){ var t=Date.parse(String(r.ex_dividend_date||r.exDate||r.date||"").slice(0,10)+"T00:00:00Z")/1000, a=+(r.cash_amount!=null?r.cash_amount:r.dividend!=null?r.dividend:r.amount); sp.forEach(function(x){ if(x[0]>t) a/=x[1]; }); return [t,a]; }).filter(function(x){ return x[0]>0&&x[1]>0; });
  }
  /* this year so far against the usual year: % since the last close of the year before, and the average of the same trading day in all full years
     before it (five at least). Nothing after a bar is used for that bar. */
  function gseasOsc(d){
    var out={now:[],avg:[],last:null}; if(!d||d.length<80||!dayBars(d)) return out;
    var sum=[], yrs=0, cur=null, k=0, path=[], base=null, full=false, end=[], i, y;
    function close(){ if(full&&path.length>=8){ var n=Math.max(sum.length,path.length), j; for(j=0;j<n;j++) sum[j]=(sum[j]||yrs*(sum.length?sum[sum.length-1]/Math.max(1,yrs):0))+(j<path.length?path[j]:path[path.length-1]); yrs++; end.push(path.slice()); } }
    for(i=0;i<d.length;i++){
      y=new Date(d[i].time*1000).getUTCFullYear();
      if(y!==cur){ close(); full=cur!=null; cur=y; k=0; path=[]; base=i?d[i-1].close:null; }
      if(!base) continue;
      var v=100*(d[i].close/base-1); path.push(v); out.now.push({time:d[i].time,value:v});
      if(yrs>=5&&sum.length) out.avg.push({time:d[i].time,value:sum[Math.min(k,sum.length-1)]/yrs});
      k++;
    }
    if(yrs>=5&&k){ var j=k-1, rest=end.map(function(p){ return 100*((1+p[p.length-1]/100)/(1+p[Math.min(j,p.length-1)]/100)-1); }); out.last={now:path[path.length-1],avg:sum[Math.min(j,sum.length-1)]/yrs,years:yrs,rest:rest.reduce(function(a,b){return a+b;},0)/rest.length,up:rest.filter(function(x){return x>0;}).length,left:sum.length-k}; }
    return out;
  }
  function drawdownPct(d){
    var o=[], peak=-1e99, i;
    for(i=0;i<d.length;i++){
      if(d[i].high>peak) peak=d[i].high;
      o.push({time:d[i].time,value:peak?100*(d[i].close/peak-1):0});
    }
    return o;
  }
  function rangePos(d, n){
    n=n||252; var o=[], i, j;
    for(i=0;i<d.length;i++){
      var a=Math.max(0, i-n+1), hi=-1e99, lo=1e99;
      for(j=a;j<=i;j++){ if(d[j].high>hi)hi=d[j].high; if(d[j].low<lo)lo=d[j].low; }
      if(i>=n-1) o.push({time:d[i].time,value:hi===lo?50:100*(d[i].close-lo)/(hi-lo)});
    }
    return o;
  }
  function weekBars(d){
    var map={}, order=[], i, dl=dayBars(d);
    for(i=0;i<d.length;i++){
      var k=periodKey(d[i].time,"week",dl);
      if(!map[k]){ map[k]={time:d[i].time,open:d[i].open,high:d[i].high,low:d[i].low,close:d[i].close,volume:reportedVolume(d[i].volume)}; order.push(k); }
      else {
        var w=map[k];
        if(d[i].high>w.high) w.high=d[i].high;
        if(d[i].low<w.low) w.low=d[i].low;
        w.close=d[i].close; w.volume=volumeTotal(w.volume,d[i].volume); w.time=d[i].time;
      }
    }
    return order.map(function(k){ return map[k]; });
  }
  /* each bar sees the weeks finished before it and its own week so far, never the Friday still to come */
  function weeksSoFar(d){ var o=[], done=[], key=null, i, dl=dayBars(d); for(i=0;i<d.length;i++){ var k=periodKey(d[i].time,"week",dl); if(k!==key){ if(key!=null) done.push(d[i-1].close); key=k; } o.push(done.length); } return {n:o,done:done}; }
  function htfSma(d){
    var w=weeksSoFar(d), cum=[0], i; w.done.forEach(function(c){ cum.push(cum[cum.length-1]+c); });
    function at(n){ var o=[]; for(i=0;i<d.length;i++){ var k=w.n[i]; if(k>=n-1) o.push({time:d[i].time,value:(cum[k]-cum[k-n+1]+d[i].close)/n}); } return o; }
    return {s10:at(10),s40:at(40)};
  }
  function swingPts(d){
    var fr=fractals(d), pts=[];
    (fr.up||[]).forEach(function(p){ pts.push({time:p.time,value:p.value,kind:"h"}); });
    (fr.dn||[]).forEach(function(p){ pts.push({time:p.time,value:p.value,kind:"l"}); });
    pts.sort(function(a,b){ return a.time-b.time; });
    return pts;
  }
  function structureMarks(d){
    var pts=swingPts(d), mk=[], i, lastH=null, lastL=null;
    for(i=0;i<pts.length;i++){
      var p=pts[i];
      if(p.kind==="h"){
        if(lastH) mk.push({time:p.time, position:"aboveBar", color:p.value>lastH.value?UP:DN, shape:"circle", text:p.value>lastH.value?"HH":"LH"});
        lastH=p;
      } else {
        if(lastL) mk.push({time:p.time, position:"belowBar", color:p.value<lastL.value?DN:UP, shape:"circle", text:p.value<lastL.value?"LL":"HL"});
        lastL=p;
      }
    }
    return mk.slice(-36);
  }
  /* 2026-12-13 trend reversal tools (Khalid: "Add what would catch trend reversal under indicators").
     TD Sequential (Tom DeMark; the Bloomberg terminal's best-known exhaustion study): a 9 marks nine closes in a row
     below (buy) or above (sell) the close four bars earlier, brighter when perfected (bar 8 or 9 reaches past bars 6
     and 7); a 13 marks the countdown that follows (closes at or below the low, or at or above the high, two bars
     earlier). Change of character: the first close through the last confirmed swing high in a falling market, or the
     last confirmed swing low in a rising one (a swing is confirmed two bars after it). Both use closed bars only, so a
     mark never moves once drawn. */
  function tdSeqMarks(d){
    var mk=[], n=(d||[]).length, bu=0, se=0, cdB=-1, cdS=-1, i, lo, perf;
    for(i=4;i<n;i++){
      var c=d[i].close;
      if(c<d[i-4].close) bu++; else bu=0;
      if(c>d[i-4].close) se++; else se=0;
      if(bu===9){
        lo=Math.min(d[i].low,d[i-1].low); perf=lo<=Math.min(d[i-2].low,d[i-3].low);
        mk.push({time:d[i].time, position:"belowBar", color:perf?UP:"rgba(8,153,129,.6)", shape:"circle", text:perf?"9":"9?"});
        bu=0; if(cdB<0) cdB=0; cdS=-1;
      }
      if(se===9){
        lo=Math.max(d[i].high,d[i-1].high); perf=lo>=Math.max(d[i-2].high,d[i-3].high);
        mk.push({time:d[i].time, position:"aboveBar", color:perf?DN:"rgba(242,54,69,.6)", shape:"circle", text:perf?"9":"9?"});
        se=0; if(cdS<0) cdS=0; cdB=-1;
      }
      if(cdB>=0 && c<=d[i-2].low && ++cdB===13){ mk.push({time:d[i].time, position:"belowBar", color:UP, shape:"arrowUp", text:"13"}); cdB=-1; }
      if(cdS>=0 && c>=d[i-2].high && ++cdS===13){ mk.push({time:d[i].time, position:"aboveBar", color:DN, shape:"arrowDown", text:"13"}); cdS=-1; }
    }
    return mk.slice(-60);
  }
  function chochMarks(d){
    var mk=[], n=(d||[]).length, hi=-1, lo=-1, usedH=-1, usedL=-1, trend=0, i, j;
    for(i=4;i<n;i++){
      j=i-2;
      if(d[j].high>d[j-1].high&&d[j].high>d[j-2].high&&d[j].high>d[j+1].high&&d[j].high>d[j+2].high) hi=j;
      if(d[j].low<d[j-1].low&&d[j].low<d[j-2].low&&d[j].low<d[j+1].low&&d[j].low<d[j+2].low) lo=j;
      var c=d[i].close;
      if(hi>=0 && hi!==usedH && c>d[hi].high){ if(trend<0) mk.push({time:d[i].time, position:"belowBar", color:UP, shape:"arrowUp", text:"CHoCH"}); trend=1; usedH=hi; }
      else if(lo>=0 && lo!==usedL && c<d[lo].low){ if(trend>0) mk.push({time:d[i].time, position:"aboveBar", color:DN, shape:"arrowDown", text:"CHoCH"}); trend=-1; usedL=lo; }
    }
    return mk.slice(-40);
  }
  /* Williams VIX Fix (Larry Williams): how far the low sits under the highest close of the last 22 bars, in percent.
     It spikes at panic lows; a bar is lit when it clears its 20-bar Bollinger top or 85% of its 50-bar high. */
  function vixFix(d,n){
    n=n||22; var out=[], w=[], i, k;
    for(i=0;i<(d||[]).length;i++){
      var hc=-Infinity; for(k=Math.max(0,i-n+1);k<=i;k++) if(d[k].close>hc) hc=d[k].close;
      w.push(hc>0?(hc-d[i].low)/hc*100:0);
    }
    for(i=0;i<w.length;i++){
      var a=Math.max(0,i-19), s=0, s2=0, m, sd, top=-Infinity;
      for(k=a;k<=i;k++){ s+=w[k]; s2+=w[k]*w[k]; }
      m=s/(i-a+1); sd=Math.sqrt(Math.max(0,s2/(i-a+1)-m*m));
      for(k=Math.max(0,i-49);k<=i;k++) if(w[k]>top) top=w[k];
      out.push({time:d[i].time, value:w[i], hot:i>=20&&(w[i]>=m+2*sd||w[i]>=0.85*top)});
    }
    return out;
  }
  /* 2026-12-13 Bloomberg studies (Khalid: "Add all Bloomberg indicators to indicators"). The terminal's chart studies the chart
     did not have yet: TD Combo (DeMark's stricter 13 countdown, counted from the first bar of a 9 setup), TD Lines / TDST (the
     setup's own high or low, the line a trend has to clear), TD REI (DeMark's Range Expansion Index), the moving average
     oscillator (MAO), the vertical horizontal filter (VHF), the choppiness index and the standard deviation. Closed bars only. */
  function tdSetups(d){
    var out=[], n=(d||[]).length, bu=0, se=0, i;
    for(i=4;i<n;i++){
      if(d[i].close<d[i-4].close) bu++; else bu=0;
      if(d[i].close>d[i-4].close) se++; else se=0;
      if(bu===9){ out.push({i:i, side:"buy"}); bu=0; }
      if(se===9){ out.push({i:i, side:"sell"}); se=0; }
    }
    return out;
  }
  function tdComboMarks(d){
    var mk=[], n=(d||[]).length, st=tdSetups(d), s, k, cnt, lastC, opp, j;
    for(s=0;s<st.length;s++){
      var buy=st[s].side==="buy"; opp=n;
      for(j=s+1;j<st.length;j++) if(st[j].side!==st[s].side){ opp=st[j].i; break; }
      cnt=0; lastC=null;
      for(k=Math.max(2,st[s].i-8);k<n&&k<=opp;k++){
        var c=d[k].close, ok=buy
          ? (c<=d[k-2].low && d[k].low<=d[k-1].low && c<d[k-1].close && (lastC==null||c<lastC))
          : (c>=d[k-2].high && d[k].high>=d[k-1].high && c>d[k-1].close && (lastC==null||c>lastC));
        if(ok){ cnt++; lastC=c; if(cnt===13){ mk.push({time:d[k].time, position:buy?"belowBar":"aboveBar", color:buy?UP:DN, shape:buy?"arrowUp":"arrowDown", text:"C13"}); break; } }
      }
    }
    var seen={}; return mk.filter(function(m){ if(seen[m.time+m.text+m.position]) return false; seen[m.time+m.text+m.position]=1; return true; }).slice(-30);
  }
  function tdstLevels(d){
    var st=tdSetups(d), res=null, sup=null, s, k;
    for(s=0;s<st.length;s++){
      var a=st[s].i-8, hi=-Infinity, lo=Infinity;
      for(k=a;k<=st[s].i;k++){ if(d[k].high>hi) hi=d[k].high; if(d[k].low<lo) lo=d[k].low; }
      if(st[s].side==="buy") res={price:hi, time:d[st[s].i].time}; else sup={price:lo, time:d[st[s].i].time};
    }
    return {res:res, sup:sup};
  }
  function tdRei(d,n){
    n=n||5; var out=[], raw=[], ab=[], i, k;
    for(i=0;i<(d||[]).length;i++){
      var v=0, a=0;
      if(i>=8){
        var dh=d[i].high-d[i-2].high, dl=d[i].low-d[i-2].low;
        var ok1=d[i].high>=d[i-5].low||d[i].high>=d[i-6].low, ok2=d[i].low<=d[i-5].high||d[i].low<=d[i-6].high;
        v=(ok1&&ok2)?dh+dl:0; a=Math.abs(dh)+Math.abs(dl);
      }
      raw.push(v); ab.push(a);
      if(i>=8+n-1){ var s=0, t=0; for(k=i-n+1;k<=i;k++){ s+=raw[k]; t+=ab[k]; } out.push({time:d[i].time, value:t?s/t*100:0}); }
    }
    return out;
  }
  function maOsc(d,f,s){
    var a=sma(d,f||10), b=sma(d,s||30), m={}, i; for(i=0;i<a.length;i++) m[a[i].time]=a[i].value;
    return b.map(function(p){ return {time:p.time, value:(m[p.time]!=null?m[p.time]:p.value)-p.value}; });
  }
  function vhf(d,n){
    n=n||28; var out=[], i, k;
    for(i=n;i<(d||[]).length;i++){
      var hi=-Infinity, lo=Infinity, mv=0;
      for(k=i-n+1;k<=i;k++){ if(d[k].close>hi) hi=d[k].close; if(d[k].close<lo) lo=d[k].close; mv+=Math.abs(d[k].close-d[k-1].close); }
      out.push({time:d[i].time, value:mv?(hi-lo)/mv:0});
    }
    return out;
  }
  function chopIdx(d,n){
    n=n||14; var out=[], tr=[], i, k;
    for(i=0;i<(d||[]).length;i++){ var pc=i?d[i-1].close:d[i].close; tr.push(Math.max(d[i].high-d[i].low, Math.abs(d[i].high-pc), Math.abs(d[i].low-pc))); }
    for(i=n;i<tr.length;i++){
      var s=0, hi=-Infinity, lo=Infinity;
      for(k=i-n+1;k<=i;k++){ s+=tr[k]; if(d[k].high>hi) hi=d[k].high; if(d[k].low<lo) lo=d[k].low; }
      out.push({time:d[i].time, value:(hi>lo&&s>0)?100*Math.log(s/(hi-lo))/Math.log(n):50});
    }
    return out;
  }
  function stdevClose(d,n){
    n=n||20; var out=[], i, k;
    for(i=n-1;i<(d||[]).length;i++){
      var m=0; for(k=i-n+1;k<=i;k++) m+=d[k].close; m/=n;
      var v=0; for(k=i-n+1;k<=i;k++) v+=(d[k].close-m)*(d[k].close-m);
      out.push({time:d[i].time, value:Math.sqrt(v/n)});
    }
    return out;
  }
  /* 2026-12-11: early trend reversal radar (jh-chart-reversal.js): eight early-warning signals scored per bar on the chart's own bars. */
  var revCache={bars:null,res:null};
  function reversalScan(d){
    var R=window.JHReversal; if(!R||!d||d.length<30) return null;
    if(revCache.bars===d&&revCache.res) return revCache.res;
    var res=R.scan(d,{threshold:3}); res.stats=R.stats(res,10); revCache={bars:d,res:res};
    try{ window.jhReversalLast={symbol:active,tf:tf,latest:res.latest,events:res.events.slice(-12),stats:res.stats}; }catch(eW){}
    return res;
  }
  function pctTxt(x){ return x==null?"n/a":(x>=0?"+":"")+x.toFixed(2)+"%"; }
  function reversalSummary(res){
    var R=window.JHReversal, st=res.stats, l=res.latest, out=[];
    if(l) out.push("Now: bottoming "+l.bull+"/8"+(l.up.length?" ("+R.label(l.up,1).join(", ")+")":"")+" · topping "+l.bear+"/8"+(l.dn.length?" ("+R.label(l.dn,-1).join(", ")+")":""));
    if(st){
      out.push("On this chart, "+st.horizon+" bars after a bottoming mark: "+st.bull.good+" of "+st.bull.n+" were higher, average "+pctTxt(st.bull.avg));
      out.push(st.horizon+" bars after a topping mark: "+st.bear.good+" of "+st.bear.n+" were lower, average "+pctTxt(st.bear.avg));
      out.push("All bars: average "+pctTxt(st.all_avg)+" over "+st.horizon+" bars");
    }
    out.push("Signals: RSI divergence, MACD turn, change of character, volume climax, spring or upthrust, Bollinger re-entry, setup 9, 21 EMA reclaim. A mark needs 3 within 3 bars.");
    return out.join("\n");
  }
  function reversalMarks(d){
    var res=reversalScan(d), R=window.JHReversal; if(!res) return [];
    var short={div:"DIV",macd:"MACD",choch:"CHoCH",climax:"CLX",spring:"SPR",bb:"BB",td9:"9",ema:"EMA"};
    return res.events.slice(-40).map(function(e){
      return {time:e.time, position:e.dir>0?"belowBar":"aboveBar", color:e.dir>0?UP:DN, shape:e.dir>0?"arrowUp":"arrowDown", size:1+(e.strength>=4?0.5:0),
        text:(e.dir>0?"REV▲":"REV▼")+e.strength+" "+e.signals.map(function(k){return e.dir<0&&k==="spring"?"UT":(short[k]||k);}).join(" ")};
    });
  }
  function rsiDivMarks(d, n){
    n=n||14;
    var r=rsi(d,n), rm={}, i;
    r.forEach(function(p){ rm[p.time]=p.value; });
    var pts=swingPts(d), hs=[], ls=[], mk=[];
    for(i=0;i<pts.length;i++){
      if(rm[pts[i].time]==null) continue;
      if(pts[i].kind==="h") hs.push({t:pts[i].time, px:pts[i].value, r:rm[pts[i].time]});
      else ls.push({t:pts[i].time, px:pts[i].value, r:rm[pts[i].time]});
    }
    var barSec=d.length>1?Math.max(1, d[d.length-1].time-d[d.length-2].time):86400;
    function spanOk(a,b){ var bars=(b.t-a.t)/barSec; return bars>=5 && bars<=80; }
    for(i=1;i<hs.length;i++){
      var a=hs[i-1], b=hs[i];
      if(!spanOk(a,b)) continue;
      if(b.px>a.px && b.r<a.r-2) mk.push({time:b.t, position:"aboveBar", color:DN, shape:"arrowDown", text:"DIV↓"});
      else if(b.px<a.px && b.r>a.r+2) mk.push({time:b.t, position:"aboveBar", color:"#ff6d00", shape:"arrowDown", text:"hDIV"});
    }
    for(i=1;i<ls.length;i++){
      var a2=ls[i-1], b2=ls[i];
      if(!spanOk(a2,b2)) continue;
      if(b2.px<a2.px && b2.r>a2.r+2) mk.push({time:b2.t, position:"belowBar", color:UP, shape:"arrowUp", text:"DIV↑"});
      else if(b2.px>a2.px && b2.r<a2.r-2) mk.push({time:b2.t, position:"belowBar", color:"#26c6da", shape:"arrowUp", text:"hDIV"});
    }
    return mk.slice(-16);
  }
  function macdDivMarks(d){
    var m=macd(d,12,26,9), mm={}, i;
    m.forEach(function(p){ mm[p.time]=p.hist; });
    var pts=swingPts(d), hs=[], ls=[], mk=[];
    for(i=0;i<pts.length;i++){
      if(mm[pts[i].time]==null) continue;
      if(pts[i].kind==="h") hs.push({t:pts[i].time, px:pts[i].value, r:mm[pts[i].time]});
      else ls.push({t:pts[i].time, px:pts[i].value, r:mm[pts[i].time]});
    }
    var barSec=d.length>1?Math.max(1, d[d.length-1].time-d[d.length-2].time):86400;
    function spanOk(a,b){ var bars=(b.t-a.t)/barSec; return bars>=5 && bars<=80; }
    for(i=1;i<hs.length;i++){
      var a=hs[i-1], b=hs[i];
      if(!spanOk(a,b)) continue;
      if(b.px>a.px && b.r<a.r) mk.push({time:b.t, position:"aboveBar", color:DN, shape:"arrowDown", text:"mDIV↓"});
    }
    for(i=1;i<ls.length;i++){
      var a2=ls[i-1], b2=ls[i];
      if(!spanOk(a2,b2)) continue;
      if(b2.px<a2.px && b2.r>a2.r) mk.push({time:b2.t, position:"belowBar", color:UP, shape:"arrowUp", text:"mDIV↑"});
    }
    return mk.slice(-10);
  }
  function swingVwap(d){
    if(!completeVolumes(d))return {fromH:[],fromL:[]};
    var pts=swingPts(d), lastH=null, lastL=null, i;
    for(i=pts.length-1;i>=0;i--){
      if(!lastH && pts[i].kind==="h") lastH=pts[i];
      if(!lastL && pts[i].kind==="l") lastL=pts[i];
      if(lastH&&lastL) break;
    }
    function fromT(t0){
      var o=[], pv=0, vv=0, j;
      for(j=0;j<d.length;j++){
        if(d[j].time<t0) continue;
        var tp=(d[j].high+d[j].low+d[j].close)/3;
        pv+=tp*(d[j].volume||0); vv+=d[j].volume||0;
        if(vv) o.push({time:d[j].time,value:pv/vv});
      }
      return o;
    }
    return {fromH:lastH?fromT(lastH.time):[], fromL:lastL?fromT(lastL.time):[]};
  }
  function htfRsi(d, n){
    n=n||14; var w=weeksSoFar(d), g=0, l=0, have=0, o=[], i;
    for(i=0;i<d.length;i++){
      var k=w.n[i];
      while(have<k-1){ have++; var c=w.done[have]-w.done[have-1], a=Math.max(c,0), b=Math.max(-c,0); if(have<=n){ g+=a/n; l+=b/n; } else { g=(g*(n-1)+a)/n; l=(l*(n-1)+b)/n; } }
      if(k<n) continue;
      var x=d[i].close-w.done[k-1], u=Math.max(x,0), v=Math.max(-x,0), G=k===n?g+u/n:(g*(n-1)+u)/n, L=k===n?l+v/n:(l*(n-1)+v)/n;
      o.push({time:d[i].time,value:L?100-100/(1+G/L):100});
    }
    return o;
  }
  function snapDate(d, ymd){
    var ts=Date.parse(String(ymd||"").slice(0,10)+"T20:00:00.000Z")/1000;
    if(!isFinite(ts)||ts<=0) return null;
    var best=null, bd=1e99, i;
    for(i=0;i<d.length;i++){ var dd=Math.abs(d[i].time-ts); if(dd<bd){ bd=dd; best=d[i]; } }
    if(!best || bd>4*86400) return null;
    return best.time;
  }
  function eventMarks(d, sym, pack){
    if(!d||!d.length||!pack) return [];
    var tkr=bare(sym).toUpperCase(), mk=[], seen={};
    function push(time, text, color, pos){
      if(time==null||seen[time+"|"+text]) return;
      seen[time+"|"+text]=1;
      mk.push({time:time, position:pos||"aboveBar", color:color||"#ab47bc", shape:"square", text:text});
    }
    var GLOBAL={FOMC:1,WITCHING:1,REBALANCE:1,AUCTION:1};
    (pack.events||[]).forEach(function(ev){
      var tk=String(ev.ticker||"").toUpperCase();
      var type=String(ev.type||"");
      if(tk && tk!==tkr && !GLOBAL[type]) return;
      if(!tk && !GLOBAL[type]) return;
      var t=snapDate(d, ev.date);
      if(!t){
        var ts=Date.parse(String(ev.date||"").slice(0,10)+"T20:00:00.000Z")/1000;
        if(ts>d[d.length-1].time && ts<d[d.length-1].time+21*86400) t=d[d.length-1].time;
      }
      if(!t) return;
      if(type==="EARNINGS_ACTUAL" || (ev.eps_actual!=null && tk===tkr)){
        var beat=+(ev.eps_surprise_pct||0)>=0;
        push(t, beat?"BEAT":"MISS", beat?UP:DN, beat?"belowBar":"aboveBar");
      } else if(type==="EARNINGS" || type==="BANK_EARNINGS") push(t, "EPS", "#ab47bc", "aboveBar");
      else if(type==="FOMC") push(t, "FOMC", "#2962ff", "aboveBar");
      else if(type==="WITCHING") push(t, "WITCH", "#ff6d00", "aboveBar");
      else if(type==="REBALANCE") push(t, "REBAL", "#26c6da", "aboveBar");
      else if(type==="AUCTION") push(t, "AUC", "#787b86", "aboveBar");
    });
    (pack.recent||[]).forEach(function(ev){
      if(String(ev.ticker||"").toUpperCase()!==tkr) return;
      var t=snapDate(d, ev.filing_date); if(!t) return;
      var beat=+(ev.eps_surprise_pct||0)>=0;
      push(t, beat?"BEAT":"MISS", beat?UP:DN, beat?"belowBar":"aboveBar");
    });
    (pack.forward||[]).concat(pack.upcoming||[]).forEach(function(ev){
      if(String(ev.ticker||"").toUpperCase()!==tkr) return;
      var ymd=ev.date||ev.earnings_date, t=snapDate(d, ymd);
      if(!t){
        var ts=Date.parse(String(ymd||"").slice(0,10)+"T20:00:00.000Z")/1000;
        if(ts>d[d.length-1].time && ts<d[d.length-1].time+21*86400) t=d[d.length-1].time;
      }
      if(t) push(t, "EPS", "#ab47bc", "aboveBar");
    });
    return mk.slice(-24);
  }
  async function loadCalendar(){
    if(calCache && Date.now()-calAt<900000) return calCache;
    var pack={events:[], recent:[], forward:[], upcoming:[]};
    try{
      var r=await fetch(LIVE+"/data/catalyst-calendar.json",{cache:"no-store"});
      if(r.ok){ var j=await r.json(); pack.events=j.events||[]; }
    }catch(e){}
    try{
      var r2=await fetch(LIVE+"/data/earnings-tracker.json",{cache:"no-store"});
      if(r2.ok){ var e=await r2.json(); pack.recent=e.recent_results_30d||[]; pack.forward=e.forward_calendar||[]; pack.upcoming=e.upcoming_14d||[]; }
    }catch(e2){}
    calCache=pack; calAt=Date.now();
    return pack;
  }
  var instHarv={ins:null,buyb:null,at:0};
  async function loadInstHarvest(){
    if(instHarv.at && Date.now()-instHarv.at<1800000) return instHarv;
    async function grab(file){
      var urls=warehouse(file), i, last=null;
      for(i=0;i<urls.length;i++){
        try{
          var r=await fetch(urls[i],{cache:"no-store"});
          if(r.ok){ last=await r.json(); break; }
        }catch(e){}
      }
      return last;
    }
    try{ instHarv.ins=await grab("insider-clusters.json"); }catch(e){}
    try{ instHarv.buyb=await grab("buyback-scanner.json"); }catch(e2){}
    instHarv.at=Date.now();
    return instHarv;
  }
  var divCache={}, divAt=0;
  async function loadDiv(tkr){
    tkr=bare(tkr||active);
    if(divCache[tkr] && Date.now()-divAt<1800000) return divCache[tkr];
    try{
      var r=await fetch(PROXY+"/poly/ref?ticker="+encodeURIComponent(tkr),{cache:"no-store"});
      if(r.ok){ var j=await r.json(); var rowsOf=function(x){ return Array.isArray(x)?x:x&&Array.isArray(x.results)?x.results:[]; }; divCache[tkr]={div:rowsOf(j.dividends||j), news:rowsOf(j.news), splits:rowsOf(j.splits)}; divAt=Date.now(); }
    }catch(e){ divCache[tkr]=divCache[tkr]||{div:[],news:[],splits:[]}; }
    return divCache[tkr]||{div:[],news:[],splits:[]};
  }
  /* the last 20 dividends and the splits of a ticker, from the same desk route as the rest of its page */
  var divBook={};
  function loadDivBook(t){
    divBook[t]="pending";
    function one(kind){ return fetch(PROXY+"/poly/"+kind+"?ticker="+encodeURIComponent(t)).then(function(r){ return r.ok?r.json():null; }).then(function(j){ return j&&Array.isArray(j.results)?j.results:[]; }).catch(function(){ return []; }); }
    return Promise.all([one("dividends"),one("splits")]).then(function(r){ divBook[t]={div:r[0],splits:r[1]}; });
  }
  function dvdMarks(d, pack){
    var mk=[], rows=(pack&&pack.div)||[];
    rows.forEach(function(r){
      var ymd=r.ex_dividend_date||r.exDate||r.pay_date;
      var t=snapDate(d, ymd); if(!t) return;
      mk.push({time:t, position:"belowBar", color:"#089981", shape:"circle", text:"DVD"});
    });
    return mk.slice(-18);
  }
  function splitMarks(d, pack){
    var mk=[], rows=(pack&&pack.splits)||[];
    rows.forEach(function(r){
      var ymd=r.execution_date||r.ex_date||r.date;
      var t=snapDate(d, ymd); if(!t) return;
      var ratio=r.split_to&&r.split_from? (r.split_to+"-"+r.split_from) : "SPLIT";
      mk.push({time:t, position:"aboveBar", color:"#ff6d00", shape:"square", text:String(ratio)});
    });
    return mk.slice(-12);
  }
  function newsMarks(d, pack){
    var mk=[], tkr=bare(active), seen={};
    function add(n){
      var ymd=n.date||n.published_utc||n.published||n.datetime;
      var t=snapDate(d, ymd); if(!t||seen[t]) return;
      var tk=String(n.ticker||n.tickers||"").toUpperCase();
      if(tk && tk.indexOf(tkr)<0 && String(n.title||"").toUpperCase().indexOf(tkr)<0) return;
      seen[t]=1;
      mk.push({time:t, position:"aboveBar", color:"#2962ff", shape:"circle", text:"N"});
    }
    (news||[]).forEach(add);
    ((pack&&pack.news)||[]).forEach(add);
    return mk.slice(-16);
  }
  function alphaVs(d, spy, n){
    n=n||60;
    var j=alignSpy(d,spy), i, k;
    if(j.length<n+5) return [];
    var ra=[], rs=[];
    for(i=1;i<j.length;i++){
      ra.push(j[i-1].a?j[i].a/j[i-1].a-1:0);
      rs.push(j[i-1].s?j[i].s/j[i-1].s-1:0);
    }
    var o=[], cum=100;
    for(i=n-1;i<ra.length;i++){
      var sa=0,ss=0,sas=0,ss2=0;
      for(k=0;k<n;k++){ sa+=ra[i-n+1+k]; ss+=rs[i-n+1+k]; }
      var ma=sa/n, ms=ss/n;
      for(k=0;k<n;k++){ var xa=ra[i-n+1+k]-ma, xs=rs[i-n+1+k]-ms; sas+=xa*xs; ss2+=xs*xs; }
      var b=ss2?sas/ss2:1;
      cum=cum*(1+(ra[i]-b*rs[i]));
      o.push({time:j[i+1].time,value:cum});
    }
    return o;
  }
  function pal(){ return dark?{bg:"#000000",text:"#8a8e99",grid:"rgba(255,255,255,0.055)",gridH:"rgba(255,255,255,0.055)",border:"#1f222a",fg:"#d1d4dc",hud:"rgba(0,0,0,.92)",hair:"rgba(209,212,220,0.42)",xlab:"#1f222a"}:{bg:"#ffffff",text:"#6a6d78",grid:"#f0f3fa",gridH:"#f0f3fa",border:"#e0e3eb",fg:"#131722",hud:"rgba(255,255,255,.92)",hair:"rgba(19,23,34,0.38)",xlab:"#e0e3eb"}; }
  /* 2026-12-13 Khalid: "make the background in my system very very dark black and make the candles very dark green and very dark red and their wick should be viewable".
     Dark theme only: deep bodies, a slightly lighter edge so each body stands off the black, and bright wicks. */
  function cnd(){ /* Khalid 2026-12-16: chart-pro's fluorescent candles and wicks on the main chart */ return dark?{up:"#39ff14",dn:"#ff1744",bu:"#39ff14",bd:"#ff1744",wu:"#39ff14",wd:"#ff1744"}:{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}; }
  var MONO="'IBM Plex Mono',ui-monospace,Menlo,monospace";
  function xhairOpts(){
    var p=pal();
    return {
      mode: crossMode,
      vertLine:{ color:p.hair, width:1, style:2, labelBackgroundColor:p.xlab, visible:tool!=="dot", labelVisible:true },
      horzLine:{ color:p.hair, width:1, style:2, labelBackgroundColor:p.xlab, visible:tool!=="dot", labelVisible:true }
    };
  }
  function chartLook(){
    var p=pal();
    var sec=/^(1s|1m)$/.test(tf);
    return {
      layout:{ background:{type:"solid",color:p.bg}, textColor:p.text, fontFamily:MONO, fontSize:11 },
      grid:{ vertLines:{ color: gridOn?p.grid:"transparent" }, horzLines:{ color: gridOn?p.gridH:"transparent" } },
      rightPriceScale:{ borderColor:p.border, borderVisible:true, ticksVisible:true, entireTextOnly:true, invertScale:invert, visible:true, minimumWidth:68, scaleMargins:{ top:0.06, bottom:0.04 } },
      leftPriceScale:{ visible:leftOn, borderColor:p.border, ticksVisible:true, entireTextOnly:true },
      timeScale:{ borderColor:p.border, borderVisible:true, timeVisible:true, secondsVisible:sec, rightOffset:12, ticksVisible:true, lockVisibleTimeRangeOnResize:false },
      crosshair: xhairOpts(),
      localization:{ priceFormatter: rightPriceFormatter, locale:"en-US" }
    };
  }
  function applyTheme(repaint){
    document.documentElement.setAttribute("data-theme", dark?"dark":"light");
    var meta=document.querySelector('meta[name=theme-color]'); if(meta) meta.setAttribute("content", dark?"#000000":"#ffffff");
    var p=pal(); BG=p.bg;
    var bot=0.04; /* 2026-12-13 Khalid: "the candles should occupy the whole chart"; volume sits behind them */
    var saved=null;
    try{ if(chart) saved=chart.timeScale().getVisibleLogicalRange(); }catch(e){}
    var opts=chartLook();
    opts.rightPriceScale.scaleMargins={top:0.06,bottom:bot};
    opts.rightPriceScale.invertScale=invert;
    opts.rightPriceScale.borderColor=p.border;
    [chart,chart2,chart3,chart4].concat(oscCharts).forEach(function(c){ if(c) try{
      var formatter=observationAxes.get(c);
      c.applyOptions(formatter?Object.assign({},opts,{localization:Object.assign({},opts.localization,{priceFormatter:formatter})}):opts);
      if(oscCharts.indexOf(c)>=0) c.priceScale("right").applyOptions({invertScale:false}); /* 2026-12-28 invert flips the price chart only, never the indicator windows */
    }catch(e){} });
    if(mainSeries) try{
      var cc=(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN});
      mainSeries.applyOptions(kind==="bars"||kind==="hlc"?{ upColor:UP, downColor:DN }:{
        upColor: kind==="hollow"?p.bg:cc.up,
        downColor:cc.dn,
        borderUpColor:cc.bu,
        borderDownColor:cc.bd,
        wickUpColor:cc.wu,
        wickDownColor:cc.wd
      });
    }catch(e){}
    try{ if(chart) chart.priceScale("right").applyOptions({ scaleMargins:{ top:0.06, bottom:bot }, invertScale:invert, borderColor:p.border }); }catch(e){}
    try{ if(chart && lastVolShow) chart.priceScale("vol").applyOptions({ scaleMargins:{ top:0.76, bottom:0 } }); }catch(e){}
    if(saved && saved.from!=null && saved.to!=null) try{ chart.timeScale().setVisibleLogicalRange(saved); }catch(e){}
    if(lastBars.length && vpOn) try{ drawVP(lastBars); }catch(e){}
    try{ drawSVG(); paintPat(); }catch(e){}
    saveLay();
  }
  function candlePatterns(d){
    var out=[], i;
    for(i=2;i<d.length;i++){
      var a=d[i-2], b=d[i-1], c=d[i], body=Math.abs(c.close-c.open), rng=c.high-c.low||1e-12, up=c.close>=c.open;
      if(body/rng<0.12) out.push({time:c.time,n:"Doji",price:c.high});
      else if(up && (c.open-c.low)>2*body && (c.high-c.close)<body*0.6) out.push({time:c.time,n:"Hammer",price:c.low});
      else if(!up && (c.high-c.open)>2*body && (c.close-c.low)<body*0.6) out.push({time:c.time,n:"Shooting star",price:c.high});
      else if(b.close<b.open && c.close>c.open && c.close>=b.open && c.open<=b.close) out.push({time:c.time,n:"Bull engulf",price:c.low});
      else if(b.close>b.open && c.close<c.open && c.close<=b.open && c.open>=b.close) out.push({time:c.time,n:"Bear engulf",price:c.high});
      else if(a.close<b.close && b.close<c.close && c.close>c.open && a.close<a.open) out.push({time:c.time,n:"3 soldiers",price:c.high});
    }
    return out.slice(-36);
  }
  function toPnf(d,box){
    if(d.length<4) return d;
    box=box||Math.max(d[d.length-1].close*0.02,1e-12);
    var cols=[], last=Math.floor(d[0].close/box)*box, dir=0, i;
    cols.push({time:d[0].time,open:last,close:last,high:last,low:last,volume:0});
    for(i=1;i<d.length;i++){
      var c=d[i].close;
      if(dir>=0 && c>=last+box){ last+=box; cols.push({time:d[i].time,open:last-box,close:last,high:last,low:last-box,volume:d[i].volume}); dir=1; }
      else if(dir<=0 && c<=last-box){ last-=box; cols.push({time:d[i].time,open:last+box,close:last,high:last+box,low:last,volume:d[i].volume}); dir=-1; }
      else if(dir>0 && c<=last-3*box){ dir=-1; last-=box; cols.push({time:d[i].time,open:last+box,close:last,high:last+box,low:last,volume:d[i].volume}); }
      else if(dir<0 && c>=last+3*box){ dir=1; last+=box; cols.push({time:d[i].time,open:last-box,close:last,high:last,low:last-box,volume:d[i].volume}); }
    }
    return cols.length?cols:d;
  }
  function toRange(d,pct){
    pct=pct||0.01; if(d.length<2) return d;
    var sz=Math.max(d[d.length-1].close*pct,1e-12), o=[], cur=d[0], i;
    for(i=1;i<d.length;i++){
      cur={time:d[i].time,open:cur.open,high:Math.max(cur.high,d[i].high),low:Math.min(cur.low,d[i].low),close:d[i].close,volume:volumeTotal(cur.volume,d[i].volume)};
      if(Math.abs(cur.close-cur.open)>=sz){ o.push(cur); cur=d[i]; }
    }
    if(o.length) o.push(cur); return o.length?o:d;
  }
  function valAt(arr,t){
    if(!arr||!arr.length) return null;
    var lo=0, hi=arr.length-1, best=arr[0];
    while(lo<=hi){ var m=(lo+hi)>>1; if(arr[m].time===t) return arr[m].value!=null?arr[m].value:arr[m].close; if(arr[m].time<t){ best=arr[m]; lo=m+1; } else hi=m-1; }
    return best.value!=null?best.value:best.close;
  }
  function toRenko(d,pct){ pct=pct||0.01; if(d.length<2) return d; var brick=Math.max(d[d.length-1].close*pct, 1e-12), o=[], last=d[0].close, t0=d[0].time, step=Math.max(1, Math.floor((d[d.length-1].time-d[0].time)/Math.max(d.length,2))); function push(dir){ var open=last, close=last+dir*brick; o.push({time:t0+o.length*step, open:open, close:close, high:Math.max(open,close), low:Math.min(open,close), volume:0}); last=close; } for(var i=1;i<d.length;i++){ var c=d[i].close; while(c-last>=brick) push(1); while(last-c>=brick) push(-1); } return o.length?o:d; }
  function toLineBreak(d,n){ n=n||3; if(d.length<n+1) return d; var o=[d[0]], i; for(i=1;i<d.length;i++){ var slice=o.slice(-n), hi=Math.max.apply(null,slice.map(function(b){return b.high;})), lo=Math.min.apply(null,slice.map(function(b){return b.low;})); if(d[i].close>hi) o.push({time:d[i].time,open:o[o.length-1].close,close:d[i].close,high:d[i].close,low:o[o.length-1].close,volume:d[i].volume}); else if(d[i].close<lo) o.push({time:d[i].time,open:o[o.length-1].close,close:d[i].close,high:o[o.length-1].close,low:d[i].close,volume:d[i].volume}); } return o; }
  function toKagi(d,rev){ rev=rev||0.04; if(d.length<2) return []; var o=[{time:d[0].time,value:d[0].close,color:UP}], last=d[0].close, dir=0, i; for(i=1;i<d.length;i++){ var c=d[i].close, ch=(c-last)/last; if(dir>=0 && ch<=-rev){ o.push({time:d[i].time,value:c,color:DN}); last=c; dir=-1; } else if(dir<=0 && ch>=rev){ o.push({time:d[i].time,value:c,color:UP}); last=c; dir=1; } else if((dir>=0 && c>last) || (dir<=0 && c<last)){ last=c; o[o.length-1]={time:d[i].time,value:c,color:dir>=0?UP:DN}; } } return o; }

  function utcMidnight(t){
    var n=+t; if(!isFinite(n)||n<=0) return 0;
    if(n>1e12) n=Math.floor(n/1000);
    var d=new Date(n*1000);
    return Math.floor(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate())/1000);
  }
  function asDaily(d){
    if(!d||!d.length) return d||[];
    var m={}, i, t, b, o;
    function spr(x){ return x && x.close ? (x.high-x.low)/Math.abs(x.close) : 99; }
    for(i=0;i<d.length;i++){
      t=utcMidnight(d[i].time); if(!t) continue;
      b=d[i]; o=m[t];
      if(!o) m[t]={time:t,open:b.open,high:b.high,low:b.low,close:b.close,volume:reportedVolume(b.volume)};
      else if(spr(b)+0.015 < spr(o) || ((b.volume||0)>0 && (o.volume||0)>0 && (b.volume||0)*4 < (o.volume||0) && spr(b)<=spr(o)+0.03)){
        m[t]={time:t,open:b.open,high:b.high,low:b.low,close:b.close,volume:reportedVolume(b.volume)};
      } else if(Math.abs(spr(b)-spr(o))<0.02){
        if(b.high>o.high) o.high=b.high;
        if(b.low<o.low) o.low=b.low;
        o.close=b.close; o.volume=volumeTotal(o.volume,b.volume);
      }
    }
    return Object.keys(m).map(Number).sort(function(a,b){return a-b;}).map(function(k){return m[k];});
  }
  function stripMixInBars(d){
    if(!d||d.length<24) return d;
    function med(a){ var b=a.filter(function(x){return x>0;}).sort(function(x,y){return x-y;}); return b.length?b[Math.floor(b.length/2)]:0; }
    function spr(x){ return x&&x.close?(x.high-x.low)/Math.abs(x.close):0; }
    var keep=new Array(d.length), i, j, vols, b, nxt, mega, sameOpen;
    for(i=0;i<d.length;i++) keep[i]=true;
    /* 2026-12-16 (ops 8111): the 60-bar median is kept as a sorted window instead of being rebuilt and sorted for every bar
       (1.7 s of every 20 s on Bitcoin 1h, 17,519 bars, on each live refresh); same bars kept */
    var win=[], inWin=new Array(d.length);
    function wAdd(v){ var lo=0, hi=win.length; while(lo<hi){ var mid=(lo+hi)>>1; if(win[mid]<v) lo=mid+1; else hi=mid; } win.splice(lo,0,v); }
    function wDel(v){ var lo=0, hi=win.length; while(lo<hi){ var mid=(lo+hi)>>1; if(win[mid]<v) lo=mid+1; else hi=mid; } if(win[lo]===v) win.splice(lo,1); }
    for(i=0;i<d.length;i++){
      if(i>0 && keep[i-1] && (d[i-1].volume||0)>0){ wAdd(d[i-1].volume); inWin[i-1]=true; }
      if(i-61>=0 && inWin[i-61]){ wDel(d[i-61].volume); inWin[i-61]=false; }
      var medV=win.length?win[Math.floor(win.length/2)]:0;
      b=d[i]; nxt=d[i+1];
      if(spr(b)>0.50){ keep[i]=false; continue; }
      mega=medV>0 && (b.volume||0)>medV*8;
      sameOpen=nxt && b.open && Math.abs(nxt.open-b.open)/Math.abs(b.open)<0.006;
      if(mega && sameOpen){ keep[i]=false; continue; }
      if(mega && spr(b)>0.08 && (b.volume||0)>medV*20){ keep[i]=false; continue; }
    }
    var out=[];
    for(i=0;i<d.length;i++) if(keep[i]) out.push(d[i]);
    var out2=[];
    for(i=0;i<out.length;i++){
      b=out[i]; var prev=out2.length?out2[out2.length-1]:null; nxt=out[i+1];
      if(prev && nxt && prev.close){
        var ret=b.close/prev.close-1, back=nxt.close/b.close-1;
        var snap=Math.abs(ret)>0.07 && Math.abs(back)>0.55*Math.abs(ret) && ret*back<0, fat=false;
        if(snap){ /* the 40-bar median only matters for a snap-back bar */
          vols=[];
          for(j=Math.max(0,out2.length-40);j<out2.length;j++) if(out2[j].volume>0) vols.push(out2[j].volume);
          var medV2=med(vols);
          fat=medV2>0 && (b.volume||0)>medV2*6;
        }
        sameOpen=b.open && Math.abs(nxt.open-b.open)/Math.abs(b.open)<0.008;
        if(snap && (fat || sameOpen || Math.abs(ret)>0.12)) continue;
      }
      out2.push(b);
    }
    return out2.length>=24?out2:d;
  }
  function cleanWildTicks(d){
    if(!d||d.length<8) return d;
    var o=[], i, b, c;
    for(i=0;i<d.length;i++){
      b=d[i]; c=Math.abs(b.close)||0;
      if(c && ((b.low>0 && b.low<c*0.02) || (b.high>c*20))) continue;
      o.push(b);
    }
    return o.length>=8?o:d;
  }
  function mergeByDay(base, over){
    var m={}, i, t, b;
    function put(row, prefer){
      t=utcMidnight(row.time); if(!t) return;
      if(prefer || !m[t]) m[t]={time:t,open:row.open,high:row.high,low:row.low,close:row.close,volume:reportedVolume(row.volume)};
    }
    for(i=0;i<(base||[]).length;i++) put(base[i], false);
    for(i=0;i<(over||[]).length;i++) put(over[i], true);
    return Object.keys(m).map(Number).sort(function(a,b){return a-b;}).map(function(k){return m[k];});
  }
  function uniq(rows){
    var out=[], last=null;
    for(var i=0;i<rows.length;i++){
      var t=rows[i].time;
      if(t==null||!isFinite(t)||t<0||(last!=null&&t<=last)||!isFinite(rows[i].close)) continue;
      out.push(rows[i]); last=t;
    }
    return out;
  }
  function toBars(j){
    try{ ensureChartUi(); }catch(eUi){}
    if(!j) return [];
    var rows=j.bars||j.ohlc||j.results||j.obs||j.points||j.data||(Array.isArray(j)?j:[]);
    var out=[],i;
    function volumeCodec(doc){
      if(!doc || typeof doc!=="object") return false;
      if(doc.warehouse_key) return true;
      var s=String(doc.source||"");
      if(!s) return false;
      if(s==="warehouse" || s.indexOf("warehouse")===0) return true;
      if(s==="yahoo" || s.indexOf("yahoo")===0) return true;
      if(s.indexOf("polygon")===0 || s.indexOf("forming-session")===0) return true;
      return false;
    }
    var warehouseVol=volumeCodec(j);
    for(i=0;i<rows.length;i++){
      var b=rows[i];
      if(Array.isArray(b)){
        var t=b[0];
        if(typeof t==="string") t=Math.floor(Date.parse(t.length<=10?t+"T00:00:00Z":t)/1000);
        else { t=+t; if(t>1e12) t=Math.floor(t/1000); }
        if(!isFinite(t) || t<=0) continue;
        var c=b.length>=5 && b[4]!=null?+b[4]:+b[1]; if(!isFinite(c)) continue;
        out.push({time:t,open:+(b.length>=5?b[1]:c)||c,high:+(b.length>=5?b[2]:c)||c,low:+(b.length>=5?b[3]:c)||c,close:c,volume:reportedVolume(b[5])});
      } else {
        var tm=b.time||b.t||b.date, c2=b.close!=null?b.close:(b.c!=null?b.c:b.value);
        if(c2==null) continue;
        if(typeof tm==="string") tm=Math.floor(Date.parse(tm.length<=10?tm+"T00:00:00Z":tm)/1000);
        if(tm>1e12) tm=Math.floor(tm/1000);
        var c3=+c2; if(!isFinite(c3)) continue;
        var vol=volumeFields(b);
        // The warehouse codec uses value for volume on OHLC rows. Named fields
        // remain authoritative, including invalid/conflicting fields and explicit null.
        var namedVolume=["volume","v","vol","Volume"].some(function(name){return Object.prototype.hasOwnProperty.call(b,name);});
        if(!namedVolume && warehouseVol && b.close!=null && Object.prototype.hasOwnProperty.call(b,"value")){
          vol=reportedVolume(b.value);
        }
        out.push({time:+tm,open:+(b.open||b.o||c3),high:+(b.high||b.h||c3),low:+(b.low||b.l||c3),close:c3,volume:vol});
      }
    }
    if(!out.length && j.chart && j.chart.result && j.chart.result[0]){
      var res=j.chart.result[0], q=(res.indicators.quote||[])[0]||{}, ts=res.timestamp||[];
      for(i=0;i<ts.length;i++){ if(q.close[i]==null||!isFinite(+q.close[i])) continue; out.push({time:ts[i],open:+(q.open[i]||q.close[i]),high:+(q.high[i]||q.close[i]),low:+(q.low[i]||q.close[i]),close:+q.close[i],volume:reportedVolume(q.volume&&q.volume[i])}); }
    }
    if(!out.length && Array.isArray(j.timestamp) && Array.isArray(j.close)){
      for(i=0;i<j.timestamp.length;i++){ if(j.close[i]==null||!isFinite(+j.close[i])) continue; out.push({time:j.timestamp[i],open:+((j.open&&j.open[i])||j.close[i]),high:+((j.high&&j.high[i])||j.close[i]),low:+((j.low&&j.low[i])||j.close[i]),close:+j.close[i],volume:reportedVolume(j.volume&&j.volume[i])}); }
    }
    return uniq(sanitizeBars(out));
  }
  function sanitizeBars(rows){
    if(!rows.length) return rows;
    return rows.map(function(b){
      var o=+b.open, h=+b.high, l=+b.low, c=+b.close;
      if(!isFinite(o)) o=c; if(!isFinite(c)) c=o;
      if(!isFinite(h) || h<Math.max(o,c)) h=Math.max(o,c);
      if(!isFinite(l) || l<=0 || l>Math.min(o,c)) l=Math.min(o,c);
      if(h<l){ var t=h; h=l; l=t; }
      return {time:b.time,open:o,high:h,low:l,close:c,volume:reportedVolume(b.volume)};
    });
  }
  function looksCloseOnly(d){
    if(!d||d.length<8) return false;
    var n=Math.min(d.length,120), flat=0, i0=d.length-n, i;
    for(i=Math.max(0,i0);i<d.length;i++){
      if(Math.abs((d[i].high||0)-(d[i].low||0))<1e-8 && Math.abs((d[i].close||0)-(d[i].open||0))<1e-8) flat++;
    }
    return flat/n>0.6;
  }
  function fillCandleBodies(d){
    if(!d||d.length<2) return d;
    var o=[], i, prev=d[0].close;
    for(i=0;i<d.length;i++){
      var b=d[i], open=b.open, high=b.high, low=b.low, close=b.close;
      var flat=Math.abs(high-low)<1e-8 && Math.abs(close-open)<1e-8;
      if(flat){
        open=prev;
        high=Math.max(open, close);
        low=Math.min(open, close);
      } else {
        high=Math.max(high, open, close);
        low=Math.min(low, open, close);
      }
      o.push({time:b.time,open:open,high:high,low:low,close:close,volume:reportedVolume(b.volume)});
      prev=close;
    }
    return o;
  }
  function volScore(d){
    var n=0,i; for(i=0;i<d.length;i++) if(d[i].volume>0) n++;
    return n;
  }
  function warehouse(path){
    var file=String(path||"").replace(/^\/data\//,"");
    var urls=["/api/warehouse?file="+encodeURIComponent(file), LIVE+"/data/"+file];
    if(/justhodl\.ai$/i.test(location.hostname)) urls.unshift("/data/"+file);
    return urls;
  }
  async function fetchJson(url){ var r=await fetch(url,{cache:"no-store"}); if(!r.ok) throw new Error(String(r.status)); return r.json(); }
  function synth(sym,n){
    n=n||420;
    var h=2166136261,i; for(i=0;i<String(sym).length;i++) h=Math.imul(h^sym.charCodeAt(i),16777619);
    var rng=h>>>0||1; function rnd(){ rng=(Math.imul(1664525,rng)+1013904223)>>>0; return rng/4294967296; }
    var px=/PEPE/i.test(sym)?0.00000342:/BTC/i.test(sym)?70000:/ETH/i.test(sym)?3500:40+rnd()*80;
    var now=Math.floor(Date.now()/1000)-86400, out=[], sp=spec(tf), step=86400;
    if(sp[0]==="1m"||sp[0]==="1s") step=60;
    else if(sp[0]==="5m") step=300;
    else if(sp[0]==="15m") step=900;
    else if(sp[0]==="30m") step=1800;
    else if(sp[0]==="1h"||sp[0]==="4h"||sp[0]==="12h") step=3600;
    else if(sp[0]==="1w"||sp[0]==="2w") step=604800;
    else if(sp[0]==="1M"||sp[0]==="3M") step=2592000;
    for(i=n;i>=0;i--){
      var o=px; px=Math.max(px*(1+(rnd()-0.48)*0.028),1e-10);
      out.push({time:now-i*step,open:o,high:Math.max(o,px)*1.008,low:Math.min(o,px)*0.992,close:px,volume:1e6*(0.4+rnd())});
    }
    return uniq(out);
  }
  function warehouseSpec(tfId){
    var id=spec(tfId)[0];
    if(id==="1s"||id==="1m") return {span:"minute",mult:1,days:7};
    if(id==="3m") return {span:"minute",mult:3,days:30};
    if(id==="5m") return {span:"minute",mult:5,days:30};
    if(id==="15m") return {span:"minute",mult:15,days:90};
    if(id==="30m") return {span:"minute",mult:30,days:180};
    if(id==="45m") return {span:"minute",mult:45,days:180};
    if(id==="1h") return {span:"hour",mult:1,days:730};
    if(id==="2h") return {span:"hour",mult:2,days:730};
    if(id==="4h") return {span:"hour",mult:4,days:1500};
    if(id==="12h") return {span:"hour",mult:12,days:2000};
    /* Always daily for D+, then resampleToTf. Native week/month + yahoo 1d
       merge produced BMNR W = 549 frankenstein bars (screenshot v12.22). */
    if(id==="2d"||id==="3d"||id==="5d"||id==="1w"||id==="2w"||id==="1M"||id==="3M")
      return {span:"day",mult:1,days:12000};
    return {span:"day",mult:1,days:12000};
  }
  async function klines(sym, tfId, quiet){
    if(/^CQSNAP:|^CQARM:|^CQDOC:/i.test(String(sym||""))){
      if(!quiet){
        if(/^CQSNAP:/i.test(sym)) lastSource="CryptoQuant reported snapshot · freshness unverified · no historical bars";
        else if(/^CQARM:/i.test(sym)) lastSource="CryptoQuant configured · accepted primary history unavailable";
        else lastSource="CryptoQuant catalog-only · not harvested";
      }
      return [];
    }
    var rs=resolveSym(sym), t=rs.ticker, sp=spec(tfId), ys=rs.yahoo;
    var scalar=observationId(sym), key=(scalar||String(sym).indexOf(":")>=0?String(sym):t)+"|"+tfId, now=Date.now(), minimum=scalar?1:8;
    if(!scalar && barCache[key] && barCache[key].at && now-barCache[key].at<60000 && barCache[key].d && barCache[key].d.length>=minimum){
      /* 2026-11-19: SPX, SP500 and ^GSPC share one cached array. The quote line's own "vs SPX" lookup (or a watchlist quote) asking for it under another name used to re-stamp
         the array on screen, and the next repaint then found a frame that no longer named the active symbol: the chart stayed drawn while the status line said "awaiting chart frame".
         A request under a different name or interval now gets its own copy; the frame on screen keeps its label. */
      var cachedBars=barCache[key].d,cachedFrame=barEvidence.get(cachedBars);
      if(cachedFrame&&(cachedFrame.symbol!==sym||cachedFrame.interval!==tfId))cachedBars=cachedBars.slice();
      if(!quiet) lastSource=barCache[key].src||lastSource; return identifyBars(cachedBars,sym,tfId,barCache[key].src,barCache[key].observations);
    }
    if(window.JHChartCatalog && typeof window.JHChartCatalog.klines==="function"){
      try{
        var requested=scalar&&rs.raw?rs.raw:sym;
        var catBars=await window.JHChartCatalog.klines(requested, tfId, quiet);
        if(scalar&&requested!==sym&&catBars&&catBars.evidence&&catBars.evidence.requested_id===requested){
          catBars=Object.assign({},catBars,{evidence:Object.assign({},catBars.evidence,{requested_id:sym,chart_alias:{requested:sym,resolved:requested,rule:"Existing explicit chart resolver; provider identity independently unverified"}})});
        }
        var exactObservation=scalar&&catBars&&catBars.evidence&&catBars.evidence.contract==="chart-observations.v1"&&catBars.evidence.requested_id===sym;
        if(exactObservation&&Array.isArray(catBars.d)&&!catBars.d.length){
          return identifyBars(catBars.d,sym,tfId,catBars.src,Object.assign({},catBars.evidence,{display_interval:tfId,display_points:[],display_projection:"No plotted values; received source diagnostics retained without substitution."}));
        }
        if(catBars && catBars.d && catBars.d.length>=minimum && (!scalar || exactObservation)){
          var cd0=resampleToTf(catBars.d, tfId);
          if(cd0.length>=minimum && (scalar || barsFitTf(cd0, tfId))){
            if(!quiet&&!scalar) lastSource=catBars.src||"catalog";
            var observations=catBars.evidence||null;
            if(observations) observations=Object.assign({},observations,{display_interval:tfId,display_points:cd0,
              display_projection:"UTC calendar display groups retain first/minimum/maximum/last scalar; the line shows the last scalar. Weeks start Monday; two-week groups are anchored at 1970-01-05; 2/3/5-day groups are anchored at 1970-01-01; months and quarters start on their first day. Group starts are not source observation or release times. Original periods and every contributing ordinal remain retained. Missing volume stays unavailable."});
            if(!scalar)barCache[key]={d:cd0, at:now, src:catBars.src||"catalog",observations:observations};
            return identifyBars(cd0,sym,tfId,catBars.src||"catalog",observations);
          }
        }
      }catch(eCat){}
    }
    // A measurement ID cannot become a similarly named exchange ticker.
    if(scalar){
      // Scalar download completion cannot publish a label for a superseded selection.
      return [];
    }
    // Preserve the complete exchange id. This endpoint reports daily OHLC;
    // observations without OHLC cannot be manufactured into market candles.
    if(String(sym).indexOf(":")>=0 && !rs.fx && !/^(DATA|provider|DESK|CQSNAP|CQARM|CQDOC):/i.test(String(sym)) && !(/^\^/.test(String(rs.raw||"")))){ /* 2026-10-21: a TVC yield/index alias (^TNX, ^VIX, ^GSPC...) takes the live route, not a banked TradingView copy that stopped on Oct 2; 2026-11-19: so does every other id the alias table turns into an index (I:SPX, NASDAQ:NDX, DJ:DJI, CBOE:VIX) */
      var seriesUrl=PROXY+"/series?id="+encodeURIComponent(sym),tvRaw=null;
      try{
        if(!/^(1d|2d|3d|5d|1w|2w|1M|3M)$/.test(sp[0]))return [];
        tvRaw=await fetchJson(seriesUrl);
        if(!tvRaw||typeof tvRaw!=="object"||typeof tvRaw.id!=="string"||tvRaw.id.toUpperCase()!==String(sym).toUpperCase()||tvRaw.via||tvRaw.routing_evidence||tvRaw.freq!=="D"||!Array.isArray(tvRaw.ohlc))return [];
        var tvBars=[],seenDays=new Set(),ordinals=[];
        for(var rowIndex=0;rowIndex<tvRaw.ohlc.length;rowIndex++){
          var row=tvRaw.ohlc[rowIndex];
          if(!Array.isArray(row)||(row.length!==5&&row.length!==6)||typeof row[0]!=="string"||!/^\d{4}-\d{2}-\d{2}$/.test(row[0]))return [];
          var stamp=Date.parse(row[0]+"T00:00:00Z");
          if(!Number.isFinite(stamp)||new Date(stamp).toISOString().slice(0,10)!==row[0]||seenDays.has(row[0]))return [];
          for(var priceIndex=1;priceIndex<=4;priceIndex++)if(typeof row[priceIndex]!=="number"||!Number.isFinite(row[priceIndex]))return [];
          if(row[2]<Math.max(row[1],row[4])||row[3]>Math.min(row[1],row[4])||row[2]<row[3])return [];
          seenDays.add(row[0]);ordinals.push(rowIndex);
          tvBars.push({time:stamp/1000,open:row[1],high:row[2],low:row[3],close:row[4],volume:reportedVolume(row[5])});
        }
        tvBars.sort(function(a,b){return a.time-b.time;});
        if(tvBars.length<8)return [];
        var shown=resampleToTf(tvBars,tfId);
        if(!shown||shown.length<2||!barsFitTf(shown,tfId))return [];
        var tvSrc="Warehouse OHLC · provider identity and historical completeness unverified";
        identifyBars(shown,sym,tfId,tvSrc);
        barEvidence.get(shown).market_history={contract:"chart-market-series.v1",requested_id:sym,reported_id:tvRaw.id,request_url:seriesUrl,source_frequency:"D",display_interval:tfId,whole_packet:tvRaw,source_row_ordinals:ordinals,
          provider_identity_verified:false,full_history_verified:false,raw_upstream_replay_verified:false,point_in_time_verified:false,calls_eligible:false,sizing_eligible:false,
          scope:"Complete received parsed warehouse packet retained. Full id binding is checked; upstream instrument identity is not independently verified. OHLC values are not reconstructed from closes. Missing volume remains unavailable. Display aggregation retains the original rows in this packet."};
        if(!quiet&&sym===active&&tfId===tf)lastSource=tvSrc;
        return shown;
      }catch(eTv){return [];}
    }
    var ws=warehouseSpec(tfId);
    var yInt=(ws.span==="day")?"1d":sp[2], yRange=(ws.span==="day")?"max":sp[3];
    var urls=[
      PROXY+"/ohlc?ticker="+encodeURIComponent(t)+"&span="+ws.span+"&mult="+ws.mult+"&days="+ws.days,
      PROXY+"/yf-ohlc?symbol="+encodeURIComponent(ys)+"&range="+yRange+"&interval="+yInt,
      PROXY+"/yf-ohlc?symbol="+encodeURIComponent(t)+"&range="+yRange+"&interval="+yInt,
      LIVE+"/data/series/"+encodeURIComponent(ys)+".json",
      LIVE+"/data/series/"+encodeURIComponent(t)+".json",
      "/api/klines?symbol="+encodeURIComponent(t)+"&interval="+encodeURIComponent(sp[0])+"&limit=1000",
      "/api/yahoo?ticker="+encodeURIComponent(ys)+"&range="+yRange+"&interval="+yInt,
      LIVE+"/data/series/"+encodeURIComponent(ys)+".json",
      LIVE+"/data/series/"+encodeURIComponent(t)+".json"
    ];
    if(/^\^/.test(String(ys||"")) || /^\^/.test(String(t||""))){
      urls.unshift(PROXY+"/yf-ohlc?symbol="+encodeURIComponent(ys||t)+"&range="+yRange+"&interval="+yInt);
      /* 2026-10-21: an index (^TNX, ^VIX, ^GSPC...) asks Yahoo itself first on daily spans - the banked copy only refreshes overnight and was days old */
      if(/^(1d|1wk|1mo)$/.test(yInt)) urls.unshift(PROXY+"/yf-ohlc?symbol="+encodeURIComponent(ys||t)+"&range="+yRange+"&interval="+yInt+"&nowarehouse=1");
    }
    /* 2026-12-16 (ops 8096): a coin's hourly and minute bars are served for its BTC-USD spelling only; BTCUSD (asked as BTCUSDT) got none and every intraday view of Bitcoin stayed on daily bars */
    if(ws.span!=="day" && ys && ys!==t && /^[A-Z0-9]{1,10}-USD$/.test(ys)) urls.unshift(PROXY+"/ohlc?ticker="+encodeURIComponent(ys)+"&span="+ws.span+"&mult="+ws.mult+"&days="+ws.days);
    if(rs.engine==="fred" || rs.engine==="series" || /^FRED:/i.test(rs.raw) || (window.JHChartCatalog && window.JHChartCatalog.isWarehouse && window.JHChartCatalog.isWarehouse(rs.raw))){
      var fid=rs.raw;
      urls.unshift(PROXY+"/series?id="+encodeURIComponent(fid));
      /* 2026-10-21 (Khalid: "why is us10y 2 days old"): FRED's H.15 prints a Treasury yield the NEXT business day at 16:15 ET, so FRED:DGS10 is
         always one session behind and two before that afternoon. Order for the Treasury tenors: Yahoo's live index (^TNX...) first on daily spans,
         then the TradingView bank, the banked Yahoo copy, Treasury's own par curve (ustpar, the series FRED mirrors), FRED last. */
      if(rs.ust) urls.unshift(PROXY+"/series?id="+encodeURIComponent(rs.ust));
      if(rs.yahoo && /^\^/.test(rs.yahoo)) urls.unshift(PROXY+"/yf-ohlc?symbol="+encodeURIComponent(rs.yahoo)+"&range="+sp[3]+"&interval="+sp[2]);
      if(rs.tv) urls.unshift(PROXY+"/series?id="+encodeURIComponent(rs.tv));
      if(rs.yahoo && /^\^/.test(rs.yahoo) && /^(1d|1wk|1mo)$/.test(sp[2])) urls.unshift(PROXY+"/yf-ohlc?symbol="+encodeURIComponent(rs.yahoo)+"&range="+sp[3]+"&interval="+sp[2]+"&nowarehouse=1");
    }
    for(var i=0;i<urls.length;i++){
      try{
        var raw=await fetchJson(urls[i]); var d=toBars(raw);
        if(d.length>=8){
          var src=(raw&& (raw.warehouse_key||raw.source||raw.provider)) || (urls[i].indexOf("/series")>=0?"fred": urls[i].indexOf("/ohlc")>=0?"warehouse": urls[i].indexOf("/api/klines")===0?"binance": urls[i].indexOf(PROXY)===0?"proxy": "feed");
          var scored=volScore(d);
          var isSeries=urls[i].indexOf("/series")>=0 || rs.engine==="fred";
          // Missing or measured-zero volume does not invalidate a price frame.
          // Keep its reported source and let volume-dependent studies withhold themselves.
          if(ws.span==="day"){
            d=asDaily(d);
            d=cleanWildTicks(d);
            if(!raw.warehouse_key && String(raw.source||src).indexOf("polygon")>=0){
              try{
                var yraw=await fetchJson(PROXY+"/yf-ohlc?symbol="+encodeURIComponent(ys||t)+"&range=max&interval=1d");
                var yd=asDaily(cleanWildTicks(toBars(yraw)));
                if(yd.length>=8){ d=mergeByDay(d, yd); src="polygon+yahoo"; }
              }catch(eY){}
            }
            if(isCryptoTape(t, raw) || isCryptoTape(ys, raw)){
              try{
                var yrawC=await fetchJson(PROXY+"/yf-ohlc?symbol="+encodeURIComponent(ys||t)+"&range=max&interval=1d&nowarehouse=1");
                var ydC=asDaily(cleanWildTicks(toBars(yrawC)));
                if(ydC.length>=8 && sameCoinTape(ydC, d)){
                  var n0=d.length, t0=d.length?d[0].time:0;
                  // Keep the complete primary tape, including missing and measured-zero
                  // volumes. Magnitude alone cannot identify a bad print or unit change.
                  var tape=d;
                  d=mergeByDay(ydC, tape);
                  if(d.length>n0 || (d.length && d[0].time<t0)) src=(src||"warehouse")+"+yahoo";
                }
              }catch(eC){}
            }
            d=stripMixInBars(d);
          }
          d=resampleToTf(d, tfId);
          if(d.length<2) continue;
          if(!barsFitTf(d, tfId) && !provenIntraday(raw, ws, urls[i], d)) continue;
          if(looksCloseOnly(d)) d=fillCandleBodies(d);
          if(d.length<8) continue;
          if(!quiet) lastSource=src;
          barCache[key]={d:d, at:now, src:src};
          return identifyBars(d,sym,tfId,src);
        }
      }catch(e){}
    }
    if(!quiet) lastSource="unavailable";
    barCache[key]={d:[], at:now, src:"unavailable"};
    return [];
  }
  function computeChange(d,m){
    if(m==="price"||!d.length) return null;
    if(typeof REVM!=="undefined"&&REVM[m]) return revMetric(d,m);
    var closes=d.map(function(b){ return {time:b.time,value:b.close}; });
    if(m==="ytd"){ /* 2026-12-28 (Khalid: "Spy history stops at 29 dec 2025"): every year, not only this one. Each bar is measured from the last close of the year before (the usual year-to-date); the first year on file, with no year before it, from its own first close. Before, every bar before this January was dropped. */
      var out=[], cy=null, base=null, bt=null, pc=null, pt=null; for(var i=0;i<closes.length;i++){ var cv=closes[i].value, y=new Date(closes[i].time*1000).getUTCFullYear(); if(y!==cy){ cy=y; if(pc!=null&&pc!==0){ base=pc; bt=pt; } else { base=cv; bt=closes[i].time; } } if(base&&isFinite(cv)) out.push({time:closes[i].time,value:(cv/base-1)*100,base_time:bt}); if(isFinite(cv)){ pc=cv; pt=closes[i].time; } } return out; }
    if(m==="fromhigh"||m==="fromlow"){ var out2=[]; for(var i=0;i<closes.length;i++){ var ext=m==="fromhigh"?-1e99:1e99, t0=closes[i].time-365*86400; for(var j=0;j<=i;j++){ if(closes[j].time<t0) continue; var v=closes[j].value; if(m==="fromhigh"){ if(v>ext)ext=v; } else if(v<ext) ext=v; } if(ext&&isFinite(ext)) out2.push({time:closes[i].time,value:(closes[i].value/ext-1)*100}); } return out2; }
    if(window.JHChartTransforms&&window.JHChartTransforms.DEF[m]) return window.JHChartTransforms.change(closes,m); /* calendar-correct on every interval (2026-10-05) */
    var n=BARS[m]||1, out3=[]; for(var i=n;i<closes.length;i++){ var then=closes[i-n].value; if(!then) continue; out3.push({time:closes[i].time,value:(closes[i].value/then-1)*100}); } return out3;
  }
  /* 2026-12-13 Khalid: "Under change add all metrics that would help spot early trend reversal. Also ... measure candle stick heights
     and volume ... velocity". Early-reversal views under Change, each computed from the plotted bars only (no forecast, nothing filled in):
     momentum acceleration (10-bar change against its value 5 bars back), velocity (candle body against the 20-bar average range, times
     volume against its 20-bar average, smoothed over 5 bars; bright while it speeds up, faded while it fades), up vs down volume (20 bars),
     MACD histogram as % of price (bright while growing, faded while shrinking), RSI 14, stretch (z-score against 20 bars) and distance from
     the 50 and 200-bar averages. */
  function revEma(a,p){ var k=2/(p+1), out=[], e=null; for(var i=0;i<a.length;i++){ var v=a[i]; if(v==null||!isFinite(v)){ out.push(null); continue; } e=e==null?v:v*k+e*(1-k); out.push(e); } return out; }
  function revTone(v,prev){ var grow=prev==null||(v>=0?v>=prev:v<=prev); return v>=0?(grow?UP:"rgba(8,153,129,.42)"):(grow?DN:"rgba(242,54,69,.42)"); }
  function velocityRaw(d){
    var out=[], i, k, n=20;
    for(i=0;i<d.length;i++){
      if(i<n-1){ out.push(null); continue; }
      var sr=0, sv=0, nv=0;
      for(k=i-n+1;k<=i;k++){ sr+=Math.max(0,(+d[k].high)-(+d[k].low)); var vk=+d[k].volume; if(vk>0){ sv+=vk; nv++; } }
      var ar=sr/n, av=nv?sv/nv:0, vi=+d[i].volume;
      if(!(ar>0)){ out.push(null); continue; }
      var rel=av>0&&vi>0?vi/av:1;
      out.push(((+d[i].close)-(+d[i].open))/ar*rel);
    }
    return out;
  }
  function revMetric(d,m){
    var out=[], i, k, C=d.map(function(b){ return +b.close; }), T=d.map(function(b){ return b.time; });
    function push(i,v,col){ if(v==null||!isFinite(v)) return; var q={time:T[i],value:v}; if(col) q.color=col; out.push(q); }
    if(m==="vs50"||m==="vs200"){ var p=m==="vs50"?50:200, s=0; for(i=0;i<C.length;i++){ s+=C[i]; if(i>=p) s-=C[i-p]; if(i>=p-1&&s>0) push(i,(C[i]/(s/p)-1)*100); } return out; }
    if(m==="stretch"){ for(i=19;i<C.length;i++){ var a=0,a2=0; for(k=i-19;k<=i;k++){ a+=C[k]; a2+=C[k]*C[k]; } var mu=a/20, sd=Math.sqrt(Math.max(0,a2/20-mu*mu)); if(sd>0) push(i,(C[i]-mu)/sd); } return out; }
    if(m==="rsi"){ var g=0,l=0; for(i=1;i<C.length;i++){ var ch=C[i]-C[i-1], up=ch>0?ch:0, dn=ch<0?-ch:0; if(i<=14){ g+=up; l+=dn; if(i===14){ g/=14; l/=14; push(i,l===0?100:100-100/(1+g/l)); } } else { g=(g*13+up)/14; l=(l*13+dn)/14; push(i,l===0?100:100-100/(1+g/l)); } } return out; }
    if(m==="macdh"){ var e12=revEma(C,12), e26=revEma(C,26), md=C.map(function(c,j){ return j>=25?e12[j]-e26[j]:null; }), sg=revEma(md,9), prev=null; for(i=33;i<C.length;i++){ if(!(C[i]>0)||md[i]==null||sg[i]==null) continue; var hv=(md[i]-sg[i])/C[i]*100; push(i,hv,revTone(hv,prev)); prev=hv; } return out; }
    if(m==="accel"){ for(i=15;i<C.length;i++){ if(!(C[i-10]>0)||!(C[i-15]>0)) continue; push(i,((C[i]/C[i-10]-1)-(C[i-5]/C[i-15]-1))*100); } return out; }
    if(m==="vel"){ var vr=revEma(velocityRaw(d),5), pv=null; for(i=0;i<vr.length;i++){ if(vr[i]==null) continue; push(i,vr[i],revTone(vr[i],pv)); pv=vr[i]; } return out; }
    if(m==="updn"){ for(i=20;i<C.length;i++){ var u=0,w=0,tot=0; for(k=i-19;k<=i;k++){ var vv=+d[k].volume; if(!(vv>0)) continue; tot+=vv; if(C[k]>=C[k-1]) u+=vv; else w+=vv; } if(tot>0) push(i,(u-w)/tot*100); } return out; }
    return out;
  }
  async function loadSpxDaily(current){
    var d=await klines("^GSPC","1d", true);
    if(current&&!current())return [];
    if(!d||d.length<50) d=await klines("SPX","1d", true);
    if(current&&!current())return [];
    lastSpxDaily=d||[];
    return lastSpxDaily;
  }
  async function loadBench(tfId,current){
    var daily=await loadSpxDaily(current);
    if(current&&!current())return [];
    var id=spec(tfId)[0];
    if(/^(1s|1m|3m|5m|15m|30m|45m|1h|2h|4h|12h)$/.test(id)){
      var spy=await klines("SPY", tfId, true);
      if(current&&!current())return [];
      if(spy && spy.length>=20){ lastBenchName="SPY"; return spy; }
      lastBenchName="SPX";
      return [];
    }
    lastBenchName="SPX";
    if(id==="1d") return daily;
    return resampleToTf(daily||[], tfId);
  }
  async function vsSpy(d,current){
    var bench=await loadBench(tf,current);
    if(current&&!current())return [];
    spyBars=bench;
    var spy=spyBars||[];
    if(spy.length<2) spy=await loadSpxDaily(current);
    if(current&&!current())return [];
    if(spy.length<2) return [];
    var j=alignSpy(d, spy);
    if(j.length<2) return [];
    var t0=j[0].a,s0=j[0].s;
    return j.map(function(p){ return {time:p.time,value:((p.a/t0)/(p.s/s0)-1)*100}; });
  }

  (function bootLay(){
    var lay=loadJSON(LAY_KEY,null);
    if(lay){ if(lay.gridOn!=null&&lay.gridV===2) gridOn=lay.gridOn; if(lay.magnet!=null) magnet=lay.magnet; if(lay.magnetMode!=null) magnetMode=lay.magnetMode; if(lay.kind && lay.kindV===3) kind=lay.kind; if(lay.tf) tf=lay.tf; if(typeof lay.mode==="string") mode=lay.mode; if(lay.scale===1||lay.scale===2||lay.scale===3) scaleMode=compare.length?2:lay.scale; if(compare.length&&scaleBeforeCmp==null&&lay.scale!=null) scaleBeforeCmp=+lay.scale||0; /* 2026-12-28 an inverted scale is not carried into a new page load: it would mislead on the next chart */ if(lay.hiLo!=null) hiLo=lay.hiLo; if(lay.crossMode!=null) crossMode=lay.crossMode; if(lay.tzName) tzName=lay.tzName; if(lay.tzOff!=null) tzOff=lay.tzOff; if(lay.stayTool!=null) stayTool=lay.stayTool; if(lay.layout) layout=lay.layout; if(lay.dark!=null) dark=!!lay.dark; if(lay.liveOn!=null) liveOn=lay.liveOn; if(lay.dwinOn!=null) dwinOn=lay.dwinOn; /* 2026-12-16 a saved navigator setting is ignored */ if(lay.leftOn!=null) leftOn=lay.leftOn; }
    if(!lay) dark=true;
    volOn=!(lay&&lay.volOff===true); volHide=!!(lay&&lay.volHide===true); vpOn=true;
    magnet=magnetMode>0;
    function applySnap(arr, snaps){
      if(!snaps||!snaps.length) return;
      snaps.forEach(function(x){
        var i=arr.find(function(z){ return z.id===x.id; });
        if(!i) return;
        if(x.on!=null) i.on=!!x.on;
        if(x.hide!=null) i.hide=!!x.hide;
        if(x.p!=null) i.p=x.p;
        if(x.src) i.src=x.src;
        if(x.p!=null&&i.p0&&+x.p!==i.p0&&!/^(macd|pspread|relvol|voldd|bb|fibauto)$/.test(i.id)) i.n=String(i.n).replace(/\d+/,String(x.p));
        if(x.p2!=null) i.p2=x.p2;
        if(x.p3!=null) i.p3=x.p3;
        if(x.ob!=null) i.ob=x.ob;
        if(x.os!=null) i.os=x.os;
        if(x.mult!=null) i.mult=x.mult;
        if(x.c) i.c=x.c;
        if(x.c2) i.c2=x.c2;
        if(x.c3) i.c3=x.c3;
        if(x.w!=null) i.w=x.w;
        if(i.id==="rsi" && i.p) i.n="RSI "+i.p;
        if(i.id==="macd" && i.p && i.p2 && i.p3) i.n="MACD "+i.p+","+i.p2+","+i.p3;
      });
    }
    if(lay){ applySnap(INDS, lay.inds); applySnap(OSC, lay.osc); mirrorStudio(lay); }
    try{
      var qs=new URLSearchParams(String(location.search||"").replace(/^\?/,""));
      var hs=new URLSearchParams(String(location.hash||"").replace(/^#/,""));
      function pick(k){ return qs.get(k) || hs.get(k); }
      var s=pick("s")||pick("symbol");
      if(s) active=(typeof fmIs==="function")&&fmIs(s)?fmNorm(s):observationId(s)?String(s):String(s).toUpperCase();
      if(s && !pick("m")) mode="price"; /* a link from another page opens the price, whatever view was left here */
      if(pick("tf")) tf=pick("tf");
      if(pick("k")) kind=pick("k");
      if(pick("m")) mode=pick("m");
      if(pick("th")==="d") dark=true;
      if(TABS.indexOf(bare(active))<0) TABS.unshift(bare(active));
    }catch(e){}
    document.documentElement.setAttribute("data-theme", dark?"dark":"light");
    BG=pal().bg;
    var ppr=loadJSON(PAPER_KEY,null); if(ppr && typeof ppr.cash==="number") paper=ppr;
  })();

  var LW=window.LightweightCharts, host=document.getElementById("host");
  if(!LW||!host){ var qel=document.getElementById("quote"); if(qel) qel.textContent="Chart library missing"; return; }
  function mkChart(el){
    var look=chartLook();
    look.width=Math.max(el.clientWidth||el.parentElement.clientWidth||800, 40);
    look.height=Math.max(el.clientHeight||el.parentElement.clientHeight||420, 40);
    look.autoSize=true;
    var c=LW.createChart(el, look),closed=false,ro=null,timers=[];
    function fit(){
      if(closed)return;
      var w=el.clientWidth, h=el.clientHeight;
      if(w>20 && h>20) try{ c.resize(w,h); }catch(e){}
    }
    if(typeof ResizeObserver!=="undefined"){
      ro=new ResizeObserver(fit);
      ro.observe(el);
      if(el.parentElement) ro.observe(el.parentElement);
    }
    timers.push(setTimeout(fit, 0),setTimeout(fit, 250));
    window.addEventListener("resize", fit);
    var remove=c.remove;
    c.remove=function(){
      if(closed)return;
      closed=true;
      if(ro)ro.disconnect();
      timers.forEach(function(id){clearTimeout(id);});
      window.removeEventListener("resize",fit);
      return remove.apply(c,arguments);
    };
    return c;
  }
  chart=mkChart(host);
  bindSync(chart);
  function bindSync(c){
    if(!c || c.__jhSync) return;
    c.__jhSync=true;
    c.timeScale().subscribeVisibleLogicalRangeChange(function(r){
      if(!r || syncing || (c!==chart && oscCharts.indexOf(c)>=0)) return;
      syncing=true;
      [chart, chart2, chart3, chart4].concat(oscCharts).forEach(function(x){
        if(x && x!==c) try{ x.timeScale().setVisibleLogicalRange(r); }catch(e){}
      });
      syncing=false;
    });
    xsBind(c);
  }
  /* 2026-12-14 (Khalid: "when i put the mouse over an indicator ... it should also hoover over the chart"): one date line across the price chart and every
     indicator pane. Hovering any pane puts the same date on the others, each with its own value at that date; leaving clears them. */
  var xsyncing=false;
  function xsKey(t){ return t&&typeof t==="object"?JSON.stringify(t):String(t); }
  function xsVal(p){ var v=p&&(p.value!=null?p.value:p.close); return typeof v==="number"&&isFinite(v)?v:null; }
  function xsTrack(c,s){
    var row={s:s,m:new Map()}, setData=s.setData, update=s.update; c.__jhXs.push(row);
    s.setData=function(d){ row.m=new Map(); (d||[]).forEach(function(p){ var v=xsVal(p); if(v!=null) row.m.set(xsKey(p.time),v); }); return setData.apply(s,arguments); };
    s.update=function(p){ var v=xsVal(p); if(v!=null) row.m.set(xsKey(p.time),v); return update.apply(s,arguments); };
  }
  function xsAt(x,t){
    var k=xsKey(t), list=x.__jhXs||[], i;
    if(x===chart&&mainSeries) for(i=0;i<list.length;i++) if(list[i].s===mainSeries&&list[i].m.has(k)) return {s:mainSeries,v:list[i].m.get(k)};
    for(i=0;i<list.length;i++) if(list[i].m.has(k)) return {s:list[i].s,v:list[i].m.get(k)};
    return null;
  }
  /* 2026-12-22: a long name on the price axis ("Vol MA 20 · complete windows") lay over the newest bars. The tag keeps the short name; the
     window's own heading and the legend carry the whole one. */
  function axisTag(t){ t=String(t); if(t.length<=14) return t; t=t.split(/ · | vs | on a year| change on|, | \(/)[0]; if(t.length<=14) return t; var w=t.split(" "), o=w[0].slice(0,14); for(var i=1;i<w.length&&(o+" "+w[i]).length<=14;i++) o+=" "+w[i]; return o; }
  function xsBind(c){
    if(!c||c.__jhXs) return; c.__jhXs=[];
    ["addLineSeries","addAreaSeries","addBaselineSeries","addHistogramSeries","addCandlestickSeries","addBarSeries"].forEach(function(m){
      var orig=c[m]; if(typeof orig!=="function") return;
      c[m]=function(opt){ if(opt&&typeof opt.title==="string"&&opt.title.length>14) opt=Object.assign({},opt,{title:axisTag(opt.title)}); var s=orig.call(c,opt); try{ xsTrack(c,s); }catch(e){} return s; };
    });
    var rm=c.removeSeries;
    if(typeof rm==="function") c.removeSeries=function(s){ c.__jhXs=c.__jhXs.filter(function(r){ return r.s!==s; }); return rm.apply(c,arguments); };
    c.subscribeCrosshairMove(function(param){
      if(xsyncing) return;
      xsyncing=true;
      var t=param&&param.time;
      [chart,chart2,chart3,chart4].concat(oscCharts).forEach(function(x){
        if(!x||x===c||!x.__jhXs) return;
        try{
          var hit=t==null?null:xsAt(x,t);
          if(hit) x.setCrosshairPosition(hit.v,t,hit.s); else x.clearCrosshairPosition();
        }catch(e){}
      });
      xsyncing=false;
    });
  }
  function wipe(){ observationAxes.delete(chart); mainSeries=null; lastVP={poc:null,vah:null,val:null}; lastHudVwap=[]; lastAtrPts=[]; ["hud","ohlc"].forEach(function(id){var node=document.getElementById(id);if(node){node.textContent="";if(id==="hud")node.style.display="none";}}); namedLines={}; series.forEach(function(s){ try{ chart.removeSeries(s); }catch(e){} }); series=[]; mainSeries=null; volSeries=null; }

  function addLine(pts, color, w, opt){
    if(!pts||!pts.length) return;
    opt=opt||{};
    var s=chart.addLineSeries({
      color:color,
      lineWidth:w||1,
      lastValueVisible:!!opt.last,
      priceLineVisible:!!opt.price,
      title:opt.title||"",
      crosshairMarkerVisible:true,
      crosshairMarkerRadius:3,
      priceLineWidth:1
    });
    s.setData(pts); series.push(s); return s;
  }
  var namedLines={};
  function addPriceLine(px, color, title, key, style){
    if(key && namedLines[key]){ try{ if(mainSeries) mainSeries.removePriceLine(namedLines[key]); }catch(e0){} namedLines[key]=null; }
    if(!mainSeries||px==null||!isFinite(+px)) return;
    try{
      var quiet=key==="H"||key==="L"||key==="POC"||key==="VAH"||key==="VAL";
      var pl=mainSeries.createPriceLine({ price:+px, color:color||"#787b86", lineWidth:1, lineStyle:style==null?2:style, lineVisible:!quiet, axisLabelVisible:true, title:title||"" });
      if(key) namedLines[key]=pl;
    }catch(e){}
  }
  function visibleSlice(d){
    if(!d||!d.length||!chart) return d||[];
    try{
      var r=chart.timeScale().getVisibleLogicalRange();
      if(!r||r.from==null||r.to==null) return d;
      var a=Math.max(0, Math.floor(r.from));
      var b=Math.min(d.length-1, Math.ceil(r.to));
      if(b<a) return d;
      var sl=d.slice(a,b+1);
      return sl.length>=2?sl:d;
    }catch(e){ return d; }
  }
  function refreshHiLoVP(){
    if(observationId(active))return;
    if(!lastBars||!lastBars.length||!mainSeries) return;
    var vd=visibleSlice(lastBars);
    if(typeof mode!=="undefined"&&mode!=="price"){
      /* 2026-12-11: in a change view the right axis is the change, not the price. High/low come from the plotted change values
         and the price-based volume profile (POC, VAH, VAL) stays off, so no price label sits on a % axis. */
      lastVP={poc:null,vah:null,val:null};
      var cvc=document.getElementById("vp"); if(cvc){ cvc.width=cvc.height=0; }
      addPriceLine(null,null,null,"POC"); addPriceLine(null,null,null,"VAH"); addPriceLine(null,null,null,"VAL");
      addPriceLine(null,null,null,"H"); addPriceLine(null,null,null,"L");
      if(hiLo && vd.length && typeof lastChgBars!=="undefined" && lastChgBars.length){
        var t0=vd[0].time, t1=vd[vd.length-1].time, cHi=-1e99, cLo=1e99, j2;
        for(j2=0;j2<lastChgBars.length;j2++){ var cq=lastChgBars[j2]; if(cq.time<t0||cq.time>t1) continue; if(cq.high>cHi) cHi=cq.high; if(cq.low<cLo) cLo=cq.low; }
        if(cHi>-1e98){ addPriceLine(cHi, UP, "H "+rightPriceFormatter(cHi), "H"); addPriceLine(cLo, DN, "L "+rightPriceFormatter(cLo), "L"); }
      }
      return;
    }
    if(hiLo && vd.length){
      var visHi=-1e99, visLo=1e99, i2;
      for(i2=0;i2<vd.length;i2++){
        if(vd[i2].high>visHi) visHi=vd[i2].high;
        if(vd[i2].low<visLo) visLo=vd[i2].low;
      }
      if(visHi>-1e98){ addPriceLine(visHi, UP, "H "+fmt(visHi), "H"); addPriceLine(visLo, DN, "L "+fmt(visLo), "L"); }
    } else {
      addPriceLine(null,null,null,"H"); addPriceLine(null,null,null,"L");
    }
    if(vpOn && lastVolShow) drawVP(vd);
    else {
      lastVP={poc:null,vah:null,val:null};
      var cv=document.getElementById("vp"); if(cv){ cv.width=cv.height=0; }
      addPriceLine(null,null,null,"POC"); addPriceLine(null,null,null,"VAH"); addPriceLine(null,null,null,"VAL");
    }
  }
  function dedupeTape(mk){
    if(!mk||!mk.length) return [];
    var pri={"D-TOP":17,CLIMAX:14,ACCUM:15,BOTTOM:16,TOP:13,SC:13,CAPIT:12,STOP:11,EOA:11,EOD:11,DB:11,SPRING:11,UTAD:11,BC:10,"REV-UP":10,"REV-DN":10,"R-BRK":10,BEAT:10,MISS:10,FOMC:10,SOS:9,SOW:9,IHS:9,ABS:8,SV:8,UT:8,"DIV↓":8,"DIV↑":8,"mDIV↓":8,"mDIV↑":8,HB:7,HS:7,ST:6,AR:6,TRAP:6,SHK:6,hDIV:6,"DB?":6,EPS:6,WITCH:6,REBAL:5,PS:5,PSY:5,TEST:8,ND:4,NS:4,LPS:4,LPSY:4,PH:4,PL:4,HH:3,HL:3,LH:3,LL:3,ACC:3,DIST:15,"HH+HL":3,"LH+LL":3,EvR:2,"E↑noR":2,"E↓noR":2,AUC:2,"S-B":8};
    var best={};
    mk.forEach(function(m){
      if(!m||m.time==null) return;
      var p=pri[m.text]!=null?pri[m.text]:1;
      var cur=best[m.time];
      if(!cur||p>cur.p) best[m.time]={m:m,p:p};
    });
    return Object.keys(best).map(function(k){ return best[k].m; }).sort(function(a,b){ return a.time-b.time; });
  }

  function displayBars(d){
    var rows=d;
    if(kind==="heikin") rows=heikin(d);
    else if(kind==="renko") rows=toRenko(d, 0.01);
    else if(kind==="linebreak") rows=toLineBreak(d, 3);
    else if(kind==="pnf") rows=toPnf(d);
    else if(kind==="range") rows=toRange(d, 0.01);
    return roundBars(sanitizeBars(rows||[]));
  }
  function observationId(sym){
    if((typeof fmIs==="function")&&fmIs(sym))return false;
    if(/^CQ:|^CISS:/i.test(String(sym||"")))return true;
    if((!window.JHChartCatalog||typeof window.JHChartCatalog.isWarehouse!=="function")&&/^[^:]+:/.test(String(sym||""))&&!/^(NASDAQ|NYSE|AMEX|ARCA|CBOE|TVC|BINANCE|INDEX|FX|CRYPTO|CME|COMEX|NYMEX|OTC|BATS|IEX|OPRA):/i.test(String(sym)))return true;
    var resolved=resolveSym(sym,true);
    return resolved.engine==="fred"||resolved.engine==="series";
  }
  function scalarPanel(id){
    if(!observationId(active))return false;
    var el=document.getElementById(id);
    if(el)el.textContent=id==="detail"?observationText(lastBars,null,true):"Market "+({fin:"fundamentals",over:"returns and price indicators",season:"seasonality",trade:"paper trading",test:"strategy returns",corr:"return correlations",tech:"technical signals"}[id]||"calculations")+" unavailable for this scalar source. Inspect the source observations below.";
    return true;
  }
  function clearObservationFrame(message,diagnostics){
    var frame=diagnostics&&barEvidence.get(diagnostics);
    if(!frame||diagnostics.length||frame.symbol!==active||frame.interval!==tf||!frame.observations||frame.observations.contract!=="chart-observations.v1")frame=null;
    if(replay.timer)clearInterval(replay.timer);replay.timer=null;replay.on=false;replay.full=[];
    var rp=document.getElementById("replay");if(rp)rp.className="";
    wipe();lastBars=frame?diagnostics:[];window.lastBars=lastBars;window.jhChartEvidence=frame;lastVolShow=false;
    if(chart&&typeof chart.applyOptions==="function")chart.applyOptions({watermark:{visible:false}});
    var wm=document.getElementById("wm");if(wm)wm.textContent="";
    if(miniSeries)miniSeries.setData([]);
    oscCharts.forEach(function(c){try{c.remove();}catch(e){}});oscCharts=[];oscSeries=[];
    var wrap=document.getElementById("oscwrap");if(wrap){wrap.className="";wrap.innerHTML="";}
    var vp=document.getElementById("vp");if(vp)vp.width=vp.width;
    ["quote","detail","legend","st","ohlc","dwin","cd","fin","over","season","trade","test","corr"].forEach(function(id){var el=document.getElementById(id);if(el)el.textContent=message;});
    if(window.JHStockDeskController)window.JHStockDeskController.refresh();
  }
  function observationText(d,time,full){
    var frame=barEvidence.get(d), e=frame&&frame.observations;
    if(!e || frame.symbol!==active || frame.interval!==tf) return "Observation evidence unavailable for the selected series";
    var row=time==null?d[d.length-1]:d.filter(function(b){return b.time===time;})[0];
    if(!row) return "No retained observation at this display coordinate";
    var originals=(row.observation_ordinals||[]).map(function(i){return e.records&&e.records[i];}).filter(function(r){return r&&r.accepted;});
    var periods=originals.map(function(r){return r.raw_period;}).filter(function(p,i,a){return a.indexOf(p)===i;}).sort();
    var sourcePeriods=periods.length?periods[0]+(periods.length>1?" → "+periods[periods.length-1]:""):"unavailable";
    var lastPeriod=originals.filter(function(r){return r.value===row.close;}).sort(function(a,b){return b.coordinate.time-a.coordinate.time;})[0];
    var macroPacket=e.whole_packet,macroLabel="";
    if(macroPacket&&macroPacket.provider==="regionalfed"&&/^regionalfed:(?:dallas-wei:|cleveland-)/i.test(String(macroPacket.id||""))){
      macroLabel=String(macroPacket.name||macroPacket.id);
      if(/^regionalfed:cleveland-/i.test(macroPacket.id))macroLabel+=" · Source: Federal Reserve Bank of Cleveland · CC BY-SA 4.0 · Publisher interpolation affects October/November 2025 underlying changes and related YoY windows";
    }
    var sourceLabel=" · source periods "+sourcePeriods+" · last scalar from "+(lastPeriod?lastPeriod.raw_period:"unavailable");
    if(!full)return "Scalar · "+String(row.close)+" "+(e.unit||"unit unverified")+sourceLabel+" · display group "+new Date(row.time*1000).toISOString().slice(0,10);
    return frame.symbol+(macroLabel?" · "+macroLabel:"")+" · "+String(row.close)+" · unit "+(e.unit||"unverified")+" · "+new Date(row.time*1000).toISOString().slice(0,10)+
      " UTC display coordinate"+sourceLabel+" · source frequency "+(e.source_frequency||"unverified")+" · market OHLC, trade volume and release time unavailable";
  }
  function observationAxisFormatter(d,seriesApi){
    var exact=new Set(d.map(function(b){return b.close;}));
    return function(value){
      if(typeof value!=="number"||!Number.isFinite(value))return "";
      // Source labels retain the complete represented number. Only generated
      // axis ticks may lose arithmetic noise, and only below 0.05 screen pixels.
      if(exact.has(value))return String(value);
      var candidates=[0,Number(value.toPrecision(12))];
      try{
        var at=seriesApi.priceToCoordinate(value);
        if(typeof at==="number"&&Number.isFinite(at)){
          for(var i=0;i<candidates.length;i++){
            var candidate=candidates[i],there=seriesApi.priceToCoordinate(candidate);
            if(typeof there==="number"&&Number.isFinite(there)&&Math.abs(at-there)<0.05)return String(candidate);
          }
        }
      }catch(e){} // An unavailable/removed scale cannot authorize rounding.
      return String(value);
    };
  }
  function bindObservationAxis(target,seriesApi,d){
    var formatter=observationAxisFormatter(d,seriesApi);
    observationAxes.set(target,formatter);
    target.applyOptions({localization:{priceFormatter:formatter}});
    seriesApi.applyOptions({priceFormat:{type:"custom",formatter:formatter}});
  }
  function paintObservations(d,saved){
    /* 2026-10-05: macro/warehouse observations honour the chart type, scale and change mode.
       Line = accepted observations joined in order, broken (whitespace) at rejected source records; candles = open at the
       prior period's value; change modes are computed from the plotted observations with exact calendar bases only. */
    var TX=window.JHChartTransforms, obsFrame=barEvidence.get(d), obsEv=obsFrame&&obsFrame.observations;
    var chgMode=mode!=="price"&&mode!=="vsspy"&&(TX&&TX.DEF[mode]||mode==="ytd"||mode==="fromhigh"||mode==="fromlow"||(typeof REVM!=="undefined"&&REVM[mode]));
    var sm=rightScaleMode(); if(sm===1&&d.some(function(b){return !(b.close>0);}))sm=0;
    chart.priceScale("right").applyOptions({mode:chgMode?0:sm,scaleMargins:{top:0.06,bottom:0.04}});
    var exactFmt={type:"custom",formatter:function(x){return String(x);}}, few=d.length<=120;
    var CANDLE={candles:1,hollow:1,bars:1,heikin:1,volcandle:1,renko:1,linebreak:1,pnf:1,range:1,hlc:0};
    obsDisplay="";
    if(chgMode){
      var cpts=TX&&TX.DEF[mode]?TX.change(d.map(function(b){return {time:b.time,value:b.close};}),mode):(computeChange(d,mode)||[]);
      var cfmt={type:"custom",formatter:rightPriceFormatter,minMove:0.0001}, clab=typeof chgLabel==="function"?chgLabel(mode):(CHG.filter(function(t){return t[0]===mode;})[0]||[0,mode])[1];
      mainSeries=kind==="columns"?chart.addHistogramSeries({priceFormat:cfmt,lastValueVisible:true,priceLineVisible:false}):chart.addLineSeries({color:ACC,lineWidth:2,pointMarkersVisible:cpts.length<=120,pointMarkersRadius:2.5,title:"",priceFormat:cfmt,lastValueVisible:true,priceLineVisible:false});
      mainSeries.setData(cpts.map(function(q){return kind==="columns"?{time:q.time,value:q.value,color:q.value>=0?UP:DN}:{time:q.time,value:q.value};}));series.push(mainSeries);
      try{ clipFit(mainSeries, cpts); }catch(eCl){}
      var fdO=(typeof fredDef==="function"?fredDef(mode):null); try{if(!fdO||fdO.zero!=null)mainSeries.createPriceLine({price:fdO?fdO.zero:0,color:"rgba(128,128,128,.55)",lineWidth:1,lineStyle:2,axisLabelVisible:false});}catch(eZ){} try{if(fdO&&fdO.lines)fdO.lines.forEach(function(lv){mainSeries.createPriceLine({price:lv,color:"rgba(240,180,41,.6)",lineWidth:1,lineStyle:2,axisLabelVisible:true,title:""});});}catch(eZl){}
      chart.applyOptions({localization:{priceFormatter:rightPriceFormatter}});
      obsDisplay=clab+" · computed from the plotted source observations · "+cpts.length+" points · periods without an exact comparison base are omitted";
      if(!cpts.length)toast(clab+" needs a comparable earlier period; none exists at this series' frequency");
    } else if(CANDLE[kind]){
      var cb=TX?TX.candles(d):d, rows=kind==="heikin"||kind==="renko"||kind==="linebreak"||kind==="pnf"||kind==="range"?displayBars(cb):cb;
      mainSeries=kind==="bars"?chart.addBarSeries({upColor:UP,downColor:DN,thinBars:true,openVisible:true,lastValueVisible:true,priceLineVisible:false,title:"",priceFormat:exactFmt}):
        chart.addCandlestickSeries(Object.assign({upColor:kind==="hollow"?pal().bg:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).up,downColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).dn,borderVisible:true,borderUpColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).bu,borderDownColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).bd,wickUpColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).wu,wickDownColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).wd},{lastValueVisible:true,priceLineVisible:false,title:"",priceFormat:exactFmt}));
      mainSeries.setData(rows);series.push(mainSeries);
      bindObservationAxis(chart,mainSeries,d);
      obsDisplay="Candles · open = prior period's value, close = this period's value, high/low = extremes within the period";
    } else if(kind==="points"){
      mainSeries=chart.addLineSeries({color:ACC,lineWidth:2,lineVisible:false,pointMarkersVisible:true,pointMarkersRadius:3,title:"",priceFormat:exactFmt,lastValueVisible:true,priceLineVisible:false});
      mainSeries.setData(d.map(function(b){return {time:b.time,value:b.close};}));series.push(mainSeries);
      bindObservationAxis(chart,mainSeries,d);
    } else if(kind==="columns"){
      mainSeries=chart.addHistogramSeries({color:ACC,priceFormat:exactFmt,lastValueVisible:true,priceLineVisible:false});
      mainSeries.setData(d.map(function(b){return {time:b.time,value:b.close};}));series.push(mainSeries);
      bindObservationAxis(chart,mainSeries,d);
    } else {
      var lp=TX?TX.gapLine(d,obsEv):d.map(function(b){return {time:b.time,value:b.close};});
      mainSeries=kind==="area"?chart.addAreaSeries({lineColor:ACC,lineWidth:2,topColor:"rgba(41,98,255,.22)",bottomColor:"rgba(41,98,255,0)",pointMarkersVisible:few,pointMarkersRadius:2.5,title:"",priceFormat:exactFmt,lastValueVisible:true,priceLineVisible:false}):
        chart.addLineSeries({color:ACC,lineWidth:2,lineType:kind==="step"?1:0,pointMarkersVisible:few,pointMarkersRadius:2.5,title:"",priceFormat:exactFmt,lastValueVisible:true,priceLineVisible:false});
      mainSeries.setData(lp);series.push(mainSeries);
      if(!few&&TX&&typeof mainSeries.setMarkers==="function"){ // a value isolated between two rejected records stays visible
        var iso=[];for(var li=0;li<lp.length;li++){if(lp[li].value===undefined)continue;var pv=lp[li-1],nx=lp[li+1];if((!pv||pv.value===undefined)&&(!nx||nx.value===undefined)&&(pv||nx))iso.push({time:lp[li].time,position:"inBar",color:ACC,shape:"circle",size:0.4});}
        if(iso.length)try{mainSeries.setMarkers(iso);}catch(eM){}
      }
      bindObservationAxis(chart,mainSeries,d);
      obsDisplay=(kind==="step"?"Step":kind==="area"?"Area":"Line")+" · joins accepted observations in date order; breaks at rejected source records; no values are interpolated into the data";
    }
    oscCharts.forEach(function(c){try{c.remove();}catch(e){}});oscCharts=[];oscSeries=[];
    var wrap=document.getElementById("oscwrap");if(wrap){wrap.className="";wrap.innerHTML="";}
    lastVolShow=false;
    var vp=document.getElementById("vp");if(vp)vp.width=vp.width;
    ["quote","detail","legend","st","ohlc","dwin"].forEach(function(id){var el=document.getElementById(id);if(el)el.textContent=observationText(d,null,id==="quote"||id==="detail");});
    var cd=document.getElementById("cd"),sourceFrame=barEvidence.get(d),sourcePacket=sourceFrame&&sourceFrame.observations&&sourceFrame.observations.whole_packet;
    if(cd)cd.textContent=(obsDisplay?obsDisplay+" · ":"Source points · ")+(sourcePacket&&sourcePacket.provider==="regionalfed"&&/^regionalfed:cleveland-/i.test(String(sourcePacket.id||""))?"publisher interpolation flagged":"no interpolation");
    ["fin","over","season","trade","test","corr"].forEach(scalarPanel);
    paintMini(d);
    if(preserveView&&saved)chart.timeScale().setVisibleLogicalRange(saved);else { try{ applyView(); }catch(e){ chart.timeScale().fitContent(); } }
    if(window.JHStockDeskController)window.JHStockDeskController.refresh();
  }
  function changeBars(d, pts){
    /* Each change point carries its base (the comparison close). The bar's open/high/low are measured against that same base. */
    var byT={},i,out=[],diff=mode==="chg"||mode==="yoyd";
    for(i=0;i<d.length;i++) byT[d[i].time]=d[i];
    for(i=0;i<pts.length;i++){
      var q=pts[i],b=byT[q.time]; if(!b||!isFinite(q.value)) continue;
      var c=b.close,base;
      if(q.base_time!=null&&byT[q.base_time]) base=byT[q.base_time].close;
      else if(diff) base=c-q.value;
      else base=c/(1+q.value/100);
      if(!isFinite(base)||(!diff&&!(base!==0))) continue;
      var f=diff?function(x){return x-base;}:function(x){return (x/base-1)*100*(base<0?-1:1);};
      var o=isFinite(b.open)?f(b.open):q.value,h=isFinite(b.high)?f(b.high):q.value,l=isFinite(b.low)?f(b.low):q.value;
      out.push({time:q.time,open:o,high:Math.max(o,h,q.value),low:Math.min(o,l,q.value),close:q.value});
    }
    return out;
  }
  var lastChgBars=[];
  function paintChangeSeries(d, pct){
    lastChgBars=[];
    var chgFmt={type:"custom",formatter:rightPriceFormatter,minMove:0.0001}, p=pal(), s, k=kind;
    var candleKinds={candles:1,hollow:1,bars:1,heikin:1,volcandle:1,hlc:1};
    var lineKinds={line:1,step:1,points:1,kagi:1,renko:1,linebreak:1,pnf:1,range:1};
    if(mode==="vsspy"&&candleKinds[k]) k="line"; /* relative strength has no honest intrabar open/high/low */
    if(typeof REVM!=="undefined"&&REVM[mode]) k=REVH[mode]?"columns":"line"; /* early-reversal views: bars for pushes, a line for levels; never a moved candle */
    var fdP=(typeof fredDef==="function"?fredDef(mode):null); if(fdP&&!lineKinds[k]&&k!=="columns") k="line"; /* FRED units/frequency: periods can differ from the bars, so no moved candle */
    if(candleKinds[k]){
      var cb=changeBars(d,pct);
      if(k==="heikin") cb=heikin(cb);
      lastChgBars=cb;
      if(k==="bars"||k==="hlc") s=chart.addBarSeries({upColor:UP,downColor:DN,thinBars:false,openVisible:k!=="hlc",lastValueVisible:true,priceLineVisible:true,priceLineWidth:1,priceLineStyle:2,priceFormat:chgFmt});
      else s=chart.addCandlestickSeries({upColor:k==="hollow"?p.bg:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).up,downColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).dn,borderVisible:true,borderUpColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).bu,borderDownColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).bd,wickUpColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).wu,wickDownColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).wd,lastValueVisible:true,priceLineVisible:true,priceLineWidth:1,priceLineStyle:2,priceFormat:chgFmt});
      s.setData(cb);
    } else if(k==="area"||k==="baseline"){
      s=chart.addBaselineSeries({ baseValue:{type:"price",price:0}, topLineColor:UP, bottomLineColor:DN, topFillColor1:"rgba(8,153,129,0.28)", topFillColor2:"rgba(8,153,129,0.04)", bottomFillColor1:"rgba(242,54,69,0.04)", bottomFillColor2:"rgba(242,54,69,0.28)", lineWidth:2, lastValueVisible:true, priceLineVisible:true, priceLineWidth:1, priceLineStyle:2, priceFormat:chgFmt });
      s.setData(pct.map(function(q){ return {time:q.time,value:q.value}; }));
    } else if(lineKinds[k]){
      s=chart.addLineSeries({ color:ACC, lineWidth:2, lineType:k==="step"?1:0, lineVisible:k!=="points", pointMarkersVisible:k==="points"||pct.length<=60, pointMarkersRadius:k==="points"?2.5:2, lastValueVisible:true, priceLineVisible:true, priceLineWidth:1, priceLineStyle:2, crosshairMarkerVisible:true, crosshairMarkerRadius:3.5, priceFormat:chgFmt });
      s.setData(pct.map(function(q){ return {time:q.time,value:q.value}; }));
    } else {
      s=chart.addHistogramSeries({ priceFormat:chgFmt, lastValueVisible:true, priceLineVisible:false });
      s.setData(pct.map(function(q){ return {time:q.time,value:q.value,color:q.color||(q.value>=0?UP:DN)}; }));
    }
    try{ if(!fdP||fdP.zero!=null) s.createPriceLine({price:fdP?fdP.zero:0,color:"rgba(128,128,128,.55)",lineWidth:1,lineStyle:2,axisLabelVisible:false}); }catch(eZ){}
    try{ if(fdP&&fdP.lines) fdP.lines.forEach(function(lv){ s.createPriceLine({price:lv,color:"rgba(240,180,41,.6)",lineWidth:1,lineStyle:2,axisLabelVisible:true,title:""}); }); }catch(eZl){} /* 2026-12-28: lines at -2 and +2 on the Z views */
    try{ if(mode==="rsi"){ s.createPriceLine({price:70,color:"rgba(242,54,69,.5)",lineWidth:1,lineStyle:2,axisLabelVisible:true}); s.createPriceLine({price:30,color:"rgba(8,153,129,.5)",lineWidth:1,lineStyle:2,axisLabelVisible:true}); } else if(mode==="stretch"){ s.createPriceLine({price:2,color:"rgba(242,54,69,.5)",lineWidth:1,lineStyle:2,axisLabelVisible:true}); s.createPriceLine({price:-2,color:"rgba(8,153,129,.5)",lineWidth:1,lineStyle:2,axisLabelVisible:true}); } }catch(eRb){}
    if(!lastChgBars.length) lastChgBars=pct.filter(function(q){ return isFinite(q.value); }).map(function(q){ return {time:q.time,high:q.value,low:q.value}; });
    try{ window.jhChangeKind=k; }catch(eW){}
    try{ clipFit(s, pct); }catch(eCl){}
    return s;
  }
  /* 2027-01-01 (Khalid: "Why doesn't coppock work on btc and eth"): a coin's first years can move by thousands of percent (Bitcoin's
     Coppock +206,587 in 2011, then the 2013 and 2017 bubbles), and the scale fitted to them left the rest of the line flat at zero. When
     the early years in view reach more than five times as far as anything after them, the scale fits what comes after (zero kept in view),
     and the words under the chart say which years run off it and how far. Values, readouts and the maths are unchanged; dragging the numbers
     still stretches the scale, and a double-click on them comes back to this fit. Any other line fits as before. */
  var clipPts=null, clipKey="", clipOut=null;
  /* the note sits beside the value in the Frequency row on a wide screen, on the icon line under the ticker on a phone: never on the chart */
  function clipNote(txt){
    var n=document.getElementById("jh-clipnote");
    if(!txt){ if(n) n.remove(); return; }
    function shown(e){ return e&&e.offsetParent!==null; }
    var v=[].slice.call(document.querySelectorAll(".jhfu-f .jhfu-v")).filter(shown)[0], pin=[].slice.call(document.querySelectorAll(".jhfu-pin")).filter(shown)[0], rb=document.getElementById("rngbar");
    var host=v?v.parentNode:pin||(rb&&rb.parentNode); if(!host) return;
    if(!n){ n=document.createElement("span"); n.id="jh-clipnote"; n.setAttribute("data-jhfu","1"); n.style.cssText="font:600 10.5px ui-monospace,Menlo,monospace;color:#f0b429;margin-left:8px;white-space:nowrap;align-self:center;pointer-events:auto"; }
    if(n.parentNode!==host){ if(v) host.insertBefore(n, v.nextSibling); else if(pin) host.appendChild(n); else host.insertBefore(n, rb.nextSibling); }
    /* on the phone's icon line there is room for a few letters only: the years, short, and the whole note when pressed or hovered */
    var own=!v&&!!pin; n.style.flex="none"; n.style.whiteSpace="nowrap"; n.style.marginLeft=own?"4px":"8px";
    var short=txt.replace(/^Off the scale: (\d{4})(?:-\d\d(\d\d))?.*$/,function(m0,a,b){ return "Off: "+a+(b?"-"+b:""); });
    var show=own?short:txt; if(n.textContent!==show) n.textContent=show; n.onclick=own?function(){ n.textContent=n.textContent===txt?short:txt; }:null; n.title=txt+". The scale leaves out the years named here so the rest of the line can be read; the values are unchanged. Drag the numbers on the right to see all of it.";
  }
  function clipRange(base){
    var b=base(); if(!clipPts||!b||!b.priceRange) return b;
    var vr=null; try{ vr=chart.timeScale().getVisibleRange(); }catch(e){}
    var f=vr&&typeof vr.from==="number"?vr.from:-1e12, t=vr&&typeof vr.to==="number"?vr.to:1e12, key=f+"|"+t+"|"+clipPts.length;
    if(key===clipKey){ if(clipOut) clipNote(clipOut.note); return clipOut?{priceRange:clipOut.range,margins:b.margins}:b; }
    clipKey=key; clipOut=null;
    /* the early years that dwarf the rest: from the left, drop everything before the point after which the line never again reaches a
       fifth of the height before it, as long as at least 40% of the points in view and four years stay; repeat while that holds (a coin's launch, then
       its first bubbles). A line without such years keeps its usual fit. */
    var vis=clipPts.filter(function(q){ return q.t>=f&&q.t<=t; }), n=vis.length, from=0, big=0;
    if(n<20){ clipNote(""); return b; }
    var tail=new Array(n+1); tail[n]=0; for(var k=n-1;k>=0;k--) tail[k]=Math.max(tail[k+1],Math.abs(vis[k].v));
    for(var round=0;round<6;round++){ var top=tail[from], cut=-1; for(k=from;k<n;k++) if(tail[k]<=top/5){ cut=k; break; }
      if(cut<0||n-cut<Math.max(12,Math.ceil(0.4*n))||vis[n-1].t-vis[cut].t<4*365.25*86400) break; for(var e=from;e<cut;e++) if(Math.abs(vis[e].v)>Math.abs(big)) big=vis[e].v; from=cut; }
    if(!from){ clipNote(""); return b; }
    var rmin=Infinity, rmax=-Infinity; for(k=from;k<n;k++){ if(vis[k].v<rmin) rmin=vis[k].v; if(vis[k].v>rmax) rmax=vis[k].v; }
    var pad=(rmax-rmin)*0.08||Math.abs(rmax)*0.1||1, lo=Math.min(rmin-pad,0), hi=Math.max(rmax+pad,0);
    var off=vis.slice(0,from).filter(function(q){ return q.v>hi||q.v<lo; });
    if(!off.length){ clipNote(""); return b; }
    var y0=new Date(off[0].t*1000).getUTCFullYear(), y1=new Date(off[off.length-1].t*1000).getUTCFullYear();
    clipOut={range:{minValue:lo,maxValue:hi},note:"Off the scale: "+(y0===y1?y0:y0+"-"+y1)+" (as far as "+(big>0?"+":"")+Math.round(big).toLocaleString("en-US")+")"};
    clipNote(clipOut.note);
    return {priceRange:clipOut.range,margins:b.margins};
  }
  window.jhClipState=function(){ var n=document.getElementById("jh-clipnote"), P=clipPts||[];
    return {fit:clipOut?clipOut.range:null, note:n?n.textContent:"", n:P.length, last:P.length?P[P.length-1].v:null, prev:P.length>1?P[P.length-2].v:null, lastTime:P.length?P[P.length-1].t:null}; };
  function clipFit(s, pts){
    clipKey=""; clipOut=null;
    clipPts=(pts||[]).filter(function(q){ return q&&typeof q.time==="number"&&isFinite(q.value); }).map(function(q){ return {t:q.time,v:q.value}; });
    try{ s.applyOptions({autoscaleInfoProvider:clipRange}); }catch(e){}
    if(clipPts.length<12){ clipPts=null; clipNote(""); }
  }
  function paintChangeExtras(d, s, volShow, pct){
    /* 2026-12-11: change modes keep the volume pane and the reversal marks the price view has (Khalid: "make sure the volume ... is also there"). */
    if(volShow){
      var v=chart.addHistogramSeries({ priceFormat:{type:"volume"}, priceScaleId:"vol", lastValueVisible:false, priceLineVisible:false, title:"Volume" });
      volSeries=v; series.push(v);
      try{ chart.priceScale("vol").applyOptions({ scaleMargins:{ top:0.78, bottom:0 } }); }catch(eVs){}
      v.setData(d.map(function(b,ix){
        if(reportedVolume(b.volume)===null) return {time:b.time};
        var upBar=ix? b.close>=d[ix-1].close : b.close>=b.open;
        return {time:b.time,value:b.volume,color:upBar?"rgba(8,153,129,.45)":"rgba(242,54,69,.45)"};
      }));
    }
    if(s&&s.setMarkers&&INDS.some(function(i){ return i.id==="erev"&&i.on&&!i.hide; })){
      try{ var has={}; (pct||[]).forEach(function(q){ has[q.time]=1; }); var mk=reversalMarks(d).filter(function(m){ return has[m.time]; }); if(mk.length) s.setMarkers(mk); }catch(eRm){}
    }
  }
  async function paint(d){
    var seq=++paintSeq,paintSymbol=active,paintTf=tf,paintLoad=loadGen;
    try{ clipPts=null; clipNote(""); }catch(eCl){}
    function current(){return seq===paintSeq&&paintSymbol===active&&paintTf===tf&&paintLoad===loadGen;}
    var identified=barEvidence.get(d);
    if(observationId(active) && (!identified || !identified.observations || identified.symbol!==active || identified.interval!==tf)){
      clearObservationFrame("Observation evidence unavailable for the selected series");return;
    }
    if(observationId(active)&&identified&&!d.length){clearObservationFrame("Observation history unavailable for "+active+"; no other series is substituted",d);return;}
    if(!d||!d.length){ toast("No bars for "+active); var qe=document.getElementById("quote"); if(qe) qe.textContent="No bars for "+active; return; }
    if(identified&&identified.market_history&&identified.symbol===active&&identified.interval===tf)lastSource=identified.source;
    var chartToast=document.getElementById("toast");if(chartToast){clearTimeout(toastT);toastT=null;chartToast.textContent="";chartToast.className="";}
    var saved=null;
    try{ saved=chart.timeScale().getVisibleLogicalRange(); }catch(e){}
    /* 2026-11-23: a study that needs a download of its own gets its legend row at once and the chart keeps its zoom while it waits.
       Before, the row (and so its eye and its cross) appeared only when the download had answered, and the chart sat shifted until then. */
    var legendDrawn=false;
    function legendFirst(){
      if(legendDrawn) return; legendDrawn=true;
      try{ if(preserveView && saved && saved.from!=null && saved.to!=null && saved.to>saved.from+1) chart.timeScale().setVisibleLogicalRange(saved); }catch(eLv){}
      try{ renderLegend(); }catch(eLf){}
    }
    wipe(); lastBars=d; try{window.lastBars=d;window.jhActive=active;window.INDS=INDS;window.OSC=OSC;window.paint=paint;window.lastSource=lastSource;window.volOn=volOn;var evidence=barEvidence.get(d);window.jhChartEvidence=evidence&&evidence.symbol===active&&evidence.interval===tf?evidence:null;}catch(e){}
    var p=pal();
    var tapeVol=INDS.some(function(i){ return i.id==="voltape"&&i.on; });
    var volShow=(volOn||tapeVol) && !(typeof volHide!=="undefined"&&volHide) && d.some(function(bar){return reportedVolume(bar.volume)!==null;});
    lastVolShow=volShow;
    var dockN=0;
    try{
      var placeMap=JSON.parse(localStorage.getItem("jh-osc-place")||"{}");
      if(placeMap&&typeof placeMap==="object") OSC.forEach(function(o){ if(o.on&&!o.hide&&placeMap[o.id]==="chart") dockN++; });
    }catch(eDp){}
    if(dockN>2) dockN=2;
    var paneBot=0.04; /* 2026-12-13 candles take the full height; volume is drawn behind them, not under them */
    if(dockN) paneBot=Math.min(0.62, 0.02+dockN*0.15+0.02);
    chart.applyOptions(chartLook());
    try{ chart.priceScale("right").applyOptions({ mode: rightScaleMode(), scaleMargins:{ top:0.06, bottom:paneBot } }); }catch(e){}
    var wm=document.getElementById("wm"); if(wm) wm.textContent=watermark?active:"";
    overlayMap={};
    lastPatPack=null; lastSdPack=null; lastSrPack=null;
    lastFvgPack=null; lastEqhPack=null; lastGSess=null; lastSeps=null; lastOrLv=null; lastOrPack=null; lastAdr=null; lastSweepPack=null; lastObPack=null; lastHvnPack=null;
    lastVsSpx=null;
    if(evidence && evidence.observations && evidence.symbol===active && evidence.interval===tf){paintObservations(d,saved);if(typeof writeState==="function")writeState();return;} /* macro symbols keep the address bar in sync (2026-10-05) */
    if(mode==="price"){
      var display=displayBars(d), c, pxF=pxFormat(display);
      /* 2026-12-13 Khalid: "volume behind them". The volume bars are made before the price series, so the candles paint on top. */
      var volPre=null; if(volShow){ try{ volPre=chart.addHistogramSeries({ priceFormat:{type:"volume"}, priceScaleId:"vol", lastValueVisible:false, priceLineVisible:false, title:"Volume" }); series.push(volPre); }catch(eVp){ volPre=null; } }
      function closePts(){ return display.map(function(b){ return {time:b.time,value:b.close}; }); }
      function lineKindOpts(extra){
        var o={ color:UP, lineWidth:1.5, lastValueVisible:true, priceLineVisible:true, priceLineWidth:1, priceLineStyle:2, crosshairMarkerVisible:true, crosshairMarkerRadius:3.5, crosshairMarkerBorderColor:p.bg, crosshairMarkerBackgroundColor:UP, title:active, priceFormat:pxF };
        if(extra) for(var k in extra) o[k]=extra[k];
        return o;
      }
      if(kind==="kagi"){ c=chart.addLineSeries(lineKindOpts()); c.setData(toKagi(d)); }
      else if(kind==="line"||kind==="points"){ c=chart.addLineSeries(lineKindOpts(kind==="points"?{lineVisible:false,pointMarkersVisible:true,pointMarkersRadius:2}:null)); c.setData(closePts()); }
      else if(kind==="step"){ c=chart.addLineSeries(lineKindOpts({lineType:1})); c.setData(closePts()); }
      else if(kind==="hlc"){ c=chart.addAreaSeries({lineColor:"#2962ff",lineWidth:1.5,topColor:"rgba(41,98,255,.16)",bottomColor:"rgba(41,98,255,0)", lastValueVisible:true, priceLineVisible:true, priceFormat:pxF, title:active+" H"}); c.setData(display.map(function(b){return {time:b.time,value:b.high};})); var lo=chart.addLineSeries({color:DN,lineWidth:1,lastValueVisible:false,priceLineVisible:false,crosshairMarkerVisible:false}); lo.setData(display.map(function(b){return {time:b.time,value:b.low};})); series.push(lo); }
      else if(kind==="area"){ c=chart.addAreaSeries({lineColor:UP,lineWidth:1.5,topColor:"rgba(8,153,129,0.22)",bottomColor:"rgba(8,153,129,0)", lastValueVisible:true, priceLineVisible:true, priceLineWidth:1, priceLineStyle:2, crosshairMarkerVisible:true, crosshairMarkerRadius:3.5, title:active, priceFormat:pxF}); c.setData(closePts()); }
      else if(kind==="baseline"){ var base=display[0].close; c=chart.addBaselineSeries({ baseValue:{type:"price",price:base}, topLineColor:UP, bottomLineColor:DN, topFillColor1:"rgba(8,153,129,0.22)", topFillColor2:"rgba(8,153,129,0)", bottomFillColor1:"rgba(242,54,69,0.22)", bottomFillColor2:"rgba(242,54,69,0)", lineWidth:1.5, lastValueVisible:true, priceLineVisible:true, priceFormat:pxF, title:active }); c.setData(closePts()); }
      else if(kind==="columns"){ c=chart.addHistogramSeries({priceFormat:pxF, lastValueVisible:true, priceLineVisible:true, title:active}); c.setData(display.map(function(b){return {time:b.time,value:b.close,color:b.close>=b.open?UP:DN};})); }
      else if(kind==="bars"){ c=chart.addBarSeries({upColor:UP,downColor:DN,thinBars:true,openVisible:true,lastValueVisible:true,priceLineVisible:true,priceLineWidth:1,title:active,priceFormat:pxF}); c.setData(display); }
      else {
        var bgFill=p.bg, cc7=(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN});
        c=chart.addCandlestickSeries({
          upColor: kind==="hollow"?bgFill:cc7.up,
          downColor:cc7.dn,
          borderVisible:true,
          borderUpColor:cc7.bu,
          borderDownColor:cc7.bd,
          wickVisible:true,
          wickUpColor:cc7.wu,
          wickDownColor:cc7.wd,
          lastValueVisible:true,
          priceLineVisible:true,
          priceLineWidth:1,
          priceLineStyle:2,
          title:active,
          priceFormat:pxF
        });
        if(kind==="volcandle"){
          c.setData(display.map(function(b,ix){ return volCandlePaint(b, rvolAt(d, ix, 20)); }));
        } else if(kind==="hollow"){
          c.setData(display.map(function(b){ return hollowPaint(b, bgFill); }));
        } else {
          c.setData(display);
        }
        try{if(window.jhNyVwap && window.INDS && INDS.some(function(i){return i.id==="vwap"&&i.on&&!i.hide;})){var vw=window.jhNyVwap(display);if(vw&&vw.length){var vs=chart.addLineSeries({color:"#ff6d00",lineWidth:1,lastValueVisible:true,priceLineVisible:false,title:"VWAP NY"});vs.setData(vw);series.push(vs);}}}catch(e){}
        try{
          var tapeK={livermore:1,wyckoff:1,accum:1,distrib:1,vsa:1,tape:1};
          var tapeOn=INDS.filter(function(i){ return i.on && !i.hide && tapeK[i.k]; });
          var mk=[];
          if(tapeOn.length && (window.__jhTapeReadRaw || window.jhTapeRead)){
            var tout=(window.__jhTapeReadRaw || window.jhTapeRead)(display);
            tapeOn.forEach(function(ind){
              var pack=tout[ind.k];
              if(pack && pack.markers && pack.markers.length) mk=mk.concat(pack.markers);
            });
            mk=dedupeTape(mk);
          }
          var sqzInd=INDS.filter(function(i){ return i.on && !i.hide && i.k==="sqz"; })[0];
          if(sqzInd){
            var prevSq=0;
            squeeze(display, sqzInd.p||20).forEach(function(p){
              if(p.value && !prevSq) mk.push({time:p.time, position:"aboveBar", color:"#ab47bc", shape:"circle", text:"SQZ"});
              prevSq=p.value;
            });
          }
          if(INDS.some(function(i){ return i.id==="gdx"&&i.on&&!i.hide; })){
            var g50=sma(display,50), g200=sma(display,200), m50={}, gi, prevG=0;
            g50.forEach(function(p){ m50[p.time]=p.value; });
            for(gi=0;gi<g200.length;gi++){
              var a=m50[g200[gi].time]; if(a==null) continue;
              var dir=a>=g200[gi].value?1:-1;
              if(prevG && dir!==prevG) mk.push({time:g200[gi].time, position:dir>0?"belowBar":"aboveBar", color:dir>0?UP:DN, shape:dir>0?"arrowUp":"arrowDown", text:dir>0?"GOLDEN":"DEATH"});
              prevG=dir;
            }
          }
          if(INDS.some(function(i){ return i.id==="struct"&&i.on&&!i.hide; })) mk=mk.concat(structureMarks(display));
          if(INDS.some(function(i){ return i.id==="rsidiv"&&i.on&&!i.hide; })) mk=mk.concat(rsiDivMarks(display, 14), macdDivMarks(display));
          if(INDS.some(function(i){ return i.id==="erev"&&i.on&&!i.hide; })) mk=mk.concat(reversalMarks(d));
          if(typeof turnMarks==="function") mk=mk.concat(turnMarks(display));
          if(INDS.some(function(i){ return i.id==="tdseq"&&i.on&&!i.hide; })) mk=mk.concat(tdSeqMarks(display));
          if(INDS.some(function(i){ return i.id==="choch"&&i.on&&!i.hide; })) mk=mk.concat(chochMarks(display));
          if(INDS.some(function(i){ return i.id==="tdcombo"&&i.on&&!i.hide; })) mk=mk.concat(tdComboMarks(display));
          if(INDS.some(function(i){ return i.id==="tdst"&&i.on&&!i.hide; })){
            var tdl=tdstLevels(display);
            addPriceLine(tdl.res&&tdl.res.price, DN, "TDST res", "TDSTR", 0);
            addPriceLine(tdl.sup&&tdl.sup.price, UP, "TDST sup", "TDSTS", 0);
          } else { addPriceLine(null, null, null, "TDSTR"); addPriceLine(null, null, null, "TDSTS"); }
          if(INDS.some(function(i){ return i.id==="earn"&&i.on&&!i.hide; })){
            legendFirst(); try{ await loadCalendar(); }catch(e3){}
              if(!current())return;
            mk=mk.concat(eventMarks(display, active, calCache));
          }
          if(INDS.some(function(i){ return (i.id==="news"||i.id==="dvd"||i.id==="split")&&i.on&&!i.hide; })){
            try{
              legendFirst(); var dv=await loadDiv(active);
              if(!current())return;
              if(INDS.some(function(i){ return i.id==="dvd"&&i.on&&!i.hide; })) mk=mk.concat(dvdMarks(display, dv));
              if(INDS.some(function(i){ return i.id==="news"&&i.on&&!i.hide; })) mk=mk.concat(newsMarks(display, dv));
              if(INDS.some(function(i){ return i.id==="split"&&i.on&&!i.hide; })) mk=mk.concat(splitMarks(display, dv));
            }catch(eN){}
            if(!current())return;
          }
          lastPatPack=null; lastSdPack=null; lastSrPack=null; lastSweepPack=null; lastObPack=null; lastHvnPack=null;
          if(INDS.some(function(i){ return i.id==="pats"&&i.on&&!i.hide; }) && window.jhChartPatterns){
            try{
              lastPatPack=window.jhChartPatterns(display, {tf:tf});
              if(lastPatPack && lastPatPack.markers && lastPatPack.markers.length) mk=mk.concat(lastPatPack.markers);
              if(lastPatPack && lastPatPack.legendPts) overlayMap.pats=lastPatPack.legendPts;
            }catch(eP){ lastPatPack=null; }
          }
          if(INDS.some(function(i){ return i.id==="sdmd"&&i.on&&!i.hide; }) && window.jhSupplyDemand){
            try{
              lastSdPack=window.jhSupplyDemand(display, {tf:tf});
              if(lastSdPack && lastSdPack.markers && lastSdPack.markers.length) mk=mk.concat(lastSdPack.markers);
              if(lastSdPack && lastSdPack.legendPts) overlayMap.sdmd=lastSdPack.legendPts;
            }catch(eS){ lastSdPack=null; }
          }
          if(INDS.some(function(i){ return i.id==="sr"&&i.on&&!i.hide; })){
            try{
              lastSrPack=deskShelves(display);
              if(lastSrPack && lastSrPack.markers && lastSrPack.markers.length) mk=mk.concat(lastSrPack.markers);
              if(lastSrPack && lastSrPack.legendPts) overlayMap.sr=lastSrPack.legendPts;
            }catch(eR){ lastSrPack=null; }
          }
          if(window.jhInst){
            if(INDS.some(function(i){ return i.id==="sweep"&&i.on&&!i.hide; })){
              try{
                lastSweepPack=window.jhInst.sweepPack(display);
                if(lastSweepPack && lastSweepPack.markers && lastSweepPack.markers.length) mk=mk.concat(lastSweepPack.markers);
                if(lastSweepPack && lastSweepPack.legendPts) overlayMap.sweep=lastSweepPack.legendPts;
              }catch(eSw){ lastSweepPack=null; }
            }
            if(INDS.some(function(i){ return i.id==="oblock"&&i.on&&!i.hide; })){
              try{
                lastObPack=window.jhInst.oblockPack(display);
                if(lastObPack && lastObPack.legendPts) overlayMap.oblock=lastObPack.legendPts;
              }catch(eOb){ lastObPack=null; }
            }
            if(INDS.some(function(i){ return i.id==="hvn"&&i.on&&!i.hide; })){
              try{
                lastHvnPack=window.jhInst.hvnPack(display);
                if(lastHvnPack && lastHvnPack.legendPts) overlayMap.hvn=lastHvnPack.legendPts;
              }catch(eHn){ lastHvnPack=null; }
            }
          }
          if(window.jhInst){
            if(INDS.some(function(i){ return i.id==="fvg"&&i.on&&!i.hide; })){
              try{ lastFvgPack=window.jhInst.fvgPack(display); if(lastFvgPack && lastFvgPack.legendPts) overlayMap.fvg=lastFvgPack.legendPts; }catch(eF){ lastFvgPack=null; }
            }
            if(INDS.some(function(i){ return i.id==="eqh"&&i.on&&!i.hide; })){
              try{ lastEqhPack=window.jhInst.equalHL(display); if(lastEqhPack && lastEqhPack.legendPts) overlayMap.eqh=lastEqhPack.legendPts; }catch(eE){ lastEqhPack=null; }
            }
            if(INDS.some(function(i){ return i.id==="gsess"&&i.on&&!i.hide; })){
              try{ lastGSess=window.jhInst.globalSessions(display); }catch(eG){ lastGSess=null; }
            }
            if(INDS.some(function(i){ return i.id==="sep"&&i.on&&!i.hide; })){
              try{ lastSeps=window.jhInst.separators(display); }catch(eS2){ lastSeps=null; }
            }
          }
          if(INDS.some(function(i){ return (i.id==="ins"||i.id==="buyb")&&i.on&&!i.hide; }) && window.jhInst){
            try{
              legendFirst(); var hv=await loadInstHarvest();
              if(!current())return;
              if(INDS.some(function(i){ return i.id==="ins"&&i.on&&!i.hide; }) && hv.ins) mk=mk.concat(window.jhInst.insiderMarks(display, hv.ins, active));
              if(INDS.some(function(i){ return i.id==="buyb"&&i.on&&!i.hide; }) && hv.buyb) mk=mk.concat(window.jhInst.buybackMarks(display, hv.buyb, active));
            }catch(eH){}
            if(!current())return;
          }
          if(window.jhCampaignMarks){
            try{
              var campMk=window.jhCampaignMarks(display, active, tf, kind);
              if(campMk&&campMk.length) mk=mk.concat(campMk);
            }catch(eCamp){}
          }
          if(window.jhDistributionMarks){
            try{
              var distMk=window.jhDistributionMarks(display, tf, kind);
              if(distMk&&distMk.length) mk=mk.concat(distMk);
            }catch(eDist){}
          }
          if(window.jhSignalMarks){
            try{
              var sigMk=window.jhSignalMarks(display, active, tf, kind);
              if(sigMk&&sigMk.length) mk=mk.concat(sigMk);
            }catch(eSig){}
          }
          if(window.jhRsReady && !INDS.some(function(i){ return i.id==="rs"&&i.hide; })){
            window.jhRsReady(display).then(function(rs){
              if(!current()) return;
              if(rs&&rs.length&&c.setMarkers){ try{ c.setMarkers(mk.concat(rs)); }catch(e2){} }
            });
          }
          if(window.jhEtfFlowReady){
            window.jhEtfFlowReady(display).then(function(fl){
              if(!current()) return;
              if(fl&&fl.length&&c.setMarkers){ try{ c.setMarkers(mk.concat(fl)); }catch(e2){} }
            });
          }
          var vdMark=null;
          OSC.forEach(function(o){ if(o.id==="voldd"&&o.on&&!o.hide) vdMark=o; });
          if(vdMark){
            volDoD(display, vdMark.p||50, vdMark.mult>0?vdMark.mult:2).forEach(function(p){
              if(p.tag==="CAPIT") mk.push({time:p.time, position:"belowBar", color:vdMark.c3||"#ff6d00", shape:"arrowUp", text:"CAPIT"});
              else if(p.tag==="STOP") mk.push({time:p.time, position:"belowBar", color:"#26c6da", shape:"arrowUp", text:"STOP"});
            });
          }
          if(mk.length){ mk=dedupeTape(mk); c.setMarkers(mk); }
        }catch(e){}
      }
      mainSeries=c; series.push(c);
      if(lastSrPack&&lastSrPack.rails){
        lastSrPack.rails.forEach(function(rail,rix){
          addPriceLine(rail.px, rail.color, rail.title, "sr"+rix, rail.dash?2:0);
        });
      }
      if(window.jhSignalLines){
        try{
          (window.jhSignalLines(active, tf, kind)||[]).forEach(function(sl,six){
            addPriceLine(sl.px, sl.color, sl.title, "sig"+six, sl.dash==null?2:sl.dash);
          });
        }catch(eSigL){}
      }
      volTapeEvents=[];
      if(volShow){
        var tapeWant=INDS.some(function(i){ return i.id==="voltape"&&i.on&&!i.hide; });
        var dodSpec=null;
        OSC.forEach(function(o){ if(o.id==="voldd"&&o.on&&!o.hide) dodSpec=o; });
        var evMap={};
        if(tapeWant && window.jhVolumeTape){
          var pack=window.jhVolumeTape(display);
          volTapeEvents=(pack && pack.events)||[];
          volTapeEvents.forEach(function(e){ evMap[e.time]=e; });
        }
        var outMap={};
        if(dodSpec){
          volDoD(display, dodSpec.p||50, dodSpec.mult>0?dodSpec.mult:2).forEach(function(p){ outMap[p.time]=p; });
        }
        var volLast=reportedVolume(display[display.length-1].volume)!==null;
        var v=volPre||chart.addHistogramSeries({ priceFormat:{type:"volume"}, priceScaleId:"vol", lastValueVisible:volLast, priceLineVisible:false, title:"Volume" });
        if(volPre){ try{ v.applyOptions({ lastValueVisible:volLast }); }catch(eVl){} }
        volSeries=v;
        chart.priceScale("vol").applyOptions({ scaleMargins:{ top: dockN?0.84:0.76, bottom:0 } });
        v.setData(display.map(function(b,ix){
          if(reportedVolume(b.volume)===null)return {time:b.time};
          var r=rvolAt(display,ix,20);
          var ev=evMap[b.time];
          if(ev) return {time:b.time,value:b.volume,color:ev.color};
          var upBar=ix? b.close>=display[ix-1].close : b.close>=b.open;
          var hit=outMap[b.time];
          if(hit && hit.tag==="CAPIT") return {time:b.time,value:b.volume,color:dodSpec.c3||"#ff6d00"};
          if(hit && hit.tag==="STOP") return {time:b.time,value:b.volume,color:"#26c6da"};
          if(hit && hit.tag==="OUT") return {time:b.time,value:b.volume,color:upBar?"#089981":"#f23645"};
          var a=r===null?0.72:r>=2.5?1: r>=1.6?0.88: r>=1?0.72:0.48;
          return {time:b.time,value:b.volume,color: (upBar?"rgba(8,153,129,":"rgba(242,54,69,")+a+")"};
        }));
        if(!volPre) series.push(v);
        var vsma=[], ss=0, vn=20, vi;
        for(vi=0;vi<display.length;vi++){var mean=vi>=vn-1?volumeMean(display,vi-vn+1,vi):null;vsma.push(mean===null?{time:display[vi].time}:{time:display[vi].time,value:mean});}
        var volumeRuns=[],volumeRun=[];
        vsma.forEach(function(point){if(point.value===undefined){if(volumeRun.length)volumeRuns.push(volumeRun);volumeRun=[];}else volumeRun.push(point);});
        if(volumeRun.length)volumeRuns.push(volumeRun);
        volumeRuns.forEach(function(run){var current=run[run.length-1].time===vsma[vsma.length-1].time;
          var vl=chart.addLineSeries({color:dark?"#f0b429":"#ef6c00",lineWidth:1.5,priceScaleId:"vol",lastValueVisible:current,priceLineVisible:false,title:"Vol MA 20 · complete windows",pointMarkersVisible:true,pointMarkersRadius:1.5});vl.setData(run);series.push(vl);
        });
        setTimeout(paintVolTape, 0);
        setTimeout(paintVolTape, 60);
      } else {
        volSeries=null; var vt=document.getElementById("voltape"); if(vt) vt.innerHTML="";
      }
      try{ chart.priceScale("right").applyOptions({ scaleMargins:{ top:0.06, bottom: paneBot }, mode: rightScaleMode() }); }catch(e){}
      if(window.jhInst && INDS.some(function(i){ return (i.k==="or"||i.k==="ib"||i.k==="onhl")&&i.on; })){
        var intraSrc=d;
        if(!window.jhInst.isIntra(d)){
          legendFirst(); try{ intraSrc=await klines(active, "5m", true); }catch(e5){ intraSrc=[]; }
              if(!current())return;
        }
        lastOrLv=window.jhInst.sessionLevels(intraSrc);
        lastOrPack=lastOrLv?window.jhInst.orZones(lastOrLv):null;
      }
      if(window.jhInst && INDS.some(function(i){ return i.k==="eavwap"&&i.on; })){
        legendFirst(); try{ await loadCalendar(); }catch(eAv){}
              if(!current())return;
      }
      INDS.forEach(function(ind){
        if(!ind.on) return;
        function maW(x){
          if(x.w) return x.w;
          if(x.id==="sma200"||x.id==="ema200"||x.id==="sma250"||x.id==="ema250") return 2;
          if(x.id==="sma50"||x.id==="ema50"||x.id==="sma100") return 1.5;
          return 1;
        }
        function maLast(x){ return /^(sma20|sma50|sma200|ema21|ema50|ema200|vwap|svwap)$/.test(x.id) || x.k==="st" || x.k==="vwap"; }
        function line(pts, color, w){ if(ind.hide) return; addLine(pts, color||ind.c, w||maW(ind), {last:maLast(ind), title:ind.n}); }
        var ds=fromSrc(d,ind.src);
        function store(id, pts){ overlayMap[id]=pts; line(pts); }
        function dotLine(pts, color, r){ if(ind.hide) return; var dl=addLine(pts, color||ind.c, 1, {title:ind.n}); if(dl) dl.applyOptions({lineVisible:false,pointMarkersVisible:true,pointMarkersRadius:r||2}); }
        if(ind.k==="sma") store(ind.id, sma(ds,ind.p));
        if(ind.k==="ema") store(ind.id, ema(ds,ind.p));
        if(ind.k==="wma") store(ind.id, wma(ds,ind.p));
        if(ind.k==="hull") store(ind.id, hull(ds,ind.p));
        if(ind.k==="vwma") store(ind.id, vwma(ds,ind.p));
        if(ind.k==="vwap") store(ind.id, vwap(d));
        if(ind.k==="svwap") store(ind.id, periodVwap(d,"day"));
        if(ind.k==="linreg") store(ind.id, linreg(ds,ind.p));
        if(ind.k==="dema") store(ind.id, dema(ds,ind.p));
        if(ind.k==="tema") store(ind.id, tema(ds,ind.p));
        if(ind.k==="t3") store(ind.id, t3ma(ds,ind.p));
        if(ind.k==="mcg") store(ind.id, mcginley(ds,ind.p));
        if(ind.k==="kalm"){ var KQ=(typeof window!=="undefined")&&window.JHQuant; if(KQ&&KQ.kalmanLine){ try{ store(ind.id, KQ.kalmanLine(d)); }catch(eKq){} } }
        if(ind.k==="bb"){ var bb=bbands(ds, ind.p||20, ind.mult||2); overlayMap[ind.id]=bb.m; if(!ind.hide){ addLine(bb.m, ind.c||"#2962ff", Math.max(2, ind.w||2), {last:true, title:"BB Avg"}); addLine(bb.up, ind.c2||"#26c6da", 1, {title:"BB Upper"}); addLine(bb.dn, ind.c2||"#26c6da", 1, {title:"BB Lower"}); } }
        if(ind.k==="kc"){ var kc=keltner(d,ind.p); store(ind.id, kc.m); line(kc.up); line(kc.dn); }
        if(ind.k==="dc"){ var dc=donchian(d,ind.p); store(ind.id, dc.m); line(dc.up); line(dc.dn); }
        if(ind.k==="env"){ var en=envelope(d,ind.p); store(ind.id, en.m); line(en.up); line(en.dn); }
        if(ind.k==="st") store(ind.id, supertrend(d,ind.p));
        if(ind.k==="sar"){ overlayMap[ind.id]=sar(d); dotLine(overlayMap[ind.id], ind.c, 1.5); }
        if(ind.k==="ich"){ var ich=ichimoku(d); store(ind.id, ich.conv); line(ich.base,"#e91e63"); line(ich.spanA,"#26a69a"); line(ich.spanB,"#ab47bc"); if(ich.chikou&&ich.chikou.length) line(ich.chikou,"#787b86",1); lastIch=ich; }
        if(ind.k==="piv"){ var pv=pivots(d); if(pv.pp && !ind.hide){ addPriceLine(pv.pp.value,"#546e7a","P"); addPriceLine(pv.r1.value,DN,"R1"); addPriceLine(pv.s1.value,UP,"S1"); addPriceLine(pv.r2.value,DN,"R2"); addPriceLine(pv.s2.value,UP,"S2"); } }
        if(ind.k==="allig"){ var ag=alligator(d); store(ind.id, ag.jaw); line(ag.teeth,"#f23645"); line(ag.lips,"#089981"); }
        if(ind.k==="zz") store(ind.id, zigzag(d,(ind.p||5)/100));
        if(ind.k==="pc" && d.length>1 && !ind.hide) addPriceLine(d[d.length-2].close, "#787b86", "PDC");
        if(ind.k==="frac"){ var fr=fractals(d); dotLine(fr.up, DN, 2.5); dotLine(fr.dn, UP, 2.5); }
        if(ind.k==="sqz"){ overlayMap.sqz=squeeze(d, ind.p||20); }
        if(ind.k==="voltape"){ /* volume-pane labels */ }
        if(ind.k==="ce") store(ind.id, chandelier(d,ind.p));
        if(ind.k==="vwapb"){ var vb=vwapBands(d); store(ind.id, vb.m); line(vb.up); line(vb.dn); }
        if(ind.k==="cam"){ var cm=camarilla(d); if(cm && !ind.hide){ addPriceLine(cm.r4.value,DN,"R4"); addPriceLine(cm.r3.value,DN,"R3"); addPriceLine(cm.s3.value,UP,"S3"); addPriceLine(cm.s4.value,UP,"S4"); } }
        if(ind.k==="kama") store(ind.id, kama(ds, ind.p||10));
        if(ind.k==="wilder") store(ind.id, wilderMa(ds, ind.p||14));
        if(ind.k==="twap") store(ind.id, twap(d));
        if(ind.k==="avgdev"){ var adb=avgDev(d, ind.p||20, ind.mult||2); overlayMap[ind.id]=adb.m; if(!ind.hide){ addLine(adb.m, ind.c||"#2962ff", 2, {last:true, title:"Avg"}); addLine(adb.up1, "#26c6da", 1, {title:"+1σ"}); addLine(adb.dn1, "#26c6da", 1, {title:"-1σ"}); addLine(adb.up2, "#787b86", 1, {title:"+2σ"}); addLine(adb.dn2, "#787b86", 1, {title:"-2σ"}); } }
        if(ind.k==="seb"){ var sb=seBands(d, ind.p||20, ind.mult||2); overlayMap[ind.id]=sb.m; if(!ind.hide){ addLine(sb.m, ind.c||"#5c6bc0", 2, {last:true, title:"LinReg"}); addLine(sb.up, "#26c6da", 1); addLine(sb.dn, "#26c6da", 1); } }
        if(ind.k==="atrb"){ var ab=atrBands(d, ind.p||20, ind.mult||2); overlayMap[ind.id]=ab.m; if(!ind.hide){ addLine(ab.m, ind.c||"#00897b", 2, {last:true, title:"ATR mid"}); addLine(ab.up, "#26c6da", 1); addLine(ab.dn, "#26c6da", 1); } }
        if(ind.k==="ribbon"){ var rb=[8,13,21,34,55,100,200,250], rc=[ind.c||"#26c6da","#42a5f5","#5c6bc0","#7e57c2","#ab47bc","#ff6d00","#f23645","#787b86"]; rb.forEach(function(n,ix){ var ln=ema(d,n); if(!ix) overlayMap[ind.id]=ln; if(!ind.hide) addLine(ln, rc[ix], (n===8||n>=100)?2:1, {last:n===8||n>=100, title:"EMA "+n}); }); }
        if(ind.k==="gmma"){ var gs=[3,5,8,10,12,15], gl=[30,35,40,45,50,60]; gs.forEach(function(n,ix){ var ln=ema(d,n); if(!ix) overlayMap[ind.id]=ln; if(!ind.hide) addLine(ln, "#26a69a", 1); }); gl.forEach(function(n){ if(!ind.hide) addLine(ema(d,n), "#ff6d00", 1); }); }
        if(ind.k==="gdx"){ var g50=sma(d,50), g200=sma(d,200); overlayMap[ind.id]=g50; if(!ind.hide){ addLine(g50, "#f0b429", 2, {last:true, title:"SMA 50"}); addLine(g200, "#2962ff", 2, {last:true, title:"SMA 200"}); } }
        if(ind.k==="hilo52" && d.length){ var h52= (function(){ var t52=d[d.length-1].time-365*86400, hi=-1e99, lo=1e99, i; for(i=0;i<d.length;i++){ if(d[i].time<t52) continue; if(d[i].high>hi)hi=d[i].high; if(d[i].low<lo)lo=d[i].low; } return {hi:hi,lo:lo}; })(); if(!ind.hide){ if(isFinite(h52.hi)) addPriceLine(h52.hi, UP, "52w H"); if(isFinite(h52.lo)&&h52.lo<1e90) addPriceLine(h52.lo, DN, "52w L"); } }
        if(ind.k==="fibpiv"){ var fp=fibPivots(d); if(fp && !ind.hide){ addPriceLine(fp.pp.value,"#546e7a","P"); addPriceLine(fp.r1.value,DN,"R1"); addPriceLine(fp.r2.value,DN,"R2"); addPriceLine(fp.r3.value,DN,"R3"); addPriceLine(fp.s1.value,UP,"S1"); addPriceLine(fp.s2.value,UP,"S2"); addPriceLine(fp.s3.value,UP,"S3"); } }
        if(ind.k==="woodie"){ var wp=woodiePivots(d); if(wp && !ind.hide){ addPriceLine(wp.pp.value,"#546e7a","WP"); addPriceLine(wp.r1.value,DN,"R1"); addPriceLine(wp.s1.value,UP,"S1"); addPriceLine(wp.r2.value,DN,"R2"); addPriceLine(wp.s2.value,UP,"S2"); } }
        if(ind.k==="demark"){ var dp=demarkPivots(d); if(dp && !ind.hide){ addPriceLine(dp.pp.value,"#546e7a","P"); addPriceLine(dp.r1.value,DN,"R1"); addPriceLine(dp.s1.value,UP,"S1"); } }
        if(ind.k==="fibauto"){ var fa=fibAuto(d, ind.p||252); if(fa && fa.length && !ind.hide){ var fc=["#f23645","#ff6d00","#f0b429","#787b86","#26c6da","#2962ff","#089981"]; fa.forEach(function(lv,ix){ addPriceLine(lv.value, (ix===4&&ind.c)?ind.c:(fc[ix]||"#787b86"), (lv.p*100).toFixed(1)+"%"); }); } }
        if(ind.k==="livermore"||ind.k==="wyckoff"||ind.k==="accum"||ind.k==="distrib"||ind.k==="vsa"||ind.k==="tape"){ /* markers applied on the candle series */ }
        if(ind.k==="struct"||ind.k==="rsidiv"||ind.k==="erev"||ind.k==="tdseq"||ind.k==="choch"||ind.k==="tdcombo"||ind.k==="tdst"||ind.k==="earn"||ind.k==="news"||ind.k==="dvd"||ind.k==="split"||ind.k==="sess"||ind.k==="pats"||ind.k==="sdmd"||ind.k==="sr"||ind.k==="fvg"||ind.k==="eqh"||ind.k==="gsess"||ind.k==="sep"||ind.k==="ins"||ind.k==="buyb"||ind.k==="sweep"||ind.k==="oblock"||ind.k==="hvn"){ /* markers / overlay drawn separately */ }
        if(ind.k==="keylv"){
          var kl=keyLevels(d);
          if(kl && kl.day) overlayMap[ind.id]=[{time:d[d.length-1].time,value:kl.day.c}];
          if(kl && !ind.hide){
            if(kl.day){ addPriceLine(kl.day.hi, "#089981", "PDH"); addPriceLine(kl.day.lo, "#f23645", "PDL"); addPriceLine(kl.day.c, "#787b86", "PDC"); }
            if(kl.week){ addPriceLine(kl.week.hi, "#2962ff", "PWH"); addPriceLine(kl.week.lo, "#7e57c2", "PWL"); }
            if(kl.cweek){
              if(!kl.week || Math.abs(kl.cweek.hi-kl.week.hi)>1e-6) addPriceLine(kl.cweek.hi, "#42a5f5", "CWH", null, 0);
              if(!kl.week || Math.abs(kl.cweek.lo-kl.week.lo)>1e-6) addPriceLine(kl.cweek.lo, "#ce93d8", "CWL", null, 0);
            }
            if(kl.month){ addPriceLine(kl.month.hi, "#ff6d00", "PMH"); addPriceLine(kl.month.lo, "#8d6e63", "PML"); }
            if(kl.cmonth){
              if(!kl.month || Math.abs(kl.cmonth.hi-kl.month.hi)>1e-6) addPriceLine(kl.cmonth.hi, "#ffab40", "CMH", null, 0);
              if(!kl.month || Math.abs(kl.cmonth.lo-kl.month.lo)>1e-6) addPriceLine(kl.cmonth.lo, "#a1887f", "CML", null, 0);
            }
            if(kl.wOpen!=null) addPriceLine(kl.wOpen, "#42a5f5", "WO", null, 2);
            if(kl.mOpen!=null) addPriceLine(kl.mOpen, "#ffab40", "MO", null, 2);
          }
        }
        if(ind.k==="gaps"){
          var gp=unfilledGaps(d);
          if(gp.length) overlayMap[ind.id]=[{time:d[d.length-1].time,value:gp[gp.length-1].hi}];
          if(!ind.hide) gp.forEach(function(g){
            addPriceLine(g.hi, g.dir>0?"#26c6da":"#ff6d00", g.dir>0?"GAP↑":"GAP↓");
            addPriceLine(g.lo, g.dir>0?"#26c6da":"#ff6d00", "");
          });
        }
        if(ind.k==="pvwap"){
          var yv=periodVwap(d,"year"), mv=periodVwap(d,"month"), wv=periodVwap(d,"week");
          overlayMap[ind.id]=yv;
          if(!ind.hide){
            addLine(yv, "#f0b429", 2, {last:true, title:"YTD VWAP"});
            addLine(mv, "#ab47bc", 1.5, {last:true, title:"M VWAP"});
            addLine(wv, "#26c6da", 1, {last:true, title:"W VWAP"});
          }
        }
        if(ind.k==="athln"){
          var ath=runningAth(d);
          overlayMap[ind.id]=ath;
          if(!ind.hide && ath.length){
            addLine(ath, "#f0b429", 1, {last:true, title:"ATH"});
            addPriceLine(ath[ath.length-1].value, "#f0b429", "ATH");
            var av=avwapFromAth(d);
            if(av.length) addLine(av, "#ab47bc", 1.5, {last:true, title:"AVWAP ATH"});
          }
        }
        if(ind.k==="htfma"){
          var hm=htfSma(d);
          overlayMap[ind.id]=hm.s10;
          if(!ind.hide){
            addLine(hm.s10, "#089981", ind.w||2, {last:true, title:"W SMA 10"});
            addLine(hm.s40, "#f23645", ind.w||2, {last:true, title:"W SMA 40"});
            try{
              var m40={}, closeAt={}, iH, dots=[], prevSide=0, near=false, a, b, side, gap, px;
              (hm.s40||[]).forEach(function(p){ m40[p.time]=p.value; });
              d.forEach(function(bar){ closeAt[bar.time]=bar.close; });
              for(iH=0;iH<(hm.s10||[]).length;iH++){
                a=hm.s10[iH]; b=m40[a.time];
                if(b==null||!isFinite(a.value)||!isFinite(b)) continue;
                px=closeAt[a.time];
                if(!(px>0)) px=Math.abs(a.value)||1;
                side=a.value>=b?1:-1;
                gap=Math.abs(a.value-b)/px;
                var mark=false;
                if(prevSide&&side!==prevSide) mark=true;
                if(gap<=0.0025){ if(!near) mark=true; near=true; } else near=false;
                if(mark) dots.push({time:a.time, value:(a.value+b)/2});
                prevSide=side;
              }
              if(dots.length){
                var ds=chart.addLineSeries({color:"#f0b429", lineWidth:1, lineVisible:false, pointMarkersVisible:true, pointMarkersRadius:5, lastValueVisible:false, priceLineVisible:false, crosshairMarkerVisible:false, title:"W converge"});
                ds.setData(dots); series.push(ds);
              }
            }catch(eHm){}
          }
        }
        if(ind.k==="svwaps"){
          var sw=swingVwap(d);
          overlayMap[ind.id]=sw.fromL.length?sw.fromL:sw.fromH;
          if(!ind.hide){
            if(sw.fromH.length) addLine(sw.fromH, "#f23645", 1.5, {last:true, title:"AVWAP High"});
            if(sw.fromL.length) addLine(sw.fromL, "#089981", 1.5, {last:true, title:"AVWAP Low"});
          }
        }
        if(ind.k==="lrch" && window.jhInst){
          var lc=window.jhInst.linregChannel(d, ind.p||100, 2);
          overlayMap[ind.id]=lc.m;
          if(!ind.hide){
            addLine(lc.m, ind.c||"#3949ab", 2, {last:true, title:"LinReg"});
            addLine(lc.up, "#26c6da", 1, {title:"+2σ"});
            addLine(lc.dn, "#26c6da", 1, {title:"-2σ"});
          }
        }
        if(ind.k==="adr" && window.jhInst){
          var ad=window.jhInst.adr20(d, ind.p||20);
          lastAdr=ad;
          if(ad) overlayMap[ind.id]=[{time:d[d.length-1].time,value:ad.hi}];
          if(ad && !ind.hide){
            addPriceLine(ad.hi, "#089981", "ADR H");
            addPriceLine(ad.lo, "#f23645", "ADR L");
            addPriceLine(ad.open, "#787b86", "OPEN");
          }
        }
        if(ind.k==="eavwap" && window.jhInst){
          var et=window.jhInst.lastEarnTime(d, calCache, active, snapDate);
          var ev=et!=null?window.jhInst.avwapFrom(d, et):[];
          overlayMap[ind.id]=ev;
          if(!ind.hide && ev.length) addLine(ev, "#ab47bc", 2, {last:true, title:"AVWAP EPS"});
        }
        if((ind.k==="or"||ind.k==="ib"||ind.k==="onhl") && lastOrLv && lastOrLv.ready && !ind.hide){
          var lv=lastOrLv;
          if(ind.k==="or"){
            if(lv.or15){ addPriceLine(lv.or15.hi, "#2962ff", "OR15 H"); addPriceLine(lv.or15.lo, "#2962ff", "OR15 L"); }
            if(lv.or30){ addPriceLine(lv.or30.hi, "#42a5f5", "OR30 H"); addPriceLine(lv.or30.lo, "#42a5f5", "OR30 L"); }
          }
          if(ind.k==="ib" && lv.ib){ addPriceLine(lv.ib.hi, "#7e57c2", "IBH"); addPriceLine(lv.ib.lo, "#7e57c2", "IBL"); }
          if(ind.k==="onhl" && lv.overnight){ addPriceLine(lv.overnight.hi, "#ff6d00", "ONH"); addPriceLine(lv.overnight.lo, "#ff6d00", "ONL"); }
        }
      });
      for(var ci=0;ci<compare.length;ci++){
        try{
          if(chartId(compare[ci])===chartId(active) || bare(compare[ci])===bare(active)) continue;
          var cb=await klines(compare[ci], tf, true);
              if(!current())return;
          if(!cb || cb.length<2) continue;
          var col=COLORS[(ci+1)%COLORS.length];
          var ls=chart.addLineSeries({
            color:col, lineWidth:1.5, lastValueVisible:true, priceLineVisible:false,
            title:displayTicker(compare[ci]), crosshairMarkerVisible:true, crosshairMarkerRadius:3
          });
          ls.setData(cb.map(function(b){ return {time:b.time, value:b.close}; }));
          series.push(ls);
        }catch(e){}
        if(!current())return;
      }
      /* H/L + VP after visible range: refreshHiLoVP */
      alerts.forEach(function(a){ if(!a.fired && a.sym===active) addPriceLine(a.price, "#ab47bc", "AL"); });
      var pos=paper.positions[active]; if(pos && pos.qty) addPriceLine(pos.avg, ACC, "AVG "+fmt(pos.avg));
      if(lastTest && lastTest.trades){ lastTest.trades.slice(-8).forEach(function(t){ addPriceLine(t.px, t.side==="buy"?UP:DN, t.side==="buy"?"B":"S"); }); }
    } else {
      var pct= mode==="vsspy" ? await vsSpy(d,current) : computeChange(d, mode);
      if(!current())return;
      /* 2026-12-11: change modes (YoY, change from a year ago, % change, change, YTD, from high/low, vs SPX) honour the chart type.
         Before, every type drew the same columns. Candles and bars move each bar's open, high and low by the same base as its close
         (the bar's own comparison point), so a candle shows how far the change ran inside the period. Nothing is filled where no base exists. */
      var h=typeof paintChangeSeries==="function"?paintChangeSeries(d, pct||[]):null;
      if(!h){ h=chart.addHistogramSeries({ priceFormat:{type:"custom",formatter:rightPriceFormatter,minMove:0.0001} }); h.setData((pct||[]).map(function(p){ return {time:p.time,value:p.value,color:p.value>=0?UP:DN}; })); }
      series.push(h); mainSeries=h;
      if(typeof paintChangeExtras==="function") paintChangeExtras(d, h, volShow, pct);
      /* 2026-12-11: compare symbols follow the change mode too (Khalid: percent and yearly percent change on every chart). Each one is
         changed against its own base, the same way as the main series. Absolute-change modes leave them out: a dollar change of two
         different prices on one axis says nothing. */
      if(mode!=="chg"&&mode!=="yoyd"&&!(typeof REVM!=="undefined"&&REVM[mode])&&!(function(){var fq=typeof fredDef==="function"?fredDef(mode):null;return fq&&!fq.pct&&!fq.compare;})()){
        for(var cj=0;cj<compare.length;cj++){
          try{
            if(chartId(compare[cj])===chartId(active) || bare(compare[cj])===bare(active)) continue;
            var cbx=await klines(compare[cj], tf, true);
            if(!current())return;
            if(!cbx || cbx.length<2) continue;
            var cpx=mode==="vsspy" ? await vsSpy(cbx,current) : computeChange(cbx, mode);
            if(!current())return;
            if(!cpx || !cpx.length) continue;
            var lsx=chart.addLineSeries({
              color:COLORS[(cj+1)%COLORS.length], lineWidth:1.5, lastValueVisible:true, priceLineVisible:false,
              title:displayTicker(compare[cj]), crosshairMarkerVisible:true, crosshairMarkerRadius:3,
              priceFormat:{type:"custom",formatter:rightPriceFormatter,minMove:0.0001}
            });
            lsx.setData(cpx.filter(function(q){ return q&&isFinite(q.value); }).map(function(q){ return {time:q.time, value:q.value}; }));
            series.push(lsx);
          }catch(e){}
          if(!current())return;
        }
      }
    }
    if(!current()) return;
    if(preserveView && saved && saved.from!=null && saved.to!=null && saved.to>saved.from+1){
      try{ chart.timeScale().setVisibleLogicalRange(saved); }catch(e){ try{ chart.timeScale().fitContent(); }catch(e2){} }
    } else {
      try{ applyView(); }catch(e){ try{ chart.timeScale().fitContent(); }catch(e2){} }
    }
    try{ requestAnimationFrame(function(){ if(current()){ refreshHiLoVP(); try{ barReadout(null); }catch(eBr){} } }); }catch(eR){}
    try{
      /* 2026-11-23: while the benchmark is still downloading, the panes and the legend are drawn at once, so an eye or a cross answers
         without waiting for it; they are drawn again when it lands. Where there is no timer (a bare test context) it waits as before. */
      var benchWait=loadBench(paintTf,current), benchTick={}, bench=benchTick, benchTimer=typeof setTimeout==="function";
      if(benchTimer) bench=await Promise.race([benchWait, new Promise(function(done){ setTimeout(function(){ done(benchTick); }, 0); })]);
      if(bench===benchTick){
        if(!current()){ Promise.resolve(benchWait).catch(function(){}); return; }
        if(benchTimer){ try{ paintOsc(d); drawSVG(); paintPat(); renderLegend(); }catch(eEarly){} }
        bench=await benchWait;
      }
      if(!current())return;
      spyBars=bench;
      if(window.jhInst && lastSpxDaily && lastSpxDaily.length>=50){
        var dailyName=window.jhInst.dailyFrom?window.jhInst.dailyFrom(d):d;
        lastVsSpx=window.jhInst.vsSpxPack(dailyName, lastSpxDaily);
      } else if(window.jhInst && spyBars && spyBars.length>=20){
        lastVsSpx=window.jhInst.vsSpxPack(d, spyBars);
      }
      try{ window.lastVsSpx=lastVsSpx; window.lastBenchName=lastBenchName; }catch(eW){}
    }catch(e){}
    if(!current())return;
    try{ ensureVolMark(); }catch(eVm){}
    paintOsc(d);
    drawSVG();
    paintPat();
    quoteUI(d);
    renderDetail();
    checkAlerts(active, d[d.length-1].close);
    countdown(d[d.length-1]);
    renderLegend();
    syncLivePill();
    renderTech(d);
    if (!preserveView) {
      renderOver(d);
      renderSeason(d);
      renderFin();
    }
    paintMini(d);
    writeState();
    if(typeof keepView==="function") keepView();
    if(window.jhTvChips) window.jhTvChips(compare, COLORS);
    try{ window.compare=compare; window.jhActive=active; window.tf=tf; }catch(e){}
    var st=document.getElementById("stat");
    var stVol=d.length?reportedVolume(d[d.length-1].volume):null;
    var cd=document.getElementById("cd"); if(cd) cd.textContent="v12.41"; if(st) st.textContent="v12.41 · "+d.length+" bars · Vol "+fmtVol(stVol)+" · "+tape.prints.length+" prints · "+lastSource;
    var rngB=document.getElementById("rngbar"), allB=rngB&&rngB.querySelector?rngB.querySelector("[data-view=all]"):null; if(allB) allB.title=allTitle();
  }
  function closeLocationVolume(bar){
    if(!bar||reportedVolume(bar.volume)===null)return null;
    var high=bar.high,low=bar.low,close=bar.close;
    if(typeof high!=="number"||typeof low!=="number"||typeof close!=="number"||!Number.isFinite(high)||!Number.isFinite(low)||!Number.isFinite(close)||high<=low||close<low||close>high)return null;
    var range=high-low,fromLow=close-low,fromHigh=high-close;
    if(!Number.isFinite(range)||!Number.isFinite(fromLow)||!Number.isFinite(fromHigh))return null;
    var ratio=fromLow/range;
    if(!Number.isFinite(ratio)||fromLow>0&&ratio===0)return null;
    var factor=ratio*2-1;
    if(factor===0&&fromLow!==fromHigh)return null;
    var value=factor*bar.volume;
    if(!Number.isFinite(value)||factor!==0&&bar.volume>0&&value===0)return null;
    return value===0?0:value;
  }
  function fmtSignedVol(value){
    if(typeof value!=="number"||!Number.isFinite(value))return "Unavailable";
    if(value===0)return "0";
    return (value<0?"-":"+")+fmtVol(Math.abs(value));
  }
  function quoteUI(d){
    if(observationId(active)){["quote","detail"].forEach(function(id){var el=document.getElementById(id);if(el)el.textContent=observationText(d);});return;}
    var last=d[d.length-1], prev=d[d.length-2]||last;
    var volTime=typeof last.time==="number"&&Number.isFinite(last.time)?new Date(last.time*1000):null;
    var volAsOf=volTime&&Number.isFinite(volTime.getTime())?volTime.toISOString().replace(".000Z","Z"):"time unavailable";
    var chg=prev.close?(last.close-prev.close)/prev.close:0, up=chg>=0, dlt=last.close-prev.close;
    var intra=/^(1m|3m|5m|15m|30m|45m|1h|2h|4h|6h|8h|12h)$/.test(tf);
    var vwapPts=intra?periodVwap(d,"day"):periodVwap(d,"year");
    var vw=vwapPts.length?vwapPts[vwapPts.length-1].value:null;
    var vwLab=intra?"VWAP":"YTD VWAP";
    var tw=twap(d), twv=tw.length?tw[tw.length-1].value:null;
    var rvol=rvolAt(d,d.length-1,20);
    var deltaEst=closeLocationVolume(last);
    var vsPx=vw? (last.close-vw)/vw : null;
    var heat=rvol===null?"":rvol>=2?"HOT":rvol>=1.4?"elevated":rvol>=0.8?"normal":"thin";
    var stance=vw==null?"—": last.close>vw?"above "+vwLab: last.close<vw?"below "+vwLab:"at "+vwLab;
    var loc=lastVP.poc==null?"—": last.close>lastVP.vah?"above value": last.close<lastVP.val?"below value":"in value";
    var dltTape=tape.delta;
    if(window.jhInst && !lastAdr) lastAdr=window.jhInst.adr20(d, 20);
    var adrBit="";
    if(lastAdr && lastAdr.adr){
      adrBit=" <span title='Average daily range 20'>ADR "+fmt(lastAdr.adr)+" · used "+lastAdr.used.toFixed(0)+"%</span>";
    }
    if(lastOrLv && lastOrLv.or15){
      adrBit+=" <span title='Opening range 15'>OR15 "+(last.close>=lastOrLv.or15.hi?"above": last.close<=lastOrLv.or15.lo?"below":"inside")+"</span>";
    }
    var vsBit="";
    if(lastVsSpx && lastVsSpx.n>=2 && lastVsSpx.last){
      var L=lastVsSpx.last;
      var yr=lastVsSpx.from?(window.jhInst&&window.jhInst.nyClock?window.jhInst.nyClock(lastVsSpx.from).y:new Date(lastVsSpx.from*1000).getUTCFullYear()):"";
      vsBit=" <span title='Price relative vs S&P 500 cash (GSPC). NY session join, no interpolation. RS rebased 100 at first overlap. Not SPY (1993).'>vs SPX 1d "+fmtXs(L.d1)+" · YTD "+fmtXs(L.ytd)+" · 1y "+fmtXs(L.y)+" · all "+fmtXs(L.all)+(yr?" · "+yr:"")+"</span>";
    }
    document.getElementById("quote").innerHTML="<b class=tick id=qtick title='Search symbol'>▾ "+escHtml(active)+"</b> <span class=last>"+fmt(last.close)+"</span> <span class="+(up?"up":"dn")+">"+(up?"+":"")+fmt(dlt)+" ("+(chg*100).toFixed(2)+"%)</span> <span>"+escHtml(tf)+" · "+escHtml(mode)+"</span> <span>O "+fmt(last.open)+" H<span class=up> "+fmt(last.high)+"</span> L<span class=dn> "+fmt(last.low)+"</span> C<span class="+(up?"up":"dn")+"> "+fmt(last.close)+"</span></span> <span title='Latest chart bar; reported volume units and source completeness remain unverified.'>Vol "+fmtVol(reportedVolume(last.volume))+" · "+escHtml(volAsOf)+"</span> <span title='Latest reported volume divided by the mean of exactly the preceding 20 chart bars. Reported units and cross-source comparability remain unverified; no older-bar substitution.'>RVOL "+(rvol!==null?(rvol>0&&rvol<0.01?"&lt;0.01":rvol.toFixed(2))+"x":"Unavailable")+" "+heat+"</span> <span>"+vwLab+" "+(vw?fmt(vw):"—")+" <span class="+(vsPx===null?"":vsPx>=0?"up":"dn")+">"+(vsPx===null?"Unavailable":(vsPx>=0?"+":"")+(vsPx*100).toFixed(2)+"%")+"</span></span> <span title='Close-location multiplier times reported bar volume: (2*(close-low)/(high-low)-1)*volume. An OHLC estimate, not measured buyer-versus-seller flow. Zero-range bars and invalid inputs are unavailable; source units remain unverified.'>CLV × Vol "+fmtSignedVol(deltaEst)+"</span>"+(tape.prints.length?" <span title='print tape delta'>QR Δ <span class="+(dltTape>=0?"up":"dn")+">"+fmtSignedVol(dltTape)+"</span></span>":"")+" <span style=color:var(--acc)>"+stance+" · "+loc+"</span>"+adrBit+vsBit+" <button type=button id=qfin>Financials</button> <button type=button id=qnote>Notes</button> <button type=button id=qqr>QR</button>";
    var qt=document.getElementById("qtick"); if(qt) qt.onclick=function(){ openSymSearch(active); };
    var qf=document.getElementById("qfin"); if(qf) qf.onclick=function(){ goSymbol(active,"fin"); };
    var qn=document.getElementById("qnote"); if(qn) qn.onclick=function(){ goSymbol(active,"notes"); };
    var qq=document.getElementById("qqr"); if(qq) qq.onclick=function(){ wsub="watch"; wtab="qr"; renderWtabs(); renderQR(); loadTape(true); };
    var dayHi=last.high, dayLo=last.low;
    var t52=last.time-365*86400, yhi=-1e99, ylo=1e99, i3;
    for(i3=0;i3<d.length;i3++){ if(d[i3].time<t52) continue; if(d[i3].high>yhi) yhi=d[i3].high; if(d[i3].low<ylo) ylo=d[i3].low; }
    if(!isFinite(yhi) || yhi<-1e90){ yhi=Math.max.apply(null,d.map(function(b){return b.high;})); ylo=Math.min.apply(null,d.map(function(b){return b.low;})); }
    var dp=Math.min(100,Math.max(0,(last.close-dayLo)/(dayHi-dayLo||1)*100));
    var yp=Math.min(100,Math.max(0,(last.close-ylo)/(yhi-ylo||1)*100));
    var atr14=atr(d,14), atrv=atr14.length?atr14[atr14.length-1].value:0;
    lastAtrPts=atr14; lastHudVwap=vwapPts;
    var vwapBias=vw&&twv? (vw>twv?"size at highs": vw<twv?"size at lows":"even"):"—";
    var vsCells="";
    if(lastVsSpx && lastVsSpx.last && lastVsSpx.n>=2){
      var LV=lastVsSpx.last;
      vsCells="<div class=cell><span>vs SPX 1d</span><span class='"+(LV.d1>=0?"up":"dn")+"'>"+fmtXs(LV.d1)+"</span></div>"+
        "<div class=cell><span>vs SPX YTD</span><span class='"+(LV.ytd>=0?"up":"dn")+"'>"+fmtXs(LV.ytd)+"</span></div>"+
        "<div class=cell><span>vs SPX 1y</span><span class='"+(LV.y>=0?"up":"dn")+"'>"+fmtXs(LV.y)+"</span></div>"+
        "<div class=cell><span>vs SPX all</span><span class='"+(LV.all>=0?"up":"dn")+"'>"+fmtXs(LV.all)+" · RS "+(LV.rs!=null?LV.rs.toFixed(1):"—")+"</span></div>"+
        "<div class=cell><span>β vs SPX 1y</span><span>"+(LV.beta!=null?LV.beta.toFixed(2):"—")+"</span></div>";
    }
    document.getElementById("detail").innerHTML="<div style=font-weight:600>"+escHtml(active)+"</div><div class=px>"+fmt(last.close)+"</div><div class="+(up?"up":"dn")+">"+(up?"+":"")+fmt(last.close-prev.close)+" "+(chg*100).toFixed(2)+"%</div><div class=cell><span>ATR 14</span><span>"+fmt(atrv)+(last.close? " · "+(100*atrv/last.close).toFixed(2)+"%":"")+"</span></div><div class=cell><span>RVOL 20</span><span>"+(rvol!==null?(rvol>0&&rvol<0.01?"&lt;0.01":rvol.toFixed(2))+"x "+heat:"Unavailable")+"</span></div><div class=cell><span>"+vwLab+"</span><span>"+(vw?fmt(vw)+" "+stance:"—")+"</span></div><div class=cell><span>VWAP vs TWAP</span><span>"+vwapBias+"</span></div>"+vsCells+"<div class=cell><span>POC</span><span>"+(lastVP.poc!=null?fmt(lastVP.poc):"—")+"</span></div><div class=cell><span>Value</span><span>"+loc+"</span></div><div class=cell><span title='Close-location multiplier times reported bar volume; an OHLC estimate, not measured trade flow.'>CLV × Vol</span><span class="+(deltaEst===null?"":deltaEst>=0?"up":"dn")+">"+fmtSignedVol(deltaEst)+"</span></div><div style='margin-top:8px;font-size:10px;color:var(--mut)'>DAY RANGE</div><div class=rg><i style=width:"+dp+"%></i><b style=left:"+dp+"%></b></div><div style=display:flex;justify-content:space-between;font-size:10px;font-family:IBM+Plex+Mono,monospace><span>"+fmt(dayLo)+"</span><span>"+fmt(dayHi)+"</span></div><div style='margin-top:8px;font-size:10px;color:var(--mut)'>52-WEEK RANGE</div><div class=rg><i style=width:"+yp+"%></i><b style=left:"+yp+"%></b></div><div style=display:flex;justify-content:space-between;font-size:10px;font-family:IBM+Plex+Mono,monospace><span>"+fmt(ylo)+"</span><span>"+fmt(yhi)+"</span></div>";
  }

  var studyVLines=[];
  var OSC_SR_KEY="jh-osc-sr";
  function oscSrMap(){
    try{ var m=JSON.parse(localStorage.getItem(OSC_SR_KEY)||"{}"); return m&&typeof m==="object"?m:{}; }catch(e){ return {}; }
  }
  function oscSrOn(id){ return !!oscSrMap()[id]; }
  function oscSrToggle(id){
    var m=oscSrMap(); m[id]=!m[id];
    try{ localStorage.setItem(OSC_SR_KEY, JSON.stringify(m)); }catch(e){}
    return !!m[id];
  }
  function pushStudyV(t, color){
    if(t==null||studyVLines.length>=16) return;
    var i;
    for(i=0;i<studyVLines.length;i++) if(studyVLines[i].time===t) return;
    studyVLines.push({time:t, color:color||"rgba(240,180,41,.85)"});
  }
  function collectPackV(pack, color){
    if(!pack||!pack.vtimes) return;
    pack.vtimes.forEach(function(t){ pushStudyV(t, color); });
  }
  function drawOscRails(c, bars, pts, o){
    if(!window.jhOscRails||!pts||pts.length<24) return;
    var i, mn=1e99, mx=-1e99, n=0;
    for(i=0;i<pts.length;i++){
      if(pts[i].value==null||!isFinite(pts[i].value)) continue;
      n++;
      if(pts[i].value<mn) mn=pts[i].value;
      if(pts[i].value>mx) mx=pts[i].value;
    }
    if(n<24) return;
    var span=mx-mn;
    var bounded=o.id==="rsi"||o.id==="mfi"||o.id==="stoch"||o.id==="stochrsi"||o.id==="htrsi"||o.id==="dem";
    var tol=o.id==="cci"?Math.max(12, span*0.06):(o.id==="willr"?4:(bounded?2.5:Math.max(span*0.045, 1e-6)));
    var pack=window.jhOscRails(pts, {tol:tol, minN:2});
    (pack.lines||[]).forEach(function(lv){
      var col=lv.kind==="sup"?"rgba(8,153,129,.95)":"rgba(242,54,69,.95)";
      var from=lv.t0||(bars[0]&&bars[0].time);
      try{
        var s=c.addLineSeries({color:col,lineWidth:1,lineStyle:2,lastValueVisible:true,priceLineVisible:false,title:(lv.kind==="sup"?"S x ":"R x ")+lv.n});
        s.setData((bars||[]).filter(function(b){ return from==null || b.time>=from; }).map(function(b){ return {time:b.time, value:lv.value}; }));
        oscSeries.push(s);
      }catch(e){}
      pushStudyV(lv.time, col);
    });
  }
  function ensureVolMark(){
    var pane=document.getElementById("chart");
    if(!pane) return;
    var box=document.getElementById("vol-tools");
    if(!box){
      box=document.createElement("div");
      box.id="vol-tools";
      box.style.cssText="position:absolute;left:calc(var(--jh-struct-w,8px) + var(--jh-desk-w,0px));bottom:var(--jh-struct-b,36px);z-index:8;display:none;gap:4px;align-items:center";
      box.innerHTML="<button type=button id=vol-vline title='Vertical line. Click the volume bars. The line is drawn on the price chart and every indicator.'>|</button><button type=button id=vol-sr title='Volume support and resistance. POC, value area, high-volume and low-volume nodes.'>S/R</button>";
      pane.appendChild(box);
      document.getElementById("vol-vline").onclick=function(ev){
        ev.preventDefault(); ev.stopPropagation();
        tool="vline";
        try{ renderRail(); }catch(e){}
        toast("Vertical line — click volume, an indicator, or the price chart");
        ensureVolMark();
      };
      document.getElementById("vol-sr").onclick=function(ev){
        ev.preventDefault(); ev.stopPropagation();
        var it=INDS.find(function(i){ return i.id==="hvn"; });
        if(!it) return;
        it.on=!it.on; it.hide=false;
        saveLay();
        toast(it.on?"Volume S/R on — POC, VAH, VAL, HVN, LVN":"Volume S/R off");
        if(lastBars.length) paint(lastBars);
      };
    }
    box.style.display=(volOn&&!volHide)?"flex":"none";
    var hv=INDS.some(function(i){ return i.id==="hvn"&&i.on&&!i.hide; });
    var b1=document.getElementById("vol-vline");
    var b2=document.getElementById("vol-sr");
    if(b1) b1.style.color=tool==="vline"?"#f0b429":"#d1d4dc";
    if(b2) b2.style.color=hv?"#f0b429":"#d1d4dc";
  }

  function paintOsc(d){
    try{ ensureChartUi(); }catch(eFs){}
    if(paneHeld){ paneLate=true; return; }
    studyVLines=[];
    collectPackV(lastSweepPack, "rgba(255,109,0,.8)");
    var wrap=document.getElementById("oscwrap");
    var on=OSC.filter(function(o){ return o.on && o.externalPane !== true; }).slice(0,6);
    oscCharts.forEach(function(c){ try{ c.remove(); }catch(e){} });
    oscCharts=[]; oscSeries=[];
    function oscPlaceMap(){
      try{ var m=JSON.parse(localStorage.getItem("jh-osc-place")||"{}"); return m&&typeof m==="object"?m:{}; }catch(e){ return {}; }
    }
    function oscPlace(id){ return oscPlaceMap()[id]==="chart"?"chart":"below"; }
    function oscPlaceSet(id, place){
      var m=oscPlaceMap(), n=0, k;
      if(place==="chart"){
        for(k in m) if(m[k]==="chart"&&k!==id) n++;
        if(n>=2){ toast("Two indicators already sit on the price chart"); return false; }
        m[id]="chart";
      } else delete m[id];
      try{ localStorage.setItem("jh-osc-place", JSON.stringify(m)); }catch(e){}
      return true;
    }
    function oscDockable(id){
      return {rsi:1,macd:1,stoch:1,atr:1,cci:1,willr:1,mfi:1,obv:1,mom:1,roc:1,adx:1,cmf:1,uo:1,cmo:1,rvol:1}[id]===1;
    }
    function mountDockedOsc(bars, list){
      var box=document.getElementById("jh-dock-inds");
      if(box&&box.parentNode) box.parentNode.removeChild(box);
      if(!chart||!list||!list.length) return;
      var volBand=lastVolShow?0.16:0.02;
      list.slice(0,2).forEach(function(o, slot){
        if(!oscDockable(o.id)) return;
        var band=0.15, bottom=volBand+slot*band, top=Math.max(0.08, 1-bottom-band), scaleId="dock"+slot;
        try{ chart.priceScale(scaleId).applyOptions({ scaleMargins:{top:top, bottom:bottom}, borderVisible:false, visible:false }); }catch(e){}
        function addD(pts, color, title, hist){
          if(!pts||!pts.length||o.hide) return;
          try{
            var s=hist
              ? chart.addHistogramSeries({priceScaleId:scaleId, lastValueVisible:false, priceLineVisible:false, title:title||o.n})
              : chart.addLineSeries({color:color||o.c||"#2962ff", lineWidth:o.w||1.5, priceScaleId:scaleId, lastValueVisible:o.id!=="rvol"||pts[pts.length-1].time===bars[bars.length-1].time, priceLineVisible:false, title:title||o.n, crosshairMarkerVisible:false});
            s.setData(pts); series.push(s);
          }catch(e){}
        }
        try{
          if(o.id==="rsi"){
            addD(rsi(bars, o.p||14), o.c||"#7e57c2", "RSI");
            addD(bars.map(function(b){return {time:b.time,value:70};}), "rgba(242,54,69,.45)", "OB");
            addD(bars.map(function(b){return {time:b.time,value:30};}), "rgba(8,153,129,.45)", "OS");
          } else if(o.id==="macd"){
            var m=macd(bars, o.p||12, o.p2||26, o.p3||9);
            addD(m.map(function(pt){return {time:pt.time,value:pt.hist,color:pt.hist>=0?"#089981":"#f23645"};}), null, "Hist", true);
            addD(m.map(function(pt){return {time:pt.time,value:pt.macd};}), o.c||"#2962ff", "MACD");
            addD(m.map(function(pt){return {time:pt.time,value:pt.signal};}), o.c2||"#ff6d00", "Signal");
          } else if(o.id==="stoch"){
            var sf=stochFull(bars, o.p||14, 3, 3);
            addD(sf.k, "#ab47bc", "%K");
            addD(sf.d, "#ff6d00", "%D");
          } else if(o.id==="atr") addD(atr(bars,o.p||14), "#6a6d78", "ATR");
          else if(o.id==="cci") addD(cci(bars,o.p||20), "#26c6da", "CCI");
          else if(o.id==="willr") addD(willr(bars,o.p||14), "#ef6c00", "W%R");
          else if(o.id==="mfi") addD(mfi(bars,o.p||14), "#00897b", "MFI");
          else if(o.id==="obv") addD(obv(bars), "#5c6bc0", "OBV");
          else if(o.id==="mom") addD(mom(bars,o.p||10), "#e91e63", "MOM");
          else if(o.id==="roc") addD(roc(bars,o.p||12), "#ff6d00", "ROC");
          else if(o.id==="adx") addD(adx(bars, o.p||14), "#2962ff", "ADX");
          else if(o.id==="cmf") addD(cmf(bars,o.p||20), "#43a047", "CMF");
          else if(o.id==="uo") addD(uo(bars), "#2962ff", "UO");
          else if(o.id==="cmo") addD(cmo(bars,o.p||14), "#ef6c00", "CMO");
          else if(o.id==="rvol"){
            var dockPoints=rvolSeries(bars,o.p||20)||[], dockRun=[];
            function flushDockRV(){if(dockRun.length)addD(dockRun,o.c||"#2962ff","RVOL");dockRun=[];}
            dockPoints.forEach(function(point){if(typeof point.value==="number"&&Number.isFinite(point.value))dockRun.push(point);else flushDockRV();});
            flushDockRV();
          }
        }catch(eD){}
      });
    }
    var below=[], docked=[];
    on.forEach(function(o){ if(oscPlace(o.id)==="chart"&&oscDockable(o.id)) docked.push(o); else below.push(o); });
    mountDockedOsc(d, docked);
    if(!below.length){ if(wrap){ wrap.className=""; wrap.innerHTML=""; } afterPanes(wrap); return; }
    wrap.className="on"; wrap.innerHTML="";
    var p=pal();
    below.forEach(function(o, idx){
      var sp=document.createElement("div"); sp.className="pane-split"; sp.dataset.bound="1"; wrap.appendChild(sp);
      var pane=document.createElement("div"); pane.className="osc"; pane.id="osc"+idx; pane.setAttribute("data-oid", o.id);
      if(!(o.h>=160)){
        var layH=loadJSON(LAY_KEY,null);
        var sxH=layH&&layH.osc&&layH.osc.filter(function(x){ return x.id===o.id; })[0];
        if(sxH&&sxH.h>=160) o.h=+sxH.h;
      }
      var paneCap=Math.max(520, Math.round((window.innerHeight||800)*0.72));
      var paneDef=o.id==="voldd"?320:240;
      var paneH=Math.max(180, Math.min(paneCap, (o.h>=160?o.h:paneDef)));
      pane.style.height=paneH+"px";
      var head=document.createElement("div"); head.className="osc-head";
      var srOn=oscSrOn(o.id);
      var favOnBtn=window.jhIndFavHas&&window.jhIndFavHas(o.id);
      head.innerHTML="<span class=osc-n>"+o.n+"</span><span class=osc-v></span><button type=button data-act=vline title='Vertical line. Click this pane or the price chart. Shift+click also drops one. The line is on every pane.'>│</button><button type=button data-act=sr class='"+(srOn?"on":"")+"' title='Support and resistance on this pane. The last touch is a vertical line on the price chart.'>S/R</button><button type=button data-act=fav class='"+(favOnBtn?"on":"")+"' title='Favorite this indicator'>★</button><button type=button data-act=shorter title='Make this pane shorter'>−</button><button type=button data-act=grow title='Make this pane taller. Each click grows it until the screen limit.'>Taller</button><span class=leg-ops>"+
        "<button type=button data-act=help title='What is this'>?</button>"+
        "<button type=button data-act=up title='Move this indicator onto the price chart'>↑</button>"+
        "<button type=button data-act=dn title='Move this indicator to the window below'>↓</button>"+
        "<button type=button data-act=eye title=Visibility>"+(o.hide?"○":"◉")+"</button>"+
        "<button type=button data-act=set title=Settings>⚙</button>"+
        "<button type=button data-act=x title=Remove>×</button></span>";
      pane.appendChild(head);
      var host=document.createElement("div"); host.className="osc-host"; pane.appendChild(host);
      wrap.appendChild(pane);
      head.title=(o.id==="voldd"?"Reported volume divided by the mean of the prior complete window. Ratios are not clipped. Source units, cross-source comparability and legacy pattern labels remain unverified. ":"")+"Drag this header or the bar above it downward, or press Taller, to make the pane bigger.";
      sp.title="Drag down to make this indicator taller";
      function fitOsc(){
        try{
          if(!c||!c.resize) return;
          var hw=host.clientWidth||pane.clientWidth||10;
          var hh=host.clientHeight||Math.max(40, pane.getBoundingClientRect().height-22);
          c.resize(Math.max(10, Math.round(hw)), Math.max(40, Math.round(hh)));
        }catch(e){}
      }
      function setPaneH(nh){
        nh=Math.max(160, Math.min(paneCap, Math.round(nh)));
        pane.style.height=nh+"px";
        pane.style.flex="none";
        o.h=nh;
        fitOsc();
        return nh;
      }
      function bindPaneResize(handle){
        handle.onmousedown=function(e){
          if(e.target.closest && e.target.closest("button")) return;
          e.preventDefault();
          var y0=e.clientY, h0=pane.getBoundingClientRect().height;
          function mv(ev){ setPaneH(h0+(ev.clientY-y0)); }
          function up(){
            document.removeEventListener("mousemove", mv);
            document.removeEventListener("mouseup", up);
            saveLay();
          }
          document.addEventListener("mousemove", mv);
          document.addEventListener("mouseup", up);
        };
      }
      bindPaneResize(sp);
      bindPaneResize(head);
      var shortBtn=head.querySelector("[data-act=shorter]");
      shortBtn.style.cssText="margin-left:auto;color:#d1d4dc;font-size:14px;font-weight:700;padding:0 6px";
      shortBtn.onclick=function(ev){
        ev.preventDefault(); ev.stopPropagation();
        var curS=pane.getBoundingClientRect().height||paneDef;
        setPaneH(curS-Math.max(40, curS*0.18));
        saveLay();
      };
      var growBtn=head.querySelector("[data-act=grow]");
      growBtn.style.cssText="margin-left:0;color:#d1d4dc;font-size:11px;font-weight:700;letter-spacing:.04em;padding:0 8px";
      growBtn.onclick=function(ev){
        ev.preventDefault(); ev.stopPropagation();
        var cur=pane.getBoundingClientRect().height||paneDef;
        var next=Math.round(cur+Math.max(48, cur*0.22));
        if(next>paneCap) next=paneCap;
        setPaneH(next);
        saveLay();
      };
      head.querySelector("[data-act=vline]").onclick=function(ev){
        ev.preventDefault(); ev.stopPropagation();
        tool="vline";
        try{ renderRail(); }catch(e){}
        toast("Vertical line — click this pane or the price chart");
      };
      head.querySelector("[data-act=sr]").onclick=function(ev){
        ev.preventDefault(); ev.stopPropagation();
        var onSr=oscSrToggle(o.id);
        toast(onSr?("S/R on "+o.n):("S/R off "+o.n));
        if(lastBars.length) paint(lastBars);
      };
      head.querySelector("[data-act=fav]").onclick=function(ev){
        ev.preventDefault(); ev.stopPropagation();
        if(window.jhIndFavToggle) window.jhIndFavToggle(o.id);
        toast((window.jhIndFavHas&&window.jhIndFavHas(o.id)?"Favorited ":"Removed ")+o.n);
        if(lastBars.length) paint(lastBars);
      };
      head.querySelector("[data-act=help]").onclick=function(){ if(window.jhInduxHelp) window.jhInduxHelp(o.id); };
      head.querySelector("[data-act=up]").onclick=function(ev){
        ev.preventDefault(); ev.stopPropagation();
        if(!oscDockable(o.id)){ toast(o.n+" stays in its own window"); return; }
        if(!oscPlaceSet(o.id,"chart")) return;
        toast(o.n+" on the price chart");
        if(lastBars.length) paint(lastBars);
      };
      head.querySelector("[data-act=dn]").onclick=function(ev){
        ev.preventDefault(); ev.stopPropagation();
        oscPlaceSet(o.id,"below");
        toast(o.n+" in the window below");
        if(lastBars.length) paint(lastBars);
      };
      head.querySelector("[data-act=eye]").onclick=function(){ o.hide=!o.hide; saveLay(); if(lastBars.length) paint(lastBars); };
      head.querySelector("[data-act=set]").onclick=function(){ if(window.jhInduxSet) window.jhInduxSet(o, true); };
      head.querySelector("[data-act=x]").onclick=function(){ o.on=false; saveLay(); if(lastBars.length) paint(lastBars); };
      var c=LW.createChart(host,{ autoSize:true, layout:{background:{type:"solid",color:p.bg},textColor:p.text,fontFamily:MONO,fontSize:10}, grid:{vertLines:{color:gridOn?p.grid:"transparent"},horzLines:{color:gridOn?(p.gridH||p.grid):"transparent"}}, timeScale:{ visible:idx===on.length-1, borderColor:p.border, ticksVisible:true }, rightPriceScale:{ borderColor:p.border, ticksVisible:true, entireTextOnly:true, minimumWidth:52 }, crosshair:xhairOpts(), handleScroll:false, handleScale:false });
      bindSync(c); oscCharts.push(c);
      var ownFrom=oscSeries.length;
      try{ var padS=c.addLineSeries({lastValueVisible:false,priceLineVisible:false,crosshairMarkerVisible:false}); padS.setData((d||[]).map(function(b){ return {time:b.time}; })); oscSeries.push(padS); }catch(ePad){}
      host.__jhChart=c;
      var vlSvg=document.createElementNS("http://www.w3.org/2000/svg","svg");
      vlSvg.setAttribute("class","osc-vlines");
      vlSvg.style.cssText="position:absolute;left:0;top:0;width:100%;height:100%;z-index:4;pointer-events:none;overflow:visible";
      host.appendChild(vlSvg);
      pane.addEventListener("click", function(ev){
        if(ev.target.closest && ev.target.closest("button")) return;
        if(tool!=="vline" && !ev.shiftKey) return;
        if(!host.contains(ev.target)) return;
        ev.preventDefault(); ev.stopPropagation();
        var rect=host.getBoundingClientRect();
        var t=null;
        try{ t=c.timeScale().coordinateToTime(ev.clientX-rect.left); }catch(e){}
        if(t==null) return;
        placeSyncedVLine(t);
      });
      var col=o.c||ACC, per=o.p, railPts=null, ds=fromSrc(d,o.src);
      function addO(fn, color){ railPts=fn||railPts; var s=c.addLineSeries({color:color||col,lineWidth:o.w||1,lastValueVisible:true,priceLineVisible:false,title:o.n,crosshairMarkerVisible:true,crosshairMarkerRadius:3}); s.setData(fn||[]); oscSeries.push(s); if(fn&&fn.length){ var lastv=fn[fn.length-1].value; var ve=head.querySelector(".osc-v"); if(ve&&lastv!=null) ve.textContent=(Math.abs(lastv)>=100?fmt(lastv):lastv.toFixed(2)); } }
      function bands(lo,hi){ try{ var s=c.addLineSeries({color:"rgba(242,54,69,.55)",lineWidth:1,lineStyle:2,lastValueVisible:true,priceLineVisible:false,title:"OB"}); s.setData((d||[]).map(function(b){return {time:b.time,value:hi};})); var s2=c.addLineSeries({color:"rgba(8,153,129,.55)",lineWidth:1,lineStyle:2,lastValueVisible:true,priceLineVisible:false,title:"OS"}); s2.setData((d||[]).map(function(b){return {time:b.time,value:lo};})); oscSeries.push(s,s2); }catch(e){} }
      /* a window's second lines (2027-01-01): its signal, its level, its words */
      function also(pts,color,title){ try{ var q=c.addLineSeries({color:color||"#ff6d00",lineWidth:1,lastValueVisible:!!title,priceLineVisible:false,title:title||"",crosshairMarkerVisible:false}); q.setData(pts||[]); oscSeries.push(q); }catch(e){} }
      function level(v,color){ try{ var q=c.addLineSeries({color:color||"rgba(120,123,134,.45)",lineWidth:1,lineStyle:2,lastValueVisible:false,priceLineVisible:false,crosshairMarkerVisible:false}); q.setData((d||[]).map(function(b){ return {time:b.time,value:v}; })); oscSeries.push(q); }catch(e){} }
      function say(t,why){ var q=head.querySelector(".osc-v"); if(q){ q.textContent=t; if(why) q.title=why; } }
      if(o.hide){ pane.dataset.hid="1"; pane.classList.add("osc-hid"); pane.style.height="auto"; pane.style.minHeight="0"; pane.style.flex="none"; host.style.cssText="position:absolute;left:0;top:100%;width:100%;height:160px;visibility:hidden;pointer-events:none"; }
      if(o.id==="rsi"){
        var rs=rsi(ds,per||14);
        addO(rs, col);
        bands(o.os!=null?o.os:30, o.ob!=null?o.ob:70);
        try{
          var mid=c.addLineSeries({color:"rgba(120,123,134,.4)",lineWidth:1,lineStyle:3,lastValueVisible:false,priceLineVisible:false});
          mid.setData((d||[]).map(function(b){return {time:b.time,value:50};}));
          oscSeries.push(mid);
        }catch(e){}
        if(rs.length){ var veR=head.querySelector(".osc-v"); var lastR=rs[rs.length-1].value; if(veR&&lastR!=null) veR.textContent=lastR.toFixed(1)+(lastR>=(o.ob||70)?" OB":lastR<=(o.os||30)?" OS":""); }
      }
      else if(o.id==="macd"){
        var m=macd(ds, o.p||12, o.p2||26, o.p3||9);
        var h=c.addHistogramSeries({ lastValueVisible:false, priceLineVisible:false, title:"Hist" });
        h.setData(m.map(function(p,ix){
          var prev=ix?m[ix-1].hist:p.hist;
          var pos=p.hist>=0;
          var rising=p.hist>=prev;
          var color=pos?(rising?"#089981":"#26a69a"):(rising?"#ef9a9a":"#f23645");
          return {time:p.time,value:p.hist,color:color};
        }));
        var z0=c.addLineSeries({color:"rgba(120,123,134,.45)",lineWidth:1,lastValueVisible:false,priceLineVisible:false});
        z0.setData(m.map(function(p){return {time:p.time,value:0};}));
        var l1=c.addLineSeries({color:o.c||ACC,lineWidth:o.w||1,lastValueVisible:true,priceLineVisible:false,title:"MACD"}); l1.setData(m.map(function(p){return {time:p.time,value:p.macd};}));
        var l2=c.addLineSeries({color:o.c2||"#ff6d00",lineWidth:o.w||1,lastValueVisible:true,priceLineVisible:false,title:"Signal"}); l2.setData(m.map(function(p){return {time:p.time,value:p.signal};}));
        oscSeries.push(h,z0,l1,l2);
        railPts=m.map(function(p){return {time:p.time,value:p.macd};});
        if(m.length){ var ve=head.querySelector(".osc-v"); var lastm=m[m.length-1]; if(ve) ve.textContent=fmt(lastm.macd)+" / "+fmt(lastm.signal); }
      }
      else if(o.id==="stoch"){
        var sf=stochFull(d, o.p||14, 3, 3);
        addO(sf.k, "#ab47bc");
        try{ var sD=c.addLineSeries({color:"#ff6d00",lineWidth:1,lastValueVisible:true,priceLineVisible:false,title:"%D"}); sD.setData(sf.d||[]); oscSeries.push(sD); }catch(e){}
        bands(o.os!=null?o.os:20, o.ob!=null?o.ob:80);
        if(sf.k.length){ var veS=head.querySelector(".osc-v"); var lastK=sf.k[sf.k.length-1].value; if(veS&&lastK!=null) veS.textContent=lastK.toFixed(1); }
      }
      else if(o.id==="stochrsi"){ var srK=stochRsi(ds,per); addO(srK, "#7e57c2"); also(sma(asClose(srK),3),"#ff6d00","%D"); bands(20,80); }
      else if(o.id==="atr") addO(atr(d,per||14), "#90a4ae");
      else if(o.id==="cci"){ addO(cci(d,per||20), "#26c6da"); bands(-100,100); }
      else if(o.id==="willr"){ addO(willr(d,per||14), "#ef6c00"); bands(-80,-20); }
      else if(o.id==="mfi"){ addO(mfi(d,per||14), "#00897b"); bands(o.os!=null?o.os:20, o.ob!=null?o.ob:80); }
      else if(o.id==="obv"){
        var obPoints=obv(d),obLast=obPoints.length?obPoints[obPoints.length-1].value:null;
        addO(obPoints,"#5c6bc0");
        var obKnown=typeof obLast==="number"&&Number.isFinite(obLast),obLabel=head.querySelector(".osc-v");
        if(obLabel&&!obKnown)obLabel.textContent="Unavailable";
        head.title="Zero anchor at the first retained bar; flat closes add no volume; an incomplete cumulative chain stays unavailable. Reported volume units and source completeness unverified.";
        if(oscSeries.length)oscSeries[oscSeries.length-1].applyOptions({lastValueVisible:obKnown,pointMarkersVisible:true,pointMarkersRadius:2});
      }
      else if(o.id==="ad") addO(adline(d), "#6d4c41");
      else if(o.id==="cmf"){ addO(cmf(d,per||20), "#43a047"); level(0); }
      else if(o.id==="adx"){
        var dm=dmi(d, o.p||14);
        try{
          var pdi=c.addLineSeries({color:"#089981",lineWidth:1.5,lastValueVisible:true,priceLineVisible:false,title:"+DI"}); pdi.setData(dm.map(function(p){return {time:p.time,value:p.pdi};}));
          var mdi=c.addLineSeries({color:"#f23645",lineWidth:1.5,lastValueVisible:true,priceLineVisible:false,title:"-DI"}); mdi.setData(dm.map(function(p){return {time:p.time,value:p.mdi};}));
          var adxL=c.addLineSeries({color:"#2962ff",lineWidth:2,lastValueVisible:true,priceLineVisible:false,title:"ADX"}); adxL.setData(dm.map(function(p){return {time:p.time,value:p.adx};}));
          oscSeries.push(pdi,mdi,adxL);
          var th=c.addLineSeries({color:"rgba(120,123,134,.4)",lineWidth:1,lineStyle:2,lastValueVisible:false,priceLineVisible:false});
          th.setData((d||[]).map(function(b){return {time:b.time,value:20};})); oscSeries.push(th);
        }catch(e){ addO(adx(d,14), "#3949ab"); }
        if(dm.length){ var veA=head.querySelector(".osc-v"); var lastA=dm[dm.length-1]; if(veA) veA.textContent="ADX "+lastA.adx.toFixed(1)+"  +DI "+lastA.pdi.toFixed(1)+"  −DI "+lastA.mdi.toFixed(1); }
      }
      else if(o.id==="ao"){ var a=ao(d); var h2=c.addHistogramSeries({}); h2.setData(a.map(function(p){return {time:p.time,value:p.value,color:p.value>=0?UP:DN};})); oscSeries.push(h2); }
      else if(o.id==="mom"){ addO(mom(ds,per||10), "#e91e63"); level(0); }
      else if(o.id==="roc"){ addO(roc(ds,per||12), "#ff6d00"); level(0); }
      else if(o.id==="aroon"){
        var ar=aroonFull(d, o.p||25);
        addO(ar.up, "#089981");
        try{ var arn=c.addLineSeries({color:"#f23645",lineWidth:1.5,lastValueVisible:true,priceLineVisible:false,title:"Aroon Down"}); arn.setData(ar.dn||[]); oscSeries.push(arn); }catch(e){}
        if(ar.up.length){ var veAr=head.querySelector(".osc-v"); var lastAr=ar.up[ar.up.length-1].value; if(veAr&&lastAr!=null) veAr.textContent=lastAr.toFixed(0); }
      }
      else if(o.id==="uo"){ addO(uo(d), "#2962ff"); bands(30,70); }
      else if(o.id==="trix"){ var tx9=trix(ds,per||15); addO(tx9, "#7e57c2"); also(ema(asClose(tx9),9),"#ff6d00","Signal"); level(0); }
      else if(o.id==="chaikin"){ addO(chaikin(d), "#8d6e63"); level(0); }
      else if(o.id==="force"){ addO(force(d,per||13), "#c62828"); level(0); }
      else if(o.id==="ppo"){ var pp9=ppo(ds); addO(pp9, "#26a69a"); also(ema(asClose(pp9),9),"#ff6d00","Signal"); level(0); }
      else if(o.id==="tsi"){ var ts9=tsi(ds); addO(ts9, "#9575cd"); also(ema(asClose(ts9),13),"#ff6d00","Signal"); level(0); }
      else if(o.id==="dpo"){ addO(dpo(ds,per||20), "#90a4ae"); level(0); }
      else if(o.id==="vortex"){
        var vf=vortexFull(d, o.p||14);
        addO(vf.p, "#089981");
        try{ var vfm=c.addLineSeries({color:"#f23645",lineWidth:1.5,lastValueVisible:true,priceLineVisible:false,title:"-VI"}); vfm.setData(vf.m||[]); oscSeries.push(vfm); }catch(e){}
      }
      else if(o.id==="eld"){
        var ef=elderFull(d, o.p||13);
        try{
          var hbE=c.addHistogramSeries({lastValueVisible:false,priceLineVisible:false,title:"Bull"});
          hbE.setData(ef.bull.map(function(p){ return {time:p.time,value:p.value,color:p.value>=0?UP:DN}; }));
          var br=c.addLineSeries({color:"#f23645",lineWidth:1.5,lastValueVisible:true,priceLineVisible:false,title:"Bear"}); br.setData(ef.bear||[]);
          oscSeries.push(hbE,br);
        }catch(e){ addO(elder(d,13), "#ef6c00"); }
        if(ef.bull.length){ var veE=head.querySelector(".osc-v"); var lastE=ef.bull[ef.bull.length-1].value; if(veE&&lastE!=null) veE.textContent=fmt(lastE); }
      }
      else if(o.id==="kst"){ var ks9=kst(ds); addO(ks9, "#5c6bc0"); also(sma(asClose(ks9),9),"#ff6d00","Signal"); level(0); }
      else if(o.id==="fisher"){ var fi9=fisher(d,per||10); addO(fi9, "#ab47bc"); also(fi9.slice(1).map(function(p,i){ return {time:p.time,value:fi9[i].value}; }),"#ff6d00","Trigger"); level(0); }
      else if(o.id==="rvi"){ var rv9=rvi(d,per||10); addO(rv9, "#26c6da"); also(swmaOf(rv9),"#ff6d00","Signal"); level(0); }
      else if(o.id==="cmo"){ addO(cmo(ds,per||14), "#ef6c00"); bands(-50,50); }
      else if(o.id==="mass"){ addO(massIndex(d,per||25), "#a1887f"); level(27,"rgba(242,54,69,.55)"); level(26.5,"rgba(240,180,41,.55)"); }
      else if(o.id==="copp"){ addO(coppock(ds), "#42a5f5"); level(0); }
      else if(o.id==="cvd"){ var cd=cvd(d); var h3=c.addHistogramSeries({}); h3.setData(cd.map(function(p,i){ var prev=i?cd[i-1].value:0; var step=p.value-prev; return {time:p.time,value:p.value,color:step>=0?UP:DN}; })); oscSeries.push(h3); }
else if(o.id==="rvol"){
        var rvN=o.p||20;
        var rvPoints=rvolSeries(d,rvN),rvLast=rvPoints.length?rvPoints[rvPoints.length-1].value:null;
        var rvKnown=typeof rvLast==="number"&&Number.isFinite(rvLast),rvLabel=head.querySelector(".osc-v");
        if(rvLabel)rvLabel.textContent=rvKnown?rvLast.toFixed(2)+"x":"Unavailable";
        head.title="Current reported volume / mean of exactly the preceding "+rvN+" chart bars; source volume units and defaults unverified";
        var rvRuns=[],rvRun=[];
        rvPoints.forEach(function(point){if(point.value===undefined){if(rvRun.length)rvRuns.push(rvRun);rvRun=[];}else rvRun.push(point);});
        if(rvRun.length)rvRuns.push(rvRun);
        rvRuns.forEach(function(run){var current=rvKnown&&run[run.length-1].time===rvPoints[rvPoints.length-1].time;var line=c.addLineSeries({color:o.c||"#2962ff",lineWidth:o.w||1,lastValueVisible:current,priceLineVisible:false,title:o.n,pointMarkersVisible:true,pointMarkersRadius:2,crosshairMarkerVisible:true,crosshairMarkerRadius:3});line.setData(run);oscSeries.push(line);});
        [1,2].forEach(function(level){var reference=c.addLineSeries({color:"rgba(120,123,134,.4)",lineWidth:1,lineStyle:2,lastValueVisible:false,priceLineVisible:false,title:level+"x prior mean"});reference.setData(rvPoints.map(function(point){return {time:point.time,value:level};}));oscSeries.push(reference);});
      }
      else if(o.id==="pspread"){
        var ps=priceSpread(d, o.p||20);
        var wideK=o.mult||1.5;
        var hbP=c.addHistogramSeries({lastValueVisible:false,priceLineVisible:false,title:"Spread %", priceFormat:{type:"custom", minMove:0.01, formatter:function(v){ return (v==null?"":Number(v).toFixed(2)+"%"); }}});
        hbP.setData(ps.map(function(p){
          var tag="";
          if(p.avg!=null){
            if(p.value>=p.avg*wideK) tag="WIDE";
            else if(p.value<=p.avg*0.6) tag="TIGHT";
          }
          p.tag=tag;
          var col=tag==="WIDE"?(o.c2||"#ff6d00"):tag==="TIGHT"?(o.c3||"#26c6da"):"#787b86";
          return {time:p.time, value:p.value, color:col};
        }));
        oscSeries.push(hbP);
        try{
          var psA=c.addLineSeries({color:o.c||"#2962ff", lineWidth:o.w||1, lastValueVisible:true, priceLineVisible:false, title:"Avg"});
          psA.setData(ps.filter(function(p){ return p.avg!=null; }).map(function(p){ return {time:p.time, value:p.avg}; }));
          oscSeries.push(psA);
        }catch(e){}
        if(ps.length){ var veP=head.querySelector(".osc-v"); var lastP=ps[ps.length-1]; if(veP) veP.textContent=lastP.value.toFixed(2)+"%"+(lastP.tag?" "+lastP.tag:""); }
      }
      else if(o.id==="relvol"){
        var rr=relVolRatio(d, spyBars, o.p||20);
        var rrS=(rr.ratio&&rr.ratio.length)?rr.ratio:rr.ownHv;
        addO(rrS, o.c||"#ff6d00");
        try{
          if(rr.ratio&&rr.ratio.length){
            var one=c.addLineSeries({color:"rgba(120,123,134,.55)",lineWidth:1,lineStyle:2,lastValueVisible:true,priceLineVisible:false,title:"1×"});
            one.setData(rr.ratio.map(function(p){ return {time:p.time, value:1}; }));
            oscSeries.push(one);
          }
        }catch(e){}
        if(rrS&&rrS.length){
          var veRv=head.querySelector(".osc-v");
          var lastRv=rrS[rrS.length-1];
          if(veRv){
            if(rr.ratio&&rr.ratio.length) veRv.textContent=lastRv.value.toFixed(2)+"× "+(rr.bench||"SPX")+" · HV "+(lastRv.own!=null?lastRv.own.toFixed(1):"—")+" / "+(lastRv.benchV!=null?lastRv.benchV.toFixed(1):"—");
            else veRv.textContent="HV "+lastRv.value.toFixed(1)+"% · no "+(rr.bench||"SPX")+" overlap";
          }
        }
      }
      else if(o.id==="voldd"){
        var vd=volDoD(d, o.p||50, o.mult>0?o.mult:2);
        var gate=o.mult>0?o.mult:2;
        var hbV=c.addHistogramSeries({lastValueVisible:vd.length>0&&vd[vd.length-1].value!=null,priceLineVisible:false,base:0,title:"× prior mean", priceFormat:{type:"custom", minMove:0.01, formatter:function(v){ var n=Number(v); return Number.isFinite(n)?n.toFixed(1)+"×":""; }}});
        hbV.setData(vd.map(function(p){
          if(p.value==null) return {time:p.time};
          var hot=p.value>=gate;
          var col=hot?(o.c2||"#2979ff"):(p.value>=1?"#eceff1":"rgba(120,130,140,.55)");
          if(p.tag==="CAPIT") col=o.c3||"#ff6d00";
          else if(p.tag==="STOP") col="#00e5ff";
          return {time:p.time, value:p.value, color:col};
        }));
        oscSeries.push(hbV);
        try{
          var oneV=c.addLineSeries({color:o.c||"#787b86",lineWidth:1,lineStyle:2,lastValueVisible:true,priceLineVisible:false,title:"1× own avg"});
          oneV.setData(vd.map(function(p){ return {time:p.time, value:1}; }));
          var outV=c.addLineSeries({color:o.c3||"#ff6d00",lineWidth:1,lineStyle:2,lastValueVisible:false,priceLineVisible:false,title:gate+"× outlier"});
          outV.setData(vd.map(function(p){ return {time:p.time, value:gate}; }));
          oscSeries.push(oneV, outV);
        }catch(e){}
        head.style.height="auto";head.style.minHeight="22px";head.style.flexWrap="wrap";head.style.paddingTop="4px";head.style.paddingBottom="4px";
        var veVd=head.querySelector(".osc-v");
        if(veVd){
          veVd.style.flexBasis="100%";veVd.style.order="2";veVd.style.overflowWrap="anywhere";
          var lastVd=vd.length?vd[vd.length-1]:null;
          if(!lastVd || lastVd.value==null) veVd.textContent="Unavailable";
          else {
            var rawTime=lastVd.time, date=typeof rawTime==="number"&&Number.isFinite(rawTime)?new Date(rawTime*1000):null;
            var asOf=date&&Number.isFinite(date.getTime())?date.toISOString().replace(".000Z","Z"):"time unavailable";
            var tagLab=lastVd.tag?" · legacy "+lastVd.tag:"";
            veVd.textContent=(lastVd.value>0&&lastVd.value<0.01?"<0.01":lastVd.value.toFixed(2))+"× · "+asOf+tagLab;
            veVd.style.color=lastVd.tag==="CAPIT"?(o.c3||"#ff6d00"):lastVd.tag==="STOP"?"#00e5ff":lastVd.tag==="OUT"?(o.c2||"#2979ff"):"";
          }
        }
      }
      else if(o.id==="bbw"){
        var bw=bbWidthSeries(d, o.p||20, o.mult||2);
        var bwa=bbWidthAvg(bw, o.p||20);
        var tightLine=bbTight(bw, 252), p15=tightLine.length?tightLine[tightLine.length-1].value:0;
        var hb=c.addHistogramSeries({ lastValueVisible:false, priceLineVisible:false });
        hb.setData(bw.map(function(p,i){
          var prev=i?bw[i-1].value:p.value;
          var tl=tightLine[i].value, tight=p.value<=tl;
          var tightening=p.value<tl*1.6 && p.value<prev;
          return {time:p.time,value:p.value,color:tight?"#089981":tightening?"#f0b429":"#787b86"};
        }));
        oscSeries.push(hb);
        try{
          var avgL=c.addLineSeries({color:"#2962ff",lineWidth:1,lastValueVisible:true,priceLineVisible:false,title:"BB avg width"});
          avgL.setData(bwa); oscSeries.push(avgL);
          var th=c.addLineSeries({color:"#089981",lineWidth:1,lineStyle:2,lastValueVisible:false,priceLineVisible:false});
          th.setData(tightLine);
          oscSeries.push(th);
        }catch(e){}
        if(bw.length){ var ve=head.querySelector(".osc-v"); var lastw=bw[bw.length-1].value; if(ve) ve.textContent=(lastw!=null?lastw.toFixed(2)+"%":"")+(lastw<=p15?" SQZ":""); }
      }
      else if(o.id==="bbsqz"){
        var sq=ttmSqueeze(d, o.p||20, o.mult||2, 1.5);
        var hb2=c.addHistogramSeries({ lastValueVisible:false, priceLineVisible:false, title:"Mom" });
        hb2.setData(sq.map(function(p,ix){
          var prev=ix?sq[ix-1].value:p.value;
          var pos=p.value>=0, rising=p.value>=prev;
          var color=pos?(rising?"#089981":"#26a69a"):(rising?"#ef9a9a":"#f23645");
          if(p.squeeze) color=pos?"#00695c":"#b71c1c";
          return {time:p.time,value:p.value,color:color};
        }));
        oscSeries.push(hb2);
        try{
          var z=c.addLineSeries({color:"rgba(120,123,134,.4)",lineWidth:1,lastValueVisible:false,priceLineVisible:false});
          z.setData(sq.map(function(p){ return {time:p.time,value:0}; }));
          var dots=sq.filter(function(p){ return p.squeeze; });
          z.setMarkers(dots.map(function(p){
            return {time:p.time, position:"inBar", color:"#ab47bc", shape:"circle", text:""};
          }));
          oscSeries.push(z);
        }catch(e){}
        if(sq.length){ var ve2=head.querySelector(".osc-v"); var lasts=sq[sq.length-1]; if(ve2) ve2.textContent=fmt(lasts.value)+(lasts.squeeze?" SQZ ON":" SQZ OFF"); }
      }
      else if(o.id==="bbp"){ addO(bbPctB(d, o.p||20, o.mult||2), "#2962ff"); bands(o.os!=null?o.os:20, o.ob!=null?o.ob:80); try{ var midB=c.addLineSeries({color:"rgba(120,123,134,.4)",lineWidth:1,lineStyle:3,lastValueVisible:false,priceLineVisible:false}); midB.setData((d||[]).map(function(b){return {time:b.time,value:50};})); oscSeries.push(midB); }catch(e){} }
      else if(o.id==="hv") addO(histVol(d, o.p||20), "#ff6d00");
      else if(o.id==="zscore"){ addO(zScore(ds, o.p||20), "#2962ff"); bands(-2,2); }
      else if(o.id==="beta") addO(betaVs(d, spyBars, o.p||60), "#7e57c2");
      else if(o.id==="rsline"){ addO(rsLine(d, spyBars), "#2962ff"); var rsS=oscSeries[oscSeries.length-1]; try{ var rs100=c.addLineSeries({color:"rgba(120,123,134,.4)",lineWidth:1,lineStyle:2,lastValueVisible:false,priceLineVisible:false,autoscaleInfoProvider:function(){ return null; }}); rs100.setData((d||[]).map(function(b){return {time:b.time,value:100};})); oscSeries.push(rs100); }catch(e){}
        try{ var rr=rsRollover(d, spyBars, o.p||63); if(rr.marks.length&&rsS&&rsS.setMarkers) rsS.setMarkers(rr.marks); var veR=head.querySelector(".osc-v");
          if(veR&&rr.priceGap!=null){ veR.textContent+=rr.now?" · ROLLOVER":""; veR.title="Price "+rr.priceGap.toFixed(1)+"% from its "+(o.p||63)+"-bar high; RS line "+rr.rsGap.toFixed(1)+"% from its peak"+(rr.now?" (RS rolled over while price holds near the high)":""); if(rr.now) veR.style.color="#f23645"; } }catch(eRr){} }
      else if(o.id==="rsl"){ /* RS Line (2026-12-16): market top warning from the broad market vs S&P 500, see rslBuild */
        var rslSp=/^(SPY|\^?GSPC|\^?SPX|SP500|\^?INX|VOO|IVV|SPLG|ES=F|ES1!)$/i.test(String(active||"")), rslM=(rslMkt&&rslMkt!=="pending")?rslMkt:null;
        if(!rslMkt) loadRslMkt();
        addO(rslSp?(rslM?rslLine(d, rslM):[]):rsLine(d, spyBars), "#00e5ff"); var rslS=oscSeries[oscSeries.length-1];
        try{ var rsl100=c.addLineSeries({color:"rgba(120,123,134,.4)",lineWidth:1,lineStyle:2,lastValueVisible:false,priceLineVisible:false,autoscaleInfoProvider:function(){ return null; }}); rsl100.setData((d||[]).map(function(b){return {time:b.time,value:100};})); oscSeries.push(rsl100); }catch(e){}
        try{ var veL=head.querySelector(".osc-v"), rslWho=rslSp?"Broad market (NYSE Composite, Dow Transports, KBW Banks, Russell 2000, S&P 400 midcap) vs S&P 500":String(active)+" vs S&P 500";
          if(!rslM){ if(veL) veL.title="RS Line: "+rslWho+". Loading the broad market for the market top warning."; }
          else{
            var rslMk=rslMarks(d, rslM); if(rslMk.length&&rslS&&rslS.setMarkers) rslS.setMarkers(rslMk);
            var rL=rslM.last, rp=function(x){ return x==null?"n/a":(x>=0?"+":"")+(x*100).toFixed(1)+"%"; };
            if(veL){
              if(rL){ /* Dec 16 21:18 UTC, Khalid: no "RS Line top" / "RS rolling" words on the indicator; colour only */ if(rL.red) veL.style.color="#ff1744"; else if(rL.amber) veL.style.color="#ffab00"; }
              veL.title="RS Line: "+rslWho+"."+(rL?" Market on "+rL.key+": S&P 500 "+rp(rL.near)+" from its 1-year high, 21-day change "+rp(rL.s21)+"; broad market vs S&P 500 over 63 days "+rp(rL.m63)+".":" Broad market data did not load, so there is no market warning.")
                +" Amber dot: RS rolling over with the S&P 500 within 3% of its high. Red arrow: TOP WARNING, RS rolling over while the S&P 500 goes sideways. Tested 1996-2026: amber came before 10 of 15 drops of 10% or more, red before 5 and within 7 days after 4 more; neither catches every top."
                +(rslM.missing&&rslM.missing.length?" Not loaded: "+rslM.missing.map(function(s){ return RSL_NAMES[s]||s; }).join(", ")+".":"");
            }
          } }catch(eRl){} }
      else if(o.id==="corrspy"){ addO(rollCorr(d, spyBars, o.p||60), "#26c6da"); bands(-0.5, 0.8); }
      else if(o.id==="volosc"){ var vo=volOsc(d, o.p||5, o.p2||20); var hvo=c.addHistogramSeries({lastValueVisible:true,priceLineVisible:false}); hvo.setData(vo.map(function(p){return {time:p.time,value:p.value,color:p.value>=0?UP:DN};})); oscSeries.push(hvo); if(vo.length){ var veV=head.querySelector(".osc-v"); var lastV=vo[vo.length-1].value; if(veV&&lastV!=null) veV.textContent=lastV.toFixed(1)+"%"; } }
      else if(o.id==="eom"){ addO(eom(d, o.p||14), "#26a69a"); level(0); }
      else if(o.id==="chv"){ addO(chaikinVol(d, o.p||10), "#8d6e63"); level(0); }
      else if(o.id==="ulcer") addO(ulcer(d, o.p||14), "#c62828");
      else if(o.id==="natr") addO(natr(d, o.p||14), "#6a6d78");
      else if(o.id==="ac"){ var acs=accel(d); var hac=c.addHistogramSeries({lastValueVisible:false,priceLineVisible:false}); hac.setData(acs.map(function(p,i){ var prev=i?acs[i-1].value:p.value; return {time:p.time,value:p.value,color:p.value>=0?(p.value>=prev?"#089981":"#26a69a"):(p.value>=prev?"#ef9a9a":"#f23645")}; })); oscSeries.push(hac); if(acs.length){ var veAc=head.querySelector(".osc-v"); var lastAc=acs[acs.length-1].value; if(veAc&&lastAc!=null) veAc.textContent=fmt(lastAc); } }
      else if(o.id==="erevs"){
        var rv=reversalScan(d), thrR=o.ob!=null?o.ob:3;
        if(rv){
          var hU=c.addHistogramSeries({lastValueVisible:false,priceLineVisible:false,title:"Bottoming",priceFormat:{type:"custom",minMove:1,formatter:function(v){return String(Math.round(Math.abs(v)));}}});
          hU.setData(rv.score.map(function(p){ return {time:p.time,value:p.bull,color:p.bull>=thrR?UP:"rgba(8,153,129,.38)"}; }));
          var hD=c.addHistogramSeries({lastValueVisible:false,priceLineVisible:false,title:"Topping",priceFormat:{type:"custom",minMove:1,formatter:function(v){return String(Math.round(Math.abs(v)));}}});
          hD.setData(rv.score.map(function(p){ return {time:p.time,value:-p.bear,color:p.bear>=thrR?DN:"rgba(242,54,69,.38)"}; }));
          oscSeries.push(hU,hD); railPts=rv.score.map(function(p){return {time:p.time,value:p.bull-p.bear};});
          bands(-thrR,thrR);
          var lr=rv.latest, veR=head.querySelector(".osc-v");
          if(veR&&lr) veR.textContent=lr.bull>=lr.bear?("Bottoming "+lr.bull+"/8"):("Topping "+lr.bear+"/8");
          try{ head.title=reversalSummary(rv); }catch(eT){}
        }
      }
      else if(o.id==="wvf"){
        var wv=vixFix(d, o.p||22);
        var hW=c.addHistogramSeries({lastValueVisible:true,priceLineVisible:false,title:"VIX Fix",priceFormat:{type:"price",precision:2,minMove:0.01}});
        hW.setData(wv.map(function(p){ return {time:p.time,value:p.value,color:p.hot?UP:"rgba(120,123,134,.45)"}; }));
        oscSeries.push(hW); railPts=wv.map(function(p){ return {time:p.time,value:p.value}; });
        var lw=wv[wv.length-1], veW=head.querySelector(".osc-v");
        if(veW&&lw) veW.textContent=lw.value.toFixed(2)+(lw.hot?" panic low zone":"");
      }
      else if(o.id==="velo"){
        /* Velocity pane (Khalid 2026-12-13): candle body against the average range, times relative volume, smoothed; the line is its 9-bar
           average. Bars above zero and growing = buyers speeding up; shrinking bars while price still rises = the push is fading. */
        var vlo=revMetric(d,"vel");
        var hV=c.addHistogramSeries({lastValueVisible:true,priceLineVisible:false,title:"Velocity",priceFormat:{type:"price",precision:2,minMove:0.01}});
        hV.setData(vlo.map(function(p){ return {time:p.time,value:p.value,color:p.color}; }));
        var sgV=revEma(vlo.map(function(p){ return p.value; }),9), lV=c.addLineSeries({color:o.c||"#ff9800",lineWidth:1.5,lastValueVisible:false,priceLineVisible:false});
        lV.setData(vlo.map(function(p,j){ return {time:p.time,value:sgV[j]}; }));
        try{ hV.createPriceLine({price:0,color:"rgba(128,128,128,.55)",lineWidth:1,lineStyle:2,axisLabelVisible:false}); }catch(eV0){}
        oscSeries.push(hV,lV); railPts=vlo.map(function(p){ return {time:p.time,value:p.value}; });
        var lv=vlo[vlo.length-1], pv2=vlo[vlo.length-2], veV=head.querySelector(".osc-v");
        if(veV&&lv) veV.textContent=lv.value.toFixed(2)+(pv2?(Math.abs(lv.value)>=Math.abs(pv2.value)?(lv.value>=0?" buyers speeding up":" sellers speeding up"):(lv.value>=0?" buying fading":" selling fading")):"");
      }
      else if(o.id==="tdrei"){ addO(tdRei(d, o.p||5), o.c||"#f0b429"); bands(o.os!=null?o.os:-40, o.ob!=null?o.ob:40); }
      else if(o.id==="mao"){ addO(maOsc(d, o.p||10, o.p2||30), o.c||"#2962ff"); level(0); }
      else if(o.id==="vhf") addO(vhf(d, o.p||28), o.c||"#26a69a");
      else if(o.id==="chop"){ addO(chopIdx(d, o.p||14), o.c||"#ab47bc"); bands(38.2, 61.8); }
      else if(o.id==="stdev") addO(stdevClose(d, o.p||20), o.c||"#ff6d00");
      else if(o.id==="bop"){ addO(bop(d,per), "#5c7cfa"); try{ var zB=c.addLineSeries({color:"rgba(120,123,134,.4)",lineWidth:1,lastValueVisible:false,priceLineVisible:false}); zB.setData((d||[]).map(function(b){return {time:b.time,value:0};})); oscSeries.push(zB); }catch(e){} }
      else if(o.id==="dem"){ addO(demarker(d, o.p||14), "#e91e63"); bands(o.os!=null?o.os:30, o.ob!=null?o.ob:70); }
      else if(o.id==="ddown"){
        var dd=drawdownPct(d);
        var hd=c.addHistogramSeries({lastValueVisible:true,priceLineVisible:false,title:"DD %"});
        hd.setData(dd.map(function(p){
          var a=Math.min(1, Math.abs(p.value)/25);
          return {time:p.time,value:p.value,color:"rgba(242,54,69,"+(0.35+0.55*a)+")"};
        }));
        oscSeries.push(hd);
        try{
          var zD=c.addLineSeries({color:"rgba(120,123,134,.4)",lineWidth:1,lastValueVisible:false,priceLineVisible:false});
          zD.setData(dd.map(function(p){ return {time:p.time,value:0}; })); oscSeries.push(zD);
        }catch(e){}
        if(dd.length){ var veD=head.querySelector(".osc-v"); var lastD=dd[dd.length-1].value; if(veD&&lastD!=null) veD.textContent=lastD.toFixed(2)+"% from ATH"; }
      }
      else if(o.id==="alpha"){
        var al=alphaVs(d, spyBars, o.p||60);
        addO(al, "#7e57c2");
        try{
          var a100=c.addLineSeries({color:"rgba(120,123,134,.4)",lineWidth:1,lineStyle:2,lastValueVisible:false,priceLineVisible:false});
          a100.setData((al.length?al:d).map(function(p){ return {time:p.time,value:100}; })); oscSeries.push(a100);
        }catch(e){}
        if(al.length){ var veAl=head.querySelector(".osc-v"); var lastAl=al[al.length-1].value; if(veAl&&lastAl!=null) veAl.textContent=lastAl.toFixed(2)+(lastAl>=100?" +α":" −α"); }
      }
      else if(o.id==="rngpos"){
        var rp=rangePos(d, o.p||252);
        addO(rp, "#2962ff");
        bands(o.os!=null?o.os:20, o.ob!=null?o.ob:80);
        if(rp.length){ var veRp=head.querySelector(".osc-v"); var lastRp=rp[rp.length-1].value; if(veRp&&lastRp!=null) veRp.textContent=lastRp.toFixed(1)+"% of range"; }
      }
      else if(o.id==="htrsi"){
        var wr=htfRsi(d, o.p||14);
        addO(wr, "#2962ff");
        bands(o.os!=null?o.os:30, o.ob!=null?o.ob:70);
        try{
          var midW=c.addLineSeries({color:"rgba(120,123,134,.4)",lineWidth:1,lineStyle:3,lastValueVisible:false,priceLineVisible:false});
          midW.setData((d||[]).map(function(b){return {time:b.time,value:50};})); oscSeries.push(midW);
        }catch(e){}
        if(wr.length){ var veW=head.querySelector(".osc-v"); var lastW=wr[wr.length-1].value; if(veW&&lastW!=null) veW.textContent=lastW.toFixed(1)+(lastW>=(o.ob||70)?" OB":lastW<=(o.os||30)?" OS":""); }
      }
      else if(o.id==="etfflow"){
        var fl = (window.jhEtfFlowSeries && window.jhEtfFlowSeries(d)) || [];
        var hf=c.addHistogramSeries({lastValueVisible:true,priceLineVisible:false,title:"ETF flow $bn"});
        hf.setData(fl.map(function(p){
          return {time:p.time,value:p.value,color:p.value>=0?"rgba(8,153,129,.85)":"rgba(242,54,69,.85)"};
        }));
        oscSeries.push(hf);
        try{
          var zF=c.addLineSeries({color:"rgba(120,123,134,.35)",lineWidth:1,lastValueVisible:false,priceLineVisible:false});
          zF.setData((fl.length?fl:d).map(function(p){ return {time:p.time,value:0}; })); oscSeries.push(zF);
        }catch(eF){}
        if(fl.length){
          var veF=head.querySelector(".osc-v");
          var lastF=fl[fl.length-1];
          var raw=lastF&&lastF.raw;
          var nH=fl.length;
          var fromH=fl[0]&&fl[0].d;
          var lab = raw==null ? "no print" : ((raw>=0?"+":"")+(Math.abs(raw)>=1e9?(raw/1e9).toFixed(2)+"B":(raw/1e6).toFixed(0)+"M"));
          if(veF) veF.textContent = lab+" · "+nH.toLocaleString()+" sess"+(fromH?" · "+fromH:"");
        } else if(head.querySelector(".osc-v")) head.querySelector(".osc-v").textContent="money in and out of a fund: open an ETF such as SPY to see it";
      }
      else if(o.id==="tra"){
        var cs=divBook[bare(active)], trP=cashPaid(cs&&cs!=="pending"?cs:null).sort(function(a,b){ return a[0]-b[0]; }), trD=d;
        if(!cs) loadDivBook(bare(active)).then(function(){ if(lastBars.length) paintOsc(lastBars); });
        if(trP.length>=20&&trP[0][0]>d[0].time) trD=d.filter(function(b){ return b.time>=trP[0][0]-86400*5; });          /* only the last 20 are on file: both lines start with the oldest of them */
        var tr=totalReturn100(trD, trP), px1=totalReturn100(trD);
        addO(tr, o.c||"#f0b429"); if(trP.length) also(px1,"rgba(150,160,175,.8)","Price alone"); level(100);
        if(tr.length>1){ var trN=trP.filter(function(x){ return x[0]>trD[0].time; }), trY=(trD[trD.length-1].time-trD[0].time)/31557600, trA=function(a){ return trY>=1?(Math.pow(a[a.length-1].value/100,1/trY)*100-100).toFixed(1)+"% a year":(a[a.length-1].value-100).toFixed(1)+"%"; }, trS=new Date(trD[0].time*1000).toISOString().slice(0,7);
          say(cs==="pending"||!cs?"reading the dividends…":trN.length?trA(tr)+" with "+trN.length+" dividends, "+trA(px1)+" without · since "+trS:trA(px1)+", no dividends on file", trN.length?"Each dividend buys more of the same on its ex-day, before tax. Dividends on file from "+new Date(trP[0][0]*1000).toISOString().slice(0,10)+".":""); }
      }
      else if(o.id==="gseas"){
        var gs=gseasOsc(d), gl=gs.last;
        addO(gs.now, o.c||"#26c6da"); also(gs.avg,"#f0b429","Usual year"); level(0);
        if(gl) say("this year "+(gl.now>=0?"+":"")+gl.now.toFixed(1)+"%, usual by now "+(gl.avg>=0?"+":"")+gl.avg.toFixed(1)+"%"+(gl.left>3?", rest of the year "+(gl.rest>=0?"+":"")+gl.rest.toFixed(1)+"% on average, up in "+gl.up+" of "+gl.years:""), "Usual year = the average of the "+gl.years+" full years before, on the same trading day. A usual year is a picture of the past: tested on single names, a good season did not repeat well enough to trade on.");
        else say(dayBars(d)?"needs five full years of prices":"needs daily, weekly or monthly bars");
      }
      else if(o.id==="ratio"){
        var rt=(window.jhInst && window.jhInst.ratioVs(d, spyBars)) || [];
        addO(rt, o.c||"#2962ff");
        if(rt.length){ var veRt=head.querySelector(".osc-v"); var lastRt=rt[rt.length-1].value; if(veRt&&lastRt!=null) veRt.textContent=lastRt.toFixed(4); }
      }
      else if(o.id==="adrpct"){
        var ap=(window.jhInst && window.jhInst.adrUsedSeries(d, o.p||20)) || [];
        addO(ap, o.c||"#089981");
        bands(o.os!=null?o.os:50, o.ob!=null?o.ob:100);
        if(ap.length){ var veAp=head.querySelector(".osc-v"); var lastAp=ap[ap.length-1].value; if(veAp&&lastAp!=null) veAp.textContent=lastAp.toFixed(0)+"% of ADR"; }
      }
      else if(o.id==="vsspx"){
        var pack=null;
        if(window.jhInst && spyBars && spyBars.length>=20) pack=window.jhInst.vsSpxPack(d, spyBars);
        if((!pack||pack.n<2) && lastVsSpx) pack=lastVsSpx;
        if(pack && pack.rs && pack.rs.length){
          addO(pack.rs, "#2962ff");
          try{
            if(pack.sma50 && pack.sma50.length){ var rs50=c.addLineSeries({color:"#26c6da",lineWidth:1,lastValueVisible:true,priceLineVisible:false,title:"RS 50"}); rs50.setData(pack.sma50); oscSeries.push(rs50); }
            if(pack.sma200 && pack.sma200.length){ var rs200=c.addLineSeries({color:"#ff6d00",lineWidth:1.5,lastValueVisible:true,priceLineVisible:false,title:"RS 200"}); rs200.setData(pack.sma200); oscSeries.push(rs200); }
            var z100=c.addLineSeries({color:"rgba(120,123,134,.45)",lineWidth:1,lineStyle:2,lastValueVisible:false,priceLineVisible:false,title:"100"});
            z100.setData(pack.rs.map(function(p){ return {time:p.time,value:100}; })); oscSeries.push(z100);
          }catch(eVs){}
          var veVs=head.querySelector(".osc-v");
          var nmVs=head.querySelector(".osc-n");
          if(nmVs) nmVs.textContent=lastBenchName==="SPY"?"vs SPY (intraday)":"vs S&P 500";
          if(veVs && pack.last) veVs.textContent="RS "+pack.last.rs.toFixed(2)+"  1d "+fmtXs(pack.last.d1)+"  YTD "+fmtXs(pack.last.ytd)+"  1y "+fmtXs(pack.last.y)+"  all "+fmtXs(pack.last.all)+(pack.last.beta!=null?"  β"+pack.last.beta.toFixed(2):"")+"  n="+pack.n;
        } else {
          var veMiss=head.querySelector(".osc-v"); if(veMiss) veMiss.textContent="no overlap";
        }
      }
      else if(o.k==="six"){ /* 2026-12-18 core six, drawn by jh-chart-six.js */
        var SX=(typeof window!=="undefined")&&window.JHSix, veSx=head.querySelector(".osc-v");
        if(SX&&typeof SX.draw==="function"){ try{ var sxPts=SX.draw({c:c,d:d,o:o,head:head,out:oscSeries,sym:active,tf:tf}); if(sxPts&&sxPts.length) railPts=sxPts; }catch(eSix){ if(veSx) veSx.textContent="could not draw"; } }
        else if(veSx) veSx.textContent="loading…";
      }
      else if(o.k==="blead"){ /* 2026-12-18 beta vs leaders, drawn by jh-chart-betalead.js */
        var BL=(typeof window!=="undefined")&&window.JHBetaLead, veBl=head.querySelector(".osc-v");
        if(BL&&typeof BL.draw==="function"){ try{ var blPts=BL.draw({c:c,d:d,o:o,head:head,out:oscSeries,sym:active,tf:tf}); if(blPts&&blPts.length) railPts=blPts; }catch(eBl){ if(veBl) veBl.textContent="could not draw"; } }
        else if(veBl) veBl.textContent="loading…";
      }
      else if(o.k==="yoyf"){ /* 2026-12-18 YoY turn forecast, drawn by jh-chart-yoyturn.js */
        var YT=(typeof window!=="undefined")&&window.JHYoYTurn, veYt=head.querySelector(".osc-v");
        if(YT&&typeof YT.draw==="function"){ try{ var ytPts=YT.draw({c:c,d:d,o:o,head:head,out:oscSeries,sym:active,tf:tf}); if(ytPts&&ytPts.length) railPts=ytPts; }catch(eYt){ if(veYt) veYt.textContent="could not draw"; } }
        else if(veYt) veYt.textContent="loading…";
      }
      else if(o.k==="quant"){ /* 2026-12-19 quant tools, drawn by jh-chart-quant.js */
        var QT=(typeof window!=="undefined")&&window.JHQuant, veQt=head.querySelector(".osc-v");
        if(QT&&typeof QT.draw==="function"){ try{ var qtPts=QT.draw({c:c,d:d,o:o,head:head,out:oscSeries,sym:active,tf:tf}); if(qtPts&&qtPts.length) railPts=qtPts; }catch(eQt){ if(veQt) veQt.textContent="could not draw"; } }
        else if(veQt) veQt.textContent="loading…";
      }
      else if(o.k==="khal"){ /* 2026-12-28 indicators from Khalid's brain notes: jh-chart-khalid-ind.js puts them in the list and draws them */
        var KHi=(typeof window!=="undefined")&&window.JHKhalidInd, veKh=head.querySelector(".osc-v");
        if(KHi&&typeof KHi.draw==="function"){ try{ var khPts=KHi.draw({c:c,d:d,o:o,head:head,out:oscSeries,sym:active,tf:tf}); if(khPts&&khPts.length) railPts=khPts; }catch(eKh){ if(veKh) veKh.textContent="could not draw"; } }
      }
      else if(o.k==="brd"){ /* 2026-12-28 S&P 500 breadth panes, drawn by jh-chart-breadth.js (loaded the first time one is on) */
        var BRd=(typeof window!=="undefined")&&window.JHBreadth, veBr=head.querySelector(".osc-v");
        if(BRd&&typeof BRd.draw==="function"){ try{ var brPts=BRd.draw({c:c,d:d,o:o,head:head,out:oscSeries,sym:active,tf:tf}); if(brPts&&brPts.length) railPts=brPts; }catch(eBr){ if(veBr) veBr.textContent="could not draw"; } }
        else { if(veBr) veBr.textContent="loading…"; if(!window.__jhBrdLoading){ window.__jhBrdLoading=1; try{ var brs=document.createElement("script"); brs.src="/jh-chart-breadth.js?v=20261228"; brs.onload=function(){ try{ if(lastBars.length) paintOsc(lastBars); }catch(eBl){} }; brs.onerror=function(){ window.__jhBrdLoading=0; }; document.head.appendChild(brs); }catch(eBs){ window.__jhBrdLoading=0; } } }
      }
      else if(o.k==="spxb"){ /* 2026-12-30 the S&P 500 drop box, drawn by jh-chart-spx.js (which paints again once it is here) */
        var SPb=(typeof window!=="undefined")&&window.JHSpx, veSp=head.querySelector(".osc-v");
        if(SPb&&typeof SPb.draw==="function"){ try{ var spPts=SPb.draw({c:c,d:d,o:o,head:head,out:oscSeries,sym:active,tf:tf}); if(spPts&&spPts.length) railPts=spPts; }catch(eSp){ if(veSp) veSp.textContent="could not draw"; } }
        else if(veSp) veSp.textContent="loading…";
      }
      else if(o.k==="more"){ /* 2027-01-01 five more windows, drawn by jh-chart-more.js (loaded the first time one is on) */
        var MR=(typeof window!=="undefined")&&window.JHMore;
        if(MR&&typeof MR.draw==="function"){ try{ var mrPts=MR.draw({c:c,d:d,o:o,head:head,out:oscSeries,sym:active,tf:tf,ann:barsPerYear(d)}); if(mrPts&&mrPts.length) railPts=mrPts; }catch(eMr){ say("could not draw"); } }
        else { say("loading…"); needMore().then(function(M){ if(M&&lastBars.length) paintOsc(lastBars); }); }
      }
      else if(o.k==="turnx"){ /* 2027-01-02 percent-change and trend reversal tools, drawn by jh-chart-turnx.js (loaded the first time one is on) */
        var TX2=(typeof window!=="undefined")&&window.JHTurnX;
        if(TX2&&typeof TX2.draw==="function"){ try{ var txPts=TX2.draw({c:c,d:d,o:o,head:head,out:oscSeries,sym:active,tf:tf,ann:barsPerYear(d)}); if(txPts&&txPts.length) railPts=txPts; }catch(eTx){ say("could not draw"); } }
        else { say("loading…"); needTurnX().then(function(M){ if(M&&lastBars.length) paintOsc(lastBars); }); }
      }
      else if(o.k==="revx"){ /* 2026-12-28 trend reversal tools, drawn by jh-chart-revx.js (loaded the first time one is on) */
        var RX=(typeof window!=="undefined")&&window.JHRevX, veRx=head.querySelector(".osc-v");
        if(RX&&typeof RX.draw==="function"){ try{ var rxPts=RX.draw({c:c,d:d,o:o,head:head,out:oscSeries,sym:active,tf:tf}); if(rxPts&&rxPts.length) railPts=rxPts; }catch(eRx){ if(veRx) veRx.textContent="could not draw"; } }
        else { if(veRx) veRx.textContent="loading…"; if(!window.__jhRevxLoading){ window.__jhRevxLoading=1; try{ var rxs=document.createElement("script"); rxs.src="/jh-chart-revx.js?v=20261228"; rxs.onload=function(){ try{ if(lastBars.length) paintOsc(lastBars); }catch(eRl){} }; rxs.onerror=function(){ window.__jhRevxLoading=0; }; document.head.appendChild(rxs); }catch(eRs){ window.__jhRevxLoading=0; } } }
      }
      else if(o.k==="cq" || /^cq_/.test(o.id)){
        var ck=o.cq || String(o.id||"").replace(/^cq_/,"");
        var pts=cqOscPoints(ck);
        if(!pts.length){
          loadCqOsc(ck);
          if(head.querySelector(".osc-v")) head.querySelector(".osc-v").textContent=cqOscCache[ck]&&cqOscCache[ck]!=="pending"?"CryptoQuant has no history for this one":"CryptoQuant EOD — loading…";
        } else {
          addO(onBars(pts,d), o.c||"#f0b429");
          var cqEnd=pts[pts.length-1].time, cqGap=(Date.now()/1000-cqEnd)/86400, cqV=head.querySelector(".osc-v"), cqW=pts.what;
          if(cqV&&cqW){ var cqL=pts[pts.length-1].value, cqA=Math.abs(cqL); cqV.textContent=(cqA>=1e9?(cqL/1e9).toFixed(2)+"B":cqA>=1e6?(cqL/1e6).toFixed(2)+"M":cqA>=1e3?Math.round(cqL).toLocaleString("en-US"):cqA>=1?cqL.toFixed(2):cqL.toPrecision(3))+" · "+cqW+" · "+(pts.from||"Coin Metrics")+", free, daily"; }
          if(cqV&&cqGap>7){ cqV.textContent="ends "+new Date(cqEnd*1000).toLocaleDateString("en-US",{month:"short",day:"numeric",year:"numeric",timeZone:"UTC"})+": CryptoQuant stopped answering, not a current reading"; cqV.style.color="#f0b429"; }
        }
      }
      shortNumbers(oscSeries.slice(ownFrom),railPts);
      { var longV=head.querySelector(".osc-v"); if(longV&&/^[-−]?[\d,]{9,}(\.\d+)?$/.test(longV.textContent)) longV.textContent=shortNumber(+longV.textContent.replace(/,/g,"").replace("−","-")); }
      { var quiet=head.querySelector(".osc-v"); if(quiet&&(!quiet.textContent||quiet.textContent==="Unavailable")&&/^(mfi|obv|ad|cmf|chaikin|force|cvd|volosc|eom|rvol|voldd)$/.test(o.id)&&(!completeVolumes(d)||!d.slice(-60).some(function(b){ return b.volume>0; }))) quiet.textContent=d.slice(-60).some(function(b){ return b.volume>0; })?"part of this history comes without volume":"no trading volume for this symbol"; else if(quiet&&!quiet.textContent&&!(railPts&&railPts.length)&&/^(htrsi|htfma|copp|kst|rngpos)$/.test(o.id)) quiet.textContent="not enough bars at this interval"; }
      if(oscSrOn(o.id) && railPts && railPts.length>24) drawOscRails(c, d, railPts, o);
      if(lastTest && lastTest.equity && lastTest.equity.length && o.id==="macd"){ /* equity lives in test tab */ }
    });
    if(window.jhInduxBindOsc) window.jhInduxBindOsc(wrap);
    afterPanes(wrap);
    window.jhSaveLay=saveLay;
  }
  function drawVP(d){
    lastVP={poc:null,vah:null,val:null};
    addPriceLine(null,null,null,"POC"); addPriceLine(null,null,null,"VAH"); addPriceLine(null,null,null,"VAL");
    if(observationId(active))return;
    var cv=document.getElementById("vp"), box=document.getElementById("chart");
    if(!cv||!box) return;
    /* 2026-12-13: drawn at the screen's own pixel density, so the profile stays sharp on high-resolution screens and at any zoom */
    var w=96, h=box.clientHeight-8, dpr=Math.max(1,(typeof window!=="undefined"&&window.devicePixelRatio)||1); cv.width=Math.round(w*dpr); cv.height=Math.round(h*dpr); cv.style.width=w+"px"; cv.style.height=h+"px";
    var ctx=cv.getContext("2d"); ctx.setTransform(dpr,0,0,dpr,0,0); ctx.clearRect(0,0,w,h);
    if(!completeVolumes(d))return;
    var hi=-1e99, lo=1e99,i; for(i=0;i<d.length;i++){ if(d[i].high>hi)hi=d[i].high; if(d[i].low<lo)lo=d[i].low; }
    var bins=48, vol=new Array(bins).fill(0), up=new Array(bins).fill(0), dn=new Array(bins).fill(0), max=1, tot=0;
    if(tape.src==="binance" && tape.prints.length){
      for(i=0;i<tape.prints.length;i++){
        var p=tape.prints[i];
        if(p.px<lo || p.px>hi) continue;
        var idx=Math.min(bins-1, Math.max(0, Math.floor(((p.px-lo)/(hi-lo||1))*bins)));
        vol[idx]+=p.sz; tot+=p.sz;
        if(p.side==="buy") up[idx]+=p.sz; else dn[idx]+=p.sz;
        if(vol[idx]>max) max=vol[idx];
      }
    }
    if(tot<1e-12){
      tot=0; max=1;
      for(i=0;i<d.length;i++){
        var a=Math.min(bins-1, Math.max(0, Math.floor(((d[i].low-lo)/(hi-lo||1))*bins)));
        var b=Math.min(bins-1, Math.max(0, Math.floor(((d[i].high-lo)/(hi-lo||1))*bins)));
        if(b<a){ var tmp=a; a=b; b=tmp; }
        var share=d[i].volume/((b-a)+1), k;
        for(k=a;k<=b;k++){
          vol[k]+=share; tot+=share;
          if(d[i].close>=d[i].open) up[k]+=share; else dn[k]+=share;
          if(vol[k]>max) max=vol[k];
        }
      }
    }
    // No profile exists without a finite positive total in this window.
    if(!Number.isFinite(tot)||tot<=0||!Number.isFinite(hi)||!Number.isFinite(lo)||hi<lo||
        vol.some(function(value){return !Number.isFinite(value)||value<0;}))return;
    var poc=0; for(i=1;i<bins;i++) if(vol[i]>vol[poc]) poc=i;
    var va=vol[poc], loB=poc, hiB=poc, target=tot*0.7;
    while(va<target && (loB>0 || hiB<bins-1)){
      var nextLo=loB>0?vol[loB-1]:-1, nextHi=hiB<bins-1?vol[hiB+1]:-1;
      if(nextHi>=nextLo){ hiB++; va+=vol[hiB]; } else { loB--; va+=vol[loB]; }
    }
    for(i=0;i<bins;i++){
      var y=h-(i+1)*(h/bins), bh=h/bins-1, ww=(vol[i]/max)*w;
      var inVa=i>=loB && i<=hiB;
      ctx.fillStyle=up[i]>=dn[i]?(inVa?"rgba(8,153,129,.45)":"rgba(8,153,129,.22)"):(inVa?"rgba(242,54,69,.45)":"rgba(242,54,69,.22)");
      ctx.fillRect(0,y,ww,bh);
    }
    function yAt(bin){
      var px=lo+(bin+0.5)/bins*(hi-lo);
      if(mainSeries && mainSeries.priceToCoordinate){
        var y=mainSeries.priceToCoordinate(px);
        if(y!=null && isFinite(y)) return y;
      }
      return h-(bin+0.5)*(h/bins);
    }
    ctx.strokeStyle=ACC; ctx.lineWidth=1.2; ctx.beginPath(); ctx.moveTo(0,yAt(poc)); ctx.lineTo(w,yAt(poc)); ctx.stroke();
    ctx.strokeStyle="#787b86"; ctx.setLineDash([3,3]);
    ctx.beginPath(); ctx.moveTo(0,yAt(hiB)); ctx.lineTo(w,yAt(hiB)); ctx.stroke();
    ctx.beginPath(); ctx.moveTo(0,yAt(loB)); ctx.lineTo(w,yAt(loB)); ctx.stroke();
    ctx.setLineDash([]); ctx.fillStyle=pal().fg; ctx.font="10px IBM Plex Mono";
    ctx.fillText("POC", 4, yAt(poc)-3);
    var pocPx=lo+(poc+0.5)/bins*(hi-lo), vah=lo+(hiB+0.5)/bins*(hi-lo), val=lo+(loB+0.5)/bins*(hi-lo);
    lastVP={poc:pocPx,vah:vah,val:val};
    addPriceLine(pocPx, ACC, "POC", "POC"); addPriceLine(vah, "#787b86", "VAH", "VAH"); addPriceLine(val, "#787b86", "VAL", "VAL");
  }
  async function loadTape(force){
    if(observationId(active)){tape.prints=[];renderQR();return;}
    var tapeSymbol=active;
    if(!force && tape.sym===active && tape.prints.length && Date.now()-(tape.at||0)<1500) { renderQR(); return; }
    var tkr=resolveSym(active).ticker;
    var pack=null;
    async function tryUrl(url){
      var r=await fetch(url,{cache:"no-store"});
      if(!r.ok) return null;
      return r.json();
    }
    var tradeUrls=["/api/trades?symbol="+encodeURIComponent(tkr)+"&limit=500",
      PROXY+"/aggTrades?symbol="+encodeURIComponent(tkr)+"&limit=500"];
    var ui;
    for(ui=0;ui<tradeUrls.length && !pack;ui++){
      try{
        var j=await tryUrl(tradeUrls[ui]);
        if(j && j.trades && j.trades.length) pack=j;
        else if(Array.isArray(j) && j.length) pack=null;
      }catch(e){}
    }
    if(!pack && /USDT$|BUSD$|USDC$/.test(tkr)){
      var hosts=["https://api.binance.com","https://data-api.binance.vision"];
      var hi;
      for(hi=0;hi<hosts.length && !pack;hi++){
        try{
          var raw=await tryUrl(hosts[hi]+"/api/v3/aggTrades?symbol="+encodeURIComponent(tkr)+"&limit=500");
          if(!Array.isArray(raw) || !raw.length) continue;
          var trades=raw.map(function(row){
            return {t:Number(row.T)||0, px:+row.p, sz:+row.q, side:row.m?"sell":"buy", id:String(row.a||row.T)};
          }).filter(function(x){ return x.t && isFinite(x.px) && x.sz>0; });
          var pv=0,vv=0,bv=0,sv=0,i;
          for(i=0;i<trades.length;i++){ pv+=trades[i].px*trades[i].sz; vv+=trades[i].sz; if(trades[i].side==="buy") bv+=trades[i].sz; else sv+=trades[i].sz; }
          var book=null;
          try{ book=await tryUrl(hosts[hi]+"/api/v3/ticker/bookTicker?symbol="+encodeURIComponent(tkr)); }catch(e2){}
          pack={source:"binance", trades:trades, vwap:vv?pv/vv:null, buyVol:bv, sellVol:sv, delta:bv-sv,
            bid:book?+book.bidPrice:null, ask:book?+book.askPrice:null, bidSz:book?+book.bidQty:null, askSz:book?+book.askQty:null, note:""};
        }catch(e3){}
      }
    }
    if(tapeSymbol!==active)return;
    if(pack){
      tape.prints=pack.trades||[];
      tape.src=pack.source||"";
      tape.vwap=pack.vwap;
      tape.buyVol=pack.buyVol||0;
      tape.sellVol=pack.sellVol||0;
      tape.delta=pack.delta||0;
      tape.bid=pack.bid; tape.ask=pack.ask; tape.bidSz=pack.bidSz; tape.askSz=pack.askSz;
      tape.note=pack.note||"";
      tape.sym=active;
      tape.at=Date.now();
      renderQR();
      if(vpOn && tape.src==="binance" && lastBars.length) drawVP(lastBars);
    } else {
      renderQR();
    }
  }
  function renderQR(){
    fillTape(document.getElementById("qr"));
    /* tape strip above chart disabled */
  }
  function fillTape(el){
    if(!el) return;
    if(observationId(active)){el.textContent="Trade tape and trading volume are unavailable for scalar observation series.";return;}
    if((!tape.prints || !tape.prints.length) && window.lastBars && lastBars.length){
      var lb=lastBars.slice(-40), i, html="<div class=qrbar><b>QR</b> "+escHtml(active)+" <span>daily warehouse — not SIP ticks</span></div><div class=qrbody>";
      for(i=lb.length-1;i>=0;i--){
        var b=lb[i], up=b.close>=b.open, d=new Date(b.time*1000);
        html+="<div style=display:flex;gap:8px;font-variant-numeric:tabular-nums><span>"+d.toISOString().slice(0,10)+"</span><span style=color:"+(up?"#089981":"#f23645")+">"+b.close.toFixed(2)+"</span><span>"+fmtVol(b.volume)+"</span></div>";
      }
      el.innerHTML=html+"</div>"; return;
    }
    var rows=tape.prints.slice().reverse();
    var med=0;
    if(rows.length){
      var sz=rows.map(function(x){return x.sz;}).sort(function(a,b){return a-b;});
      med=sz[Math.floor(sz.length/2)]||0;
    }
    var filt=tape.filt||"all";
    rows=rows.filter(function(x){
      if(filt==="buy") return x.side==="buy";
      if(filt==="sell") return x.side==="sell";
      if(filt==="lg") return med && x.sz>=med*3;
      return true;
    });
    function tms(ms){ var d=new Date(ms+(tzOff||0)*3600*1000); return d.toISOString().slice(11,23); }
    var srcLab=tape.src==="binance"?"Binance prints": tape.src==="yahoo-1m"?"1m recap": (tape.src||"loading");
    if(!tape.prints.length){
      el.innerHTML="<div class=qrbar><b>QR TIME & SALES</b> "+escHtml(active)+" <span>no tick tape</span></div><div class=qrbody style=padding:10px;color:var(--mut)>No public prints for this symbol (warehouse is daily bars; tick tape is crypto/Binance only)</div>";
      return;
    }
    el.innerHTML="<div class=qrbar><b>QR TIME & SALES</b> "+escHtml(active)+" <span>"+tape.prints.length+" prints</span> <span>VWAP "+(tape.vwap!=null?fmt(tape.vwap):"—")+"</span> <span class=up>B "+fmtVol(tape.buyVol)+"</span> <span class=dn>S "+fmtVol(tape.sellVol)+"</span> <span>Δ <span class="+(tape.delta>=0?"up":"dn")+">"+fmtSignedVol(tape.delta)+"</span></span>"+
      ["all","buy","sell","lg"].map(function(f){ return "<button class='qrf "+(filt===f?"on":"")+"' data-f='"+f+"'>"+(f==="lg"?"LARGE":f.toUpperCase())+"</button>"; }).join("")+
      "</div>"+
      "<div class=qrcols><span>TIME</span><span>PX</span><span>SIZE</span><span>SIDE</span></div>"+
      "<div class=qrbody>"+rows.slice(0,400).map(function(x){
        var lg=med && x.sz>=med*3;
        return "<div class='qrrow "+x.side+(lg?" lg":"")+"'><span>"+tms(x.t)+"</span><span>"+fmt(x.px)+"</span><span>"+fmtVol(x.sz)+"</span><span>"+(x.side==="buy"?"B":"S")+"</span></div>";
      }).join("")+"</div>"+
      "<div class=qrbook><div class=dn>BID "+(tape.bid!=null?fmt(tape.bid):"—")+" × "+(tape.bidSz!=null?fmtVol(tape.bidSz):"—")+"</div><div class=up>ASK "+(tape.ask!=null?fmt(tape.ask):"—")+" × "+(tape.askSz!=null?fmtVol(tape.askSz):"—")+"</div><div class=src>"+escHtml(srcLab)+(tape.note?" · "+escHtml(tape.note):"")+"</div></div>";
    el.querySelectorAll("[data-f]").forEach(function(b){ b.onclick=function(){ tape.filt=b.dataset.f; renderQR(); }; });
  }
  async function load(){
    var gen=++loadGen;
    var want=active, wantTf=tf;
    if(typeof invSym!=="undefined"){ if(invert&&invSym&&invSym!==want){ invert=false; applyInvert(); } invSym=want; } /* 2026-12-28 a new ticker opens the right way up */
    var previousFrame=barEvidence.get(lastBars);
    if(observationId(want) || previousFrame&&previousFrame.observations || !(typeof fmIs==="function"&&fmIs(want))&&String(want).indexOf(":")>=0&&(!previousFrame||previousFrame.symbol!==want))clearObservationFrame("Loading identified observations for "+want);
    preserveView=false;
    try{
      var d=await klines(want, wantTf);
      if(gen!==loadGen||want!==active||wantTf!==tf) return;
      if(observationId(want)){var currentFrame=barEvidence.get(d);lastSource=currentFrame?currentFrame.source:"unavailable";}
      if(!d||!d.length){
        lastSource="unavailable";
        if(observationId(want)){clearObservationFrame("Observation history unavailable for "+want+"; no other series is substituted",d);syncLivePill();return;}
        if(wantTf!=="1d" && !lastBars.length){
          tf="1d"; lastGoodTf="1d"; renderTf();
          toast("No "+wantTf+" bars for "+want+" — loading 1d");
          return load();
        }
        toast("No "+wantTf+" bars for "+want+(lastBars.length?" — keeping "+active+" "+lastGoodTf:""));
        if(wantTf!==lastGoodTf && lastBars.length){ tf=lastGoodTf; renderTf(); }
        syncLivePill();
        return;
      }
      lastGoodTf=wantTf;
      await paint(d);
      if(gen!==loadGen||want!==active||wantTf!==tf||d!==lastBars)return;
      preserveView=true;
      if(layout>1) paintPanes();
      loadTape(true);
    }catch(e){
      try{
        if(gen!==loadGen||want!==active||wantTf!==tf)return;
        lastSource="unavailable";
        if(observationId(want))clearObservationFrame("Observation history unavailable for "+want);
        toast("No bars for "+want);
        syncLivePill();
      }catch(e2){
        var qel=document.getElementById("quote");
        if(qel) qel.textContent="Chart error: "+(e&&e.message||e);
      }
    }
  }

  function paneEls(){ return [ ["chart2","host2",1], ["chart3","host3",2], ["chart4","host4",3] ]; }
  function setLayout(n){
    layout=n;
    var stage=document.getElementById("stage");
    stage.className = n===4?"split4": n===2?"split2":"";
    paneEls().forEach(function(p,i){ document.getElementById(p[0]).style.display = (n===2&&i===0)||n===4 ? "block":"none"; });
    if(n>1) paintPanes(); saveLay();
  }
  function zoomChart(dir){
    try{
      var r=chart.timeScale().getVisibleLogicalRange();
      if(!r) return;
      var mid=(r.from+r.to)/2, span=(r.to-r.from)*(dir>0?0.8:1.25);
      chart.timeScale().setVisibleLogicalRange({from:mid-span/2, to:mid+span/2});
      preserveView=true;
    }catch(e){}
  }
  /* screen-fit-20261112 */
  var viewMode="screen";
  var scaleBeforeAll=null;
  /* 2026-12-11: the empty space after the last bar is about 24px (TradingView-like), not a fixed 8 to 12 bars,
     so the newest bar sits next to the price axis at every zoom. */
  function rightPadBars(barPx){ barPx=+barPx||7; return Math.max(1, Math.min(10, Math.round(24/Math.max(0.5,barPx)))); }
  function plotWidthPx(){
    var w=(host&&host.clientWidth)||640;
    var axis=76;
    try{ var pw=chart&&chart.priceScale("right").width(); if(pw>40) axis=pw; }catch(e){}
    return Math.max(240, w-axis);
  }
  function barTimeSec(b){
    if(!b) return null;
    var t=b.time;
    if(typeof t==="number" && isFinite(t)) return t;
    if(t && typeof t==="object" && t.year) return Date.UTC(t.year, (t.month||1)-1, t.day||1)/1000;
    if(typeof t==="string" && /^\d{4}-\d{2}-\d{2}/.test(t)){ var ms=Date.parse(t+"T00:00:00Z"); if(isFinite(ms)) return ms/1000; }
    return null;
  }
  function syncScale(){
    try{ chart.priceScale("right").applyOptions({ mode: rightScaleMode() }); }catch(e){}
  }
  function allScaleOk(bars){
    var i;
    for(i=0;i<bars.length;i++) if(!(bars[i]&&bars[i].close>0)) return false;
    return true;
  }
  function leaveAllScale(){
    if(scaleBeforeAll==null) return;
    scaleMode=scaleBeforeAll;
    scaleBeforeAll=null;
    syncScale();
  }
  function enterAllScale(){
    if(mode!=="price" || comparingOn() || scaleMode===1) return;
    if(!allScaleOk(lastBars||[])) return;
    scaleBeforeAll=scaleMode;
    scaleMode=1;
    syncScale();
  }
  function applyScreenFit(target){
    target=target||chart;
    var bars=lastBars||[];
    var n=bars.length;
    var barPx=7, rightPad=rightPadBars(barPx);
    var slots=Math.max(rightPad+24, Math.floor(plotWidthPx()/barPx));
    var count=Math.min(n, Math.max(24, slots-rightPad));
    try{ target.timeScale().applyOptions({ barSpacing:barPx, rightOffset:rightPad, lockVisibleTimeRangeOnResize:false }); }catch(e){}
    if(n<8){ try{ target.timeScale().fitContent(); }catch(e2){} return; }
    try{ target.timeScale().setVisibleLogicalRange({ from:n-count, to:(n-1)+rightPad }); }
    catch(e3){ try{ target.timeScale().fitContent(); }catch(e4){} }
  }
  /* 2026-12-17 (10Y / 20Y / 30Y, ops 8886): lightweight-charts keeps every bar at least minBarSpacing (0.5 px) wide, so a
     daily chart could only show ~2,700 bars (about 11 years on a 1,372 px chart, 2 on a phone) and 20Y / 30Y / All stopped there.
     The floor now drops to what the range needs, so the bars thin out and the whole span fits. */
  function fitBarFloor(cnt){
    try{ var tsF=chart.timeScale(), need=plotWidthPx()/Math.max(1,cnt), cur=tsF.options().minBarSpacing; if(need<cur) tsF.applyOptions({ minBarSpacing:Math.max(0.001,need*0.9) }); }catch(eF){}
  }
  function applyRangeYears(years){
    var bars=lastBars||[];
    var n=bars.length;
    if(n<8 || !chart){ applyScreenFit(); return; }
    var last=barTimeSec(bars[n-1]);
    var from=0, i, ts;
    if(last!=null){
      var cut=last-years*365.25*86400;
      for(i=0;i<n;i++){ ts=barTimeSec(bars[i]); if(ts!=null && ts>=cut){ from=i; break; } }
    } else from=Math.max(0, n-Math.round(years*252));
    if(n-from<8) from=Math.max(0, n-8);
    fitBarFloor(n-from+8);
    var padY=rightPadBars(plotWidthPx()/Math.max(8,n-from));
    try{ chart.timeScale().applyOptions({ rightOffset:padY, lockVisibleTimeRangeOnResize:true }); }catch(e){}
    try{ chart.timeScale().setVisibleLogicalRange({ from:from, to:(n-1)+padY }); }
    catch(e2){ try{ chart.timeScale().fitContent(); }catch(e3){} }
  }
  function applyAllHistory(){
    var nA=(lastBars||[]).length||1;
    fitBarFloor(nA+8);
    try{ chart.timeScale().applyOptions({ rightOffset:rightPadBars(plotWidthPx()/nA), lockVisibleTimeRangeOnResize:true }); }catch(e){}
    try{ chart.timeScale().fitContent(); }catch(e2){}
  }
  /* 2026-12-13 ranges in the TradingView manner: 1D and 5D count trading sessions, YTD starts on January 1 */
  function applyRangeSessions(k){
    var bars=lastBars||[], n=bars.length, seen={}, cnt=0, from=0, i, ts, day;
    if(n<2||!chart) return applyScreenFit();
    for(i=n-1;i>=0;i--){ ts=barTimeSec(bars[i]); if(ts==null){ from=Math.max(0,n-k*78); break; } day=new Date(ts*1000).toISOString().slice(0,10); if(!seen[day]){ seen[day]=1; cnt++; if(cnt>k){ from=i+1; break; } } }
    var pad=rightPadBars(plotWidthPx()/Math.max(8,n-from));
    try{ chart.timeScale().applyOptions({ rightOffset:pad, lockVisibleTimeRangeOnResize:true }); }catch(e){}
    try{ chart.timeScale().setVisibleLogicalRange({ from:from, to:(n-1)+pad }); }catch(e2){ try{ chart.timeScale().fitContent(); }catch(e3){} }
  }
  function applyRangeYtd(){
    var bars=lastBars||[], n=bars.length, last=n?barTimeSec(bars[n-1]):null;
    if(last==null) return applyRangeYears(0.5);
    var jan=Date.UTC(new Date(last*1000).getUTCFullYear(),0,1)/1000;
    return applyRangeYears(Math.max(1/365.25,(last-jan)/(365.25*86400)));
  }
  function applyView(){
    if(viewMode==="1d") return applyRangeSessions(1);
    if(viewMode==="5d") return applyRangeSessions(5);
    if(viewMode==="1m") return applyRangeYears(1/12);
    if(viewMode==="3m") return applyRangeYears(0.25);
    if(viewMode==="ytd") return applyRangeYtd();
    if(viewMode==="6m") return applyRangeYears(0.5);
    if(viewMode==="1y") return applyRangeYears(1);
    if(viewMode==="5y") return applyRangeYears(5);
    if(viewMode==="10y") return applyRangeYears(10);
    if(viewMode==="20y") return applyRangeYears(20);
    if(viewMode==="30y") return applyRangeYears(30);
    if(viewMode==="all"){
      if(scaleMode===1 && !allScaleOk(lastBars||[])){
        scaleMode=scaleBeforeAll!=null?scaleBeforeAll:0;
        syncScale();
      }
      return applyAllHistory();
    }
    return applyScreenFit();
  }
  var rangeTfBack=null;
  function setViewMode(next){
    next=next||"screen";
    /* 1D and 5D need intraday bars; a longer range after them goes back to the interval you had */
    var intra=/^\d+[smh]$/.test(tf), want=null;
    if((next==="1d"||next==="5d") && !intra){ rangeTfBack=tf; want=next==="1d"?"5m":"15m"; }
    else if(intra && rangeTfBack && next!=="1d" && next!=="5d" && next!=="screen"){ want=rangeTfBack; rangeTfBack=null; }
    if(want){
      var prevView=viewMode;
      if(next!=="all") leaveAllScale();
      viewMode=next;
      if(viewMode==="all") enterAllScale();
      preserveView=false; tf=want;
      try{ renderTf(); }catch(e0){}
      paintRng();
      /* no intraday bars for this symbol: the chart stays on its interval, so the range row goes back too */
      Promise.resolve(load()).then(function(){ if(tf!==want){ viewMode=prevView; rangeTfBack=null; paintRng(); try{ applyView(); }catch(eAv){} } });
      return;
    }
    if(next!=="all") leaveAllScale();
    viewMode=next;
    if(viewMode==="all") enterAllScale();
    applyView();
    preserveView=true;
    try{ renderTf(); }catch(e){}
    paintRng();
    try{ requestAnimationFrame(function(){ refreshHiLoVP(); try{ barReadout(null); }catch(eBr){} }); }catch(e2){}
  }
  /* 2026-12-17 (Khalid: the status line under the chart is gone): the bar count moves to the All button's hover text */
  function allTitle(){ var n=(lastBars&&lastBars.length)||0; return "All history"+(n?" ("+n.toLocaleString("en-US")+" bars)":"")+", log when every close is positive. Shift+0"; }
  function viewChipHtml(){
    var views=[["screen","Screen","Readable window, about 7px per bar. Key 0"],["1d","1D","Last session, 5-minute bars"],["5d","5D","Last five sessions, 15-minute bars"],["1m","1M","One month"],["3m","3M","Three months"],["6m","6M","Six months"],["ytd","YTD","Since January 1"],["1y","1Y","One year"],["5y","5Y","Five years"],["10y","10Y","Ten years, or all history when shorter"],["20y","20Y","Twenty years, or all history when shorter"],["30y","30Y","Thirty years, or all history when shorter"],["all","All",allTitle()]];
    return views.map(function(v){
      return "<button class='"+(viewMode===v[0]?"on":"")+"' data-view='"+v[0]+"' title='"+v[2]+"'>"+v[1]+"</button>";
    }).join("")+"<span class=sep></span>";
  }
  /* 2026-12-13, learnt from TradingView: the range buttons sit at the bottom left, under the chart, at the start of the panel tabs */
  function paintRng(){
    var rb=document.getElementById("rngbar"); if(!rb) return;
    rb.innerHTML=viewChipHtml();
    rb.querySelectorAll("[data-view]").forEach(function(b){ b.onclick=function(e){ e.stopPropagation(); setViewMode(b.dataset.view); }; });
  }
  function copyMainRange(target){
    try{
      var vr=chart&&chart.timeScale().getVisibleLogicalRange();
      if(vr&&vr.from!=null&&vr.to!=null){ target.timeScale().setVisibleLogicalRange(vr); return; }
    }catch(e){}
    try{ target.timeScale().fitContent(); }catch(e2){}
  }
  function showRecentBars(n){

    n=n||200;
    try{
      var ts=chart.timeScale();
      var len=(lastBars&&lastBars.length)||0;
      if(len<8){ ts.fitContent(); return; }
      ts.setVisibleLogicalRange({from:Math.max(-0.5, len-n), to:len+5});
    }catch(e){ try{ chart.timeScale().fitContent(); }catch(e2){} }
  }
  async function paintPanes(){
    var extras=TABS.filter(function(s){ return s!==active; });
    if(compare.length) extras=extras.concat(compare);
    extras=extras.filter(function(s,i,a){ return a.indexOf(s)===i; });
    var nShow=layout===4?3: layout===2?1:0;
    var refs=[chart2,chart3,chart4];
    for(var i=0;i<3;i++){
      var wrap=document.getElementById(paneEls()[i][0]), el=document.getElementById(paneEls()[i][1]);
      if(i>=nShow){ wrap.style.display="none"; continue; }
      wrap.style.display="block";
      var sym=extras[i]||"SPY";
      try{
        if(refs[i]){ try{ refs[i].remove(); }catch(e){} }
        refs[i]=mkChart(el);
        bindSync(refs[i]);
        var d=await klines(sym,tf,true); if(d.length<(observationId(sym)?1:2)) continue;
        if(observationId(sym)){
          refs[i].applyOptions({localization:{priceFormatter:function(value){return String(value);}}});
          var scalar=refs[i].addLineSeries({color:ACC,title:sym,lineWidth:2,pointMarkersVisible:d.length<=120,pointMarkersRadius:2.5,priceLineVisible:false,priceFormat:{type:"custom",formatter:function(x){return String(x);}}});
          scalar.setData(d.map(function(b){return {time:b.time,value:b.close};}));bindObservationAxis(refs[i],scalar,d);copyMainRange(refs[i]);continue;
        }
        var c=refs[i].addCandlestickSeries({upColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).up,downColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).dn,borderVisible:true,borderUpColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).bu,borderDownColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).bd,wickVisible:true,wickUpColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).wu,wickDownColor:(typeof cnd==="function"?cnd():{up:UP,dn:DN,bu:UP,bd:DN,wu:UP,wd:DN}).wd,lastValueVisible:true,priceLineVisible:true,priceLineWidth:1,priceFormat:pxFormat(d)});
        c.setData(roundBars(sanitizeBars(d))); copyMainRange(refs[i]);
      }catch(e){}
    }
    chart2=refs[0]; chart3=refs[1]; chart4=refs[2];
  }

  /* 2026-12-17 undo / redo also cover moves, drags and style edits, like TradingView: each save compares every drawing with the last saved copy */
  var drawBase={}, drawNoTrack=false;
  function drawSnap(d){ return JSON.stringify(d,function(k,v){ return (k==="xside"||k==="xfired"||(k&&k.charAt(0)==="_"))?undefined:v; }); }
  function drawRebase(){ drawBase={}; drawings.forEach(function(d){ if(d&&d.id!=null) drawBase[d.id]=drawSnap(d); }); }
  function drawTrack(){
    if(drawNoTrack) return;
    var top=undo[undo.length-1];
    if(top&&top.op==="add"&&pending&&pending.id===top.id) top.open=true;
    drawings.forEach(function(d){
      if(!d||d.id==null) return;
      var b=drawBase[d.id]; if(b==null) return;
      var s=drawSnap(d); if(s===b) return;
      if(top&&top.op==="add"&&top.id===d.id&&top.open){ if(!(pending&&pending.id===d.id)) top.open=false; return; }
      if(pending&&pending.id===d.id) return;
      undo.push({op:"edit",id:d.id,before:b,after:s}); redo=[];
    });
  }
  function drawApply(id,snap){
    var d=drawings.find(function(x){ return x.id===id; }); if(!d||!snap) return false;
    var xs=d.xside, xf=d.xfired, v=JSON.parse(snap);
    Object.keys(d).forEach(function(k){ if(k!=="xside"&&k!=="xfired") delete d[k]; });
    Object.keys(v).forEach(function(k){ d[k]=v[k]; });
    if(xs!=null) d.xside=xs; if(xf!=null) d.xfired=xf;
    return true;
  }
  function saveDraw(){ drawTrack(); var all=loadJSON(DRAW_KEY,{}); all[active]=drawings; saveJSON(DRAW_KEY, all); drawRebase(); }
  function loadDraw(){ var all=loadJSON(DRAW_KEY,{}); drawings=all[active]||[]; pending=null; selDraw=null; drawRebase(); }
  function xy(t,p){ if(!mainSeries) return null; var x=chart.timeScale().timeToCoordinate(t); var y=mainSeries.priceToCoordinate(p); if(x==null||y==null) return null; return {x:x,y:y}; }
  function ln(x1,y1,x2,y2,c,w,dash){
    var crisp=(x1===x2||y1===y2)?' shape-rendering="crispEdges"':' shape-rendering="geometricPrecision"';
    return '<line x1="'+x1+'" y1="'+y1+'" x2="'+x2+'" y2="'+y2+'" stroke="'+c+'" stroke-width="'+(w||drawW)+'" stroke-linecap="butt" stroke-linejoin="miter" vector-effect="non-scaling-stroke"'+crisp+(dash?' stroke-dasharray="'+dash+'"':'')+' />';
  }
  function tx(x,y,c,s){ return '<text x="'+x+'" y="'+y+'" fill="'+c+'" font-size="11" font-family="IBM Plex Mono">'+(s||"")+'</text>'; }
  function ext(p0,p1,w){ var dx=p1.x-p0.x, dy=p1.y-p0.y, len=Math.sqrt(dx*dx+dy*dy)||1; return {x:p0.x+dx/len*w, y:p0.y+dy/len*w}; }

  function paintIchCloud(parts){
    var ich=lastIch;
    if((!ich || !ich.spanA) && lastBars && lastBars.length) ich=ichimoku(lastBars);
    if(!ich || !ich.spanA || !ich.spanB) return;
    var mapA={}, mapB={}, i;
    for(i=0;i<ich.spanA.length;i++) mapA[ich.spanA[i].time]=ich.spanA[i].value;
    for(i=0;i<ich.spanB.length;i++) mapB[ich.spanB[i].time]=ich.spanB[i].value;
    var times=[], t;
    for(t in mapA) if(Object.prototype.hasOwnProperty.call(mapA,t) && mapB[t]!=null) times.push(+t);
    times.sort(function(a,b){ return a-b; });
    var segs=[], cur=null;
    for(i=0;i<times.length;i++){
      t=times[i];
      var bull=mapA[t]>=mapB[t];
      var pa=xy(t, mapA[t]), pb=xy(t, mapB[t]);
      if(!pa||!pb){ cur=null; continue; }
      if(!cur || cur.bull!==bull){ cur={bull:bull, a:[], b:[]}; segs.push(cur); }
      cur.a.push(pa); cur.b.push(pb);
    }
    segs.forEach(function(s){
      if(s.a.length<2) return;
      var d="M"+s.a.map(function(p){ return p.x+","+p.y; }).join(" L");
      d+=" L"+s.b.slice().reverse().map(function(p){ return p.x+","+p.y; }).join(" L")+" Z";
      parts.push('<path d="'+d+'" fill="'+(s.bull?"rgba(8,153,129,.18)":"rgba(242,54,69,.16)")+'" stroke="none"/>');
    });
  }
  function paintSessionShade(parts, h){
    if(!/^(1s|1m|3m|5m|15m|30m|45m|1h|2h|4h)$/.test(tf)) return;
    if(!lastBars || lastBars.length<3 || !chart) return;
    var ny=typeof nyOffset==="function"?nyOffset():-4;
    function isRth(ts){
      var d=new Date((ts+ny*3600)*1000);
      var m=d.getUTCHours()*60+d.getUTCMinutes();
      return m>=570 && m<960;
    }
    var i, x0=null, inEth=false;
    function flush(x1){
      if(x0==null || x1==null || x1<=x0) { x0=null; inEth=false; return; }
      parts.push('<rect x="'+x0+'" y="0" width="'+(x1-x0)+'" height="'+(h||0)+'" fill="rgba(41,98,255,.06)" stroke="none"/>');
      x0=null; inEth=false;
    }
    for(i=0;i<lastBars.length;i++){
      var eth=!isRth(lastBars[i].time);
      var x=chart.timeScale().timeToCoordinate(lastBars[i].time);
      if(x==null) continue;
      if(eth && !inEth){ x0=x; inEth=true; }
      else if(!eth && inEth) flush(x);
    }
    if(inEth){
      var lastX=chart.timeScale().timeToCoordinate(lastBars[lastBars.length-1].time);
      flush(lastX==null?null:lastX+6);
    }
  }
  function paintGlobalSess(parts, h, pack){
    if(!pack || !chart) return;
    (pack.bands||[]).forEach(function(b){
      var x0=chart.timeScale().timeToCoordinate(b.t0);
      var x1=chart.timeScale().timeToCoordinate(b.t1);
      if(x0==null||x1==null) return;
      var x=Math.min(x0,x1), ww=Math.abs(x1-x0);
      if(ww<1) return;
      parts.push('<rect x="'+x+'" y="0" width="'+ww+'" height="'+(h||0)+'" fill="'+(b.color||"rgba(41,98,255,.06)")+'" stroke="none"/>');
    });
    (pack.seps||[]).forEach(function(t){
      var x=chart.timeScale().timeToCoordinate(t);
      if(x==null) return;
      parts.push('<line x1="'+x+'" y1="0" x2="'+x+'" y2="'+(h||0)+'" stroke="rgba(120,123,134,.35)" stroke-width="1" stroke-dasharray="3 4"/>');
    });
  }
  function paintSeps(parts, h, pack){
    if(!pack || !chart) return;
    (pack.seps||[]).forEach(function(t){
      var x=chart.timeScale().timeToCoordinate(t);
      if(x==null) return;
      parts.push('<line x1="'+x+'" y1="0" x2="'+x+'" y2="'+(h||0)+'" stroke="rgba(120,123,134,.55)" stroke-width="1" stroke-dasharray="2 3"/>');
    });
  }

  /* 2026-12-16 pro tools: expected range (volatility cone) and analyst price target, drawn to the right of the last bar.
     The math lives in jh-chart-protools.js (loaded on first use); the target comes from data/analyst-consensus.json. */
  var proToolsLoading=false, proTgtDoc=null, proTgtLoading=false;
  function loadProTools(){
    if(window.JHProTools||proToolsLoading) return; proToolsLoading=true;
    try{ var s=document.createElement("script"); s.src="/jh-chart-protools.js?v=20261216a"; s.onload=function(){ try{ drawSVG(); paintPat(); }catch(e){} }; s.onerror=function(){ proToolsLoading=false; }; document.head.appendChild(s); }catch(e){ proToolsLoading=false; }
  }
  function proSnapPts(points){ /* nearest bar time for each point, so a click past the last bar still counts */
    var a=lastBars||[], out={pts:[],t:[]}; if(!a.length) return out;
    (points||[]).slice(0,2).forEach(function(p){ if(!p) return; var t=Number(p.time), lo=0, hi=a.length-1;
      if(!isFinite(t)||t>=a[hi].time) t=a[hi].time; else if(t<=a[0].time) t=a[0].time;
      else { while(hi-lo>1){ var mid=(lo+hi)>>1; if(a[mid].time<=t) lo=mid; else hi=mid; } t=(t-a[lo].time<=a[hi].time-t)?a[lo].time:a[hi].time; }
      var q=xy(t,p.price); if(q){ out.pts.push(q); out.t.push(t); } });
    return out;
  }
  var proConeFit=null;
  function paintProTools(parts, w, h){
    var PT=window.JHProTools; if(!PT){ loadProTools(); return; }
    if(!lastBars||lastBars.length<2) return;
    var ts=chart.timeScale(), n=lastBars.length-1, lastC=lastBars[n].close, xL=null;
    try{ xL=ts.timeToCoordinate(lastBars[n].time); }catch(e){}
    if(xL==null) return;
    function xAt(k){ var x=null; try{ x=ts.logicalToCoordinate(n+k); }catch(e){} return x; }
    function yAt(p){ var y=null; try{ y=mainSeries.priceToCoordinate(p); }catch(e){} return y; }
    var xEnd=w; try{ var tw=ts.width(); if(tw>40) xEnd=tw; }catch(e){}
    if(INDS.some(function(i){ return i.id==="xrng"&&i.on&&!i.hide; })){
      var cn=PT.cone(lastBars, tf);
      if(!cn){ parts.push(tx(Math.max(4,xL-260),24,"#ffb300",tf==="1d"||tf==="1w"||tf==="1M"?"Expected range: not enough bars yet":"Expected range: switch to day, week or month bars")); }
      else {
        var fitKey=String(active)+"|"+tf; if(proConeFit!==fitKey){ proConeFit=fitKey; /* make room on the right for the cone once per symbol and bar size */
          var vr=null, cur=0; try{ vr=ts.getVisibleLogicalRange(); cur=ts.scrollPosition(); }catch(e){}
          var mk0=cn.marks[0].k, mkN=cn.marks[cn.marks.length-1].k, want=((vr&&vr.to-vr.from>mkN*4)?mkN:mk0)+6;
          if(!(cur>=want)) setTimeout(function(){ try{ ts.scrollToPosition(want,false); }catch(e){} },0); }
        parts.push('<clipPath id="jhProClip"><rect x="0" y="0" width="'+Math.max(1,xEnd)+'" height="'+h+'"/></clipPath>');
        ["2","1"].forEach(function(z){ var up=[], dn=[];
          cn.path.forEach(function(p){ var x=xAt(p.k); if(x==null) return; var yu=yAt(p["up"+z]), yd=yAt(p["dn"+z]); if(yu!=null) up.push(x+" "+yu); if(yd!=null) dn.push(x+" "+yd); });
          if(up.length>1&&dn.length>1) parts.push('<path d="M'+up.join(" L")+" L"+dn.reverse().join(" L")+' Z" clip-path="url(#jhProClip)" fill="rgba(255,179,0,'+(z==="1"?".16":".07")+')" stroke="#ffb300" stroke-opacity="'+(z==="1"?".9":".45")+'" stroke-width="1" stroke-dasharray="'+(z==="1"?"":"4 3")+'"/>'); });
        cn.marks.forEach(function(m){ var x=xAt(m.k); if(x==null||x>xEnd-4) return; parts.push(ln(x,yAt(m.up2)||0,x,yAt(m.dn2)||h,"rgba(255,179,0,.35)",1,"2 3"));
          var lx=Math.min(x+4,xEnd-120), yu=yAt(m.up1), yd=yAt(m.dn1);
          if(yu!=null) parts.push(tx(lx,yu-4,"#ffb300",m.label+" +1σ "+fmt(m.up1)));
          if(yd!=null) parts.push(tx(lx,yd+12,"#ffb300","−1σ "+fmt(m.dn1)+" (±"+m.movePct1.toFixed(1)+"%)"));
          if(m.inside1&&yd!=null) parts.push(tx(lx,yd+25,"rgba(255,179,0,.85)","ended inside "+m.inside1.pct+"% of "+m.inside1.n+" times"+(m.inside2?" · ±2σ "+m.inside2.pct+"%":""))); });
        parts.push(tx(Math.max(4,xL-250),24,"#ffb300","Expected range · "+cn.annualVolPct.toFixed(1)+"% a year, from the last "+cn.window+" bars"));
      }
    } else proConeFit=null;
    if(INDS.some(function(i){ return i.id==="anrt"&&i.on&&!i.hide; })){
      if(!proTgtDoc){
        if(!proTgtLoading){ proTgtLoading=true; fetch("/data/analyst-consensus.json",{cache:"no-cache"}).then(function(r){ return r.ok?r.json():null; }).then(function(j){ proTgtDoc=j||{}; proTgtLoading=false; try{ paintPat(); }catch(e){} }).catch(function(){ proTgtDoc={}; proTgtLoading=false; }); }
      } else {
        var tg=PT.target(proTgtDoc, active, lastC), yT=tg?yAt(tg.target):null;
        if(!tg) parts.push(tx(Math.max(4,xL-250),40,"#00e5ff","Analyst target: no consensus target for "+String(active||"this name")));
        else if(yT!=null){ parts.push(ln(xL,yAt(lastC)||yT,Math.min(xEnd,xL+120),yT,"#00e5ff",1,"3 3")); parts.push(ln(xL,yT,xEnd,yT,"#00e5ff",1.4,"6 4"));
          parts.push(tx(Math.min(xL+8,xEnd-230),yT-5,"#00e5ff","Analyst target "+fmt(tg.target)+(tg.upsidePct!=null?" ("+(tg.upsidePct>=0?"+":"")+tg.upsidePct.toFixed(1)+"%)":"")+(tg.analysts?" · "+tg.analysts+" analysts":"")+(tg.rating?" · "+tg.rating:"")+(tg.asOf?" · "+tg.asOf:""))); }
        else parts.push(tx(Math.max(4,xL-250),40,"#00e5ff","Analyst target "+fmt(tg.target)+" is off the visible price range"));
      }
    }
  }
  function paintPat(){
    var svg=document.getElementById("patov");
    var pane=document.getElementById("chart");
    if(!svg && pane){
      svg=document.createElementNS("http://www.w3.org/2000/svg","svg");
      svg.id="patov";
      var draw=document.getElementById("draw");
      if(draw) pane.insertBefore(svg, draw); else pane.appendChild(svg);
    }
    if(!svg) return;
    var packs=[];
    if(INDS.some(function(i){ return i.id==="pats"&&i.on&&!i.hide; }) && lastPatPack) packs.push(lastPatPack);
    if(INDS.some(function(i){ return i.id==="sdmd"&&i.on&&!i.hide; }) && lastSdPack) packs.push(lastSdPack);
    if(INDS.some(function(i){ return i.id==="sr"&&i.on&&!i.hide; }) && lastSrPack) packs.push(lastSrPack);
    if(INDS.some(function(i){ return i.id==="fvg"&&i.on&&!i.hide; }) && lastFvgPack) packs.push(lastFvgPack);
    if(INDS.some(function(i){ return i.id==="eqh"&&i.on&&!i.hide; }) && lastEqhPack) packs.push(lastEqhPack);
    if(INDS.some(function(i){ return i.id==="or15"&&i.on&&!i.hide; }) && lastOrPack) packs.push(lastOrPack);
    if(INDS.some(function(i){ return i.id==="sweep"&&i.on&&!i.hide; }) && lastSweepPack) packs.push(lastSweepPack);
    if(INDS.some(function(i){ return i.id==="oblock"&&i.on&&!i.hide; }) && lastObPack) packs.push(lastObPack);
    if(INDS.some(function(i){ return i.id==="hvn"&&i.on&&!i.hide; }) && lastHvnPack) packs.push(lastHvnPack);
    var ichOn=INDS.some(function(i){ return i.id==="ich"&&i.on&&!i.hide; });
    var sessOn=INDS.some(function(i){ return i.id==="sess"&&i.on&&!i.hide; });
    var gsessOn=INDS.some(function(i){ return i.id==="gsess"&&i.on&&!i.hide; });
    var sepOn=INDS.some(function(i){ return i.id==="sep"&&i.on&&!i.hide; });
    var proOn=INDS.some(function(i){ return (i.id==="xrng"||i.id==="anrt")&&i.on&&!i.hide; });
    var areaOn=!!window.jhSrAreasSvg && INDS.some(function(i){ return (i.id==="resarea"||i.id==="suparea")&&i.on&&!i.hide; });
    var trOn=!!(window.JHSix&&window.JHSix.trendSvg) && OSC.some(function(o){ return o.id==="xtrend"&&o.on&&!o.hide; }); /* 2026-12-22 Trend: stretches + range boxes on the price chart */
    if((!packs.length && !ichOn && !sessOn && !gsessOn && !sepOn && !proOn && !areaOn && !trOn) || !chart || !mainSeries){ svg.innerHTML=""; return; }
    var box=document.getElementById("chart");
    var w=box?box.clientWidth:0, h=box?box.clientHeight:0;
    svg.setAttribute("viewBox","0 0 "+w+" "+h); svg.setAttribute("width",w); svg.setAttribute("height",h);
    var parts=[], a, b;
    if(trOn) parts.push(window.JHSix.trendSvg(lastBars, {w:w,h:h,xy:xy}));
    if(gsessOn && lastGSess) paintGlobalSess(parts, h, lastGSess);
    if(sepOn && lastSeps) paintSeps(parts, h, lastSeps);
    if(sessOn) paintSessionShade(parts, h);
    if(ichOn) paintIchCloud(parts);
    if(proOn) paintProTools(parts, w, h);
    packs.forEach(function(pack){
      (pack.zones||[]).forEach(function(z){
        a=xy(z.t0, z.hi); b=xy(z.t1, z.lo);
        if(!a||!b) return;
        var x=Math.min(a.x,b.x), y=Math.min(a.y,b.y), ww=Math.abs(b.x-a.x), hh=Math.abs(b.y-a.y);
        if(ww<2||hh<1) return;
        var zStroke=z.stroke||(z.kind==="dem"?UP:DN);
        parts.push('<rect x="'+x+'" y="'+y+'" width="'+ww+'" height="'+hh+'" fill="'+(z.color||"rgba(8,153,129,.14)")+'" stroke="'+zStroke+'" stroke-width="0.8" stroke-opacity=".55"/>');
        parts.push(tx(x+4, y+12, z.labc||zStroke, z.lab||""));
      });
      (pack.lines||[]).forEach(function(z){
        a=xy(z.t0, z.px); b=xy(z.t1, z.px);
        if(!a||!b) return;
        var dash=z.dash && z.dash!=="0"?z.dash:"";
        var wln=z.w||(z.kind==="tgt"?1.35:1);
        parts.push(ln(a.x, a.y, b.x, b.y, z.color||"#787b86", wln, dash));
        if(z.lab && !(pack===lastPatPack && b.x<0)){
          var lx=Math.min(Math.max(b.x+4, 8), (w||800)-56);
          var ly=b.y+(z.kind==="tgt"?-4:-3);
          parts.push(tx(lx, ly, z.color||"#787b86", z.lab));
        }
      });
      (pack.shapes||[]).forEach(function(z){
        if(z.kind==="poly"){ var pp=(z.pts||[]).map(function(q){ return xy(q.t,q.p); }); for(var pi=1;pi<pp.length;pi++){ if(pp[pi-1]&&pp[pi]) parts.push(ln(pp[pi-1].x,pp[pi-1].y,pp[pi].x,pp[pi].y,z.color||UP,z.w||1.2,z.dash||"")); } return; }
        if(z.kind!=="db") return;
        var p1=xy(z.t1, z.p1), p2=xy(z.t2, z.p2), n1=xy(z.t1, z.neck), n2=xy(z.t2, z.neck);
        if(p1&&n1) parts.push(ln(p1.x,p1.y,n1.x,n1.y,z.color||UP,1.2));
        if(n1&&n2) parts.push(ln(n1.x,n1.y,n2.x,n2.y,z.color||UP,1.2));
        if(n2&&p2) parts.push(ln(n2.x,n2.y,p2.x,p2.y,z.color||UP,1.2));
        if(p1) parts.push(tx(p1.x-8, p1.y+12, z.color||UP, "W"));
      });
    });
    if(packs.indexOf(lastPatPack)>=0 && (w||0)>=700 && lastPatPack.live && lastPatPack.live.length){
      /* Patterns now: one line per live pattern with its price target and expected move */
      var pnX=Math.max(230,Math.round((w||800)*0.3)), pnMax=Math.max(30,Math.floor(((w||800)-pnX-70)/6.7));
      lastPatPack.live.slice(0,3).forEach(function(x,pi){
        var t=(pi?"":"Patterns now: ")+x.text; if(t.length>pnMax) t=t.slice(0,pnMax-1)+"\u2026";
        parts.push(tx(pnX,16+pi*15,x.tone==="bad"?"#f23645":(x.tone==="good"?"#22ab94":"#26c6da"),t));
      });
    }
    if(areaOn) parts.push(window.jhSrAreasSvg(lastBars, INDS, {w:w,h:h,xy:xy}));
    svg.innerHTML=parts.join("");
    if(window.JHLabels&&JHLabels.clear) JHLabels.clear(svg,{bars:lastBars,xy:xy});
  }

  function paintVolTape(){
    var host=document.getElementById("voltape");
    var pane=document.getElementById("chart");
    if(!host && pane){
      host=document.createElement("div");
      host.id="voltape";
      pane.appendChild(host);
    }
    if(!host) return;
    var on=INDS.some(function(i){ return i.id==="voltape"&&i.on&&!i.hide; });
    if(!on || !volSeries || !volTapeEvents.length || !chart){ host.innerHTML=""; return; }
    var vr=null, boxW=pane?pane.clientWidth:0, boxH=pane?pane.clientHeight:0;
    try{ vr=chart.timeScale().getVisibleRange(); }catch(e){}
    var barPx=6;
    try{
      var lr=chart.timeScale().getVisibleLogicalRange();
      if(lr && lr.to>lr.from) barPx=(boxW||800)/Math.max(1, lr.to-lr.from);
    }catch(e){}
    if(barPx<1.2){ host.innerHTML=""; return; }
    var names={capit:"Capitulation",sc:"Selling Climax",bc:"Buying Climax",hugebuy:"Huge Buy",breakout:"Confirmed Breakout",evr:"Effort vs Result",sv:"Stopping Volume",abs:"Absorption",hb:"Hidden Buying",hs:"Hidden Selling",bottom:"Bottom",top:"Top",eoa:"End of accumulation",eod:"End of distribution",revup:"Trend reverse up",revdn:"Trend reverse down"};
    var html="", i;
    var major={bottom:1,top:1,eoa:1,eod:1,revup:1,revdn:1,capit:1,sc:1,bc:1,sv:1,abs:1};
    if(barPx<2.6) major={bottom:1,top:1,sc:1,capit:1,eoa:1,eod:1};
    var prio={bottom:12,top:12,sc:11,eoa:10,eod:10,revup:9,revdn:9,capit:8,bc:7,sv:4,abs:4};
    var placed=[];
    var minGap=barPx<2.6?80:42;
    for(i=0;i<volTapeEvents.length;i++){
      var e=volTapeEvents[i];
      if(!major[e.kind]) continue;
      if(vr && (e.time<vr.from || e.time>vr.to)) continue;
      var x=chart.timeScale().timeToCoordinate(e.time);
      var y=volSeries.priceToCoordinate(e.vol);
      if(x==null||y==null) continue;
      if(boxW && (x<8 || x>boxW-8)) continue;
      if(y < 4) continue;
      var pr=prio[e.kind]||1, clash=-1, pi;
      for(pi=0;pi<placed.length;pi++){
        if(Math.abs(x-placed[pi].x)<minGap){ clash=pi; break; }
      }
      if(clash>=0){
        if(pr<=placed[clash].pr) continue;
        placed.splice(clash,1);
      }
      var tip=(names[e.kind]||e.label)+(e.rvol?" · RVOL "+e.rvol.toFixed(1)+"×":"")+(e.score?" · score "+e.score.toFixed(1):"")+" · click ? for the desk read";
      placed.push({x:x,y:y,e:e,pr:pr,tip:tip});
    }
    for(i=0;i<placed.length;i++){
      var p=placed[i];
      html+="<i data-kind=\""+p.e.kind+"\" title=\""+p.tip+"\" style=\"left:"+Math.round(p.x)+"px;top:"+Math.round(p.y)+"px;color:"+p.e.color+"\">"+p.e.label+"<em>?</em></i>";
    }
    host.innerHTML=html;
    if(!host.dataset.helpBound){
      host.dataset.helpBound="1";
      host.addEventListener("click", function(ev){
        var n=ev.target.closest("[data-kind]");
        if(!n) return;
        ev.preventDefault(); ev.stopPropagation();
        if(window.jhInduxHelp) window.jhInduxHelp(n.getAttribute("data-kind"));
      });
    }
  }
  function deskShelves(d){
    function empty(note){
      return {markers:[], zones:[], lines:[], shapes:[], rails:[], note:note||"short", legend:"", legendPts:[], vtimes:[]};
    }
    if(!d||d.length<30) return empty("short");
    var n=d.length, last=d[n-1], prev=d[Math.max(0,n-2)];
    var barSec=Math.max(1, last.time-prev.time);
    var intra=barSec<20*3600;
    var dailyish=barSec>=20*3600;
    function atrAt(i){
      var s=0, c=0, j, tr, a=Math.max(1, i-14);
      for(j=a;j<=i;j++){
        tr=Math.max(d[j].high-d[j].low, Math.abs(d[j].high-d[j-1].close), Math.abs(d[j].low-d[j-1].close));
        if(isFinite(tr)&&tr>=0){ s+=tr; c++; }
      }
      return c?s/c:(last.close?Math.abs(last.close)*0.01:1);
    }
    var atr=atrAt(n-1);
    if(!(atr>0)||!isFinite(atr)) atr=Math.abs(last.close)*0.01||1;
    var minor=harvest(intra?4:6, atr*0.45);
    var major=harvest(intra?12:18, atr*1.05);
    var highs=minor.h.concat(major.h), lows=minor.l.concat(major.l);
    function harvest(len, minProm){
      var outH=[], outL=[], ii, jj;
      function piv(idx, kind){
        var px=kind==="h"?d[idx].high:d[idx].low, lo=1e99, hi=-1e99;
        for(jj=idx-len;jj<=idx+len;jj++){
          if(jj<0||jj>=n) return false;
          if(jj!==idx){
            if(kind==="h"&&d[jj].high>px) return false;
            if(kind==="l"&&d[jj].low<px) return false;
          }
          if(d[jj].low<lo) lo=d[jj].low;
          if(d[jj].high>hi) hi=d[jj].high;
        }
        return kind==="h"?(px-lo)>=minProm:(hi-px)>=minProm;
      }
      for(ii=len;ii<n-len;ii++){
        if(piv(ii,"h")) outH.push({i:ii, px:d[ii].high, t:d[ii].time});
        if(piv(ii,"l")) outL.push({i:ii, px:d[ii].low, t:d[ii].time});
      }
      return {h:outH, l:outL};
    }
    function cluster(pivots){
      if(!pivots.length) return [];
      var sorted=pivots.slice().sort(function(a,b){ return a.px-b.px; });
      var groups=[], g=null;
      sorted.forEach(function(p){
        if(!g||Math.abs(p.px-g.mean)>atr*0.12){
          g={pts:[p], sum:p.px, mean:p.px, last:p.i};
          groups.push(g);
        } else {
          g.pts.push(p); g.sum+=p.px; g.mean=g.sum/g.pts.length;
          if(p.i>g.last) g.last=p.i;
        }
      });
      return groups;
    }
    var maxDist=Math.max(atr*16, Math.abs(last.close)*0.28);
    function shelfPx(pts, side){
      var px=side==="res"?-1e99:1e99, t;
      for(t=0;t<pts.length;t++){
        if(side==="res"){ if(pts[t].px>px) px=pts[t].px; }
        else if(pts[t].px<px) px=pts[t].px;
      }
      return px;
    }
    function pushLevel(pts, forced){
      if(!pts||!pts.length) return;
      var mean=0, touch=0, t;
      for(t=0;t<pts.length;t++){ mean+=pts[t].px; if(pts[t].i>touch) touch=pts[t].i; }
      mean/=pts.length;
      var side=forced||(mean>=last.close?"res":"sup");
      var px=shelfPx(pts, side);
      if(!(px>0)||!isFinite(px)||Math.abs(px-last.close)<atr*0.08) return;
      if(Math.abs(px-last.close)>maxDist) return;
      bag.push({px:px, side:side, n:pts.length, last:touch, dist:Math.abs(px-last.close)});
    }
    var bag=[];
    cluster(lows).forEach(function(g){ pushLevel(g.pts); });
    cluster(highs).forEach(function(g){ pushLevel(g.pts); });
    function pick(side){
      var rows=bag.filter(function(r){ return r.side===side; });
      rows.sort(function(a,b){ return (b.n-a.n)||(a.dist-b.dist); });
      var kept=[], i, j, ok;
      for(i=0;i<rows.length&&kept.length<10;i++){
        ok=true;
        for(j=0;j<kept.length;j++) if(Math.abs(kept[j].px-rows[i].px)<atr*0.22) ok=false;
        if(ok) kept.push(rows[i]);
      }
      return kept;
    }
    var sup=pick("sup"), res=pick("res");
    var rails=[];
    function pushRail(lv){
      var title=(lv.side==="sup"?"S":"R")+(lv.n>=2?" "+Math.min(lv.n,9):"");
      rails.push({px:lv.px, color:lv.side==="sup"?"#089981":"#f23645", title:title, dash:lv.n>=2?0:1});
    }
    sup.forEach(pushRail);
    res.forEach(pushRail);
    if(dailyish){
      var wb=weekBars(d);
      if(wb&&wb.length>=3){
        var done=wb.slice(0,-1), wh=null, wl=null, k;
        for(k=done.length-1;k>=0&&k>=done.length-26;k--){
          if(wh==null&&done[k].high>last.close&&done[k].high-last.close<=maxDist) wh=done[k].high;
          if(wl==null&&done[k].low<last.close&&last.close-done[k].low<=maxDist) wl=done[k].low;
        }
        function near(px){
          var q;
          for(q=0;q<rails.length;q++) if(Math.abs(rails[q].px-px)<=atr*0.4) return true;
          return false;
        }
        if(wh!=null&&!near(wh)) rails.push({px:wh, color:"#2962ff", title:"WH", dash:1});
        if(wl!=null&&!near(wl)) rails.push({px:wl, color:"#2962ff", title:"WL", dash:1});
      }
    }
    var bits=rails.map(function(r){ return r.title; });
    var legend=bits.join(" · ")||"no level";
    var anchor=rails.length?rails[0].px:last.close;
    return {markers:[], zones:[], lines:[], shapes:[], rails:rails, note:legend, legend:legend, legendPts:[{time:last.time, value:anchor}], vtimes:[]};
  }

  /* 2026-11-23 · indicator controls. What makes a study close, hide and show every time:
     - neither the legend nor an indicator window is rebuilt under a held button, so a press is never lost to a repaint
     - Volume has a real eye (hide and show) beside its cross (remove), and a removed Volume stays removed
     - an indicator placed on the price chart has the same eye as the rest
     - a lit row in the Indicators list switches that study off (a hidden one is shown first)
     - indicator windows share the room with the price chart and scroll when there are many, so each one stays in reach
     - a new window follows the zoom of the price chart, bar for bar, in place of changing it
     - the retired studio store follows the saved layout, so a reload cannot bring a closed study back */
  var ctlInstalled=false, legendHeld=false, legendLate=null, paneHeld=false, paneLate=false, heldT=null;
  function tapeWantsVolume(){ return INDS.some(function(i){ return i.id==="voltape"&&i.on; }); }
  function volumeWanted(){ return volOn || tapeWantsVolume(); }
  function mirrorStudio(lay){
    try{
      var raw=localStorage.getItem("jh-chart-ind-layout-v1"); if(raw==null) return;
      var st=JSON.parse(raw); if(!st||typeof st!=="object") return;
      var changed=false;
      Object.keys(st).forEach(function(id){
        var row=st[id]; if(!row||typeof row!=="object"||row.on==null) return;
        var live=INDS.filter(function(i){ return i.id===id; })[0], want;
        if(live) want=!!live.on;
        else if(lay&&lay.inds){ var kept=lay.inds.filter(function(x){ return x&&x.id===id; })[0]; want=!!(kept&&kept.on); }
        else return;
        if(!!row.on!==want){ row.on=want; changed=true; }
      });
      if(changed) localStorage.setItem("jh-chart-ind-layout-v1", JSON.stringify(st));
    }catch(eMs){}
  }
  function fitPanes(){
    var wrap=document.getElementById("oscwrap"), stage=document.getElementById("stage");
    if(!wrap||!stage||!stage.parentNode) return;
    var panes=[].slice.call(wrap.querySelectorAll(".osc")), col=stage.parentNode, used=0, k;
    function roomy(){ if(col.dataset&&col.dataset.jhShort==="1"){ stage.style.minHeight=""; col.style.overflowY=""; delete col.dataset.jhShort; } }
    if(!panes.length){ wrap.style.maxHeight=""; wrap.style.overflowY=""; stage.style.paddingRight=""; roomy(); return; }
    for(k=0;k<col.children.length;k++){
      var kid=col.children[k]; if(kid===stage||kid===wrap) continue;
      var cs=window.getComputedStyle(kid); if(cs.display==="none"||cs.position==="absolute"||cs.position==="fixed") continue;
      used+=kid.offsetHeight;
    }
    var avail=col.clientHeight-used;
    if(!(avail>=410)){
      /* a short column (a phone held upright): there is nothing to share. The price chart keeps 220 px and the column scrolls down to the windows. */
      stage.style.minHeight="220px"; col.style.overflowY="auto"; if(col.dataset) col.dataset.jhShort="1";
      wrap.style.maxHeight=""; wrap.style.overflowY=""; stage.style.paddingRight="";
      panes.forEach(function(p){ p.style.flex="none"; });
      return;
    }
    roomy();
    var room=Math.max(190, avail-Math.max(220, Math.round(avail*0.4)));
    var fixed=0, soft=[];
    [].forEach.call(wrap.children, function(el){
      if(!el.classList||!el.classList.contains("osc")){ fixed+=el.offsetHeight||0; return; }
      if(el.dataset.hid==="1"){ fixed+=el.offsetHeight||24; return; }
      if(!el.dataset.want) el.dataset.want=String(Math.round(parseFloat(el.style.height)||el.getBoundingClientRect().height||240));
      var id=el.getAttribute("data-oid"), o=OSC.filter(function(x){ return x.id===id; })[0];
      if(o && o.externalPane!==true && !(o.h>=160)) soft.push(el);
      else fixed+=Math.round(parseFloat(el.style.height)||+el.dataset.want);
    });
    if(soft.length){
      var each=Math.floor((room-fixed)/soft.length);
      soft.forEach(function(el){
        var h=Math.max(160, Math.min(+el.dataset.want, each));
        if(Math.round(parseFloat(el.style.height))!==h) el.style.height=h+"px";
      });
    }
    panes.forEach(function(p){ p.style.flex="none"; });
    wrap.style.maxHeight=room+"px"; wrap.style.overflowY="auto"; wrap.style.overflowX="hidden";
    var bar=wrap.offsetWidth-wrap.clientWidth;
    stage.style.paddingRight=bar>0?bar+"px":"";
  }
  function paneNote(wrap){
    if(!wrap) return;
    var rest=OSC.filter(function(o){ return o.on && o.externalPane!==true; }).slice(6);
    if(!rest.length) return;
    var note=document.createElement("div"); note.className="osc-more";
    note.innerHTML="<span>Six indicator windows fit under the chart. Switched on, not shown:</span>"+rest.map(function(o){
      return "<button type=button data-more='"+escHtml(o.id)+"' title='Remove "+escHtml(o.n)+"'>"+escHtml(o.n)+" ×</button>";
    }).join("");
    note.onclick=function(ev){
      var b=ev.target&&ev.target.closest?ev.target.closest("[data-more]"):null; if(!b) return;
      var o=OSC.filter(function(x){ return x.id===b.getAttribute("data-more"); })[0]; if(!o) return;
      o.on=false; o.hide=false; saveLay(); if(lastBars.length) paint(lastBars);
    };
    wrap.appendChild(note);
  }
  function afterPanes(wrap){
    try{ paneNote(wrap); }catch(eN){}
    try{ fitPanes(); }catch(eF){}
    try{ paneKeepInView(); }catch(eK){}
    try{
      var mr=chart.timeScale().getVisibleLogicalRange(), mw=0;
      try{ mw=chart.priceScale("right").width()||0; }catch(eW){}
      oscCharts.forEach(function(x){
        try{ if(mw>0) x.priceScale("right").applyOptions({ minimumWidth:mw }); }catch(eP){}
        try{ if(mr&&mr.from!=null&&mr.to!=null) x.timeScale().setVisibleLogicalRange(mr); }catch(eR){}
      });
    }catch(eA){}
  }
  function dressLegend(){
    var host=document.getElementById("legend"); if(!host) return;
    var vr=host.querySelector(".leg-row[data-kind=vol]");
    if(vr){
      var ve=vr.querySelector("[data-act=eye]");
      if(volHide){ vr.classList.add("dim"); if(ve){ ve.textContent="○"; ve.title="Show Volume"; } }
      else if(ve) ve.title="Hide Volume";
    }
    [].forEach.call(host.querySelectorAll(".leg-row[data-kind=dock]"), function(row){
      if(row.querySelector("[data-act=eye]")) return;
      var o=OSC.filter(function(x){ return x.id===row.getAttribute("data-id"); })[0];
      var eye=document.createElement("button");
      eye.type="button"; eye.className="leg-dock"; eye.setAttribute("data-act","eye"); eye.title="Visibility"; eye.textContent=o&&o.hide?"○":"◉";
      row.insertBefore(eye, row.querySelector("[data-act=dn]"));
    });
  }
  function installIndicatorControls(){
    if(ctlInstalled||typeof document==="undefined"||!document.head) return;
    ctlInstalled=true;
    var css=document.createElement("style"); css.id="jh-ind-ctl-css";
    css.textContent="#oscwrap .osc-head .leg-ops{opacity:1}"+
      "#oscwrap .osc.osc-hid{overflow:hidden}#oscwrap .osc.osc-hid .osc-n,#oscwrap .osc.osc-hid .osc-v{opacity:.45}"+
      "#oscwrap .osc-more{display:flex;flex-wrap:wrap;align-items:center;gap:6px;padding:5px 8px;font-size:11px;color:#b2b5be;border-top:1px solid #2a2e39;flex:none}"+
      "#oscwrap .osc-more button{padding:1px 7px;border:1px solid #434651;border-radius:3px;color:#d1d4dc;font-size:11px}"+
      "#oscwrap .osc-more button:hover{border-color:#f23645;color:#fff}"+
      "#oscwrap{scrollbar-width:thin}#oscwrap::-webkit-scrollbar{width:8px}#oscwrap::-webkit-scrollbar-thumb{background:#434651;border-radius:4px}"+
      "#legend .leg-dock[data-act=eye]{color:#787b86}";
    document.head.appendChild(css);
    var innerLegend=renderLegend;
    renderLegend=function(atTime){
      if(legendHeld){ legendLate={at:atTime}; return; }
      innerLegend(atTime);
      try{ dressLegend(); }catch(eD){}
    };
    function letGo(){
      if(!legendHeld&&!paneHeld) return;
      clearTimeout(heldT);
      setTimeout(function(){
        legendHeld=false; paneHeld=false;
        if(paneLate){ paneLate=false; try{ if(lastBars.length){ paintOsc(lastBars); drawSVG(); } }catch(eP){} }
        if(legendLate){ var at=legendLate.at; legendLate=null; try{ renderLegend(at); }catch(eL){} }
      }, 0);
    }
    function hold(pane){
      return function(ev){
        if(!(ev.target&&ev.target.closest&&ev.target.closest("button"))) return;
        if(pane) paneHeld=true; else legendHeld=true;
        // The hold ends when the button comes up.  The timer is only for a release the page never hears of; at 1.5 s it
        // fired first on a long chart (6,990 daily bars repaint for a second or two) and the press was lost again.
        clearTimeout(heldT); heldT=setTimeout(letGo, 12000);
      };
    }
    var legHost=document.getElementById("legend"), paneHost=document.getElementById("oscwrap");
    if(paneHost) paneHost.addEventListener("pointerdown", hold(true), true);
    if(legHost){
      legHost.addEventListener("pointerdown", hold(false), true);
      legHost.addEventListener("click", function(ev){
        var btn=ev.target&&ev.target.closest?ev.target.closest("[data-act]"):null, row=btn?btn.closest(".leg-row"):null;
        if(!btn||!row) return;
        var kind=row.getAttribute("data-kind"), act=btn.getAttribute("data-act");
        if(kind==="vol" && (act==="eye"||act==="x")){
          ev.preventDefault(); ev.stopPropagation();
          if(act==="eye") volHide=!volHide;
          else {
            var tapeOn=tapeWantsVolume();
            volOn=false; volHide=tapeOn;
            if(tapeOn) toast("Volume hidden. Volume Tape is still on, so its row stays; the eye brings the bars back.");
          }
          try{ window.volOn=volOn; }catch(eV){}
          saveLay();
          if(lastBars.length) paint(lastBars); else renderLegend();
        } else if(kind==="dock" && act==="eye"){
          ev.preventDefault(); ev.stopPropagation();
          var o=OSC.filter(function(x){ return x.id===row.getAttribute("data-id"); })[0]; if(!o) return;
          o.hide=!o.hide; saveLay();
          if(lastBars.length) paint(lastBars);
        }
      }, true);
    }
    window.addEventListener("pointerup", letGo, true);
    window.addEventListener("pointercancel", letGo, true);
    window.addEventListener("blur", letGo);
    document.addEventListener("pointermove", function(ev){ if((legendHeld||paneHeld) && ev.buttons===0) letGo(); }, true);
    document.addEventListener("click", function(ev){
      var t=ev.target; if(!t||!t.closest) return;
      var b=t.closest("#indlist [data-add]"); if(!b) return;
      if(t.closest("[data-star]")||t.closest("[data-help]")) return;
      var id=b.getAttribute("data-add");
      if(id==="vol"){
        if(!volOn||volHide) return;
        ev.preventDefault(); ev.stopPropagation();
        volOn=false; volHide=false; try{ window.volOn=volOn; }catch(eV2){}
      } else {
        var item=(b.getAttribute("data-osc")==="1"?OSC:INDS).filter(function(x){ return x.id===id; })[0];
        if(!item||!item.on||item.hide) return;
        ev.preventDefault(); ev.stopPropagation();
        item.on=false; item.hide=false;
      }
      b.classList.remove("on");
      saveLay();
      if(lastBars.length) paint(lastBars);
    }, true);
    try{
      var box=document.getElementById("chart"), boxRaf=0;
      if(box && typeof ResizeObserver!=="undefined") new ResizeObserver(function(){
        cancelAnimationFrame(boxRaf);
        boxRaf=requestAnimationFrame(function(){ try{ if(lastBars.length){ refreshHiLoVP(); drawSVG(); paintPat(); paintVolTape(); } }catch(eB){} });
      }).observe(box);
    }catch(eRo){}
    try{
      var ow=document.getElementById("oscwrap"), fitRaf=0;
      var refit=function(){ cancelAnimationFrame(fitRaf); fitRaf=requestAnimationFrame(function(){ try{ fitPanes(); }catch(eFp){} }); };
      if(ow && typeof MutationObserver!=="undefined") new MutationObserver(refit).observe(ow,{childList:true});
      window.addEventListener("resize", refit);
    }catch(eMo){}
  }
  function ensureChartUi(){
    try{ installChartPatches(); }catch(ePatch){}
    try{ installIndicatorControls(); }catch(eCtl){}
    if(typeof document==="undefined"||!document.getElementById||!document.head) return;
    if(document.getElementById("jh-fs-css")) return;
    function chartFeedSource(sym){
      sym=String(sym||"");
      if(/^FRED:/i.test(sym)) return "FRED · warehouse /series";
      if(/^NYFED:/i.test(sym)) return "NY Fed · warehouse /series";
      if(/^CQSNAP:/i.test(sym)) return "CryptoQuant snapshot · no history bars";
      if(/^CQARM:/i.test(sym)) return "CryptoQuant · accepted history unavailable";
      if(/^CQDOC:/i.test(sym)) return "CryptoQuant catalog · not harvested";
      if(/^CQ:/i.test(sym)) return "CryptoQuant harvest file";
      if(/^CISS:/i.test(sym)) return "ECB CISS · warehouse";
      if(/^DESK:/i.test(sym)) return "JustHodl desk file";
      if(/^DATA:|^provider:/i.test(sym)) return "Provider catalog · not a price tape";
      if(window.JHChartCatalog && window.JHChartCatalog.isWarehouse && window.JHChartCatalog.isWarehouse(sym)) return sym.split(":")[0]+" · warehouse /series";
      var cls=classifySym(sym);
      if(cls==="crypto") return "Yahoo "+yahooSym(bare(sym))+" · USD volume · warehouse if banked";
      if(cls==="fx") return "Yahoo FX · warehouse if banked";
      if(cls==="macro"||cls==="economy") return "Warehouse /series";
      if(/^\^/.test(sym)||sym==="DX-Y.NYB") return "Yahoo index";
      return "Warehouse OHLC · Yahoo if the bank is empty";
    }
    function dockPts(o){
      var bars=lastBars||[];
      if(!o||!bars.length) return [];
      if(o.id==="rsi") return rsi(bars, o.p||14);
      if(o.id==="macd") return macd(bars, o.p||12, o.p2||26, o.p3||9).map(function(p){ return {time:p.time,value:p.macd}; });
      if(o.id==="stoch") return (stochFull(bars, o.p||14, 3, 3).k)||[];
      if(o.id==="atr") return atr(bars,o.p||14);
      if(o.id==="cci") return cci(bars,o.p||20);
      if(o.id==="willr") return willr(bars,o.p||14);
      if(o.id==="mfi") return mfi(bars,o.p||14);
      if(o.id==="obv") return obv(bars);
      if(o.id==="mom") return mom(bars,o.p||10);
      if(o.id==="roc") return roc(bars,o.p||12);
      if(o.id==="adx") return adx(bars, o.p||14);
      if(o.id==="cmf") return cmf(bars,o.p||20);
      if(o.id==="uo") return uo(bars);
      if(o.id==="cmo") return cmo(bars,o.p||14);
      if(o.id==="rvol") return rvolSeries(bars, o.p||20)||[];
      return [];
    }
    function installChartPatches(){
      if(ensureChartUi.patchesInstalled) return;
      ensureChartUi.patchesInstalled=true;
      var origLeg=renderLegend;
      renderLegend=function(atTime){
        origLeg(atTime);
        var host=document.getElementById("legend");
        if(!host) return;
        var stale=host.querySelectorAll("[data-kind=dock]"), si;
        for(si=0;si<stale.length;si++) if(stale[si].parentNode) stale[si].parentNode.removeChild(stale[si]);
        var place={};
        try{ place=JSON.parse(localStorage.getItem("jh-osc-place")||"{}")||{}; }catch(eP){ place={}; }
        var t=atTime, last=lastBars&&lastBars.length?lastBars[lastBars.length-1]:null;
        if(t==null && last) t=last.time;
        OSC.forEach(function(o){
          if(!o||!o.on||place[o.id]!=="chart") return;
          var points=dockPts(o), n=valAt(points,t);
          if(o.id==="rvol"){
            var exact=points.find(function(point){return point.time===t;});
            n=exact&&typeof exact.value==="number"&&Number.isFinite(exact.value)?exact.value:null;
          }
          var row=document.createElement("div");
          row.className="leg-row"+(o.hide?" dim":"");
          row.setAttribute("data-kind","dock");
          row.setAttribute("data-id", o.id);
          if(o.id==="rvol"){
            var clock=new Date(t*1000), label=Number.isFinite(clock.getTime())?clock.toISOString().replace(".000Z","Z"):"time unavailable";
            row.title="Selected bar "+label+"; reported volume / prior "+(o.p||20)+"-bar mean";
          }
          row.innerHTML="<i class=leg-sw style=background:"+(o.c||"#2962ff")+"></i>"+
            "<span class=leg-n style=color:"+(o.c||"#2962ff")+">"+escHtml(o.n)+"</span>"+
            "<span class=leg-v>"+(o.id==="rvol"?(n==null?"Unavailable":escHtml((n>0&&n<0.01?"<0.01":n.toFixed(2))+"×")):(n==null||n===""?"":escHtml(fmt(n))))+"</span>"+
            "<button type=button class=leg-dock data-act=dn title='Move this indicator to the window below'>↓</button>"+
            "<button type=button class=leg-dock data-act=x title='Remove this indicator'>×</button>";
          host.appendChild(row);
          row.onclick=function(ev){
            ev.preventDefault(); ev.stopPropagation();
            var btn=ev.target&&ev.target.closest?ev.target.closest("[data-act]"):null;
            var act=btn?btn.getAttribute("data-act"):"";
            if(act!=="dn"&&act!=="x") return;
            try{
              var m=JSON.parse(localStorage.getItem("jh-osc-place")||"{}")||{};
              delete m[o.id];
              localStorage.setItem("jh-osc-place", JSON.stringify(m));
            }catch(eS){}
            if(act==="x"){ o.on=false; o.hide=false; try{ saveLay(); }catch(eL){} }
            else toast(o.n+" in the window below");
            if(lastBars.length) paint(lastBars);
          };
        });
      };
      var origRow=ssRowHtml;
      ssRowHtml=function(r,i){
        var html=origRow(r,i);
        var src=chartFeedSource(r&&r.s);
        var token="class=ss-ex>";
        var at=html.indexOf(token);
        if(at<0||!src) return html;
        var gt=at+token.length-1;
        var end=html.indexOf("</span>", gt);
        if(end<0) return html;
        return html.slice(0, gt+1)+escHtml(src)+html.slice(end);
      };
      var origOpen=openSymSearch;
      openSymSearch=function(pre, dest){
        var top=document.getElementById("symin");
        var box=document.getElementById("symsearch");
        var typing=!!(top && document.activeElement===top);
        var already=!!(box && /\bon\b/.test(box.className||"") && (box.dataset.dest||"chart")===(dest||"chart"));
        if(typing && already){
          var inp=document.getElementById("ssin");
          var q=pre!=null?pre:(top.value||"");
          if(inp) inp.value=q;
          ssSel=-1; ssChoice="";
          renderSymSearch(q);
          return;
        }
        origOpen(pre, dest);
      };
    }
    var st=document.createElement("style");
    st.id="jh-fs-css";
    st.textContent="html.jh-fs #watch,html.jh-fs #rail,html.jh-fs #rrail,html.jh-fs #quote,html.jh-fs #tape,html.jh-fs #etfhud,html.jh-fs #volhud,html.jh-fs .foot,html.jh-fs #mini,html.jh-fs #dock,html.jh-fs #replay,html.jh-fs #listfab{display:none!important}"+
      "html.jh-fs,html.jh-fs body{height:100%;overflow:hidden}html.jh-fs #app{height:100%;height:100dvh}html.jh-fs .row{flex:1;min-height:0;height:100%}html.jh-fs .main{min-height:0;height:100%}"+
      "html.jh-fs #stage{flex:1 1 auto!important;min-height:0}"+
      "html.jh-fs #oscwrap.on{flex:none;min-height:0;max-height:none}"+
      "html.jh-fs #oscwrap .osc{flex:none;min-height:72px}"+
      "#jh-fs-exit{display:none;position:fixed;top:10px;right:12px;z-index:90;height:28px;padding:0 12px;border-radius:4px;background:#2962ff;color:#fff;font:600 12px IBM Plex Sans,sans-serif}"+
      "html.jh-fs #jh-fs-exit{display:inline-flex;align-items:center}"+
      "#btn-fs.on{color:#fff;background:#2962ff}"+
      "#vol-tools button{height:22px;padding:0 7px;border-radius:3px;background:rgba(19,23,34,.72);color:#d1d4dc;border:1px solid #2a2e39;font-size:12px}"+
      "#vol-tools button:hover{border-color:#2962ff;color:#fff}"+
      ".menu .irow button.fv{width:28px;flex:none;text-align:center;padding:7px 0;color:#787b86}.menu .irow button.fv.on{color:#f0b429}"+
      "#oscwrap .osc-head [data-act=vline],#oscwrap .osc-head [data-act=sr],#oscwrap .osc-head [data-act=fav]{color:#787b86;font-size:12px;padding:0 6px;line-height:1}"+
      "#oscwrap .osc-head [data-act=vline]:hover,#oscwrap .osc-head [data-act=sr]:hover,#oscwrap .osc-head [data-act=fav]:hover,#oscwrap .osc-head [data-act=vline].on,#oscwrap .osc-head [data-act=sr].on,#oscwrap .osc-head [data-act=fav].on{color:#f0b429}"+
      "html.jh-fs #tabbar,html.jh-fs #tfbar{display:flex!important;position:fixed;left:0;right:0;z-index:80;transform:translateY(-180px);transition:transform .14s ease;pointer-events:none}"+
      "html.jh-fs #tabbar{top:0}html.jh-fs #tfbar{top:48px}"+
      "html.jh-fs #favs.on{display:flex!important;position:fixed;left:0;right:0;top:100px;height:24px;z-index:80;transform:translateY(-180px);transition:transform .14s ease;pointer-events:none}"+
      "html.jh-fs.jh-fs-chrome #tabbar,html.jh-fs.jh-fs-chrome #tfbar,html.jh-fs.jh-fs-chrome #favs.on{transform:none;pointer-events:auto}"+
      "html.jh-fs.jh-fs-chrome #tfbar{box-shadow:0 10px 28px rgba(0,0,0,.45)}"+
      "html.jh-fs #menu,html.jh-fs #fly,html.jh-fs #modal,html.jh-fs #symsearch,html.jh-fs #cmdk,html.jh-fs #dtype,html.jh-fs #ctx,html.jh-fs #toast{z-index:120!important}"+
      "#oscwrap .osc-head [data-act=up],#oscwrap .osc-head [data-act=dn],#oscwrap .osc-head [data-act=shorter]{color:#d1d4dc;font-size:13px;padding:0 5px;line-height:1}"+
      "#oscwrap .osc-head [data-act=up]:hover,#oscwrap .osc-head [data-act=dn]:hover,#oscwrap .osc-head [data-act=shorter]:hover{color:#f0b429}"+
      "#jh-dock-inds{position:absolute;right:72px;top:8px;left:auto;z-index:40;display:flex;flex-direction:column;gap:4px;pointer-events:none}"+
      "#jh-dock-inds .jh-dock-ind{pointer-events:auto;display:flex;gap:8px;align-items:center;height:26px;padding:0 8px;background:rgba(19,23,34,.94);border:1px solid #434651;border-radius:3px;color:#d1d4dc;font:600 12px IBM Plex Sans,sans-serif;cursor:pointer}"+
      "#jh-dock-inds button{color:#f0b429;font-size:13px;font-weight:700;padding:0 6px}"+
      "#legend .leg-row[data-kind=dock]{pointer-events:auto}"+
      "#legend .leg-dock{display:inline-flex;align-items:center;justify-content:center;width:18px;height:18px;padding:0;margin-left:2px;color:#f0b429;font:700 13px/18px IBM Plex Sans,sans-serif;pointer-events:auto}"+
      "#legend .leg-dock[data-act=x]{color:#787b86}"+
      "#legend .leg-dock:hover{color:#fff;background:#2a2e39}"+
      "#symsearch .ss-hit{grid-template-columns:36px minmax(110px,1fr) minmax(110px,1fr) 28px!important;align-items:center}"+
      "#symsearch .ss-hit>.ss-logo{grid-column:1!important;grid-row:1!important}"+
      "#symsearch .ss-hit>span:first-of-type{grid-column:2!important;grid-row:1!important;min-width:0}"+
      "#symsearch .ss-hit .ss-ex{grid-column:3!important;grid-row:1!important;display:block;width:100%;min-width:110px;text-align:right;white-space:normal;overflow-wrap:anywhere}"+
      "#symsearch .ss-hit .ss-more,#symsearch .ss-hit .ss-check{grid-column:4!important;grid-row:1!important}";
    document.head.appendChild(st);
    function onFsEnd(){
      if(document.fullscreenElement||document.webkitFullscreenElement) return;
      document.documentElement.classList.remove("jh-fs");
      document.documentElement.classList.remove("jh-fs-chrome");
      var b=document.getElementById("btn-fs");
      if(b){ b.classList.remove("on"); b.textContent="Full"; }
      setTimeout(function(){ try{ window.dispatchEvent(new Event("resize")); drawSVG(); }catch(e){} }, 40);
    }
    document.addEventListener("fullscreenchange", onFsEnd);
    document.addEventListener("webkitfullscreenchange", onFsEnd);
    if(!document.documentElement.dataset.fsChrome){
      document.documentElement.dataset.fsChrome="1";
      document.addEventListener("mousemove", syncFsChrome);
    }
  }
  function syncFsChrome(ev){
    var root=document.documentElement;
    if(!root.classList.contains("jh-fs")){ root.classList.remove("jh-fs-chrome"); return; }
    var y=ev&&ev.clientY!=null?ev.clientY:9999;
    var open=root.classList.contains("jh-fs-chrome");
    var t=ev&&ev.target;
    var hold=false;
    var popIds=["menu","modal","symsearch","fly","cmdk","dtype"], pi, pel;
    for(pi=0;pi<popIds.length;pi++){
      pel=document.getElementById(popIds[pi]);
      if(pel&&/\bon\b/.test(pel.className||"")) hold=true;
    }
    pel=document.getElementById("ctx");
    if(pel&&(pel.style.display==="block"||/\bon\b/.test(pel.className||""))) hold=true;
    if(t&&t.closest){
      var box=t.closest("#menu,#modal,#symsearch,#fly,#ctx,#cmdk,#dtype,#tabbar,#tfbar,#favs");
      if(box&&(box.classList.contains("on")||box.id==="tabbar"||box.id==="tfbar"||box.id==="favs"||(box.id==="ctx"&&box.style.display==="block"))) hold=true;
    }
    var ae=document.activeElement;
    if(ae&&ae.closest&&ae.closest("#tabbar,#tfbar,#favs,#menu,#modal,#symsearch,#cmdk,#dtype")) hold=true;
    var limit=14;
    if(open&&!hold){
      var bottom=0, ids=["tabbar","tfbar","favs"], i, el, r;
      for(i=0;i<ids.length;i++){
        el=document.getElementById(ids[i]);
        if(!el||(el.id==="favs"&&!el.classList.contains("on"))) continue;
        r=el.getBoundingClientRect();
        if(r.bottom>bottom) bottom=r.bottom;
      }
      limit=(bottom>20?bottom:100)+12;
    }
    var show=hold||y<=limit;
    if(show) root.classList.add("jh-fs-chrome");
    else if(open) root.classList.remove("jh-fs-chrome");
  }

  function toggleChartFs(){
    ensureChartUi();
    var root=document.documentElement;
    var on=root.classList.contains("jh-fs");
    var app=document.getElementById("app");
    if(on){
      root.classList.remove("jh-fs");
      root.classList.remove("jh-fs-chrome");
      if(document.fullscreenElement){ try{ document.exitFullscreen(); }catch(e){} }
    } else {
      root.classList.add("jh-fs");
      if(app && !document.getElementById("jh-fs-exit")){
        var xb=document.createElement("button");
        xb.id="jh-fs-exit"; xb.type="button"; xb.textContent="Exit";
        xb.title="Leave fullscreen";
        xb.onclick=function(ev){ ev.preventDefault(); ev.stopPropagation(); toggleChartFs(); };
        app.appendChild(xb);
      }
      var req=root.requestFullscreen||root.webkitRequestFullscreen||(app&&(app.requestFullscreen||app.webkitRequestFullscreen));
      if(req){ try{ req.call(root.requestFullscreen||root.webkitRequestFullscreen?root:app); }catch(e){} }
    }
    var b=document.getElementById("btn-fs");
    if(b){ b.classList.toggle("on", !on); b.textContent=on?"Full":"Exit"; b.title=on?"Chart and indicators fill the screen":"Exit fullscreen"; }
    setTimeout(function(){ try{ window.dispatchEvent(new Event("resize")); drawSVG(); }catch(e){} }, 60);
    setTimeout(function(){ try{ window.dispatchEvent(new Event("resize")); drawSVG(); }catch(e){} }, 280);
  }
  function placeSyncedVLine(t){
    if(lockDraw){ toast("Drawings locked"); return; }
    if(t==null||!lastBars.length) return;
    var pt=snapPt(Number(t), lastBars[lastBars.length-1].close);
    var id=uid(), d={id:id,kind:"vline",points:[pt],color:drawColor,w:drawW||1};
    drawings.push(d); undo.push({op:"add",id:id,item:d}); redo=[];
    saveDraw(); drawSVG();
    toast("Vertical line · price and every pane");
  }
  function drawOscVLines(){
    var hosts=document.querySelectorAll("#oscwrap .osc-host");
    var lines=(!hideDraw&&drawings)||[];
    hosts.forEach(function(host){
      var svg=host.querySelector("svg.osc-vlines");
      var c=host.__jhChart;
      if(!svg) return;
      var w=host.clientWidth||0, h=host.clientHeight||0;
      if(!w||!h){ var box=host.getBoundingClientRect(); w=box.width; h=box.height; }
      svg.setAttribute("viewBox","0 0 "+w+" "+h);
      svg.setAttribute("width",w); svg.setAttribute("height",h);
      if(!c||hideDraw||!w){ svg.innerHTML=""; return; }
      var parts=[], i, d, x;
      for(i=0;i<lines.length;i++){
        d=lines[i];
        if(!d||d.hide||d.kind!=="vline"||!d.points||!d.points[0]) continue;
        try{ x=c.timeScale().timeToCoordinate(d.points[0].time); }catch(e){ x=null; }
        if(x==null) continue;
        parts.push('<line x1="'+x+'" y1="0" x2="'+x+'" y2="'+h+'" stroke="'+(d.color||"#2962ff")+'" stroke-width="'+(selDraw===d.id?2.4:(d.w||1))+'" />');
      }
      (studyVLines||[]).forEach(function(sv){
        var xs=null;
        try{ xs=c.timeScale().timeToCoordinate(sv.time); }catch(eSv){}
        if(xs==null) return;
        parts.push('<line x1="'+xs+'" y1="0" x2="'+xs+'" y2="'+h+'" stroke="'+(sv.color||"rgba(240,180,41,.8)")+'" stroke-width="1" stroke-dasharray="2 3" />');
      });
      svg.innerHTML=parts.join("");
    });
  }
  function drawSVG(){
    var svg=document.getElementById("draw"), box=document.getElementById("chart");
    if(!svg||!box) return;
    var w=box.clientWidth, h=box.clientHeight; svg.setAttribute("viewBox","0 0 "+w+" "+h); svg.setAttribute("width",w); svg.setAttribute("height",h);
    var parts=[], i, d;
    function paintFib(points, kind, color, into){
      if(!points||points.length<2||!mainSeries) return;
      var pA=points[0], pB=points[1];
      if(!pA||!pB||!isFinite(+pA.price)||!isFinite(+pB.price)) return;
      var ratios=kind==="fibext"?[0,0.618,1,1.272,1.618,2.618]:[0,0.236,0.382,0.5,0.618,0.786,1,1.618];
      var cols={"0":"#787b86","0.236":"#ef5350","0.382":"#ff9800","0.5":"#90a4ae","0.618":"#089981","0.786":"#2962ff","1":"#787b86","1.272":"#7e57c2","1.618":"#ab47bc","2.618":"#7e57c2"};
      var plotR=w;
      try{ var tw=chart&&chart.timeScale&&chart.timeScale().width(); if(tw>40) plotR=tw; }catch(eTw){}
      var a=xy(pA.time, pA.price), b=xy(pB.time, pB.price);
      if(a&&b) into.push(ln(a.x,a.y,b.x,b.y,color||"#d1d4dc",1));
      var xLeft=0, xRight=plotR;
      if(a&&b) xLeft=Math.max(0, Math.min(a.x,b.x));
      else if(a) xLeft=Math.max(0, a.x);
      else if(b) xLeft=Math.max(0, b.x);
      if(kind==="fibch"&&a&&b){ xLeft=Math.max(0, Math.min(a.x,b.x)); xRight=Math.min(plotR, Math.max(a.x,b.x)); }
      var specs=[], y382=null, y618=null, ri, price, y, key;
      for(ri=0;ri<ratios.length;ri++){
        price=pB.price+(pA.price-pB.price)*ratios[ri];
        if(!isFinite(price)) continue;
        try{ y=mainSeries.priceToCoordinate(price); }catch(eY){ y=null; }
        if(y==null||!isFinite(y)) continue;
        key=String(ratios[ri]);
        specs.push({r:ratios[ri], price:price, y:y, col:cols[key]||color||"#d1d4dc", strong:(ratios[ri]===0||ratios[ri]===1||ratios[ri]===0.382||ratios[ri]===0.618)});
        if(Math.abs(ratios[ri]-0.382)<1e-9) y382=y;
        if(Math.abs(ratios[ri]-0.618)<1e-9) y618=y;
      }
      if(kind!=="fibext"&&y382!=null&&y618!=null) into.push('<rect x="'+xLeft+'" y="'+Math.min(y382,y618)+'" width="'+Math.max(0,xRight-xLeft)+'" height="'+Math.abs(y618-y382)+'" fill="rgba(8,153,129,.12)" />');
      var placed=[], si, s, lab, labW, labX, ty, clash, guard, pi;
      for(si=0;si<specs.length;si++){
        s=specs[si];
        into.push(ln(xLeft, s.y, xRight, s.y, s.col, s.r===0.618?1.6:1, s.strong?"":"3 3"));
        lab=(s.r===0.5?"0.5":String(s.r))+"  "+fmt(s.price);
        labW=Math.max(54, lab.length*6.5+8);
        labX=Math.max(xLeft+4, xRight-labW-4);
        ty=s.y-4;
        if(ty<14) ty=s.y+12;
        for(guard=0;guard<6;guard++){
          clash=false;
          for(pi=0;pi<placed.length;pi++) if(Math.abs(placed[pi]-ty)<13) clash=true;
          if(!clash) break;
          ty+=13;
        }
        placed.push(ty);
        into.push('<rect x="'+labX+'" y="'+(ty-11)+'" width="'+labW+'" height="14" rx="2" fill="rgba(19,23,34,.82)" />');
        into.push('<text x="'+(labX+4)+'" y="'+ty+'" fill="'+s.col+'" font-size="11" font-family="IBM Plex Mono">'+String(lab).replace(/&/g,"&").replace(/</g,"<")+'</text>');
      }
    }
    if(hideDraw){ svg.innerHTML=""; try{ drawOscVLines(); }catch(e){} renderObj(); return; }
    for(i=0;i<drawings.length;i++){
      d=drawings[i]; if(d.hide) continue;
      var pts=(d.points||[]).map(function(p){ return xy(p.time,p.price); }).filter(Boolean);
      var hk=null; try{ hk=window.jhDrawPaint?window.jhDrawPaint(d,{w:w,h:h,sel:selDraw===d.id}):null; }catch(eHk){ hk=null; } /* 2026-12-17 jh-chart-drawpro.js paints the tools it owns */
      var c=d.color||drawColor, sw=selDraw===d.id?2.4:(d.w||drawW);
      var k=d.kind;
      if(hk!=null){ parts.push(hk); continue; }
      if(k==="hline" && pts[0]) parts.push(ln(0,pts[0].y,w,pts[0].y,c,sw));
      else if(k==="hray" && pts[0]) parts.push(ln(pts[0].x,pts[0].y,w,pts[0].y,c,sw));
      else if(k==="vline" && pts[0]) parts.push(ln(pts[0].x,0,pts[0].x,h,c,sw));
      else if(k==="crossline" && pts[0]){ parts.push(ln(0,pts[0].y,w,pts[0].y,c,sw,"4 3")); parts.push(ln(pts[0].x,0,pts[0].x,h,c,sw,"4 3")); }
      else if((k==="trend"||k==="ray"||k==="extended"||k==="infoline"||k==="angle"||k==="measure"||k==="arrow") && pts.length>=2){
        var a=pts[0], b=pts[1];
        if(k==="ray"){ var e=ext(a,b,w*2); b={x:e.x,y:e.y}; }
        if(k==="extended"){ var e2=ext(a,b,w*2), e3=ext(b,a,w*2); a=e3; b=e2; }
        parts.push(ln(a.x,a.y,b.x,b.y,c,sw));
        if(k==="arrow"){ var ang=Math.atan2(b.y-a.y,b.x-a.x); parts.push(ln(b.x,b.y,b.x-10*Math.cos(ang-0.4),b.y-10*Math.sin(ang-0.4),c,sw)); parts.push(ln(b.x,b.y,b.x-10*Math.cos(ang+0.4),b.y-10*Math.sin(ang+0.4),c,sw)); }
        if(k==="measure"||k==="infoline"||k==="angle"){
          var pct=d.points[0].price?((d.points[1].price-d.points[0].price)/d.points[0].price)*100:0;
          var dt=d.points[1].time-d.points[0].time;
          var nbar=0, vi; for(vi=0;vi<lastBars.length;vi++) if(lastBars[vi].time>=Math.min(d.points[0].time,d.points[1].time) && lastBars[vi].time<=Math.max(d.points[0].time,d.points[1].time)) nbar++;
          var lab=pct.toFixed(2)+"% · "+fmt(d.points[1].price-d.points[0].price)+" · "+Math.round(dt/86400)+"d · "+nbar+" bars";
          if(k==="angle"){ var ang2=Math.atan2(pts[0].y-pts[1].y, pts[1].x-pts[0].x)*180/Math.PI; lab=ang2.toFixed(1)+"° · "+lab; }
          parts.push(tx((pts[0].x+pts[1].x)/2,(pts[0].y+pts[1].y)/2-8,c,lab));
        }
      }
      else if((k==="channel"||k==="disjoint"||k==="flattop") && pts.length>=3){
        parts.push(ln(pts[0].x,pts[0].y,pts[1].x,pts[1].y,c,sw));
        var dy=k==="flattop"? (pts[2].y-pts[0].y) : (pts[2].y-pts[0].y);
        var dx=k==="disjoint"? (pts[2].x-pts[0].x)*0.15 : 0;
        parts.push(ln(pts[0].x+dx,pts[0].y+dy,pts[1].x+dx,pts[1].y+dy,c,sw,"4 3"));
      }
      else if((k==="pitchfork"||k==="schiff") && pts.length>=3){
        var mx=(pts[1].x+pts[2].x)/2, my=(pts[1].y+pts[2].y)/2;
        if(k==="schiff"){ mx=(pts[0].x+mx)/2; my=(pts[0].y+my)/2; }
        var e=ext(pts[0],{x:mx,y:my},w); parts.push(ln(pts[0].x,pts[0].y,e.x,e.y,c,sw));
        var dx=e.x-pts[0].x, dy=e.y-pts[0].y;
        parts.push(ln(pts[1].x,pts[1].y,pts[1].x+dx,pts[1].y+dy,c,sw,"4 3"));
        parts.push(ln(pts[2].x,pts[2].y,pts[2].x+dx,pts[2].y+dy,c,sw,"4 3"));
      }
      else if(k==="rect" && pts.length>=2){ var x=Math.min(pts[0].x,pts[1].x), y=Math.min(pts[0].y,pts[1].y); parts.push('<rect x="'+x+'" y="'+y+'" width="'+Math.abs(pts[1].x-pts[0].x)+'" height="'+Math.abs(pts[1].y-pts[0].y)+'" fill="'+c+'22" stroke="'+c+'" stroke-width="'+sw+'"/>'); }
      else if(k==="rrect" && pts.length>=2){ parts.push('<polygon points="'+pts[0].x+','+pts[0].y+' '+pts[1].x+','+pts[0].y+' '+pts[1].x+','+pts[1].y+' '+pts[0].x+','+pts[1].y+'" fill="'+c+'18" stroke="'+c+'" transform="rotate(12 '+((pts[0].x+pts[1].x)/2)+' '+((pts[0].y+pts[1].y)/2)+')"/>'); }
      else if((k==="ellipse"||k==="circle") && pts.length>=2){ var rx=Math.abs(pts[1].x-pts[0].x), ry=k==="circle"?rx:Math.abs(pts[1].y-pts[0].y); parts.push('<ellipse cx="'+pts[0].x+'" cy="'+pts[0].y+'" rx="'+rx+'" ry="'+ry+'" fill="'+c+'18" stroke="'+c+'"/>'); }
      else if(k==="arc" && pts.length>=2){ var r=Math.hypot(pts[1].x-pts[0].x,pts[1].y-pts[0].y); parts.push('<path d="M '+(pts[0].x-r)+' '+pts[0].y+' A '+r+' '+r+' 0 0 1 '+(pts[0].x+r)+' '+pts[0].y+'" fill="none" stroke="'+c+'"/>'); }
      else if((k==="rtop"||k==="rbot"||k==="resz"||k==="supz") && pts.length && window.jhArcDraw) parts.push(window.jhArcDraw(k, pts, d, {w:w,h:h,xy:xy,bars:lastBars}));
      else if(k==="triangle" && pts.length>=3){ parts.push('<polygon points="'+pts.map(function(p){return p.x+','+p.y;}).join(' ')+'" fill="'+c+'18" stroke="'+c+'"/>'); }
      else if((k==="polyline"||k==="brush"||k==="highlight"||k==="xabcd"||k==="hs"||k==="elliott") && pts.length){
        var pth=pts.map(function(p,ii){ return (ii?"L":"M")+p.x+" "+p.y; }).join(" ");
        parts.push('<path d="'+pth+'" fill="'+(k==="highlight"?c+"33":"none")+'" stroke="'+c+'" stroke-width="'+(k==="highlight"?10:sw)+'" stroke-linecap="round"/>');
        if(k==="xabcd"){ var lb=["X","A","B","C","D"]; pts.forEach(function(p,ii){ parts.push(tx(p.x+4,p.y-4,c,lb[ii]||"")); }); }
        if(k==="hs"){ var lb2=["LS","H","RS","N","H","N2","T"]; pts.forEach(function(p,ii){ parts.push(tx(p.x+4,p.y-4,c,lb2[ii]||"")); }); }
        if(k==="elliott"){ pts.forEach(function(p,ii){ parts.push(tx(p.x+4,p.y-4,c,String(ii))); }); }
      }
      else if((k==="fib"||k==="fibext"||k==="fibch") && d.points && d.points.length>=2){
        paintFib(d.points, k, c, parts);
      }
      else if(k==="fibfan" && pts.length>=2){
        [0,0.382,0.5,0.618,1].forEach(function(lv){ var yf=pts[0].y+(pts[1].y-pts[0].y)*lv; var e=ext(pts[0],{x:pts[1].x,y:yf},w); parts.push(ln(pts[0].x,pts[0].y,e.x,e.y,c,1,"4 3")); });
      }
      else if(k==="fibtz" && pts.length>=2){
        var dt=pts[1].x-pts[0].x; [0,0.382,0.5,0.618,1,1.618,2.618].forEach(function(lv){ var x=pts[0].x+dt*lv; parts.push(ln(x,0,x,h,c,1,"4 3")); });
      }
      else if(k==="fibarc" && pts.length>=2){
        var r0=Math.hypot(pts[1].x-pts[0].x,pts[1].y-pts[0].y); [0.382,0.5,0.618,1].forEach(function(lv){ parts.push('<circle cx="'+pts[0].x+'" cy="'+pts[0].y+'" r="'+(r0*lv)+'" fill="none" stroke="'+c+'" stroke-dasharray="4 3"/>'); });
      }
      else if(k==="gannfan" && pts.length>=2){
        var ratios=[1/8,1/4,1/3,1/2,1,2,3,4,8];
        ratios.forEach(function(r){ var e=ext(pts[0],{x:pts[1].x, y:pts[0].y+(pts[1].y-pts[0].y)*r}, w); parts.push(ln(pts[0].x,pts[0].y,e.x,e.y,c,1,"3 3")); });
      }
      else if(k==="gannbox" && pts.length>=2){ var x=Math.min(pts[0].x,pts[1].x), y=Math.min(pts[0].y,pts[1].y), bw=Math.abs(pts[1].x-pts[0].x), bh=Math.abs(pts[1].y-pts[0].y); parts.push('<rect x="'+x+'" y="'+y+'" width="'+bw+'" height="'+bh+'" fill="none" stroke="'+c+'"/>'); parts.push(ln(x,y,x+bw,y+bh,c,1,"3 3")); parts.push(ln(x+bw,y,x,y+bh,c,1,"3 3")); }
      else if(k==="sticker" && pts[0]){ parts.push('<text x="'+pts[0].x+'" y="'+pts[0].y+'" fill="'+c+'" font-size="26" text-anchor="middle" dominant-baseline="central">'+(d.label||"☺")+'</text>'); }
      else if(k==="dprange" && pts.length>=2 && d.points && d.points.length>=2){ /* 2026-12-17 date and price range, as on the second chart */
        var dx0=Math.min(pts[0].x,pts[1].x), dy0=Math.min(pts[0].y,pts[1].y), dbw=Math.abs(pts[1].x-pts[0].x), dbh=Math.abs(pts[1].y-pts[0].y);
        var dp0=d.points[0].price, dp1=d.points[1].price, dch=dp1-dp0, dpc=dp0?dch/Math.abs(dp0)*100:0, dupc=dch>=0?"#39ff14":"#ff1744";
        var dta=Math.min(d.points[0].time,d.points[1].time), dtb=Math.max(d.points[0].time,d.points[1].time), dnb=0;
        lastBars.forEach(function(b){ if(b.time>dta && b.time<=dtb) dnb++; });
        parts.push('<rect x="'+dx0+'" y="'+dy0+'" width="'+dbw+'" height="'+dbh+'" fill="'+dupc+'1f" stroke="'+dupc+'" stroke-width="1"/>');
        parts.push(ln(pts[0].x,pts[0].y,pts[1].x,pts[1].y,dupc,1,"4 3"));
        var dlab=(dch>=0?"+":"")+fmt(dch)+" ("+(dch>=0?"+":"")+dpc.toFixed(2)+"%) · "+dnb+" bars, "+Math.round((dtb-dta)/86400)+"d";
        var dly=pts[1].y>=pts[0].y?dy0+dbh+16:dy0-6;
        parts.push('<rect x="'+(dx0+dbw/2-dlab.length*3.4-6)+'" y="'+(dly-13)+'" width="'+(dlab.length*6.8+12)+'" height="18" rx="3" fill="#000" stroke="'+dupc+'"/>');
        parts.push('<text x="'+(dx0+dbw/2)+'" y="'+(dly)+'" fill="'+dupc+'" font-size="11" font-family="IBM Plex Mono" text-anchor="middle">'+dlab+'</text>');
      }
      else if((k==="text"||k==="note"||k==="pricelbl"||k==="flag"||k==="arrowmark"||k==="callout") && pts[0]){
        var lab=d.label|| (k==="pricelbl"?fmt(d.points[0].price):k==="flag"?"⚑":k==="arrowmark"?"➤":"note");
        if(k==="callout" && pts.length>=2){ parts.push(ln(pts[0].x,pts[0].y,pts[1].x,pts[1].y,c,1)); parts.push('<rect x="'+(pts[1].x)+'" y="'+(pts[1].y-16)+'" width="'+(lab.length*7+10)+'" height="20" rx="3" fill="#fff" stroke="'+c+'"/>'); parts.push(tx(pts[1].x+6,pts[1].y-2,c,lab)); }
        else parts.push(tx(pts[0].x,pts[0].y,c,lab));
      }
      else if((k==="prange"||k==="drange") && pts.length>=2){
        if(k==="prange"){ parts.push(ln(pts[0].x,pts[0].y,pts[0].x,pts[1].y,c,sw)); parts.push(tx(pts[0].x+6,(pts[0].y+pts[1].y)/2,c,fmt(Math.abs(d.points[1].price-d.points[0].price)))); }
        else { parts.push(ln(pts[0].x,pts[0].y,pts[1].x,pts[0].y,c,sw)); parts.push(tx((pts[0].x+pts[1].x)/2,pts[0].y-6,c,Math.round((d.points[1].time-d.points[0].time)/86400)+"d")); }
      }
      else if((k==="longpos"||k==="shortpos") && pts.length>=2){
        var entry=pts[0].y, tgt=pts[1].y, stop=entry-(tgt-entry);
        var x0=pts[0].x, x1=Math.max(pts[1].x, x0+80);
        parts.push('<rect x="'+x0+'" y="'+Math.min(entry,tgt)+'" width="'+(x1-x0)+'" height="'+Math.abs(tgt-entry)+'" fill="'+(k==="longpos"?UP:DN)+'22" stroke="'+(k==="longpos"?UP:DN)+'"/>');
        parts.push('<rect x="'+x0+'" y="'+Math.min(entry,stop)+'" width="'+(x1-x0)+'" height="'+Math.abs(stop-entry)+'" fill="'+(k==="longpos"?DN:UP)+'22" stroke="'+(k==="longpos"?DN:UP)+'"/>');
        parts.push(tx(x0+6,entry-4,c,"RR 1.0"));
      }
      else if((k==="gartley"||k==="abcd") && pts.length>=3){
        var pth2=pts.map(function(p,ii){ return (ii?"L":"M")+p.x+" "+p.y; }).join(" ");
        parts.push('<path d="'+pth2+'" fill="'+c+'14" stroke="'+c+'" stroke-width="'+sw+'"/>');
        var lb3=k==="gartley"?["X","A","B","C","D"]:["A","B","C","D"];
        pts.forEach(function(p,ii){ parts.push(tx(p.x+4,p.y-4,c,lb3[ii]||"")); });
      }
      else if((k==="frvp"||k==="regtrend") && (d.points||[]).length>=2 && lastBars.length && mainSeries){ /* 2026-12-16 pro tools, math in jh-chart-protools.js; a point past the last bar snaps to it */
        var PTd=window.JHProTools, cpt=proSnapPts(d.points); pts=cpt.pts; if(!PTd){ loadProTools(); } else if(cpt.t.length<2){ }
        else if(k==="frvp"){
          var vp=PTd.volProfile(lastBars, cpt.t[0], cpt.t[1], 24), vxL=Math.min(pts[0].x,pts[1].x), vxR=Math.max(pts[0].x,pts[1].x), vW=Math.max(40,(vxR-vxL)*0.45);
          if(!vp){ parts.push(tx(vxL+4,pts[0].y-6,c,"No volume in this range")); }
          else {
            var yVah=mainSeries.priceToCoordinate(vp.vah), yVal=mainSeries.priceToCoordinate(vp.val), yPoc=mainSeries.priceToCoordinate(vp.poc);
            if(yVah!=null&&yVal!=null) parts.push('<rect x="'+vxL+'" y="'+Math.min(yVah,yVal)+'" width="'+Math.max(1,vxR-vxL)+'" height="'+Math.abs(yVal-yVah)+'" fill="rgba(41,98,255,.07)" stroke="none"/>');
            vp.bins.forEach(function(bn){ var yA=mainSeries.priceToCoordinate(bn.hi), yB=mainSeries.priceToCoordinate(bn.lo); if(yA==null||yB==null||!(bn.vol>0)) return;
              var hh=Math.max(1,Math.abs(yB-yA)-1), y0=Math.min(yA,yB)+0.5, wu=vW*bn.w*(bn.up/bn.vol), wd=vW*bn.w*(bn.down/bn.vol), inVa=bn.lo>=vp.val-1e-9&&bn.hi<=vp.vah+1e-9;
              parts.push('<rect x="'+vxL+'" y="'+y0+'" width="'+wu+'" height="'+hh+'" fill="'+UP+'" fill-opacity="'+(inVa?0.55:0.28)+'"/>');
              parts.push('<rect x="'+(vxL+wu)+'" y="'+y0+'" width="'+wd+'" height="'+hh+'" fill="'+DN+'" fill-opacity="'+(inVa?0.55:0.28)+'"/>'); });
            if(yPoc!=null){ parts.push(ln(vxL,yPoc,vxR,yPoc,"#ff9800",1.6)); parts.push(tx(vxL+4,yPoc-4,"#ff9800","POC "+fmt(vp.poc))); }
            if(yVah!=null) parts.push(ln(vxL,yVah,vxR,yVah,c,1,"4 3")); if(yVal!=null) parts.push(ln(vxL,yVal,vxR,yVal,c,1,"4 3"));
            if(yVah!=null) parts.push(tx(vxR-150,yVah-4,c,"VAH "+fmt(vp.vah)+" · "+vp.vaPct+"% value area")); if(yVal!=null) parts.push(tx(vxR-90,yVal+12,c,"VAL "+fmt(vp.val)));
          }
        }
        else {
          var rg=PTd.regTrend(lastBars, cpt.t[0], cpt.t[1]);
          if(!rg){ parts.push(tx(pts[0].x+4,pts[0].y-6,c,"Need 3 bars or more")); }
          else rg.lines.forEach(function(L){ var qa=xy(rg.t0,L.p0), qb=xy(rg.t1,L.p1); if(!qa||!qb) return;
            parts.push(ln(qa.x,qa.y,qb.x,qb.y,c,L.k===0?sw:1,Math.abs(L.k)===1?"5 4":""));
            if(L.k===0) parts.push(tx(qb.x+4,qb.y-4,c,"r "+rg.r.toFixed(2)+" · "+(rg.changePct>=0?"+":"")+rg.changePct.toFixed(1)+"% · "+rg.bars+" bars"));
            else if(Math.abs(L.k)===2) parts.push(tx(qb.x+4,qb.y+4,c,(L.k>0?"+":"−")+"2σ")); });
        }
      }
      else if(k==="avwap" && pts[0] && lastBars.length){
        var from=d.points[0].time, sl=lastBars.filter(function(b){return b.time>=from;}), av=vwap(sl);
        var path=av.map(function(p,ii){ var q=xy(p.time,p.value); return q?((ii?"L":"M")+q.x+" "+q.y):""; }).join(" ");
        parts.push('<path d="'+path+'" fill="none" stroke="'+c+'" stroke-width="'+sw+'"/>');
        parts.push(tx(pts[0].x+4,pts[0].y-6,c,"AVWAP"));
      }
      else if(k==="cyclic" && pts.length>=2){
        var step=Math.abs(pts[1].x-pts[0].x)||40, xi;
        for(xi=pts[0].x; xi<w; xi+=step) parts.push(ln(xi,0,xi,h,c,1,"3 5"));
      }
      else if((k==="path"||k==="curve") && pts.length){
        var pth3=pts.map(function(p,ii){ return (ii?"L":"M")+p.x+" "+p.y; }).join(" ");
        parts.push('<path d="'+pth3+'" fill="none" stroke="'+c+'" stroke-width="'+sw+'" '+(k==="curve"?'stroke-linejoin="round" stroke-linecap="round"':"")+' />');
      }
      else if((k==="buy"||k==="sell") && pts[0]){
        var fill=k==="buy"?UP:DN;
        parts.push('<polygon points="'+pts[0].x+','+pts[0].y+' '+(pts[0].x-7)+','+(pts[0].y+(k==="buy"?12:-12))+' '+(pts[0].x+7)+','+(pts[0].y+(k==="buy"?12:-12))+'" fill="'+fill+'"/>');
        parts.push(tx(pts[0].x+8,pts[0].y,fill,k.toUpperCase()));
      }
      else if(k==="fibwedge" && pts.length>=2){
        [0.382,0.5,0.618,1,1.618].forEach(function(lv){ var e=ext(pts[0],{x:pts[1].x,y:pts[0].y+(pts[1].y-pts[0].y)*lv}, w); parts.push(ln(pts[0].x,pts[0].y,e.x,e.y,c,1,"4 3")); });
      }
      if(selDraw===d.id){
        pts.forEach(function(p){ parts.push('<circle cx="'+p.x+'" cy="'+p.y+'" r="5" fill="#fff" stroke="'+c+'" stroke-width="2"/>'); });
      }
    }
    if(ghostPt && pending && pending.points.length){
      if((pending.kind==="fib"||pending.kind==="fibext"||pending.kind==="fibch") && pending.points[0]) paintFib([pending.points[0], ghostPt], pending.kind, ACC, parts);
      else {
        var g0=xy(pending.points[0].time, pending.points[0].price), g1=xy(ghostPt.time, ghostPt.price);
        if(g0&&g1){ parts.push(ln(g0.x,g0.y,g1.x,g1.y,ACC,1,"5 4")); var gpct=pending.points[0].price?((ghostPt.price-pending.points[0].price)/pending.points[0].price)*100:0; parts.push(tx((g0.x+g1.x)/2,(g0.y+g1.y)/2-8,ACC,gpct.toFixed(2)+"% · "+fmt(ghostPt.price))); }
      }
    }
    var patInd=INDS.find(function(x){return x.id==="pat";});
    if(patInd&&patInd.on&&!patInd.hide&&lastBars.length){
      candlePatterns(lastBars).forEach(function(p){ var q=xy(p.time,p.price); if(q) parts.push(tx(q.x-10,q.y-8,"#546e7a",p.n)); });
    }
    if(newsMarks && news && news.length){
      news.slice(0,12).forEach(function(n){
        var ts=n.date?Math.floor(Date.parse(n.date)/1000):0; if(!ts) return;
        var q=xy(ts, lastBars.length?lastBars[lastBars.length-1].close:0); if(!q) return;
        parts.push(ln(q.x,0,q.x,h,"#ab47bc",1,"2 4"));
      });
    }
    (studyVLines||[]).forEach(function(sv){
      var xs=null;
      try{ xs=chart.timeScale().timeToCoordinate(sv.time); }catch(eSv2){}
      if(xs==null) return;
      parts.push(ln(xs,0,xs,h, sv.color||"rgba(240,180,41,.85)", 1, "2 3"));
    });
    if(window.jhDrawOverlay){ try{ var ov=window.jhDrawOverlay(w,h); if(ov) parts.push(ov); }catch(eOv){} } /* 2026-12-17 live preview + snap dot of jh-chart-drawpro.js */
        svg.innerHTML=parts.join("");
    try{ drawOscVLines(); }catch(e){}
    renderObj();
  }

  function snapPt(t,p){
    if(!magnetMode || !lastBars.length) return {time:Number(t),price:p};
    var best=lastBars[0], bd=1e99,i;
    for(i=0;i<lastBars.length;i++){ var dd=Math.abs(lastBars[i].time-t); if(dd<bd){ bd=dd; best=lastBars[i]; } }
    if(magnetMode===1) return {time:best.time,price:best.close};
    var cand=[best.open,best.high,best.low,best.close];
    p=cand.reduce(function(a,b){ return Math.abs(b-p)<Math.abs(a-p)?b:a; });
    return {time:best.time,price:p};
  }
  function nearestDraw(x,y){
    if(window.jhDrawHit){ var hh; try{ hh=window.jhDrawHit(x,y); }catch(eHh){} if(hh!==undefined) return hh; } /* 2026-12-17 hit on a drawing's line or body */
    var best=null, bd=24, i, d;
    for(i=0;i<drawings.length;i++){
      d=drawings[i];
      var pts=(d.points||[]).map(function(p){ return xy(p.time,p.price); }).filter(Boolean);
      pts.forEach(function(p){ var dd=Math.hypot(p.x-x,p.y-y); if(dd<bd){ bd=dd; best=d; } });
    }
    return best;
  }
  function finishTool(){ if(!stayTool){ tool="cursor"; renderRail(); } pending=null; }
  function onChartClick(ev){
    if(lockDraw && tool!=="cursor" && tool!=="eraser" && tool!=="zoom") { toast("Drawings locked"); return; }
    var box=document.getElementById("chart").getBoundingClientRect();
    var x=ev.clientX-box.left, y=ev.clientY-box.top;
    var inVol=!!volOn && !volHide && y > box.height * 0.74;
    if(tool==="vline" || (inVol && ev.shiftKey)){
      var tLine=null;
      try{ tLine=chart.timeScale().coordinateToTime(x); }catch(eLn){}
      if(tLine!=null){ placeSyncedVLine(tLine); if(tool==="vline" && !stayTool) finishTool(); try{ ensureVolMark(); }catch(eVm2){} return; }
    }
    if(tool==="cursor"||tool==="cross"||tool==="dot"){
      if(ev.shiftKey){
        var t0=chart.timeScale().coordinateToTime(x); var p0=mainSeries && mainSeries.coordinateToPrice(y);
        if(t0!=null && p0!=null){
          if(!pending){ pending={id:uid(),kind:"measure",points:[snapPt(t0,Number(p0))],color:drawColor,w:drawW}; drawings.push(pending); undo.push({op:"add",id:pending.id,item:pending}); }
          else { pending.points.push(snapPt(t0,Number(p0))); finishTool(); saveDraw(); drawSVG(); }
        }
        return;
      }
      var hit=nearestDraw(x,y); selDraw=hit?hit.id:null; renderProps(); drawSVG(); return;
    }
    if(tool==="eraser"){ var er=nearestDraw(x,y); if(er){ undo.push({op:"del",item:er}); drawings=drawings.filter(function(d){return d.id!==er.id;}); saveDraw(); drawSVG(); } return; }
    var t=chart.timeScale().coordinateToTime(x);
    if(t==null && (tool==="frvp"||tool==="regtrend") && lastBars.length){ var xLb=null; try{ xLb=chart.timeScale().timeToCoordinate(lastBars[lastBars.length-1].time); }catch(eLb){} if(xLb!=null && x>xLb) t=lastBars[lastBars.length-1].time; } /* 2026-12-16 a range tool clicked past the last bar ends at the last bar */
    if(t==null||!mainSeries) return;
    var p=mainSeries.coordinateToPrice(y); if(p==null) return;
    var pt=snapPt(t, Number(p));
    if(tool==="zoom"){
      if(!pending){ pending={id:uid(),kind:"zoom",points:[pt]}; return; }
      var a=pending.points[0].time, b=pt.time; pending=null; tool="cursor"; renderRail();
      try{ chart.timeScale().setVisibleRange({from:Math.min(a,b), to:Math.max(a,b)}); }catch(e){}
      return;
    }
    if(!pending){
      var id=uid(); pending={id:id,kind:tool,points:[pt],color:drawColor,w:drawW};
      if(tool==="text"||tool==="note"||tool==="callout") pending.label=prompt("Text","note")||"note";
      if(tool==="flag") pending.label="⚑";
      if(tool==="pricelbl") pending.label=fmt(pt.price);
      drawings.push(pending); undo.push({op:"add",id:id,item:pending}); redo=[];
      if(needPts(tool)===1){ finishTool(); }
      saveDraw(); drawSVG(); return;
    }
    pending.points.push(pt);
    var n=needPts(tool);
    if(tool==="polyline" && ev.detail===2){ finishTool(); saveDraw(); drawSVG(); return; }
    if(pending.points.length>=n && n<99){ finishTool(); }
    saveDraw(); drawSVG();
  }

  function undoDraw(){
    var u=undo.pop(); if(!u) return; redo.push(u);
    if(u.op==="add"){ drawings=drawings.filter(function(d){ return d.id!==u.id; }); if(pending&&pending.id===u.id) pending=null; if(selDraw===u.id) selDraw=null; }
    else if(u.op==="del" && u.item) drawings.push(u.item);
    else if(u.op==="edit") drawApply(u.id,u.before);
    drawNoTrack=true; try{ saveDraw(); } finally { drawNoTrack=false; } drawSVG(); renderProps();
  }
  function redoDraw(){
    var u=redo.pop(); if(!u) return; undo.push(u);
    if(u.op==="add" && u.item){ if(!drawings.some(function(d){return d.id===u.id;})) drawings.push(u.item); }
    else if(u.op==="del" && u.item){ drawings=drawings.filter(function(d){ return d.id!==u.item.id; }); if(selDraw===u.item.id) selDraw=null; }
    else if(u.op==="edit") drawApply(u.id,u.after);
    drawNoTrack=true; try{ saveDraw(); } finally { drawNoTrack=false; } drawSVG(); renderProps();
  }
  function clearDraw(){ if(lockDraw){ toast("Drawings locked"); return; } undo=undo.concat(drawings.map(function(d){return {op:"del",item:d};})); drawings=[]; pending=null; selDraw=null; saveDraw(); drawSVG(); }

  function loadAlerts(){ alerts=loadJSON(ALERT_KEY,[]); }
  function saveAlerts(){ saveJSON(ALERT_KEY, alerts); renderAlerts(); }
  function addAlert(sym, px){ alerts.push({id:uid(),sym:sym,price:+px,created:Date.now(),fired:false}); saveAlerts(); toast("Alert "+sym+" @ "+fmt(px)); if(window.Notification&&Notification.permission==="default") Notification.requestPermission().catch(function(){}); }
  function checkAlerts(sym, px){
    var prev=null;
    if(lastBars && lastBars.length>=2 && (sym===active || bare(sym)===bare(active))) prev=lastBars[lastBars.length-2].close;
    alerts.forEach(function(a){
      if(a.fired||a.sym!==sym) return;
      if(crossedAlert(prev, px, a.price)){ a.fired=true; saveAlerts(); toast("ALERT "+sym+" hit "+fmt(a.price)); if(window.Notification&&Notification.permission==="granted") new Notification("JustHodl "+sym, {body:"Price "+fmt(px)}); }
    });
  }
  function renderAlerts(){
    document.getElementById("alerts").innerHTML="<b>ALERTS</b>"+(alerts.length?alerts.map(function(a){ return "<div class=cell><span>"+escHtml(a.sym)+" "+fmt(a.price)+(a.fired?" ✓":"")+"</span><button data-del='"+escHtml(a.id)+"'>×</button></div>"; }).join(""):"<div class=cell>None — right-click a row → Alert</div>");
    document.querySelectorAll("#alerts [data-del]").forEach(function(b){ b.onclick=function(){ alerts=alerts.filter(function(a){return a.id!==b.dataset.del;}); saveAlerts(); }; });
  }

  function renderTabs(){
    var strip=document.getElementById("tabs"); if(!strip) return;
    strip.innerHTML=TABS.map(function(s){ var q=quotes[s], up=q&&q.chg>=0; return "<button class='tab "+(s===active?"on":"")+"' data-id='"+escHtml(s)+"'>"+escHtml(s.replace("USDT",""))+(q?" <span class="+(up?"up":"dn")+">"+fmt(q.last)+" "+(up?"+":"")+(q.chg*100).toFixed(2)+"%</span>":"")+" <span data-x='"+escHtml(s)+"'>×</span></button>"; }).join("")+"<button class=tab id=add>+</button><a class='tab pro' href='/chart-pro.html'>Pro</a>";
    strip.querySelectorAll(".tab[data-id]").forEach(function(b){ b.onclick=function(e){ if(e.target.dataset.x){ TABS=TABS.filter(function(s){return s!==e.target.dataset.x;}); if(active===e.target.dataset.x) active=TABS[0]||active; renderTabs(); loadDraw(); load(); return; } active=b.dataset.id; loadDraw(); renderTabs(); load(); }; });
    var add=document.getElementById("add"); if(add) add.onclick=function(){ openSymSearch(""); };
    paintSymChip();
    bindTopSearch();
    bindHeaderChrome();
  }
  function paintSymChip(){
    var id=document.getElementById("symchip-id");
    var logo=document.getElementById("symlogo");
    var lab=displayTicker(active);
    if(id) id.textContent=lab;
    if(logo){
      logo.textContent=String(lab).replace(/[^A-Z0-9]/gi,"").slice(0,1)||"?";
      logo.style.background=logoColor(active);
    }
  }
  function bindHeaderChrome(){
    var plus=document.getElementById("btn-addcmp");
    if(plus && !plus.dataset.bound){
      plus.dataset.bound="1";
      plus.onclick=function(e){ e.preventDefault(); e.stopPropagation(); openCmp(); };
    }
    var dt=document.getElementById("btn-dtype");
    if(dt && !dt.dataset.bound){
      dt.dataset.bound="1";
      dt.onclick=function(e){ e.preventDefault(); e.stopPropagation(); openDataType(dt); };
    }
    var chip=document.getElementById("symchip");
    if(chip && !chip.dataset.bound){
      chip.dataset.bound="1";
      chip.onclick=function(e){ e.preventDefault(); openSymSearch(""); };
    }
  }
  function bindTopSearch(){
    var si=document.getElementById("symin");
    if(!si || si.dataset.bound) return;
    si.dataset.bound="1";
    si.removeAttribute("readonly");
    function go(){ openSymSearch(si.value||""); }
    si.onclick=go;
    si.onfocus=function(){ if(!document.getElementById("symsearch")||!document.getElementById("symsearch").classList.contains("on")) go(); };
    si.oninput=function(){ openSymSearch(si.value||""); };
    si.onkeydown=function(e){
      if(e.key==="Escape"){ si.blur(); closeSymSearch(); return; }
      if(e.key!=="Enter") return;
      e.preventDefault();
      var v=String(si.value||"").trim();
      if(!v){ openSymSearch(""); return; }
      var box=document.getElementById("symsearch");
      if(!box || !box.classList.contains("on")) openSymSearch(v);
      submitSsSearch("chart");
    };
  }
  function openMenu(btn, html){
    var m=document.getElementById("menu"), r=btn.getBoundingClientRect();
    m.className="menu on"; m.innerHTML=html;
    m.style.minWidth=""; m.style.maxWidth="";
    var w=Math.max(168, m.offsetWidth||200);
    m.style.left=Math.max(8, Math.min(r.left, window.innerWidth-w-8))+"px"; m.style.top=(r.bottom+4)+"px";
  }
  function closeMenu(){ var m=document.getElementById("menu"); if(m) m.className="menu"; }
  function setWatch(open){
    watchOpen=!!open;
    if(window.jhWatchSet) window.jhWatchSet(watchOpen);
    else {
      var w=document.getElementById("watch");
      if(w) w.className="watch"+(watchOpen?"":" hide");
    }
  }
  /* 2026-12-16 Khalid: "i should favorite time frame which should stay visible at the bar and the ones i don't favoritw shouldnt".
     Starred intervals sit on the bar in the menu's order; the rest live in the Interval menu (the ▾ beside them). Kept in this browser. */
  var TF_FAV_KEY="jh-chart-tf-favs", TF_FAV_DEF=["1m","5m","15m","1h","1d","1w","1M","3M"];
  function tfFavs(){
    try{ var v=JSON.parse(localStorage.getItem(TF_FAV_KEY)||"null"); if(Array.isArray(v)) return v.filter(function(id){ return TFS.some(function(t){ return t[0]===id; }); }); }catch(eF){}
    return TF_FAV_DEF.slice();
  }
  function tfMenuHtml(){
    var fv=tfFavs();
    return "<div class=lab>Interval · ★ keeps it on the bar</div>"+TFS.map(function(t){
      var on=fv.indexOf(t[0])>=0, cur=t[0]===tf;
      return "<div class='irow"+(cur?" on":"")+"'><button class='nm"+(cur?" on":"")+"' data-tfm='"+t[0]+"'>"+t[1]+"</button><button type=button class=gr data-tfstar='"+t[0]+"' title='"+(on?"On the bar · click to move it into this menu":"Click to keep it on the bar")+"' style='color:"+(on?"#fbbf24":"var(--mut)")+"'>"+(on?"★":"☆")+"</button></div>";
    }).join("");
  }
  function wireTfMenu(){
    document.querySelectorAll("#menu [data-tfm]").forEach(function(b){ b.onclick=function(){ tf=b.dataset.tfm; closeMenu(); renderTf(); load(); }; });
    document.querySelectorAll("#menu [data-tfstar]").forEach(function(b){ b.onclick=function(e){
      if(e) e.stopPropagation();
      var id=b.dataset.tfstar, fv=tfFavs(), at=fv.indexOf(id);
      if(at>=0) fv.splice(at,1); else fv.push(id);
      fv=TFS.map(function(t){ return t[0]; }).filter(function(x){ return fv.indexOf(x)>=0; });
      try{ localStorage.setItem(TF_FAV_KEY, JSON.stringify(fv)); }catch(eS){}
      var m=document.getElementById("menu"); renderTf();
      if(m){ m.className="menu on"; m.innerHTML=tfMenuHtml(); wireTfMenu(); }
    }; });
  }
  window.jhTfFavs=tfFavs;
  function renderTf(){
    var kindLab=(KINDS.filter(function(k){return k[0]===kind;})[0]||KINDS[0])[1];
    var scLab=(SCALES.filter(function(s){return +s[0]===scaleMode;})[0]||SCALES[0])[1];
    var mdLab=(typeof fredDef==="function"?fredDef(mode):null)?(typeof chgLabel==="function"?chgLabel(mode):mode):(CHG.filter(function(t){return t[0]===mode;})[0]||CHG[0])[1];
    if(observationId(active)&&mode==="price")mdLab="Level";
    var TF_FAVS=tfFavs();
    var favOn=TF_FAVS.indexOf(tf)>=0;
    var tfHtml=TFS.filter(function(t){ return TF_FAVS.indexOf(t[0])>=0; }).map(function(t){
      return "<button class='"+(t[0]===tf?"on":"")+"' data-tf='"+t[0]+"'>"+t[1]+"</button>";
    }).join("");
    if(!favOn){
      var cur=spec(tf);
      tfHtml+="<button class='on' data-tf='"+escHtml(tf)+"'>"+cur[1]+"</button>";
    }
    var CHG_FAVS=["price","dod","wow","mom","qoq","yoy","ytd","fromhigh","vsspy"];
    var chgHtml=CHG.filter(function(t){ return CHG_FAVS.indexOf(t[0])>=0; }).map(function(t){
      return "<button class='chg "+(t[0]===mode?"on":"")+"' data-chg='"+t[0]+"' title='"+t[1]+"'>"+t[1]+"</button>";
    }).join("");
    var gyKeep=(document.getElementById("goyell")||{}).value||"";
    var fsOn=document.documentElement.classList.contains("jh-fs");
    document.getElementById("tfbar").innerHTML=
      "<button class='wsico wsdesk' id=btn-macro title='Macro & Economic Data'><span class=g>📈</span><span class=l>Macro</span></button>"+
      "<button class='wsico wsdesk' id=btn-flows title='Inflows & outflows'><span class=g>⇄</span><span class=l>Flows</span></button>"+
      "<button class='wsico wsdesk' id=btn-mflow title='Money flow · where money is flowing in and out: every ETF by asset class, sector, country and fund'><span class=g>⇅</span><span class=l>Flow</span></button>"+
      "<button class='wsico wsdesk' id=btn-heat title='Universe Heatmap'><span class=g>▦</span><span class=l>Heat</span></button>"+
      "<button class='wsico wsdesk' id=btn-rmap title='Risk Map · what is booming and what is getting destroyed, across every asset class'><span class=g>🗺</span><span class=l>Risk Map</span></button>"+
      "<button class='wsico wsdesk' id=btn-cot title='COT · Commitments of Traders: who is positioned how in every futures market, against their own history'><span class=g>COT</span><span class=l>COT</span></button>"+
      "<button class='wsico wsdesk' id=btn-gm title='Global markets · every stock market with its bonds, sovereign CDS and CISS on a world map; what is booming, what is dumping and why'><span class=g>🌍</span><span class=l>Global markets</span></button>"+
      "<button class='wsico wsdesk' id=btn-gcyc title='Global business cycle · where each economy stands in its cycle, on a world map'><span class=g>Cyc</span><span class=l>Global cycle</span></button>"+
      "<button class='wsico wsdesk' id=btn-grec title='Global recession · the recession research desk, country by country on a world map'><span class=g>Rec</span><span class=l>Global recession</span></button>"+
      "<button class='wsico wsdesk' id=btn-tic title='Capital inflows · foreign buying and selling of US securities by country, from the Treasury (TIC), on a world map'><span class=g>TIC</span><span class=l>Capital inflows</span></button>"+
      "<button class='wsico wsdesk' id=btn-port title='Port cargo · cargo by country and every port as a dot, on a world map'><span class=g>⚓</span><span class=l>Port cargo</span></button>"+
      "<button class='wsico wsdesk' id=btn-ptrd title='Physical trade · the chokepoints (Suez, Panama, Hormuz) and vessel calls, on a world map'><span class=g>🚢</span><span class=l>Physical trade</span></button>"+
      "<button class='wsico wsdesk' id=btn-data title='Data · any World Bank or IMF indicator on a world map, over the catalog of every provider'><span class=g>WB</span><span class=l>Data</span></button>"+
      "<button class='wsico wsdesk' id=btn-geo title='Geopolitical risk · the news research desk: headlines naming each country, on a world map'><span class=g>Geo</span><span class=l>Geo risk</span></button>"+
      "<button class='wsico wsdesk' id=btn-bis title='BIS cross-border · international banks’ claims on each country, on a world map'><span class=g>BIS</span><span class=l>Cross-border</span></button>"+
      "<button class='wsico wsdesk' id=btn-euro title='Eurodollar · offshore dollar funding research, with banks’ cross-border claims on a world map'><span class=g>€$</span><span class=l>Eurodollar</span></button>"+
      "<button class='wsico wsdesk' id=btn-gmac title='Global macro · each country’s composite, regime, unemployment, PMI and industrial production, on a world map'><span class=g>Mac</span><span class=l>Global macro</span></button>"+
      "<button class='wsico wsdesk' id=btn-twn title='Taiwan monthly sales · every Taiwan-listed company, month by month: the chip and server hardware chain, weeks before US earnings'><span class=g>TW</span><span class=l>Taiwan sales</span></button>"+
      "<button class='wsico wsdesk' id=btn-wsts title='World chip sales · worldwide semiconductor sales by region, month by month since 1986, and the chip cycle (source: WSTS)'><span class=g>WS</span><span class=l>World chips</span></button>"+
      "<button class='wsico wsdesk' id=btn-kor title='Korea chip exports · Korea’s exports and its semiconductor exports, month by month, from the trade ministry’s releases'><span class=g>KR</span><span class=l>Korea chips</span></button>"+
      "<button class='wsico wsdesk' id=btn-indc title='Strong vs weak industries · every US industry ranked by a boom or bust score from orders, backlog, capacity use, payrolls, layoffs, prices and trade'><span class=g>IN</span><span class=l>Industries</span></button>"+
      "<button class='wsico wsdesk' id=btn-unemp title='Unemployment worldwide · every country on a map, every US state with weekly claims, every FRED unemployment measure, Eurostat, Hong Kong, Chile, Peru and Korea'><span class=g>UE</span><span class=l>Unemployment</span></button>"+
      "<button class='wsico wsdesk' id=btn-mfg title='Manufacturing · industrial output and capacity use by group, factory orders and backlog, the regional Fed surveys, factory jobs, freight, metals and weekly steel, and a tested factory cycle-ahead score'><span class=g>MF</span><span class=l>Manufacturing</span></button>"+
      "<button class='wsico wsdesk' id=btn-auc title='Treasury Auctions'><span class=g>Auc</span><span class=l>Auction</span></button>"+
      "<button class='wsico wsdesk' id=btn-corm title='Correlation Matrix'><span class=g>▣</span><span class=l>Corr</span></button>"+
      "<button class='wsico wsdesk' id=btn-etf title='ETF Desk'><span class=g>Ⓔ</span><span class=l>ETF</span></button>"+
      "<button class='wsico wsdesk' id=btn-str title='Strength vs S&P 500'><span class=g>▲</span><span class=l>Strong</span></button>"+
      "<button class='wsico wsdesk' id=btn-bnd title='Bonds & Yields'><span class=g>🏛</span><span class=l>Bonds</span></button>"+
      "<button class='wsico wsdesk' id=btn-cbe title='Credit Before Equity · company bond spreads, CDS, stress and the fall risk they carry'><span class=g>Cr</span><span class=l>Credit</span></button>"+
      "<button class='wsico wsdesk' id=btn-hbf title='Held by funds · who holds each bond, how far apart funds mark it, and the swaps funds hold'><span class=g>Hf</span><span class=l>Held by funds</span></button>"+
      "<button class='wsico wsdesk' id=btn-cds title='Credit default swaps'><span class=g>CDS</span><span class=l>CDS</span></button>"+
      "<button class='wsico wsdesk' id=btn-repo title='Repo · rates, venues, Fed facilities, crisis spikes'><span class=g>Rp</span><span class=l>Repo</span></button>"+
      "<button class='wsico wsdesk' id=btn-sov title='Sovereign stress · SovCISS, spreads to Germany, TARGET, crisis peaks'><span class=g>Sov</span><span class=l>Sovereign</span></button>"+
      "<button class='wsico wsdesk' id=btn-usd title='Dollar indexes · the DXY and every FRED dollar index'><span class=g>$</span><span class=l>Dollar</span></button>"+
      "<button class='wsico wsdesk' id=btn-soma title='Fed securities held outright · every H.4.1 line on FRED'><span class=g>Fed</span><span class=l>Outright</span></button>"+
      "<button class='wsico wsdesk' id=btn-bofa title='ICE BofA indices · spreads, yields and total return'><span class=g>ICE</span><span class=l>BofA</span></button>"+
      "<button class='wsico wsdesk' id=btn-ftd title='Fails to deliver · shares that failed to be delivered, for every security and settlement date, from the SEC file; opens on the chart symbol'><span class=g>FTD</span><span class=l>Fails to deliver</span></button>"+
      "<button class='wsico wsdesk' id=btn-brw title='Borrow cost · what a short costs today: an indicative borrow fee and the shares on offer for about 19,000 US tickers, the dearest names and the fees on the move'><span class=g>Brw</span><span class=l>Borrow cost</span></button>"+
      "<button class='wsico wsdesk' id=btn-instm title='Institutional money · every 13F manager, every fund’s flows and holdings, and the funds that hold each stock'><span class=g>I$</span><span class=l>Institutional money</span></button>"+
      "<button class='wsico wsdesk' id=btn-smfp title='Smart money footprints · who is buying, selling and accumulating each stock: tape, 13F, funds, ETFs, insiders, 5% holders, chart marks, shorts and buybacks in one daily score; opens on the chart symbol'><span class=g>SM</span><span class=l>Smart money</span></button>"+
      "<button class='wsico wsdesk' id=btn-13f title='13F · Institutional holdings'><span class=g>🏦</span><span class=l>13F</span></button>"+
      "<button class='wsico wsdesk' id=btn-ldr title='Leaders · industry leaders vs S&P 500'><span class=g>👑</span><span class=l>Leaders</span></button>"+
      "<button class='wsico wsdesk' id=btn-svol title='Volatility · most and least volatile stocks, price spread'><span class=g>σ</span><span class=l>Volatility</span></button>"+
      "<button class='wsico wsdesk' id=btn-wysc title='Selling climax · Wyckoff daily'><span class=g>SC</span><span class=l>Climax</span></button>"+
      "<button class='wsico wsdesk' id=btn-capit title='Capitulation · panic volume at the lows'><span class=g>Cap</span><span class=l>Capit</span></button>"+
      "<button class='wsico wsdesk' id=btn-bc title='Buying climax · Wyckoff daily'><span class=g>BC</span><span class=l>Climax</span></button>"+
      "<button class='wsico wsdesk' id=btn-nr title='Candle spread · tight range + Bollinger'><span class=g>NR</span><span class=l>Spread</span></button>"+
      "<button class='wsico wsdesk' id=btn-spr title='Spring · forming / fired / failed'><span class=g>Spr</span><span class=l>Spring</span></button>"+
      "<button class='wsico wsdesk' id=btn-acc title='Accumulation · click to mark it on this chart'><span class=g>Acc</span><span class=l>Accum</span></button>"+
      "<button class='wsico wsdesk' id=btn-bot title='Bottom · click to mark the climax and the low on this chart'><span class=g>Bot</span><span class=l>Bottom</span></button>"+
      "<button class='wsico wsdesk' id=btn-dist title='Distribution · click to mark a rally that fails to hold'><span class=g>Dst</span><span class=l>Dist</span></button>"+
      "<button class='wsico wsdesk' id=btn-pump title='Pump · SOS / markup — start of the bull run'><span class=g>Pmp</span><span class=l>Pump</span></button>"+
      "<button class='wsico wsdesk' id=btn-snip title='Khalid sniper · every box must pass'><span class=g>K</span><span class=l>Khalid</span></button>"+
      "<button class='wsico wsdesk' id=btn-rsch title='Research · company report for the symbol on the chart'><span class=g>Rs</span><span class=l>Research</span></button>"+
      "<button class='wsico wsdesk' id=btn-ins title='Insiders · open-market insider buys, clusters, selling clusters'><span class=g>In</span><span class=l>Insiders</span></button>"+
      "<button class='wsico wsdesk' id=btn-opta title='Options · dealer gamma per stock, squeeze setups, OPEX'><span class=g>Op</span><span class=l>Options</span></button>"+
      "<button class='wsico wsdesk' id=btn-val title='Value · every S&P 500 name, cheap against expensive'><span class=g>Va</span><span class=l>Value</span></button>"+
      "<button class='wsico wsdesk' id=btn-eva title='EVA · which companies earn more than their capital costs them'><span class=g>Ev</span><span class=l>EVA</span></button>"+
      "<button class='wsico wsdesk' id=btn-coc title='Cost of capital · the equity risk premium, country premiums, and cost of capital by industry'><span class=g>CoC</span><span class=l>Cost of capital</span></button>"+
      "<button class='wsico wsdesk' id=btn-cbond title='Corp bonds · bond trades company by company, duration, maturity wall'><span class=g>CB</span><span class=l>Corp bonds</span></button>"+
      "<button class='wsico wsdesk' id=btn-plumb title='Plumbing · five-layer funding stress'><span class=g>Pl</span><span class=l>Plumbing</span></button>"+
      "<button class='wsico wsdesk' id=btn-liq title='Liquidity · Fed and Treasury net liquidity'><span class=g>Lq</span><span class=l>Liquidity</span></button>"+
      "<button class='wsico wsdesk' id=btn-can title='Canaries · early-warning signals across mechanisms'><span class=g>Cn</span><span class=l>Canaries</span></button>"+
      "<button class='wsico wsdesk' id=btn-brd title='Breadth · Zweig breadth thrust'><span class=g>Br</span><span class=l>Breadth</span></button>"+
      "<button class='wsico wsdesk' id=btn-rev title='Reversal · tops and bottoms forming'><span class=g>Rv</span><span class=l>Reversal</span></button>"+
      "<button class='wsico wsdesk' id=btn-cal title='Calendar · catalysts ahead: FOMC, auctions, OPEX, rebalances, earnings'><span class=g>Ca</span><span class=l>Calendar</span></button>"+
      "<button class='wsico wsdesk' id=btn-cryp title='Crypto · Bitcoin cycle bands and on-chain ratios'><span class=g>₿</span><span class=l>Crypto</span></button>"+
      "<button class='wsico wsdesk' id=btn-alrt title='Alert Center'><span class=g>🔔</span><span class=l>Alert</span></button>"+
      "<span class=sep></span>"+
      "<input id=goyell class=goyell placeholder='AAPL' autocomplete=off spellcheck=false title='Type a ticker or AAPL DES, then GO'>"+
      "<button type=button class=gokey id=btn-go title='GO — load the ticker or run the function. Empty opens the keyboard.'>GO</button>"+
      "<span class=sep></span>"+
      tfHtml+
      "<button class=drop id=btn-tfmore title='All intervals · star the ones you want on the bar'>▾</button>"+
      "<span class=sep></span>"+
      "<button class=drop id=btn-kind>"+kindLab+" ▾</button>"+
      "<button class=drop id=btn-md title='Price change / relative'>"+mdLab+" ▾</button>"+
      "<button class=drop id=btn-sc title='Scale: linear / log / percent / index'>"+scLab+" ▾</button>"+
      "<span class=sep></span>"+
      "<button class='drop' id=btn-ind title='Indicators Ctrl+I'>Indicators ▾</button>"+
      "<button class='drop tturn' id=btn-ttop data-side=top title='Top: indicators that warn of a top, each with its tested record'><svg viewBox='0 0 16 16' width=14 height=14 aria-hidden=true><path d='M1 13 L8 3 L15 13' fill=none stroke='#ff1744' stroke-width=2 stroke-linejoin=round /><path d='M8 7 v6 M5.5 10.5 L8 13 L10.5 10.5' fill=none stroke='#ff1744' stroke-width=1.6 /></svg><span class=tl>Top</span></button>"+
      "<button class='drop tturn' id=btn-tbot data-side=bottom title='Bottom: indicators that mark a bottom, each with its tested record'><svg viewBox='0 0 16 16' width=14 height=14 aria-hidden=true><path d='M1 3 L8 13 L15 3' fill=none stroke='#39ff14' stroke-width=2 stroke-linejoin=round /><path d='M8 9 v-6 M5.5 5.5 L8 3 L10.5 5.5' fill=none stroke='#39ff14' stroke-width=1.6 /></svg><span class=tl>Bottom</span></button>"+
      "<button class='drop tturn' id=btn-trev data-side=rev title='Trend reversal: indicators that mark a change of trend, each with its tested record'><svg viewBox='0 0 16 16' width=14 height=14 aria-hidden=true><path d='M2 11 C4 3, 9 3, 11 8' fill=none stroke='#ffd600' stroke-width=2 /><path d='M8.6 7.4 L11.2 9.2 L12.6 6.4' fill=none stroke='#ffd600' stroke-width=1.6 stroke-linejoin=round /></svg><span class=tl>Reversal</span></button>"+
      "<button id=btn-cmp title=Compare>Compare</button>"+
      "<button id=btn-rep title=Replay>Replay</button>"+
      "<button id=btn-al title=Alert>Alert</button>"+
      "<span class=sep></span>"+
      "<button id=btn-shot title='Snapshot Ctrl+S'>Snapshot</button>"+
      "<button id=btn-zm title=Zoom style=display:none>−</button><button id=btn-zp style=display:none>+</button>"+
      "<button id=btn-fs class='"+(fsOn?"on":"")+"' title='Chart and indicators fill the screen'>"+(fsOn?"Exit":"Full")+"</button>"+
      "<button id=btn-lay1 class='"+(layout===1?"on":"")+"' style=display:none>1</button>"+
      "<button id=btn-lay2 class='"+(layout===2?"on":"")+"' style=display:none>2</button>"+
      "<button id=btn-lay4 class='"+(layout===4?"on":"")+"' style=display:none>4</button>"+
      "<button id=btn-vol class='"+(volOn?"on":"")+"' style=display:none>Vol</button>"+
      "<button id=btn-watch title=Watchlist style=display:none>List</button>"+
      "<button id=btn-co class='"+(chartOnly?"on":"")+"' style=display:none>Only</button>"+
      "<button id=btn-theme title=Theme>"+(dark?"Day":"Night")+"</button>"+
      "<button id=btn-live class='"+(liveOn?"on":"")+"' style=display:none>Auto refresh</button>"+
      "<button id=btn-dwin class='"+(dwinOn?"on":"")+"' style=display:none>Data</button>"+
      "<button id=btn-mini class='"+(miniOn?"on":"")+"' style=display:none>Nav</button>"+
      "<button id=btn-left class='"+(leftOn?"on":"")+"' style=display:none>L</button>"+
      "<button id=btn-set title=Settings>⚙</button>"+
      "<button id=btn-cmd title='Quick search'>⌘K</button>"+
      "<input id=goto type=date title='Go to date'>";
    ["btn-kind","btn-md","btn-sc"].forEach(function(id){var button=document.getElementById(id);if(button)button.disabled=false;}); /* macro series: every type, scale and change mode (2026-10-05) */
    document.querySelectorAll("#tfbar [data-tf]").forEach(function(b){ b.onclick=function(){ tf=b.dataset.tf; renderTf(); load(); }; });
    document.querySelectorAll("#tfbar [data-view]").forEach(function(b){ b.onclick=function(){ setViewMode(b.dataset.view); }; });
    document.querySelectorAll("#tfbar [data-chg]").forEach(function(b){ b.onclick=function(){ mode=b.dataset.chg; renderTf(); if(lastBars.length) paint(lastBars); }; });
    var bmac=document.getElementById("btn-macro"); if(bmac) bmac.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("macro"); };
    var bflw=document.getElementById("btn-flows"); if(bflw) bflw.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("flows"); };
    var bmfl=document.getElementById("btn-mflow"); if(bmfl) bmfl.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("mflow"); };
    var bht=document.getElementById("btn-heat"); if(bht) bht.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("heat"); };
    var brm=document.getElementById("btn-rmap"); if(brm) brm.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("riskmap"); };
    var bcot=document.getElementById("btn-cot"); if(bcot) bcot.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("cot"); };
    var bgm=document.getElementById("btn-gm"); if(bgm) bgm.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("globalmkts"); };
    var bgcyc=document.getElementById("btn-gcyc"); if(bgcyc) bgcyc.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("gcycle"); };
    var bgrec=document.getElementById("btn-grec"); if(bgrec) bgrec.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("grecession"); };
    var btic=document.getElementById("btn-tic"); if(btic) btic.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("capinflows"); };
    var bport=document.getElementById("btn-port"); if(bport) bport.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("portcargo"); };
    var bptrd=document.getElementById("btn-ptrd"); if(bptrd) bptrd.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("physicaltrade"); };
    var bdata=document.getElementById("btn-data"); if(bdata) bdata.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("worlddata"); };
    var bgeo=document.getElementById("btn-geo"); if(bgeo) bgeo.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("georisk"); };
    var bbis=document.getElementById("btn-bis"); if(bbis) bbis.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("bisxb"); };
    var beuro=document.getElementById("btn-euro"); if(beuro) beuro.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("eurodollar"); };
    var bgmac=document.getElementById("btn-gmac"); if(bgmac) bgmac.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("globalmacro"); };
    var btwn=document.getElementById("btn-twn"); if(btwn) btwn.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("taiwansales"); };
    var bwsts=document.getElementById("btn-wsts"); if(bwsts) bwsts.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("wstschips"); };
    var bkor=document.getElementById("btn-kor"); if(bkor) bkor.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("koreatrade"); };
    var bindc=document.getElementById("btn-indc"); if(bindc) bindc.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("industrycycle"); };
    var bunemp=document.getElementById("btn-unemp"); if(bunemp) bunemp.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("unemployment"); };
    var bmfg=document.getElementById("btn-mfg"); if(bmfg) bmfg.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("manufacturing"); };
    var bauc=document.getElementById("btn-auc"); if(bauc) bauc.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("auction"); };
    var bcm=document.getElementById("btn-corm"); if(bcm) bcm.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("corr"); };
    var betf=document.getElementById("btn-etf"); if(betf) betf.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("etf"); };
    var bstr=document.getElementById("btn-str"); if(bstr) bstr.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("strong"); };
    var bbnd=document.getElementById("btn-bnd"); if(bbnd) bbnd.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("bonds"); };
    var bcbe=document.getElementById("btn-cbe"); if(bcbe) bcbe.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("credit"); };
    var bhbf=document.getElementById("btn-hbf"); if(bhbf) bhbf.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("heldby"); };
    var bcds=document.getElementById("btn-cds"); if(bcds) bcds.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("cds"); };
    var brepo=document.getElementById("btn-repo"); if(brepo) brepo.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("repo"); };
    var bsov=document.getElementById("btn-sov"); if(bsov) bsov.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("sov"); };
    var busd=document.getElementById("btn-usd"); if(busd) busd.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("dollar"); };
    var bsoma=document.getElementById("btn-soma"); if(bsoma) bsoma.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("soma"); };
    var bbofa=document.getElementById("btn-bofa"); if(bbofa) bbofa.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("bofa"); };
    var bftd=document.getElementById("btn-ftd"); if(bftd) bftd.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("ftd"); };
    var bbrw=document.getElementById("btn-brw"); if(bbrw) bbrw.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("borrow"); };
    var binstm=document.getElementById("btn-instm"); if(binstm) binstm.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("instmoney"); };
    var bsmfp=document.getElementById("btn-smfp"); if(bsmfp) bsmfp.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("smfp"); };
    var b13f=document.getElementById("btn-13f"); if(b13f) b13f.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("13f"); };
    var bldr=document.getElementById("btn-ldr"); if(bldr) bldr.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("leaders"); };
    var bsvol=document.getElementById("btn-svol"); if(bsvol) bsvol.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("volatility"); };
    var bsc=document.getElementById("btn-wysc"); if(bsc) bsc.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("sc"); };
    var bcap=document.getElementById("btn-capit"); if(bcap) bcap.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("capit"); };
    var bbc=document.getElementById("btn-bc"); if(bbc) bbc.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("bc"); };
    var bnr=document.getElementById("btn-nr"); if(bnr) bnr.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("spread"); };
    var bspr=document.getElementById("btn-spr"); if(bspr) bspr.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("spring"); };
    var bacc=document.getElementById("btn-acc"); if(bacc) bacc.onclick=function(){ if(window.jhCampToggle) window.jhCampToggle("accum"); };
    var bbot=document.getElementById("btn-bot"); if(bbot) bbot.onclick=function(){ if(window.jhCampToggle) window.jhCampToggle("bottom"); };
    var bdist=document.getElementById("btn-dist"); if(bdist) bdist.onclick=function(){ if(window.jhDistToggle) window.jhDistToggle(); };
    var bpmp=document.getElementById("btn-pump"); if(bpmp) bpmp.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("pump"); };
    var bsnip=document.getElementById("btn-snip"); if(bsnip) bsnip.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("sniper"); };
    window.jhOpenSymbol=function(sym){
      var s=String(sym||"").trim();s=observationId(s)?s:s.toUpperCase().replace(/[^A-Z0-9.\-]/g,"");
      if(!s) return;
      if(TABS.indexOf(s)<0) TABS.push(s);
      active=s;
      try{ loadDraw(); }catch(e){}
      try{ renderTabs(); }catch(e){}
      try{ load(); }catch(e){}
      var ov=document.getElementById("ws-overlay");
      if(ov) ov.className="";
    };
    var brsch=document.getElementById("btn-rsch"); if(brsch) brsch.onclick=function(){ window.jhDeskSymbol=active; if(window.jhOpenWorkspace) window.jhOpenWorkspace("research"); };
    var bins=document.getElementById("btn-ins"); if(bins) bins.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("insiders"); };
    var bopta=document.getElementById("btn-opta"); if(bopta) bopta.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("optx"); };
    var bval=document.getElementById("btn-val"); if(bval) bval.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("value"); };
    var beva=document.getElementById("btn-eva"); if(beva) beva.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("eva"); };
    var bcoc=document.getElementById("btn-coc"); if(bcoc) bcoc.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("costofcapital"); };
    var bcbond=document.getElementById("btn-cbond"); if(bcbond) bcbond.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("corpbonds"); };
    var bplumb=document.getElementById("btn-plumb"); if(bplumb) bplumb.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("plumbing"); };
    var bliq=document.getElementById("btn-liq"); if(bliq) bliq.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("liquidity"); };
    var bcan=document.getElementById("btn-can"); if(bcan) bcan.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("canaries"); };
    var bbrd=document.getElementById("btn-brd"); if(bbrd) bbrd.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("breadth"); };
    var brev=document.getElementById("btn-rev"); if(brev) brev.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("reversal"); };
    var bcal=document.getElementById("btn-cal"); if(bcal) bcal.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("calendar"); };
    var bcryp=document.getElementById("btn-cryp"); if(bcryp) bcryp.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("crypto"); };
    var bal=document.getElementById("btn-alrt"); if(bal) bal.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("alert"); else { var px=lastBars.length?lastBars[lastBars.length-1].close:0; if(px) addAlert(active,px); } };
    var bgo=document.getElementById("btn-go");
    if(bgo) bgo.onclick=function(){
      var gy=document.getElementById("goyell");
      var raw=gy?String(gy.value||"").trim():"";
      if(raw && window.jhBbGo){
        var r=window.jhBbGo.tryRun(raw, { yellow: true });
        if(r && r.ok){ if(gy) gy.value=""; return; }
        toast((r && r.err) || "Unknown function");
        return;
      }
      if(window.jhOpenWorkspace) window.jhOpenWorkspace("go");
    };
    var gy=document.getElementById("goyell");
    if(gy){
      gy.value=gyKeep;
      gy.onkeydown=function(e){
        if(e.key!=="Enter") return;
        e.preventDefault();
        if(bgo) bgo.click();
      };
    }
    var more=document.getElementById("btn-tfmore");
    if(more) more.onclick=function(){
      var self=this;
      openMenu(self, tfMenuHtml());
      wireTfMenu();
    };
    document.getElementById("btn-kind").onclick=function(){
      var self=this;
      openMenu(self, "<div class=lab>Chart type</div>"+KINDS.map(function(k){ return "<button class='"+(k[0]===kind?"on":"")+"' data-k='"+k[0]+"'>"+k[1]+"</button>"; }).join(""));
      document.querySelectorAll("#menu [data-k]").forEach(function(b){ b.onclick=function(){ kind=b.dataset.k; closeMenu(); renderTf(); if(lastBars.length) paint(lastBars); }; });
    };
    document.getElementById("btn-sc").onclick=function(){
      openMenu(this, "<div class=lab>Scale</div>"+SCALES.map(function(s){ return "<button class='"+(+s[0]===scaleMode?"on":"")+"' data-sc='"+s[0]+"'>"+s[1]+"</button>"; }).join(""));
      document.querySelectorAll("#menu [data-sc]").forEach(function(b){ b.onclick=function(){ scaleMode=+b.dataset.sc; closeMenu(); renderTf(); if(lastBars.length) paint(lastBars); }; });
    };
    document.getElementById("btn-md").onclick=function(){
      openMenu(this, "<div class=lab>Change</div>"+CHG.map(function(t){ if(t[0]==="_rev") return "<div class=lab>"+t[1]+"</div>"; return "<button class='"+(t[0]===mode?"on":"")+"' data-m='"+t[0]+"'>"+t[1]+"</button>"; }).join(""));
      document.querySelectorAll("#menu [data-m]").forEach(function(b){ b.onclick=function(){ mode=b.dataset.m; closeMenu(); renderTf(); if(lastBars.length) paint(lastBars); }; });
    };
    document.getElementById("btn-ind").onclick=function(){
      var m=document.getElementById("menu");
      if(m && m.className.indexOf("on")>=0 && m.querySelector("[data-tog]")){ closeMenu(); return; }
      openIndMenu(this);
    };
    ["btn-ttop","btn-tbot","btn-trev"].forEach(function(tid){ var tb=document.getElementById(tid); if(tb) tb.onclick=function(){
      var m=document.getElementById("menu");
      if(m && m.className.indexOf("on")>=0 && m.querySelector("[data-turnmenu='"+tb.getAttribute("data-side")+"']")){ closeMenu(); return; }
      openTurnMenu(tb, tb.getAttribute("data-side"));
    }; });
    document.getElementById("btn-cmp").onclick=openCmp;
    document.getElementById("btn-rep").onclick=startReplay;
    document.getElementById("btn-al").onclick=function(){ var px=lastBars.length?lastBars[lastBars.length-1].close:0; if(px) addAlert(active,px); };
    document.getElementById("btn-shot").onclick=shot;
    document.getElementById("btn-zm").onclick=function(){ zoomChart(-1); };
    document.getElementById("btn-zp").onclick=function(){ zoomChart(1); };
    document.getElementById("btn-fs").onclick=function(){ toggleChartFs(); };
    document.getElementById("btn-lay1").onclick=function(){ setLayout(1); renderTf(); };
    document.getElementById("btn-lay2").onclick=function(){ setLayout(2); renderTf(); };
    document.getElementById("btn-lay4").onclick=function(){ setLayout(4); renderTf(); };
    document.getElementById("btn-vol").onclick=function(){ volOn=!volOn; try{window.volOn=volOn;}catch(e){} renderTf(); if(lastBars.length) paint(lastBars); };
    document.getElementById("btn-watch").onclick=function(){ var w=document.getElementById("watch"),open=window.jhWatchSet?!!(w&&w.classList.contains("is-open")):watchOpen;if(open&&window.jhWatchUnpin)window.jhWatchUnpin();if(!open&&window.jhWatchPin)window.jhWatchPin(true);setWatch(!open);renderTf(); };
    document.getElementById("btn-co").onclick=function(){
      chartOnly=!chartOnly;
      document.getElementById("app").classList.toggle("chart-only", chartOnly);
      setWatch(!chartOnly);
      renderTf();
    };
    document.getElementById("btn-theme").onclick=function(){ dark=!dark; applyTheme(true); renderTf(); };
    document.getElementById("btn-live").onclick=function(){ liveOn=!liveOn; syncLivePill(); renderTf(); toast(liveOn?"Auto refresh on":"Auto refresh off"); };
    document.getElementById("btn-dwin").onclick=function(){ dwinOn=!dwinOn; var el=document.getElementById("dwin"); if(el) el.className=dwinOn?"on":""; renderTf(); };
    document.getElementById("btn-mini").onclick=function(){ miniOn=!miniOn; var el=document.getElementById("mini"); if(el) el.className=miniOn?"on":""; if(miniOn && lastBars.length) paintMini(lastBars); renderTf(); };
    document.getElementById("btn-left").onclick=function(){ leftOn=!leftOn; applyTheme(true); renderTf(); };
    document.getElementById("btn-set").onclick=openSet;
    document.getElementById("btn-cmd").onclick=function(){ openCmd(""); };
    document.getElementById("goto").onchange=function(){
      var t=Math.floor(Date.parse(this.value+"T14:30:00Z")/1000);
      if(!t||!lastBars.length) return;
      var span=/^(1s|1m|3m|5m|15m)/.test(tf)? 8*3600 : /h$/.test(tf)? 2*86400 : 30*86400;
      try{ chart.timeScale().setVisibleRange({ from:t-span, to:t+Math.max(3600, span/8) }); }catch(e){}
    };
    renderFavs();
  }
  function renderFavs(){
    var el=document.getElementById("favs"); if(!el) return;
    if(!favs.length){ el.className=""; el.innerHTML=""; return; }
    el.className="on";
    el.innerHTML="<span style=color:var(--mut)>★</span>"+favs.map(function(s){ return "<button data-f='"+escHtml(s)+"'>"+escHtml(s)+"</button>"; }).join("");
    el.querySelectorAll("[data-f]").forEach(function(b){ b.onclick=function(){ var s=b.dataset.f; if(TABS.indexOf(bare(s))<0) TABS.push(bare(s)); active=bare(s); loadDraw(); renderTabs(); load(); }; });
  }
  function closeFly(){ document.getElementById("fly").className=""; }
  function openFly(btn, group){
    var fly=document.getElementById("fly"), r=btn.getBoundingClientRect();
    fly.className="on";
    fly.style.left=(r.right+4)+"px"; fly.style.top=Math.max(8, r.top-8)+"px";
    fly.innerHTML="<div class=lab>"+group.n+"</div>"+group.tools.map(function(t){ return "<button class='"+(tool===t[0]?"on":"")+"' data-t='"+t[0]+"'>"+t[1]+"  "+t[2]+"</button>"; }).join("");
    fly.querySelectorAll("[data-t]").forEach(function(b){ b.onclick=function(){ tool=b.dataset.t; pending=null; closeFly(); renderRail(); }; });
  }
  function renderRail(){
    try{ if(chart) chart.applyOptions({crosshair:xhairOpts()}); }catch(eXh){} /* 2026-12-17 the dot cursor hides the crosshair lines */
    var html=GROUPS.map(function(g){ var on=g.tools.some(function(t){return t[0]===tool;}); return "<button class='gbtn "+(on?"on":"")+"' data-g='"+g.id+"' title='"+g.n+"'>"+g.g+"</button>"; }).join("")+
      "<div class=sep></div>"+
      "<button class='gbtn "+(magnetMode?"on":"")+"' id=mag title='Magnet (cycle)'>"+(magnetMode===2?"M+":magnetMode===1?"M":"M")+"</button>"+
      "<button class='gbtn "+(stayTool?"on":"")+"' id=stay title='Stay in drawing mode'>↻</button>"+
      "<button class='gbtn "+(lockDraw?"on":"")+"' id=lock title='Lock drawings'>🔒</button>"+
      "<button class='gbtn "+(hideDraw?"on":"")+"' id=hide title='Hide drawings'>👁</button>"+
      "<button class=gbtn id=und title='Undo Ctrl+Z'>↶</button>"+
      "<button class=gbtn id=red title='Redo Ctrl+Y'>↷</button>"+
      "<button class=gbtn id=clr title='Clear drawings'>⌫</button>"+
      "<button class='gbtn "+(objOpen?"on":"")+"' id=objb title='Object tree'>☰</button>"+
      "<button class='gbtn "+(vpOn?"on":"")+"' id=vpb title='Volume profile'>VP</button>"+
      "<button class=gbtn id=csv title='Export CSV'>CSV</button>";
    document.getElementById("rail").innerHTML=html;
    document.querySelectorAll("#rail [data-g]").forEach(function(b){
      b.onclick=function(e){ e.stopPropagation(); var g=GROUPS.filter(function(x){return x.id===b.dataset.g;})[0]; openFly(b,g); };
      b.onmouseenter=function(){ var g=GROUPS.filter(function(x){return x.id===b.dataset.g;})[0]; clearTimeout(openFly._t); openFly._t=setTimeout(function(){ openFly(b,g); }, 140); };
      b.onmouseleave=function(){ clearTimeout(openFly._t); };
    });
    var fly=document.getElementById("fly");
    if(fly && !fly.dataset.bound){ fly.addEventListener("mouseleave", closeFly); fly.dataset.bound="1"; }
    document.getElementById("mag").onclick=function(){ magnetMode=(magnetMode+1)%3; magnet=magnetMode>0; renderRail(); toast(magnetMode===0?"Magnet off":magnetMode===1?"Magnet: close":"Magnet: OHLC"); };
    document.getElementById("stay").onclick=function(){ stayTool=!stayTool; renderRail(); };
    document.getElementById("lock").onclick=function(){ lockDraw=!lockDraw; renderRail(); toast(lockDraw?"Drawings locked":"Drawings unlocked"); };
    document.getElementById("hide").onclick=function(){ hideDraw=!hideDraw; renderRail(); drawSVG(); };
    document.getElementById("und").onclick=undoDraw;
    document.getElementById("red").onclick=redoDraw;
    document.getElementById("clr").onclick=clearDraw;
    document.getElementById("objb").onclick=function(){ objOpen=!objOpen; renderObj(); };
    document.getElementById("vpb").onclick=function(){ vpOn=!vpOn; renderRail(); if(lastBars.length) paint(lastBars); };
    document.getElementById("csv").onclick=exportCSV;
  }
  function renderLegend(atTime){
    if(observationId(active)){var el=document.getElementById("legend");if(el)el.textContent=observationText(lastBars,atTime);return;}
    if(window.jhInduxLegend){
      window.jhInduxLegend({
        atTime:atTime, INDS:INDS, OSC:OSC, overlayMap:overlayMap, valAt:valAt,
        fmt:fmt, fmtVol:fmtVol, lastBars:lastBars, volOn:volumeWanted(), active:active, tf:tf,
        spec:spec, paint:paint, ACC:ACC, UP:UP, compare:compare, COLORS:COLORS,
        setVol:function(v){ volOn=!!v; try{window.volOn=volOn;}catch(e){} if(lastBars.length) paint(lastBars); saveLay(); }
      });
      return;
    }
    var t=atTime, last=lastBars.length?lastBars[lastBars.length-1]:null;
    if(t==null && last) t=last.time;
    function v(id){ var n=valAt(overlayMap[id], t); return n==null?"": " "+fmt(n); }
    document.getElementById("legend").innerHTML="<div class=leg-sym>"+escHtml(active)+" · "+escHtml(tf)+"</div>"+INDS.filter(function(i){return i.on;}).map(function(i){ return "<div class=leg-row style=color:"+i.c+">"+i.n+v(i.id)+"</div>"; }).join("");
  }
  function renderObj(){
    var el=document.getElementById("obj");
    el.className=objOpen?"on":"";
    if(!objOpen) return;
    el.innerHTML="<div style=color:var(--mut)>Object tree · "+drawings.length+"</div>"+(drawings.length?drawings.map(function(d){ return "<div class=cell><span>"+toolName(d.kind)+"</span><span><button data-h='"+d.id+"'>"+(d.hide?"show":"hide")+"</button> <button data-r='"+d.id+"'>×</button></span></div>"; }).join(""):"<div>No drawings</div>");
    el.querySelectorAll("[data-h]").forEach(function(b){ b.onclick=function(){ var d=drawings.find(function(x){return x.id===b.dataset.h;}); if(d) d.hide=!d.hide; saveDraw(); drawSVG(); }; });
    el.querySelectorAll("[data-r]").forEach(function(b){ b.onclick=function(){ drawings=drawings.filter(function(x){return x.id!==b.dataset.r;}); if(selDraw===b.dataset.r) selDraw=null; saveDraw(); drawSVG(); renderProps(); }; });
  }
  function renderProps(){
    var el=document.getElementById("props");
    var d=drawings.find(function(x){return x.id===selDraw;});
    if(!d){ el.className=""; return; }
    el.className="on";
    el.innerHTML="<div style=font-weight:500>"+toolName(d.kind)+"</div><div class=sw>"+COLORS.map(function(c){ return "<i data-c='"+c+"' class='"+(d.color===c?"on":"")+"' style=background:"+c+"></i>"; }).join("")+"</div><div class=cell>Width <input id=dw type=number min=1 max=6 value='"+(d.w||1.2)+"' style='width:48px;border:1px solid var(--line);padding:2px 4px'></div><div class=cell><button id=dalert>Alert on this</button><button id=ddel>Delete</button></div>";
    el.querySelectorAll("[data-c]").forEach(function(i){ i.onclick=function(){ d.color=i.dataset.c; drawColor=d.color; saveDraw(); drawSVG(); renderProps(); }; });
    document.getElementById("dw").onchange=function(){ d.w=+this.value; saveDraw(); drawSVG(); };
    document.getElementById("dalert").onclick=function(){ if(d.points[0]) addAlert(active, d.points[0].price); };
    document.getElementById("ddel").onclick=function(){ drawings=drawings.filter(function(x){return x.id!==d.id;}); selDraw=null; saveDraw(); drawSVG(); renderProps(); };
  }
  function renderWtabs(){
    if (wsub === "data") wsub = "details";
    if (wsub === "info") wsub = "news";
    var extra = {qr:1, heat:1, screen:1, trade:1, test:1, corr:1};
    var extraOn = !!extra[wtab];
    var L = lists.find(function(x){ return x.id === listId; }) || {};
    var n = (L.symbols || []).length;
    var sub = document.getElementById("wsub");
    if (sub) {
      sub.innerHTML =
        "<button class='"+(wsub==="watch"&&!extraOn?"on":"")+"' data-sub='watch'>Watchlist"+(n?" "+n:"")+"</button>"+
        "<button class='"+(wsub==="details"?"on":"")+"' data-sub='details'>Details</button>"+
        "<button class='"+(wsub==="news"?"on":"")+"' data-sub='news'>News</button>";
      sub.querySelectorAll("[data-sub]").forEach(function(b){
        b.onclick = function(){
          wsub = b.dataset.sub;
          wtab = wsub === "news" ? "news" : "list";
          renderWtabs();
          if (wsub === "news") renderNews();
          else { renderList(); fillStack(); }
        };
      });
    }
    var tabs = document.getElementById("wtabs");
    if (tabs) {
      if (extraOn) {
        tabs.style.display = "";
        tabs.innerHTML = ["qr","heat","screen","trade","test","corr"].map(function(t){
          return "<button class='"+(wtab===t?"on":"")+"' data-w='"+t+"'>"+t+"</button>";
        }).join("");
        tabs.querySelectorAll("[data-w]").forEach(function(b){
          b.onclick = function(){
            wtab = b.dataset.w; renderWtabs();
            if (wtab === "heat") renderHeat();
            if (wtab === "corr") renderCorr();
            if (wtab === "qr") { renderQR(); loadTape(true); }
            if (wtab === "screen") renderScreen();
            if (wtab === "trade") renderTrade();
            if (wtab === "test") renderTest();
          };
        });
      } else {
        tabs.style.display = "none";
        tabs.innerHTML = "";
      }
    }
    var listEl = document.getElementById("w-list");
    var split = document.getElementById("wd-split");
    var stack = document.getElementById("w-stack");
    if (listEl) listEl.style.display = (wsub === "watch" && !extraOn) ? "" : "none";
    if (split) split.style.display = (wsub === "watch" && !extraOn) ? "" : "none";
    if (stack) stack.style.display = "";
    var ids = {heat:"heat",news:"news",alerts:"alerts",tech:"tech",cal:"cal",notes:"notes",fin:"fin",screen:"screen",trade:"trade",test:"test",over:"over",season:"season",corr:"corr",qr:"qr"};
    Object.keys(ids).forEach(function(k){
      var el = document.getElementById(ids[k]); if (!el) return;
      if (extraOn) { el.style.display = wtab === k ? "" : "none"; return; }
      if (wsub === "news") { el.style.display = k === "news" ? "" : "none"; return; }
      if (extra[k]) { el.style.display = "none"; return; }
      if (k === "news") { el.style.display = "none"; return; }
      el.style.display = "";
    });
    var intel = document.getElementById("intel"); if (intel) intel.style.display = "none";
    var det = document.getElementById("detail");
    if (det) det.style.display = extraOn || wsub === "news" ? "none" : "";
    var qrel = document.getElementById("qr"); if (qrel) qrel.className = wtab === "qr" ? "on" : "";
    bindWatchOps();
  }
  function fillStack(){
    renderDetail();
    renderFin();
    if (lastBars.length) { renderTech(lastBars); renderOver(lastBars); renderSeason(lastBars); }
    renderNotes();
  }
  function watchlistShape(k,v){
    if(k===CUSTOM_KEY)return Array.isArray(v)&&new Set(v.map(function(l){return l&&l.id;})).size===v.length&&v.every(function(l){return l&&typeof l.id==="string"&&l.id.trim()&&l.id!=="favorites"&&l.id.indexOf("flag:")!==0&&typeof l.name==="string"&&Array.isArray(l.symbols)&&l.symbols.every(function(x){return typeof x==="string";});});
    if(k===FAV_KEY)return Array.isArray(v)&&v.every(function(x){return typeof x==="string";});
    return !!v&&typeof v==="object"&&!Array.isArray(v);
  }
  var watchlistVersion=null, watchlistCatalogLists=[];
  function watchlistId(){
    var id="custom-"+(window.crypto&&window.crypto.randomUUID?window.crypto.randomUUID():Date.now()+"-"+uid());
    var saved=loadJSON(CUSTOM_KEY,[]);while(Array.isArray(saved)&&saved.some(function(l){return l.id===id;}))id+="~";
    return id;
  }
  function refreshWatchlistModel(){
    if(!window.jhWatchlistStore)return;
    var custom=window.jhWatchlistStore.read(CUSTOM_KEY);
    flags=Object.assign(Object.create(null),window.jhWatchlistStore.read(FLAG_KEY));favs=window.jhWatchlistStore.read(FAV_KEY);
    var ids=new Set();lists=custom.concat(watchlistCatalogLists).filter(function(l){if(ids.has(l.id))return false;ids.add(l.id);return true;});
    if(favs.length)lists=[{id:"favorites",name:"Favorites",symbols:favs.slice(),n:favs.length,custom:1}].concat(lists.filter(function(l){return l.id!=="favorites";}));
    if(!lists.some(function(l){return l.id===listId;}))listId=(lists[0]||{}).id;
    watchlistVersion=window.jhWatchlistStore.version();
  }
  async function saveWatchlist(k,v,revision){
    try{
      if(!window.jhWatchlistStore)throw Error("Transactional watchlist storage unavailable");
      if(!watchlistShape(k,v))throw Error("Invalid watchlist edit");
      var result=await window.jhWatchlistStore.save(k,v,revision);
      refreshWatchlistModel();
      if(result.legacyDivergence)toast(result.legacyDivergence);
      return true;
    }catch(error){
      if(window.jhWatchlistStore){await window.jhWatchlistStore.reload();try{refreshWatchlistModel();renderList();}catch(_){};}
      toast(String(error.message||error)+" · no success recorded");return false;
    }
  }
  window.addEventListener("jh-watchlists-changed",function(){
    if(!watchlistCatalogLists.length)return;
    try{refreshWatchlistModel();renderList();var status=window.jhWatchlistStore.status();if(status)toast(status);}catch(error){toast(error.message);}
  });
  function bindWatchOps(){
    var n=document.getElementById("w-new");
    if(n && !n.dataset.bound){ n.onclick=async function(){ var revision=watchlistVersion, name=prompt("New watchlist name","My list"); if(!name) return; var custom=loadJSON(CUSTOM_KEY,[]); var hit={id:watchlistId(),name:name,symbols:[active],n:1,custom:1}; if(!Array.isArray(custom)){toast("Saved watchlist unavailable; original retained");return;} custom.unshift(hit); if(!await saveWatchlist(CUSTOM_KEY,custom,revision))return; listId=hit.id; renderList(); toast("Created "+name); }; n.dataset.bound="1"; }
    var m=document.getElementById("w-menu");
    if(m && !m.dataset.bound){ m.onclick=function(e){ e.stopPropagation(); openMenu(m, "<div class=lab>LIST</div><button data-a=ren>Rename</button><button data-a=dup>Duplicate</button><button data-a=add>Add "+escHtml(active)+"</button><button data-a=del>Delete list</button>"); document.getElementById("menu").classList.add("wl-menu"); document.querySelectorAll("#menu [data-a]").forEach(function(b){ b.onclick=function(){ closeMenu(); listMenu(b.dataset.a); }; }); }; m.dataset.bound="1"; }
    var a=document.getElementById("addsym");
    if(a && !a.dataset.bound){ a.onclick=function(){ openSymSearch("", "add"); }; a.dataset.bound="1"; }
  }
  async function listMenu(a){
    var revision=watchlistVersion, L=lists.find(function(x){return x.id===listId;});
    if(!L)return;
    if(a==="ren"){
      if(L.id==="favorites"){toast("Favorites keeps its automatic name");return;}
      var name=prompt("Rename list",L.name);if(!name)return;
      var renamed=Object.assign({},L,{name:name});if(!await persistCustom(renamed,revision))return;
      renderList();
    }
    if(a==="dup"){
      var hit={id:watchlistId(),name:L.name+" copy",symbols:(L.symbols||[]).slice(),n:(L.symbols||[]).length,custom:1};
      if(!await persistCustom(hit,revision))return;listId=hit.id;renderList();
    }
    if(a==="add")addToList(active);
    if(a==="del"){
      if(!L.custom&&L.id!=="favorites"){toast("Warehouse lists stay");return;}
      if(!confirm("Delete "+L.name+"?"))return;
      if(L.id==="favorites"){if(!await saveWatchlist(FAV_KEY,[],revision))return;}
      else{var custom=loadJSON(CUSTOM_KEY,[]);if(!Array.isArray(custom))return;custom=custom.filter(function(x){return x.id!==L.id;});if(!await saveWatchlist(CUSTOM_KEY,custom,revision))return;}
      listId=(lists[0]||{}).id;renderList();
    }
  }
  async function persistCustom(L,revision){
    var next=Object.assign({},L,{custom:1,n:(L.symbols||[]).length});
    var custom=loadJSON(CUSTOM_KEY,[]);if(!Array.isArray(custom))return false;
    var i=custom.findIndex(function(x){return x.id===next.id;});
    if(i>=0)custom[i]=next;else custom.unshift(next);
    if(!await saveWatchlist(CUSTOM_KEY,custom,revision))return false;
    return true;
  }
  async function addToList(s){
    if(window.jhWatchlistRendererAdd)return window.jhWatchlistRendererAdd(s);
    if(typeof s!=="string"||!s.trim())return;s=s.trim();
    var revision=watchlistVersion, L=lists.find(function(x){return x.id===listId;});if(!L)return;
    if((L.symbols||[]).indexOf(s)>=0){toast(s+" already on list");return;}
    var next=Object.assign({},L,{symbols:[s].concat(L.symbols||[])});
    if(L.id==="favorites"){if(!await saveWatchlist(FAV_KEY,next.symbols,revision))return;}
    else if(!await persistCustom(next,revision))return;
    renderList();toast("Added "+s+" to "+next.name);
  }
  function noteObj(s){
    var n=notes[bare(s)];
    if(n && typeof n==="object") return n;
    if(typeof n==="string" && n) return {text:n, at:""};
    return {text:"", at:""};
  }
  function classifySym(s){
    s=String(s||"");
    var cat=window.JHChartCatalog && window.JHChartCatalog.classify ? window.JHChartCatalog.classify(s) : "";
    if(cat) return cat==="desk"?"desk":cat;
    if(/^FRED:|^T10|^DGS|^SOFR|^EFFR|^CPI|^GDP/i.test(s)) return "macro";
    if(/USDT|BTC|ETH|PEPE|SOL|DOGE/i.test(s)) return "crypto";
    if(/USD$|EUR|JPY|GBP|FX:/i.test(s)) return "fx";
    if(/^(GSG|COMT|EWZS|CMDY|IVV|IWM|EEM|LQD|HYG|TLT|IEI|SPY|QQQ|GLD|SLV|XLF|XLK|XLE)$/i.test(bare(s))) return "etf";
    return "stock";
  }
  var SEARCH_ALIASES=[
    {q:["us10y","us 10y","us10","10y","10 year","10 year treasury","us 10 year","us 10 year treasury","treasury 10y","us 10 year treausry","dgs10","tvc:us10y"], s:"FRED:DGS10", n:"US 10-Year Treasury Yield", type:"economy"},
    {q:["us02y","us2y","2y","2 year","2 year treasury","dgs2","tvc:us02y"], s:"FRED:DGS2", n:"US 2-Year Treasury Yield", type:"economy"},
    {q:["us05y","us5y","5y","5 year treasury","dgs5"], s:"FRED:DGS5", n:"US 5-Year Treasury Yield", type:"economy"},
    {q:["us30y","30y","30 year treasury","dgs30"], s:"FRED:DGS30", n:"US 30-Year Treasury Yield", type:"economy"},
    {q:["t10y2y","10y2y","2s10s","yield curve"], s:"FRED:T10Y2Y", n:"10Y–2Y Treasury spread", type:"economy"},
    {q:["vix","tvc:vix"], s:"^VIX", n:"CBOE Volatility Index", type:"index"},
    {q:["dxy","dollar index","tvc:dxy"], s:"DX-Y.NYB", n:"US Dollar Index", type:"index"},
    {q:["gold","xau","tvc:gold"], s:"GC=F", n:"Gold futures", type:"commodity"},
    {q:["wti","oil","crude","usoil","tvc:usoil"], s:"CL=F", n:"WTI Crude Oil", type:"commodity"},
    {q:["spx","sp500","s&p 500","s&p"], s:"^GSPC", n:"S&P 500 (cash)", type:"index"},
    {q:["ndx","nasdaq 100"], s:"QQQ", n:"Nasdaq 100 (QQQ)", type:"etf"},
    {q:["fed funds","dff","fedfunds"], s:"FRED:DFF", n:"Effective Federal Funds Rate", type:"economy"},
    {q:["cpi","inflation"], s:"FRED:CPIAUCSL", n:"US CPI", type:"economy"},
    /* 2027-01-01: typing ETH put Ethereum Classic first (Khalid charted ETC-USD meaning Ethereum). The big coins now lead their own names;
       these match the whole word or its start only, so "solar" or "ethanol" don't bring up a coin. */
    {q:["btc","bitcoin","xbt","btcusd","btc-usd"], s:"BTC-USD", n:"Bitcoin", type:"crypto", exact:1},
    {q:["eth","ethereum","ether","ethusd","eth-usd"], s:"ETH-USD", n:"Ethereum", type:"crypto", exact:1},
    {q:["sol","solana","solusd","sol-usd"], s:"SOL-USD", n:"Solana", type:"crypto", exact:1},
    {q:["doge","dogecoin","dogeusd","doge-usd"], s:"DOGE-USD", n:"Dogecoin", type:"crypto", exact:1},
    {q:["xrp","ripple","xrpusd","xrp-usd"], s:"XRP-USD", n:"XRP", type:"crypto", exact:1}
  ];
  function normQ(q){ return String(q||"").toLowerCase().replace(/[^a-z0-9:+.\- ]+/g," ").replace(/\s+/g," ").trim(); }
  function aliasHits(q){
    var n=normQ(q); if(!n) return [];
    var out=[], seen={};
    SEARCH_ALIASES.forEach(function(a){
      var hit=a.q.some(function(k){ return a.exact ? (k===n || (n.length>=3 && k.indexOf(n)===0)) : (k===n || n.indexOf(k)>=0 || k.indexOf(n)>=0); });
      if(hit && !seen[a.s]){ seen[a.s]=1; out.push({s:a.s, name:a.n, extra:"best match", type:a.type, q:a.q}); }
    });
    if(window.JHChartCatalog && window.JHChartCatalog.aliasHits){
      window.JHChartCatalog.aliasHits(q).forEach(function(a){
        if(!seen[a.s]){ seen[a.s]=1; out.push({s:a.s, name:a.name, extra:a.extra||"catalog", type:a.type||"economy"}); }
      });
    }
    return out;
  }
  function displayTicker(s){
    s=String(s||"");
    var i, a;
    for(i=0;i<SEARCH_ALIASES.length;i++){
      a=SEARCH_ALIASES[i];
      if(a.s.toUpperCase()===s.toUpperCase()){
        var compact=a.q.filter(function(k){ return /^[a-z0-9:^.=-]+$/i.test(k) && k.length<=8; })[0];
        return String(compact||s).toUpperCase();
      }
    }
    if(/^FRED:|^CQ:|^CQSNAP:|^CQARM:|^CQDOC:|^CISS:|^DESK:/i.test(s) || /^\^/.test(s)) return s.toUpperCase();
    if(window.JHChartCatalog && window.JHChartCatalog.isWarehouse && window.JHChartCatalog.isWarehouse(s)) return s;
    return bare(s);
  }
  function pinBest(q, preserveId){
    var pins=aliasHits(q);
    if(!pins.length) return;
    pins.slice().reverse().forEach(function(a){
      var id=preserveId?a.s:(chartId(a.s)||a.s);
      ssRows=ssRows.filter(function(r){
        return String(r.s).toUpperCase()!==String(id).toUpperCase() && (preserveId || bare(r.s)!==bare(id));
      });
      ssRows.unshift({s:id, watchId:a.s, name:a.name, extra:"best match", type:a.type||"economy", label:displayTicker(id)});
    });
  }
  function chartId(s){
    s=String(s||"").trim();
    s=cryptoTapeId(s)||s; /* 2026-11-21: the directory's id of a banked coin opens that coin's tape */
    if(window.JHChartCatalog && window.JHChartCatalog.chartId){
      var mapped=window.JHChartCatalog.chartId(s);
      if(mapped) s=mapped;
    }
    var rs=resolveSym(s);
    if(rs.engine==="fred" || rs.engine==="series") return rs.raw;
    if(/^FRED:/i.test(s) || /^\^/.test(s) || s.indexOf("=")>=0) return rs.ticker||s.toUpperCase();
    if(/^CQ:|^CQSNAP:|^CQARM:|^CQDOC:|^CISS:|^DESK:|^DATA:/i.test(s)) return s;
    if(window.JHChartCatalog && window.JHChartCatalog.isWarehouse && window.JHChartCatalog.isWarehouse(s)) return s;
    if(s.indexOf(":")>=0 && !/^(DATA|provider|DESK|CQSNAP|CQARM|CQDOC):/i.test(s)) return s;
    return bare(rs.ticker||s);
  }
  function goSymbol(s, dest){
    if (/^(COT[23]?|cftc):/i.test(String(s||"")) && (!window.JHChartCFTC || !window.JHChartCFTC.resolve(s))) {
      toast("CFTC definition unavailable; select a reviewed report, contract and field"); return;
    }
    var hit=ssRows.filter(function(r){ return String(r.s)===String(s); })[0];
    if(hit && hit.type==="dataset" && window.JHChartCatalog && window.JHChartCatalog.go){
      window.JHChartCatalog.go(s, "dataset", {destination:dest || "chart"});
      closeSymSearch();
      return;
    }
    if(dest==="add"){ addToList(s); closeSymSearch(); return; }
    if(window.JHChartCatalog && window.JHChartCatalog.go && window.JHChartCatalog.go(s, dest)){
      closeSymSearch();
      return;
    }
    s=chartId(s);
    if(!s) return;
    rememberRecent(s);
    if(dest==="compare"){
      if(compare.indexOf(s)>=0 || compare.indexOf(bare(s))>=0) delCompareSym(s);
      else addCompareSym(s);
      if(lastBars.length) paint(lastBars);
      renderList(); renderTf();
      renderSymSearch((document.getElementById("ssin")||{}).value||"");
      return;
    }
    if(s===active && lastBars.length){
      if(dest && dest!=="chart"){ showInfo(dest); closeSymSearch(); return; }
      wsub="watch"; wtab="list"; renderWtabs(); renderList();
      closeSymSearch();
      return;
    }
    loadTicker(s, dest);
  }
  async function loadTicker(s, dest){
    var gen=++loadGen, tryTf=tf, d=null;
    preserveView=false;
    try{
      d=await klines(s, tryTf);
      if(gen!==loadGen) return;
      if((!d||!d.length) && tryTf!=="1d"){
        d=await klines(s, "1d");
        if(gen!==loadGen) return;
        if(d&&d.length) tryTf="1d";
      }
      if(!d||!d.length){
        toast("No bars for "+s+(lastBars.length?" — keeping "+active:""));
        syncLivePill();
        closeSymSearch();
        return;
      }
      if(TABS.indexOf(s)<0) TABS.push(s);
      if(typeof invSym!=="undefined"){ if(invert&&invSym&&invSym!==s){ invert=false; applyInvert(); } invSym=s; } /* 2026-12-28 a new ticker opens the right way up */
      active=s; tf=tryTf; lastGoodTf=tryTf;
      loadDraw(); renderTabs(); renderTf();
      setWatch(true);
      await paint(d);
      if(gen!==loadGen||s!==active||tryTf!==tf||d!==lastBars)return;
      preserveView=true;
      if(layout>1) paintPanes();
      loadTape(true);
      if(dest && dest!=="chart"){ showInfo(dest); closeSymSearch(); return; }
      wsub="watch"; wtab="list"; renderWtabs(); renderList();
      closeSymSearch();
    }catch(e){
      if(gen!==loadGen)return;
      toast("No bars for "+s+(lastBars.length?" — keeping "+active:""));
      syncLivePill();
      closeSymSearch();
    }
  }
  function showInfo(dest){
    if (window.jhWatchPin) window.jhWatchPin(true);
    else setWatch(true);
    var extra = {qr:1, heat:1, screen:1, trade:1, test:1, corr:1};
    if (dest === "chart" || dest === "list") { wsub = "watch"; wtab = "list"; }
    else if (dest === "news") { wsub = "news"; wtab = "news"; }
    else if (dest === "alerts") { wsub = "details"; wtab = "list"; }
    else if (extra[dest]) { wsub = "watch"; wtab = dest; }
    else { wsub = "details"; wtab = "list"; }
    renderWtabs();
    if (wtab === "news" || dest === "news") renderNews();
    if (wtab === "qr") { renderQR(); loadTape(true); }
    if (wtab === "heat") renderHeat();
    if (wtab === "corr") renderCorr();
    if (wtab === "screen") renderScreen();
    if (wtab === "trade") renderTrade();
    if (wtab === "test") renderTest();
    if (wsub === "details" || wsub === "watch") fillStack();
    if (dest === "alerts") renderAlerts();
    if (dest === "cal") renderCal();
    var id = dest === "over" ? "over" : dest === "tech" ? "tech" : dest === "season" ? "season" : dest === "notes" ? "notes" : dest === "fin" ? "fin" : dest === "alerts" ? "alerts" : dest === "cal" ? "cal" : dest === "news" ? "news" : null;
    var t = id && document.getElementById(id);
    if (t && t.scrollIntoView) {
      try { t.scrollIntoView({ block: "start", behavior: "smooth" }); } catch (e) { t.scrollIntoView(true); }
    }
  }
  var ssRequest=0, ssRemoteState=null, ssCatalogRevision=-1;
  function closeSymSearch(){
    ssRequest++;ssYq="";ssRemoteState=null;clearTimeout(window.__jhSsDeb);
    var el=document.getElementById("symsearch"); if(el) el.className="";
    var wrap=document.getElementById("tv-symwrap"); if(wrap) wrap.classList.remove("searching");
    var top=document.getElementById("symin"); if(top) top.value="";
  }
  function openSymSearch(pre, dest){
    var wrap=document.getElementById("symsearch"); if(!wrap) return openCmd(pre||"");
    dest=dest||"chart";
    wrap.className="on"+(dest==="compare"?" compare":"");
    wrap.dataset.dest=dest;
    var hd=document.getElementById("sshd") || wrap.querySelector(".shd b");
    if(hd) hd.textContent=dest==="compare"?"Compare symbols":"Symbol & data search";
    var inp=document.getElementById("ssin");
    var top=document.getElementById("symin");
    var bar=document.getElementById("tv-symwrap");
    var q=pre!=null?pre:(inp?inp.value:"");
    if(inp){ inp.value=q; inp.placeholder="Ticker, CUSIP, ISIN, FIGI, SOFR, MVRV…"; inp.focus(); }
    if(top) top.value=q;
    if(bar){ if(dest==="chart") bar.classList.add("searching"); else bar.classList.remove("searching"); }
    ssTab="all"; ssProv=""; ssSel=-1; ssChoice="";ssRequest++;ssYq="";ssRemoteState=null;
    renderSsChips();
    renderSymSearch(inp?inp.value:q);
    if(inp && !inp.dataset.bound){
      inp.oninput=function(){ ssSel=-1; ssChoice=""; renderSymSearch(inp.value); if(top) top.value=inp.value; };
      inp.onkeydown=function(e){
        if(e.key==="Escape"){ closeSymSearch(); return; }
        if(e.key==="ArrowDown"){ e.preventDefault(); moveSsSelection(1); return; }
        if(e.key==="ArrowUp"){ e.preventDefault(); moveSsSelection(-1); return; }
        if(e.key==="Enter"){ e.preventDefault(); submitSsSearch(wrap.dataset.dest||"chart"); }
      };
      inp.dataset.bound="1";
    }
    var x=document.getElementById("ssx");
    if(x && !x.dataset.bound){ x.onclick=function(){ closeSymSearch(); }; x.dataset.bound="1"; }
    if(q && q.length>1) dirSearch(q);
  }
  function renderSsChips(){
    var chips=(window.JHChartCatalog && window.JHChartCatalog.chips)?window.JHChartCatalog.chips():[["all","All"],["stocks","Stocks"],["etfs","Funds"],["crypto","Crypto"],["fx","Forex"],["macro","Economy"],["lists","Lists"],["notes","Notes"]];
    document.getElementById("sschips").innerHTML=chips.map(function(c){ return "<button class='"+(ssTab===c[0]?"on":"")+"' data-c='"+c[0]+"'>"+c[1]+"</button>"; }).join("");
    document.querySelectorAll("#sschips [data-c]").forEach(function(b){ b.onclick=function(){ ssTab=b.dataset.c; renderSsChips(); renderSymSearch(document.getElementById("ssin").value); }; });
  }
  function identifierQuery(q){
    q=String(q||"").trim().toUpperCase();
    return /^[A-Z]{2}[A-Z0-9]{9}[0-9]$/.test(q) || /^[A-Z0-9*@#]{8}[0-9]$/.test(q);
  }
  function syncSsSelection(q){
    var exact=window.JHChartCatalog && window.JHChartCatalog.lookupSym ? window.JHChartCatalog.lookupSym(q) : "";
    var wanted=ssChoice || exact;
    var matches=ssRows.map(function(r,i){ return r.s===wanted ? i : -1; }).filter(function(i){ return i>=0; });
    ssSel=wanted && matches.length===1 ? matches[0] : -1;
  }
  function moveSsSelection(delta){
    if(!ssRows.length){ ssSel=-1; ssChoice=""; return; }
    ssSel=Math.max(0,Math.min(ssRows.length-1,ssSel+delta));
    ssChoice=ssRows[ssSel].s;
    paintSs();
  }
  function submitSsSearch(dest){
    var row=ssSel>=0 ? ssRows[ssSel] : null;
    if(!row){ var typed=(document.getElementById("ssin")||{}).value||""; if((typeof fmIs==="function")&&fmIs(typed)) row={s:fmNorm(typed)}; }
    if(row) goSymbol(row.s,dest||"chart");
    else toast("Choose a specific result with the arrow keys and Enter, or click a row.");
  }
  function paintSs(){
    document.querySelectorAll("#ssres .ss-hit").forEach(function(el){ el.classList.toggle("on",Number(el.dataset.i)===ssSel); });
  }
  function logoColor(s){
    var h=0,i; s=String(s||"");
    for(i=0;i<s.length;i++) h=(h*31+s.charCodeAt(i))>>>0;
    return ["#2962ff","#089981","#ab47bc","#ff6d00","#26c6da","#e91e63","#7e57c2","#f0b429"][h%8];
  }
  function ssKind(r){
    var t=String(r.type||r.extra||"").toLowerCase();
    if(/etf|fund|mutual/.test(t)) return "fund";
    if(/crypto/.test(t)) return "crypto";
    if(/fx|forex|currency/.test(t)) return "forex";
    if(/index/.test(t)) return "index";
    if(/bond/.test(t)) return "bond";
    if(/option|opt/.test(t)) return "option";
    if(/macro|economy|fred/.test(t)) return "economy";
    return t||"stock";
  }
  function flagFor(ex, type){
    var t=String(ex||"")+" "+String(type||"");
    if(/tokyo|tse|jpx|osaka/i.test(t)) return "🇯🇵";
    if(/london|lse/i.test(t)) return "🇬🇧";
    if(/hong|hkg/i.test(t)) return "🇭🇰";
    if(/euronext|xetra|frankfurt|paris|milan|madrid/i.test(t)) return "🇪🇺";
    if(/toronto|tsx/i.test(t)) return "🇨🇦";
    if(/asx|sydney/i.test(t)) return "🇦🇺";
    if(/krx|kospi|kosdaq/i.test(t)) return "🇰🇷";
    if(/crypto|binance|coinbase|bitfinex/i.test(t)) return "";
    if(/fred|economy/i.test(t)) return "🇺🇸";
    return "🇺🇸";
  }
  function ssRowHtml(r,i){
    var tick=r.label || displayTicker(r.s);
    var letter=String(tick).replace(/[^A-Z0-9]/gi,"").slice(0,2).toUpperCase()||"?";
    var kind=ssKind(r);
    var ex=String(r.extra==null?"":r.extra).replace(/\s+/g," ").trim();
    var dest=(document.getElementById("symsearch")||{}).dataset && document.getElementById("symsearch").dataset.dest;
    var on=compare.indexOf(r.s)>=0 || compare.indexOf(bare(r.s))>=0;
    var flag=flagFor(ex, kind);
    return "<button type=button class='ss-hit"+(i===ssSel?" on":"")+(on?" on-cmp":"")+"' data-i='"+i+"'>"+
      "<i class=ss-logo style=background:"+logoColor(r.s)+">"+letter.slice(0,1)+"</i>"+
      "<span><span class=nm>"+escHtml(tick)+"</span><span class=ds>"+escHtml(r.name||kind)+"</span></span>"+
      "<span class=ss-ex>"+escHtml(ex||kind)+(flag?" "+flag:"")+"</span>"+
      (dest==="compare"
        ? "<span class='ss-check"+(on?" on":"")+"'>"+(on?"✓":"")+"</span>"
        : "<span class=ss-more data-more='"+escHtml(bare(r.s))+"' data-watch-id='"+escHtml(r.watchId||r.s)+"' title='More'>▾</span>")+
      "</button>";
  }
  function bindSsRows(dest){
    document.querySelectorAll("#ssres .ss-hit").forEach(function(el){
      el.onclick=function(e){
        if(e.target.closest("[data-more]")) return;
        var r=ssRows[+el.dataset.i]; if(r) goSymbol(r.s, dest||"chart");
      };
    });
    document.querySelectorAll("#ssres [data-more]").forEach(function(b){
      b.onclick=function(e){
        e.stopPropagation();
        var s=b.getAttribute("data-more"), watchId=b.getAttribute("data-watch-id")||s;
        openMenu(b, "<button data-a=chart>Chart</button><button data-a=compare>Compare</button><button data-a=add>+ Watchlist</button><button data-a=fin>Financials</button>");
        document.getElementById("menu").classList.add("ss-watch-menu");
        document.querySelectorAll("#menu [data-a]").forEach(function(x){ x.onclick=function(){ closeMenu(); goSymbol(x.dataset.a==="add"?watchId:s, x.dataset.a); }; });
      };
    });
  }
  function renderSymSearch(q){
    q=(q||"").trim();
    if(ssYq!==q+"|"+(ssProv||"")){ssRequest++;ssYq="";ssRemoteState=null;ssFacets=[];}
    refreshSsCatalog();
    var ql=q.toLowerCase();
    var dest=document.getElementById("symsearch").dataset.dest||"chart";
    var rows=[], seen={};
    function push(s, name, extra, type, force, watchId){
      s=String(s);
      var full=dest==="add"?s:((window.JHChartCatalog && window.JHChartCatalog.keepId)?window.JHChartCatalog.keepId(s):s);
      if(dest!=="add" && !(window.JHChartCatalog && window.JHChartCatalog.isWarehouse && window.JHChartCatalog.isWarehouse(full)) && !/^(FRED|CQ|CQSNAP|CQARM|CQDOC|CISS|DESK|DATA|NYFED):/i.test(full) && !/^\^/.test(full) && full.indexOf("=")<0 && !/^provider:/i.test(full))
        full=bare(s);
      var k=full.toUpperCase();
      if(!full||seen[k]||(dest!=="add" && seen[bare(full)])) return; seen[k]=1; if(dest!=="add")seen[bare(full)]=1;
      var cls=classifySym(s);
      if(!force){
        if(window.JHChartCatalog && window.JHChartCatalog.tabMatch){
          if(!window.JHChartCatalog.tabMatch(ssTab, cls, type||cls, full)) return;
        } else {
          if(ssTab==="stocks"&&cls!=="stock") return;
          if(ssTab==="etfs"&&cls!=="etf") return;
          if(ssTab==="crypto"&&cls!=="crypto") return;
          if(ssTab==="fx"&&cls!=="fx") return;
          if(ssTab==="macro"&&cls!=="macro"&&cls!=="economy") return;
        }
        if(ssTab==="notes" && !noteObj(s).text) return;
        if(ql && String(s).toLowerCase().indexOf(ql)<0 && String(name||"").toLowerCase().indexOf(ql)<0 && String(extra||"").toLowerCase().indexOf(ql)<0) return;
      }
      if(ssTab==="lists") extra=extra||"";
      rows.push({s:full, watchId:watchId||s, name:name||"", extra:extra||"", type:type||cls});
    }
    if((typeof fmIs==="function")&&fmIs(q)) push(fmNorm(q), "Chart this formula", "spread or ratio · each leg from its own source", "formula", true);
    else { var dash=/^([A-Z0-9^]{2,})-([A-Z0-9^]{2,})$/i.exec(q); if(dash && typeof fmIs==="function" && FM_FX.indexOf(" "+dash[2].toUpperCase()+" ")<0 && (typeof fmIs==="function")&&fmIs(dash[1]+" - "+dash[2])) push(fmNorm(dash[1]+" - "+dash[2]), "Chart as a spread", "first minus second", "formula", true); }
    if(typeof FM_PRESETS!=="undefined"&&/^=|spread|ratio|formula/i.test(q)) FM_PRESETS.forEach(function(fp){ push(fp[0], fp[1], "spread / ratio", "formula", true); });
    aliasHits(q).forEach(function(a){ push(a.s, a.name, a.extra||"best match", a.type, true); });
    if(window.JHChartCatalog && window.JHChartCatalog.suggest){
      window.JHChartCatalog.suggest(q, 16).forEach(function(a){
        push(a.s, a.name, a.extra||"suggest", a.type, true);
      });
    }
    if(!ql) compare.forEach(function(s){ push(s, s, "added", classifySym(s), true); });
    recents.forEach(function(r){ push(r.s, r.name||r.s, r.extra||"recent", r.type||"", !ql); });
    TABS.forEach(function(s){ push(s, s, "open tab", "tab"); });
    lists.forEach(function(L){ (L.symbols||[]).forEach(function(s){ push(s, L.name, L.name, classifySym(s)); }); });
    Object.keys(notes).forEach(function(s){ var n=noteObj(s); if(n.text) push(s, n.text.slice(0,60), "note", "note"); });
    if(ssRemoteState && Array.isArray(ssRemoteState.rows)) ssRemoteState.rows.forEach(function(r){push(dest==="add"?(r.watchId||r.s):r.s,r.name,r.extra,r.type,true,r.watchId);});
    if(q && /^[A-Z0-9:.\-]{1,20}$/i.test(q) && (!identifierQuery(q) || (window.JHChartCatalog && window.JHChartCatalog.lookupSym(q)))) push(q.toUpperCase(), "Open "+q.toUpperCase(), "direct", classifySym(q));
    ssRows=rows.slice(0,80);
    pinBest(q, dest==="add");
    ssRows.forEach(function(r){ if(!r.label) r.label=displayTicker(r.s); });
    syncSsSelection(q);
    document.getElementById("ssres").innerHTML=paintSsStatus()+paintFacets()+paintSsList(ssRows, dest, q);
    bindSsRows(dest);
    bindFacets();
    clearTimeout(window.__jhSsDeb);
    if(ssYq!==q+"|"+(ssProv||"")) ssYq="";
    if(q.length>=2){
      window.__jhSsDeb=setTimeout(function(){ dirSearch(q); }, 140);
    }
  }
  function paintFacets(){
    if(!ssFacets.length) return "";
    var html="<div class=ssfacets><button class='"+(ssProv?"":"on")+"' data-p=''>all</button>";
    ssFacets.slice(0,14).forEach(function(f){
      if(!f || typeof f!=="object") return;
      var n=typeof f.n==="number" && Number.isSafeInteger(f.n) && f.n>=0 ? f.n.toLocaleString() : "?";
      html+="<button class='"+(ssProv===f.provider?"on":"")+"' data-p='"+escHtml(f.provider||"")+"'>"+escHtml(f.provider_name||f.provider)+" <b>"+n+"</b></button>";
    });
    return html+"</div>";
  }
  function bindFacets(){
    document.querySelectorAll("#ssres [data-p]").forEach(function(b){
      b.onclick=function(e){
        e.stopPropagation();
        ssProv=b.getAttribute("data-p")||"";
        var q=(document.getElementById("ssin")||{}).value||"";
        ssYq="";
        dirSearch(q);
      };
    });
  }
  function paintSsList(rows, dest, q){
    if(!rows.length) return "<div class=cell style=padding:18px>No matches for "+escHtml(q||"this query")+". Refine the query and choose a result.</div>";
    var added=[], rec=[], other=[], i, r;
    for(i=0;i<rows.length;i++){
      r=rows[i];
      if(compare.indexOf(r.s)>=0 || compare.indexOf(bare(r.s))>=0) added.push({r:r,i:i});
      else if(recents.some(function(x){ return String(x.s).toUpperCase()===String(r.s).toUpperCase(); })) rec.push({r:r,i:i});
      else other.push({r:r,i:i});
    }
    var html=q && ssSel<0 ? "<div class=cell role=status>Choose a specific result with the arrow keys and Enter, or click a row.</div>" : "";
    if(dest==="compare"){
      if(added.length) html+="<div class=ss-sec>ADDED SYMBOLS</div>"+added.map(function(x){ return ssRowHtml(x.r,x.i); }).join("");
      if(rec.length) html+="<div class=ss-sec>RECENT SYMBOLS</div>"+rec.map(function(x){ return ssRowHtml(x.r,x.i); }).join("");
      if(other.length) html+="<div class=ss-sec>"+(q?"RESULTS":"SYMBOLS")+"</div>"+other.map(function(x){ return ssRowHtml(x.r,x.i); }).join("");
      return html || "<div class=cell style=padding:18px>Type a symbol, ISIN, or CUSIP</div>";
    }
    if(added.length) html+="<div class=ss-sec>ADDED SYMBOLS</div>"+added.map(function(x){ return ssRowHtml(x.r,x.i); }).join("");
    if(!q && rec.length) html+="<div class=ss-sec>RECENT SYMBOLS</div>"+rec.map(function(x){ return ssRowHtml(x.r,x.i); }).join("");
    else other=rec.concat(other);
    if(other.length){
      if(html) html+="<div class=ss-sec>"+(q?"RESULTS":"SYMBOLS")+"</div>";
      html+=other.map(function(x){ return ssRowHtml(x.r,x.i); }).join("");
    }
    return html;
  }
  function refreshSsCatalog(){
    var catalog=window.JHChartCatalog;
    if(!catalog || !catalog.ensureIndex) return;
    catalog.ensureIndex().then(function(status){
      if(!status || status.revision===ssCatalogRevision) return;
      ssCatalogRevision=status.revision;
      var box=document.getElementById("symsearch");
      if(box && box.classList.contains("on")) renderSymSearch((document.getElementById("ssin")||{}).value||"");
    }).catch(function(){});
  }
  function paintSsStatus(){
    var messages=[],catalog=window.JHChartCatalog;
    if(catalog && catalog.indexStatus){
      var sources=catalog.indexStatus().sources||[];
      var missing=sources.filter(function(s){return s.status==="unavailable";});
      var cached=sources.filter(function(s){return s.status==="cached";});
      var loading=sources.filter(function(s){return s.status==="loading";});
      if(missing.length) messages.push("Unavailable catalogs: "+missing.map(function(s){return s.label;}).join(", ")+". Search coverage is incomplete.");
      if(cached.length) messages.push("Using cached catalogs: "+cached.map(function(s){return s.label;}).join(", ")+".");
      if(loading.length) messages.push("Updating catalog downloads; previously loaded entries remain available.");
      if(sources.some(function(s){return s.status==="enrichment_unverified";})) messages.push("On-chain enrichment has no verified download check.");
      var retry=sources.reduce(function(n,s){return Math.max(n,s.retry_after_s||0);},0);
      if(retry) messages.push("Failed downloads retry on a search after "+retry+" seconds.");
    }
    var remote=ssRemoteState;
    if(remote){
      if(remote.loading) messages.push("Checking directory search.");
      if(remote.unavailable) messages.push("Directory search unavailable; local and other source results may be incomplete.");
      if(remote.checked){
        var head=remote.checked,stamp=Date.parse(head.checked_at),age=Date.now()-stamp;
        if(head.status!=="checked_within_interval" || !isFinite(age) || age<0 || age>=300000 || head.serving_cached_generation!==false)
          messages.push("Directory results use a cached generation; its latest check is unavailable or overdue.");
        else messages.push("Directory generation checked "+new Date(stamp).toISOString()+".");
      }else if(!remote.loading && !remote.unavailable) messages.push("Directory generation check unavailable.");
      if(remote.warehouseUnavailable) messages.push("Provider warehouse search is unavailable.");
      if(remote.otherFailures) messages.push("Some additional search sources are unavailable.");
    }
    messages.push("Download checks do not verify observation freshness or security identity.");
    return "<div class=cell role=status data-search-status style='display:block;white-space:normal;overflow-wrap:anywhere;padding:10px 14px'>"+messages.map(escHtml).join(" ")+"</div>";
  }
  function searchJson(url){
    return new Promise(function(resolve,reject){
      var controller=typeof AbortController==="function"?new AbortController():null,settled=false;
      var timer=setTimeout(function(){if(settled)return;settled=true;if(controller)controller.abort();reject(new Error("search_timeout"));},10000);
      Promise.resolve().then(function(){return fetch(url,{signal:controller?controller.signal:undefined});}).then(function(r){
        if(!r.ok) throw new Error("search_unavailable");return r.json();
      }).then(function(j){if(settled)return;settled=true;clearTimeout(timer);resolve(j);},function(e){if(settled)return;settled=true;clearTimeout(timer);reject(e);});
    });
  }
  var ssYq="";
  async function dirSearch(q){
    var token=q+"|"+(ssProv||"");
    if(q.length<2 || ssYq===token) return;ssYq=token;
    var request=++ssRequest;
    function current(){return request===ssRequest && ssYq===token;}
    ssRemoteState={loading:true,rows:[]};
    function repaint(){
      if(!current())return;
      var box=document.getElementById("ssres"),wrap=document.getElementById("symsearch");
      if(!box || !wrap || !wrap.classList.contains("on"))return;
      var dest=wrap.dataset.dest||"chart";
      box.innerHTML=paintSsStatus()+paintFacets()+paintSsList(ssRows,dest,q);bindSsRows(dest);bindFacets();
    }
    function addRow(id,name,extra,type){
      if(!current() || !id)return;id=String(id);
      if(/!/.test(id) || /sentinel/i.test(id+" "+(name||"")))return;
      var wrap=document.getElementById("symsearch"), s=wrap && wrap.dataset.dest==="add"?id:(chartId(id)||id);
      if(!ssRemoteState.rows.some(function(r){return String(r.s).toUpperCase()===String(s).toUpperCase();}))
        ssRemoteState.rows.push({s:s,watchId:id,name:name||"",extra:extra||"",type:type||classifySym(s),label:displayTicker(s)});
      if(ssRows.some(function(r){return String(r.s).toUpperCase()===String(s).toUpperCase();}))return;
      ssRows.push({s:s,watchId:id,name:name||"",extra:extra||"",type:type||classifySym(s),label:displayTicker(s)});
    }
    if(window.JHChartCatalog && window.JHChartCatalog.search) window.JHChartCatalog.search(q).forEach(function(hit){addRow(hit.s,hit.name,hit.extra,hit.type);});
    repaint();
    try{
      var j=await searchJson(PROXY+"/symsearch?q="+encodeURIComponent(q)+"&limit=80"+(ssProv?"&provider="+encodeURIComponent(ssProv):""));
      if(!current())return;
      if(!j || (!Array.isArray(j.rows) && !(j.failed===true && j.rows==null)))throw new Error("invalid_search_rows");
      ssRemoteState.loading=false;ssRemoteState.checked=j.index_integrity && j.index_integrity.head_check || null;
      ssRemoteState.warehouseUnavailable=!!(j.warehouse_integrity && j.warehouse_integrity.status==="unavailable");
      ssFacets=Array.isArray(j.facets)?j.facets:[];
      var rows=Array.isArray(j.rows)?j.rows.slice():[],sh=j.series_hits && j.series_hits.rows;
      if(Array.isArray(sh))rows=rows.concat(sh);
      rows.forEach(function(row){
        if(!row || typeof row!=="object" || Array.isArray(row))return;
        var mapped=window.JHChartCatalog && window.JHChartCatalog.mapRow?window.JHChartCatalog.mapRow(row):null;
        if(mapped){addRow(mapped.s,mapped.name,mapped.extra,mapped.type);return;}
        addRow(row.id||row.symbol||row.ticker,row.name||row.title||"",(row.provider||"")+" "+(row.kind||""),row.kind||row.type||"");
      });
      if(j.warehouse_more)addRow("DATA:search",typeof j.total==="number" && Number.isSafeInteger(j.total) && j.total>=0?j.total.toLocaleString()+" warehouse hits":"More warehouse hits","filter a provider chip","dataset");
      if(Array.isArray(j.suggest))j.suggest.forEach(function(s){if(typeof s==="string")aliasHits(s).forEach(function(a){addRow(a.s,a.name,"did you mean",a.type);});});
      if(j.failed){
        ssRemoteState.unavailable=true;
        var fj=await searchJson(PROXY+"/fred-search?text="+encodeURIComponent(q));
        if(!current())return;
        if(fj && Array.isArray(fj.series))fj.series.forEach(function(s){if(s && typeof s==="object")addRow("fred:"+(s.id||s.fred_id),s.title||s.id,"FRED fallback","economy");});
      }
    }catch(e){if(!current())return;ssRemoteState.loading=false;ssRemoteState.unavailable=true;}
    repaint();
    try{
      var j2=await searchJson(PROXY+"/tv-search?text="+encodeURIComponent(q));
      if(!current())return;
      if(!j2 || !Array.isArray(j2.symbols))throw new Error("invalid_tv_rows");
      j2.symbols.forEach(function(x){if(x && typeof x==="object")addRow(x.full||x.symbol,x.description||x.name||"",(x.exchange||"")+" "+(x.type||""),String(x.type||"stock").toLowerCase());});
    }catch(e){if(!current())return;ssRemoteState.otherFailures=true;}
    try{
      var j3=await searchJson("/api/yahoo-search?q="+encodeURIComponent(q));
      if(!current())return;
      if(!j3 || !Array.isArray(j3.quotes))throw new Error("invalid_yahoo_rows");
      j3.quotes.forEach(function(x){if(x && x.symbol)addRow(x.symbol,x.shortname||x.longname||x.name||"",(x.exchDisp||x.exchange||"")+" "+(x.typeDisp||x.quoteType||x.type||""),String(x.typeDisp||x.quoteType||x.type||"stock").toLowerCase());});
    }catch(e){if(!current())return;ssRemoteState.otherFailures=true;}
    if(!current())return;
    pinBest(q);ssRows=ssRows.slice(0,80);ssRows.forEach(function(r){if(!r.label)r.label=displayTicker(r.s);});
    syncSsSelection(q);repaint();
  }
  function numish(x){ if(typeof x==="number") return Number.isFinite(x)?x:null; if(x&&typeof x==="object"&&x.raw!=null) return numish(x.raw); if(typeof x!=="string"||!x.trim()) return null; var n=Number(x); return Number.isFinite(n)?n:null; }
  function firstNumber(a,b){var n=numish(a);return n==null?numish(b):n;}
  function fmtBig(n){ if(n==null) return "—"; var a=Math.abs(n); if(a>=1e12) return (n/1e12).toFixed(2)+"T"; if(a>=1e9) return (n/1e9).toFixed(2)+"B"; if(a>=1e6) return (n/1e6).toFixed(2)+"M"; return fmt(n); }
  function renderFin(){
    if(scalarPanel("fin"))return;
    var el=document.getElementById("fin"); if(!el) return;
    var wanted=active;
    function paint(j){
      if(active!==wanted) return;
      var p=j.price||{}, sd=j.summaryDetail||{}, ks=j.defaultKeyStatistics||{}, fd=j.financialData||{};
      var rows=[
        ["Name", p.shortName||p.longName||active],
        ["Exchange", p.exchangeName||"—"],
        ["Mkt cap", fmtBig(firstNumber(p.marketCap,sd.marketCap))],
        ["P/E", fmt(firstNumber(sd.trailingPE,ks.trailingPE))],
        ["Fwd P/E", fmt(firstNumber(sd.forwardPE,ks.forwardPE))],
        ["EPS", fmt(firstNumber(ks.trailingEps,fd.trailingEps))],
        ["Div yld", numish(sd.dividendYield)!=null?(numish(sd.dividendYield)*100).toFixed(2)+"%":"—"],
        ["Beta", fmt(numish(ks.beta))],
        ["52w high", fmt(firstNumber(sd.fiftyTwoWeekHigh,p.fiftyTwoWeekHigh))],
        ["52w low", fmt(firstNumber(sd.fiftyTwoWeekLow,p.fiftyTwoWeekLow))],
        ["Avg vol", fmtBig(numish(sd.averageVolume))],
        ["Target", fmt(numish(fd.targetMeanPrice))],
        ["Margin", numish(fd.profitMargins)!=null?(numish(fd.profitMargins)*100).toFixed(1)+"%":"—"]
      ];
      var inc=((j.incomeStatementHistory||{}).incomeStatementHistory)||[];
      var incHtml=inc.slice(0,4).map(function(y){ return "<div class=cell><span>"+escHtml(String(y.endDate&&y.endDate.fmt||"").slice(0,10))+"</span><span>Rev "+fmtBig(numish(y.totalRevenue))+" · NI "+fmtBig(numish(y.netIncome))+"</span></div>"; }).join("");
      el.innerHTML="<b>KEY STATS · "+escHtml(wanted)+"</b><div class=fin-grid>"+rows.map(function(r){ return "<div class=cell><span>"+escHtml(r[0])+"</span><span>"+escHtml(r[1])+"</span></div>"; }).join("")+"</div>"+(incHtml?"<b style=display:block;margin-top:8px>INCOME STATEMENT</b>"+incHtml:"")+"<div class=cell style=color:var(--mut);font-size:10px>Yahoo fundamentals · delayed · not advice</div>";
    }
    var cached=finCache[active]||finCache[bare(active)];
    if(cached && cached.ok){ paint(cached); return; }
    el.innerHTML="<b>KEY STATS · "+escHtml(active)+"</b><div class=cell>Loading fundamentals…</div>";
    fillFinFromBars(el);
    if(finCache["_f"+active]) return;
    finCache["_f"+active]=1;
    fetch("/api/yahoo-fund?ticker="+encodeURIComponent(bare(active).replace("USDT",""))).then(function(r){ return r.json(); }).then(function(j){
      if(!j||!j.ok) return;
      finCache[wanted]=j;
      if(active!==wanted) return;
      paint(j);
      renderDetail();
    }).catch(function(){});
  }
  function identifiedDetailBars(){
    var e=barEvidence.get(lastBars);
    return e&&e.symbol===active&&e.interval===tf?lastBars:[];
  }
  function detailBarRanges(d,now){
    if(!Array.isArray(d)||!d.length) return null;
    now=now==null?Date.now():now;
    if(typeof now!=="number"||!Number.isFinite(now)) return null;
    var previous=-Infinity;
    for(var i=0;i<d.length;i++){
      var b=d[i];
      if(!b||!Number.isInteger(b.time)||!Number.isFinite(b.time*1000)||b.time*1000>now||Math.abs(b.time*1000)>8640000000000000||b.time<=previous) return null;
      if(![b.open,b.high,b.low,b.close].every(function(x){return typeof x==="number"&&Number.isFinite(x);})||b.low>Math.min(b.open,b.close)||b.high<Math.max(b.open,b.close)||b.low>b.high||!Number.isFinite(b.high-b.low)) return null;
      previous=b.time;
    }
    var last=d[d.length-1],window=d.filter(function(b){return b.time>=last.time-365*86400;});
    var low=Infinity,high=-Infinity;
    window.forEach(function(b){low=Math.min(low,b.low);high=Math.max(high,b.high);});
    if(!Number.isFinite(high-low)) return null;
    return {last:last,previous:d.length>1?d[d.length-2]:null,low:low,high:high,rows:window.length,
      start:new Date(window[0].time*1000).toISOString(),end:new Date(last.time*1000).toISOString()};
  }
  function fillFinFromBars(el){
    var d=identifiedDetailBars(),r=detailBarRanges(d);
    if(!r) return;
    var sample=d.slice(-252),valid=sample.every(function(b){return typeof b.volume==="number"&&Number.isFinite(b.volume)&&b.volume>=0;}),sum=sample.reduce(function(a,b){return a+b.volume;},0);
    var avg=valid&&Number.isFinite(sum)?sum/sample.length:null;
    el.innerHTML="<b>KEY STATS · "+escHtml(active)+"</b>"+
      "<div class=cell><span>Last retained close</span><span>"+fmt(r.last.close)+"</span></div>"+
      "<div class=cell><span>Retained bars dated within trailing 365 days</span><span>"+fmt(r.low)+" – "+fmt(r.high)+"</span></div>"+
      "<div class=cell><span>Reported volume mean · last "+sample.length+" bars</span><span>"+(avg==null?"Unavailable":fmtVol(avg))+"</span></div>"+
      "<div class=cell style=color:var(--mut)>"+escHtml(r.start)+" → "+escHtml(r.end)+" · "+r.rows+" bars · "+escHtml(tf)+". Volume units and adjustment basis unverified; awaiting separate fundamentals.</div>";
  }
  /* 2026-12-13, learnt from TradingView: the latest bar's volume against the 30-bar average, as a bar */
  function volVsAvg(d){
    if(!Array.isArray(d)||d.length<31) return "";
    var last=d[d.length-1], v=Number(last&&last.volume), s=0, k=0, i;
    for(i=d.length-31;i<d.length-1;i++){ var x=Number(d[i].volume); if(Number.isFinite(x)&&x>=0){ s+=x; k++; } }
    if(!Number.isFinite(v)||v<0||k<20||s<=0) return "";
    var avg=s/k, r=v/avg, pct=Math.min(100,(r/2)*100);
    function big(x){ return x>=1e9?(x/1e9).toFixed(2)+"B":x>=1e6?(x/1e6).toFixed(2)+"M":x>=1e3?(x/1e3).toFixed(1)+"K":x.toFixed(0); }
    return "<div class=rg-lab><span>VOLUME "+big(v)+"</span><span>"+r.toFixed(2)+"× · 30-BAR AVG "+big(avg)+"</span></div>"+
      "<div class=rg><i style='width:"+pct.toFixed(1)+"%'></i><b style='left:50%'></b></div>";
  }
  function renderDetail(){
    if(scalarPanel("detail"))return;
    var el=document.getElementById("detail"); if(!el) return;
    el.classList.add("tvcard");
    var wanted=active,range=detailBarRanges(identifiedDetailBars());
    var last=range?range.last:null,prev=range?range.previous:null;
    var px=last?last.close:null;
    var ch=null,chgv=null;
    if(last && prev && prev.close){ ch=(last.close-prev.close)/prev.close; chgv=last.close-prev.close; }
    if(!Number.isFinite(ch)||!Number.isFinite(chgv)){ch=null;chgv=null;}
    var yhi=range?range.high:null,ylo=range?range.low:null;
    var dayHi=last?last.high:null,dayLo=last?last.low:null;
    var dp=dayHi>dayLo&&px!=null? Math.min(100,Math.max(0,((px-dayLo)/(dayHi-dayLo))*100)) : 50;
    var yp=yhi>ylo&&px!=null? Math.min(100,Math.max(0,((px-ylo)/(yhi-ylo))*100)) : 50;
    var fin=finCache[active]||finCache[bare(active)]||{};
    var p=fin.price||{}, name=p.shortName||p.longName||active;
    var ex=(p.exchangeName||classifySym(active).toUpperCase());
    var n1=(news||[]).filter(function(n){
      if(!n||typeof n!=="object") return false;
      var symbols=Array.isArray(n.tickers)?n.tickers:String(n.ticker||n.symbol||"").split(/[\s,;|]+/);
      return symbols.some(function(s){return bare(String(s)).toUpperCase()===bare(active).toUpperCase();});
    })[0];
    var up=ch==null||ch>=0;
    el.innerHTML="<div class=nm>"+escHtml(name)+"</div><div class=ex>"+escHtml(active)+" · "+escHtml(ex)+"</div>"+
      "<div class=px style=color:"+(up?UP:DN)+">"+(px!=null?fmt(px):"—")+" <span style=font-size:13px>"+(ch!=null?((ch>=0?"+":"")+fmt(chgv)+" ("+(ch*100).toFixed(2)+"%)"):"")+"</span></div>"+
      (range&&typeof volVsAvg==="function"?volVsAvg(identifiedDetailBars()):"")+
      (range?"<div class=cell style=font-size:10px>Retained bar timestamp: "+escHtml(range.end.replace('T',' ').replace('.000Z',' UTC'))+"</div>":"")+
      "<div class=rg-lab><span>LATEST BAR RANGE · "+escHtml(tf)+"</span><span>"+(last?fmt(dayLo)+" – "+fmt(dayHi):"Unavailable")+"</span></div>"+
      (last?"<div class=rg><i style='width:"+dp+"%'></i><b style='left:"+dp+"%'></b></div>":"")+
      "<div class=rg-lab><span>RETAINED BARS DATED WITHIN TRAILING 365 DAYS</span><span>"+(range?fmt(ylo)+" – "+fmt(yhi):"Unavailable")+"</span></div>"+
      (range?"<div class=rg><i style='width:"+yp+"%'></i><b style='left:"+yp+"%'></b></div><div class=cell>"+escHtml(range.start)+" → "+escHtml(range.end)+" · "+range.rows+" retained bars. Change compares the previous retained bar; not a session or completeness claim.</div>":"<div class=cell>No matching valid dated chart frame. Earlier ticker values are withheld.</div>")+
      (n1?"<div class=news>"+escHtml(n1.title||"")+"<div style=color:var(--mut);margin-top:4px;font-size:10px>"+escHtml(String(n1.source||""))+" · "+escHtml(String(n1.date||n1.published||"").slice(0,16))+"</div></div>":"")+
      "<div class=jumps>"+
        "<button type=button data-d=fin>Financials</button>"+
        "<button type=button data-d=over>Overview</button>"+
        "<button type=button data-d=tech>Technicals</button>"+
        "<button type=button data-d=season>Seasonals</button>"+
        "<button type=button data-d=news>News</button>"+
        "<button type=button data-d=corr>Correlation</button>"+
      "</div>";
    el.querySelectorAll("[data-d]").forEach(function(b){ b.onclick=function(){ showInfo(b.dataset.d); }; });
    if(!finCache[active] && !finCache["_p"+active]){
      finCache["_p"+active]=1;
      fetch("/api/yahoo-fund?ticker="+encodeURIComponent(bare(active).replace("USDT",""))).then(function(r){ return r.json(); }).then(function(j){
        if(j&&j.ok){ finCache[wanted]=j; if(active===wanted) renderDetail(); }
      }).catch(function(){});
    }
  }

  function currentSyms(){
    var L=lists.find(function(x){return x.id===listId;})||lists[0]||{symbols:ISHARES};
    var arr=(L.symbols||[]).filter(function(s){ var b=bare(s).toUpperCase(); if(letter&&b.indexOf(letter)!==0) return false; if(filter&&b.indexOf(filter.toUpperCase())<0) return false; return true; });
    arr.sort(function(a,b){
      var qa=quotes[a]||quotes[bare(a)]||{}, qb=quotes[b]||quotes[bare(b)]||{};
      var va=sortCol==="last"?qa.last: sortCol==="chg"?qa.chg: sortCol==="chgv"?qa.chgv: String(a);
      var vb=sortCol==="last"?qb.last: sortCol==="chg"?qb.chg: sortCol==="chgv"?qb.chgv: String(b);
      if(va==null) va=0; if(vb==null) vb=0;
      return va>vb?sortDir: va<vb?-sortDir:0;
    });
    return arr.slice(0,120);
  }
  async function lastPx(sym){
    if(observationId(sym))return null;
    try{
      var d=await klines(sym,"1d",true); if(d.length<2) return null;
      var hit=barCache[resolveSym(sym).ticker+"|1d"];
      if(hit && hit.src==="synth") return null;
      var last=d[d.length-1], prev=d[d.length-2]||last;
      return {last:last.close, chg:prev.close?(last.close-prev.close)/prev.close:0, chgv:last.close-prev.close, spark:d.slice(-20)};
    }catch(e){ return null; }
  }
  function sparkSvg(spark, up){
    if(!spark||spark.length<2) return "";
    var mn=1e99,mx=-1e99,i; for(i=0;i<spark.length;i++){ if(spark[i].close<mn)mn=spark[i].close; if(spark[i].close>mx)mx=spark[i].close; }
    var p=spark.map(function(b,i){ var x=i/(spark.length-1)*40; var y=16-((b.close-mn)/(mx-mn||1))*16; return (i?"L":"M")+x.toFixed(1)+" "+y.toFixed(1); }).join(" ");
    return "<svg class=spark viewBox='0 0 40 16'><path d='"+p+"' fill='none' stroke='"+(up?UP:DN)+"' stroke-width='1.2'/></svg>";
  }
  function renderLetters(){
    document.getElementById("letters").innerHTML="ABCDEFGHIJKLMNOPQRSTUVWXYZ".split("").map(function(L){ return "<button class='"+(letter===L?"on":"")+"' data-l='"+L+"'>"+L+"</button>"; }).join("");
    document.querySelectorAll("#letters [data-l]").forEach(function(b){ b.onclick=function(){ letter=letter===b.dataset.l?"":b.dataset.l; renderLetters(); renderList(); }; });
  }
  function flagDot(s){ var c=flags[s]||flags[bare(s)]; return "<i class=flag style=background:"+(c||"var(--line)")+"></i>"; }
  function paintListDrop(q){
    var box=document.getElementById("listres"); if(!box) return;
    q=(q||"").toLowerCase();
    var rows=lists.filter(function(l){ return !q || String(l.name||"").toLowerCase().indexOf(q)>=0 || String(l.id||"").toLowerCase().indexOf(q)>=0; });
    box.innerHTML=rows.map(function(l){
      var n=l.n||(l.symbols||[]).length;
      return "<button type=button class='ld-row"+(l.id===listId?" on":"")+"' data-id='"+String(l.id).replace(/"/g,"")+"'><b>"+String(l.name||l.id).replace(/</g,"<")+"</b><span>"+n+"</span></button>";
    }).join("")||"<div style='padding:12px;color:#787b86'>No lists match</div>";
    box.querySelectorAll("[data-id]").forEach(function(b){
      b.onclick=function(){
        listId=b.getAttribute("data-id");
        var d=document.getElementById("listdrop"); if(d) d.className="";
        renderList();
      };
    });
  }
  function toggleListDrop(){
    var d=document.getElementById("listdrop"); if(!d) return;
    var on=d.classList.contains("on");
    if(on){ d.className=""; return; }
    d.className="on";
    var btn=document.getElementById("listbtn");
    if(btn){
      var r=btn.getBoundingClientRect();
      d.style.left=Math.max(8, Math.min(r.left, window.innerWidth-360))+"px";
      d.style.top=(r.bottom+4)+"px";
      d.style.width=Math.max(280, r.width)+"px";
    }
    var q=document.getElementById("listq");
    if(q){ q.value=""; q.focus(); }
    paintListDrop("");
  }
  function bindListDrop(){
    var q=document.getElementById("listq");
    if(q && !q.dataset.bound){
      q.oninput=function(){ paintListDrop(q.value); };
      q.onkeydown=function(e){ if(e.key==="Escape"){ var d=document.getElementById("listdrop"); if(d) d.className=""; } };
      q.dataset.bound="1";
    }
    if(!window.__jhListDropDoc){
      window.__jhListDropDoc=1;
      document.addEventListener("click", function(e){
        var d=document.getElementById("listdrop");
        if(!d || !d.classList.contains("on")) return;
        if(d.contains(e.target) || (e.target.closest && e.target.closest("#listbtn"))) return;
        d.className="";
      });
    }
  }
  function bindChartInput(){
    var q=document.getElementById("q");
    if(q&&!q.dataset.bound){
      q.oninput=function(){ filter=q.value; renderHits(); renderList(); };
      q.onkeydown=function(e){ if(e.key==="Enter"&&q.value.trim()){
        if (/^(COT[23]?|cftc):/i.test(q.value.trim())) {
          var cot = window.JHChartCFTC && window.JHChartCFTC.resolve(q.value.trim());
          if (cot) { if(TABS.indexOf(cot.id)<0) TABS.push(cot.id); active=cot.id; q.value=""; filter=""; loadDraw(); renderTabs(); renderList(); load(); }
          else document.getElementById("st").textContent="CFTC definition unavailable; select a reviewed report, contract and field";
          return;
        }
        var s=q.value.trim().toUpperCase(); if(TABS.indexOf(s)<0) TABS.push(s); active=s; q.value=""; filter=""; loadDraw(); renderTabs(); renderList(); load(); } };
      q.dataset.bound="1";
    }
  }
  function renderList(){
    var sel=document.getElementById("list");
    var cur=lists.find(function(x){return x.id===listId;})||lists[0]||{id:"",name:"Watchlist",symbols:[],n:0};
    if(sel){
      if(!sel.dataset.bound){ sel.onchange=function(){ listId=sel.value; renderList(); }; sel.dataset.bound="1"; }
      sel.innerHTML=lists.map(function(l){ return "<option value='"+escHtml(l.id)+"'"+(l.id===listId?" selected":"")+">"+escHtml(l.name)+" ("+escHtml(l.n||(l.symbols||[]).length)+")</option>"; }).join("");
    }
    var btn=document.getElementById("listbtn");
    if(btn){
      var n=cur.n||(cur.symbols||[]).length;
      btn.innerHTML="<span>"+escHtml(cur.name||"Watchlist")+"</span><span class=n>("+escHtml(n)+")</span> ▾";
      if(!btn.dataset.bound){
        btn.onclick=function(e){ e.stopPropagation(); toggleListDrop(); };
        btn.dataset.bound="1";
      }
    }
    var nl=document.getElementById("nlists"); if(nl) nl.textContent=lists.length+" lists";
    bindListDrop();
    var box=document.getElementById("wlist");
    var syms=currentSyms();
    box.innerHTML=syms.map(function(s){
      var q=quotes[s]||quotes[bare(s)]; var up=!q||q.chg>=0;
      var onCmp=compare.indexOf(bare(s))>=0;
      var acc=flags[s]||flags[bare(s)]||(up?UP:DN);
      return "<button class='wrow "+(bare(s)===active||s===active?"on":"")+"' data-s='"+escHtml(s)+"'><i class=wacc style='background:"+escHtml(acc)+"'></i><span class=wsym>"+escHtml(bare(s))+"</span><span>"+(q?fmt(q.last):"—")+"</span><span class="+(up?"up":"dn")+">"+(q?(q.chgv>=0?"+":"")+fmt(q.chgv):"—")+"</span><span class="+(up?"up":"dn")+">"+(q?(q.chg>=0?"+":"")+(q.chg*100).toFixed(2)+"%":"—")+"</span><i class='w-cmp"+(onCmp?" on":"")+"' data-cmp='"+escHtml(bare(s))+"' title='Compare on chart'>⚖</i></button>";
    }).join("")||"<div style='padding:12px;color:var(--mut)'>No symbols in this filter</div>";
    box.querySelectorAll("[data-s]").forEach(function(b){
      b.onclick=function(){ var s=b.dataset.s; if(TABS.indexOf(bare(s))<0) TABS.push(bare(s)); active=bare(s); loadDraw(); renderTabs(); load(); };
      b.oncontextmenu=function(e){ e.preventDefault(); openCtx(e.clientX,e.clientY,b.dataset.s); };
    });
    box.querySelectorAll("[data-cmp]").forEach(function(b){
      b.onclick=function(e){
        e.stopPropagation();
        var s=b.getAttribute("data-cmp");
        if(compare.indexOf(s)>=0) compare=compare.filter(function(x){ return x!==s; });
        else compare.push(s);
        if(lastBars.length) paint(lastBars);
        renderList();
      };
    });
    bindChartInput();
    var paste=document.getElementById("paste");
    if(paste&&!paste.dataset.bound){
      paste.onkeydown=async function(e){
        if(e.key!=="Enter") return;
        var revision=watchlistVersion, submitted=paste.value;
        var syms2=String(paste.value||"").split(/[\s,;]+/).map(function(t){ return t.replace(/^["']|["']$/g,"").trim().toUpperCase(); }).filter(function(t){ return t&&/[A-Z]/.test(t); });
        if(!syms2.length) return;
        var custom=loadJSON(CUSTOM_KEY,[]); var name="Paste "+new Date().toISOString().slice(0,16);
        var hit={id:watchlistId(),name:name,symbols:syms2,n:syms2.length,custom:1}; if(!Array.isArray(custom)){toast("Saved watchlist unavailable; original retained");return;} custom.push(hit); if(!await saveWatchlist(CUSTOM_KEY,custom,revision))return;
        listId=hit.id; if(paste.value===submitted)paste.value=""; renderList(); toast("List saved · warehouse lists kept");
      };
      paste.dataset.bound="1";
    }
    document.querySelectorAll("#cols [data-s]").forEach(function(c){ c.onclick=function(){ if(sortCol===c.dataset.s) sortDir*=-1; else { sortCol=c.dataset.s; sortDir=1; } renderList(); }; });
    if(!window.__jhTvWatch&&!window.__jhTvWatch2)syms.slice(0,24).forEach(function(s){ if(quotes[s]||quotes[bare(s)]) return; lastPx(s).then(function(px){ if(!px) return; quotes[s]=px; quotes[bare(s)]=px; renderList(); renderTabs(); }); });
  }
  function renderHits(){
    var needle=(document.getElementById("q").value||"").trim().toLowerCase(), box=document.getElementById("hits");
    if(needle.length<2){ box.innerHTML=""; return; }
    var out=[]; for(var i=0;i<lists.length&&out.length<40;i++){ (lists[i].symbols||[]).forEach(function(s){ if(out.length>=40) return; if(String(s).toLowerCase().indexOf(needle)>=0) out.push({s:s,list:lists[i].name}); }); }
    box.innerHTML=out.map(function(h){ return "<button class=hit data-s='"+escHtml(h.s)+"'><span>"+escHtml(h.s)+"</span><span>"+escHtml(h.list)+"</span></button>"; }).join("");
    box.querySelectorAll("[data-s]").forEach(function(b){ b.onclick=function(){ var s=b.dataset.s; if(TABS.indexOf(bare(s))<0) TABS.push(bare(s)); active=bare(s); document.getElementById("q").value=""; filter=""; loadDraw(); renderTabs(); renderHits(); renderList(); load(); }; });
  }
  window.jhWatchlistActive=function(){return active;};
  window.jhWatchlistResolve=function(s){
    var n=normQ(s), economic=classifySym(s)==="macro" || SEARCH_ALIASES.some(function(a){return a.type==="economy" && a.q.indexOf(n)>=0;});
    if(economic)return {engine:"unqualified-economic",raw:s};
    return resolveSym(s);
  };
  window.jhWatchlistNativeList=function(id){return lists.find(function(l){return String(l.id)===String(id);})||null;};
  window.jhWatchlistContext=function(x,y,s){openCtx(x,y,s);};
  async function loadLists(){
    if(window.jhWatchlistStore)await window.jhWatchlistStore.ready;
    var local=[{id:"ishares",name:"iShares ETFs — BlackRock",symbols:ISHARES,n:ISHARES.length},{id:"tabs",name:"Open tabs",symbols:TABS,n:TABS.length}];
    var custom=loadJSON(CUSTOM_KEY,[]); if(!Array.isArray(custom)) custom=[];
    favs=loadJSON(FAV_KEY,[]); if(!Array.isArray(favs)) favs=[];
    var copied=[];
    var urls=warehouse("/data/tv-watchlists.json");
    for(var i=0;i<urls.length && !copied.length;i++){
      try{ var j=await fetchJson(urls[i]); var arr=Array.isArray(j)?j:(j.lists||[]); copied=arr.filter(function(l){return l&&l.name&&Array.isArray(l.symbols);}).map(function(l){ return {id:String(l.id||l.name),name:l.name,symbols:l.symbols,n:l.n||l.symbols.length}; }); }catch(e){}
    }
    watchlistCatalogLists=local.concat(copied);
    // Read members and their revision together after every network await.
    if(window.jhWatchlistStore){refreshWatchlistModel();return;}
    flags=loadJSON(FLAG_KEY,{});
    var listIds=new Set();
    lists=custom.concat(local,copied).filter(function(l){if(listIds.has(l.id))return false;listIds.add(l.id);return true;});
    if(favs.length) lists=[{id:"favorites",name:"Favorites",symbols:favs.slice(),n:favs.length,custom:1}].concat(lists.filter(function(l){ return l.id!=="favorites"; }));
  }
  async function loadIntel(){
    var urls=warehouse("/data/jh-internals.json");
    for(var i=0;i<urls.length;i++){
      try{ var j=await fetchJson(urls[i]); var f=j.fields||j;
        document.getElementById("intel").innerHTML="<b>INTERNALS · warehouse</b>"+[["2s10s",f.twos_tens!=null?f.twos_tens+"%":"—"],["LIQ $B",f.liq_proxy_bn!=null?f.liq_proxy_bn:"—"],["NFCI",f.nfci!=null?f.nfci:"—"],["A-D",f.ad_breadth!=null?Number(f.ad_breadth).toFixed(3)+(f.n_up!=null?" ("+f.n_up+"/"+f.n_down+")":""):"—"],["%>50d",f.pct_above_50!=null?(Number(f.pct_above_50)<=1?(f.pct_above_50*100).toFixed(1):Number(f.pct_above_50).toFixed(1))+"%":"—"],["%>200d",f.pct_above_200!=null?(Number(f.pct_above_200)<=1?(f.pct_above_200*100).toFixed(1):Number(f.pct_above_200).toFixed(1))+"%":"—"],["NH-NL",f.nh_nl!=null?f.nh_nl+" ("+(f.n_new_high||"—")+"H / "+(f.n_new_low||"—")+"L)":"—"]].map(function(x){return "<div class=cell><span>"+x[0]+"</span><span>"+x[1]+"</span></div>";}).join("");
        return;
      }catch(e){}
    }
  }
  async function loadNews(){
    var urls=warehouse("/data/finviz-news.json");
    for(var i=0;i<urls.length;i++){
      try{ var j=await fetchJson(urls[i]); news=j.news||j.items||(Array.isArray(j)?j:[]); renderNews(); return; }catch(e){}
    }
  }
  function renderNews(){
    var t=active.replace("USDT","");
    var rows=news.filter(function(n){ return !t || String(n.ticker||"").indexOf(t)>=0 || String(n.title||"").toUpperCase().indexOf(t)>=0; }).slice(0,30);
    if(!rows.length) rows=news.slice(0,20);
    document.getElementById("news").innerHTML="<b>NEWS</b>"+(rows.length?rows.map(function(n){
      var href=safeHref(n.url||n.link);
      var body=escHtml(n.title||"")+"<span>"+escHtml(n.source||"")+" · "+escHtml(String(n.date||n.published||"").slice(0,16))+" · "+escHtml(n.ticker||"")+"</span>";
      return href?"<a class=nitem href='"+escHtml(href)+"' target=_blank rel=noopener>"+body+"</a>":"<div class=nitem>"+body+"</div>";
    }).join(""):"<div class=cell>No headlines cached</div>");
  }
  function lastOsc(arr){ return arr.length?arr[arr.length-1].value:null; }
  function gauge(label, v, lo, hi){
    var n=v==null?50: Math.min(100, Math.max(0, (v-lo)/(hi-lo||1)*100));
    var tag = n>=66?"buy": n<=33?"sell":"neut";
    var word = tag==="buy"?"Buy": tag==="sell"?"Sell":"Neutral";
    return "<div class=gauge><span>"+label+"</span><div class=bar><i style=left:"+n+"%></i></div><span class="+tag+">"+word+(v==null?"":" "+(typeof v==="number"?v.toFixed(1):v))+"</span></div>";
  }
  function renderTech(d){
    if(window.JHStockDeskController){window.JHStockDeskController.refresh();return;}
    if(scalarPanel("tech"))return;
    if(!d||d.length<30){ document.getElementById("tech").innerHTML="<b>TECHNICALS</b><div class=cell>Need more bars</div>"; return; }
    var r=lastOsc(rsi(d,14)), st=lastOsc(stoch(d,14,3,3)), m=macd(d), mh=m.length?m[m.length-1].hist:null;
    var s20=lastOsc(sma(d,20)), s50=lastOsc(sma(d,50)), s200=lastOsc(sma(d,200)), px=d[d.length-1].close;
    var ma = s20&&s50&&s200 ? (px>s20&&s20>s50&&s50>s200?90: px<s20&&s20<s50&&s50<s200?10:50) : 50;
    var votes=[r!=null?(r>=55?1:r<=45?-1:0):0, st!=null?(st>=60?1:st<=40?-1:0):0, mh!=null?(mh>=0?1:-1):0, ma>=70?1:ma<=30?-1:0];
    var sum=votes.reduce(function(a,b){return a+b;},0);
    var overall=sum>=2?"buy":sum<=-2?"sell":"neut";
    document.getElementById("tech").innerHTML="<b>TECHNICALS</b><div class=cell><span>Summary</span><span class="+overall+">"+(overall==="buy"?"Buy":overall==="sell"?"Sell":"Neutral")+"</span></div>"+
      gauge("RSI 14", r, 0, 100)+gauge("Stoch", st, 0, 100)+gauge("MACD hist", mh, -Math.abs(mh||1)*2, Math.abs(mh||1)*2)+gauge("MA stack", ma, 0, 100)+
      "<div class=cell style=color:var(--mut);font-size:10px>Local oscillators · not broker advice</div>";
  }
  function renderCal(){
    var rows=news.slice(0,24);
    document.getElementById("cal").innerHTML="<b>CALENDAR · news tape</b>"+(rows.length?rows.map(function(n){ return "<div class=nitem>"+escHtml(String(n.date||n.published||"").slice(0,16))+" · "+escHtml(n.ticker||"")+"<span>"+escHtml(n.title||"")+"</span></div>"; }).join(""):"<div class=cell>No dated events in warehouse news</div>");
  }
  function renderNotes(){
    var el=document.getElementById("notes"); if(!el) return;
    var mine=noteObj(active);
    var all=Object.keys(notes).filter(function(s){ return noteObj(s).text; }).sort();
    el.innerHTML="<b>NOTES · "+escHtml(active)+"</b>"+
      "<textarea id=noteb style='width:100%;min-height:110px;border:1px solid var(--line);padding:8px;margin-top:6px;font-family:IBM Plex Sans,sans-serif' placeholder='Write like TV text notes — saved on this device'>"+escHtml(mine.text)+"</textarea>"+
      "<div style='display:flex;justify-content:space-between;align-items:center;margin-top:6px'><span style=color:var(--mut);font-size:10px>"+escHtml(mine.at||"unsaved")+"</span><span><button id=notedel>Clear</button> <button id=notesave>Save</button></span></div>"+
      "<b style=display:block;margin-top:12px>ALL NOTES · "+all.length+"</b>"+
      "<input id=noteq placeholder='Search notes' style='width:100%;border:1px solid var(--line);padding:6px;margin:6px 0'>"+
      "<div id=noteall></div>";
    function paintAll(q){
      q=(q||"").toLowerCase();
      var rows=all.filter(function(s){ var t=noteObj(s); return !q || s.toLowerCase().indexOf(q)>=0 || t.text.toLowerCase().indexOf(q)>=0; });
      document.getElementById("noteall").innerHTML=rows.map(function(s){ var t=noteObj(s); return "<button class=note-card data-s='"+escHtml(s)+"'><b>"+escHtml(s)+"</b><span>"+escHtml(t.text.slice(0,90))+"</span><span>"+escHtml(t.at||"")+"</span></button>"; }).join("")||"<div class=cell>No notes yet — save one above</div>";
      document.querySelectorAll("#noteall [data-s]").forEach(function(b){ b.onclick=function(){ goSymbol(b.dataset.s,"notes"); }; });
    }
    paintAll("");
    document.getElementById("noteq").oninput=function(){ paintAll(this.value); };
    document.getElementById("notesave").onclick=function(){
      var t=document.getElementById("noteb").value;
      notes[active]={text:t, at:new Date().toISOString().slice(0,16).replace("T"," ")};
      if(!t) delete notes[active];
      saveJSON(NOTE_KEY, notes); toast(t?"Note saved · "+active:"Note cleared"); renderNotes(); renderDetail();
    };
    document.getElementById("notedel").onclick=function(){ delete notes[active]; saveJSON(NOTE_KEY, notes); renderNotes(); };
  }
  function renderHeat(){
    var el=document.getElementById("heat"); if(!el) return;
    var L=lists.find(function(x){return x.id===listId;})||{symbols:[],name:""};
    var syms=(L.symbols||[]).slice(0,96);
    el.innerHTML="<b>HEATMAP · "+(L.name||"")+"</b><div class=heatgrid>"+syms.map(function(s){
      var q=quotes[s]||quotes[bare(s)]; var ch=q?q.chg*100:0;
      var a=q?Math.min(0.88,0.18+Math.abs(ch)/6):0.12;
      var bg=!q?"var(--chip)": ch>=0? "rgba(8,153,129,"+a+")" : "rgba(242,54,69,"+a+")";
      var col=!q?"var(--mut)":"#fff";
      return "<button class=hcell data-s='"+escHtml(s)+"' style='background:"+bg+";color:"+col+"'>"+escHtml(bare(s))+"<span>"+(q?(ch>=0?"+":"")+ch.toFixed(1)+"%":"—")+"</span></button>";
    }).join("")+"</div>";
    el.querySelectorAll("[data-s]").forEach(function(b){
      b.onclick=function(){ var s=b.dataset.s; if(TABS.indexOf(bare(s))<0) TABS.push(bare(s)); active=bare(s); loadDraw(); renderTabs(); load(); };
    });
    syms.slice(0,48).forEach(function(s){ if(quotes[s]||quotes[bare(s)]) return; lastPx(s).then(function(px){ if(!px) return; quotes[s]=px; quotes[bare(s)]=px; if(wtab==="heat") renderHeat(); }); });
  }
  async function toggleFav(s){
    if(typeof s!=="string" || !s.trim())return;
    s=s.trim();
    var revision=watchlistVersion, on=favs.indexOf(s)>=0;
    var next=on?favs.filter(function(x){return x!==s;}):favs.concat([s]);
    if(!await saveWatchlist(FAV_KEY,next,revision))return;
    renderList();
    toast(favs.indexOf(s)>=0?"Starred "+s:"Unstarred "+s);
  }

  /* Top / Bottom / Trend reversal (2026-12-16): marks from jh-chart-turns.js and the three menus beside Indicators */
  function turnNames(T){ if(T&&typeof T.nameOf==="function") INDS.forEach(function(i){ if(i.k==="turn") i.n=T.nameOf(i.id); }); }
  function turnMarks(display){
    var T=window.JHTurns; if(!T||typeof T.marks!=="function") return [];
    turnNames(T);
    var ids=INDS.filter(function(i){ return i.k==="turn"&&i.on&&!i.hide; }).map(function(i){ return i.id; });
    if(!ids.length) return [];
    try{ return T.marks({bars:display, sym:active, tf:tf, ids:ids, repaint:function(){ if(lastBars.length) paint(lastBars); }})||[]; }catch(e){ return []; }
  }
  var TURN_ALSO={
    top:["rsidiv","distrib","wyckoff","tdseq","tdcombo","pats","erev","rsline","velo"],
    bottom:["wvf","accum","wyckoff","tdseq","tdcombo","rsidiv","pats","erev","voldd"],
    rev:["choch","struct","st","sar","gdx","htfma","erevs","copp","tdst"]
  };
  function openTurnMenu(btn, side){
    ensureChartUi();
    var T=window.JHTurns, mine=T&&typeof T.menuItems==="function"?T.menuItems(side):[];
    turnNames(T);
    var title={top:"TOP",bottom:"BOTTOM",rev:"TREND REVERSAL"}[side]||"";
    function q(x){ return String(x==null?"":x).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/'/g,"&#39;"); }
    function row(id, label, note){
      var it=findStudy(id); if(!it) return "";
      var on=!!it.on;
      return "<div class='irow"+(on?" on":"")+"'><button type=button class=nm data-tog='"+id+"' title='"+q(note||"")+"'>"+(on?"✓  ":"")+q(label||it.n)+"</button>"+(note?"<button type=button class=gr data-why='"+id+"' title='How it was tested'>?</button>":"")+"</div>";
    }
    var named=OSC.concat(INDS).filter(function(o){ return /^RS Line\b/.test(o.n||""); }).map(function(o){ return o.id; });
    var also=(side==="top"?named:[]).concat(TURN_ALSO[side]||[]);
    /* data-jh-findbar keeps jh-chart-find.js from turning this short list into the full indicator search (and from moving focus) */
    var html="<div data-jh-findbar=1 data-turnmenu='"+side+"' style='display:none'></div><div class=lab>"+title+" · "+(side==="rev"?"TESTED ON THE S&amp;P 500 SINCE 1996 AND BITCOIN SINCE 2014":"TESTED ON THE S&amp;P 500 SINCE 1996")+"</div>"+
      mine.map(function(x){ return row(x.id, x.label, x.note); }).join("")+
      (mine.length?"<button type=button data-turnall>Turn all "+mine.length+" on</button><button type=button data-turnoff>Turn them off</button>":"<div class=lab>Loading the tested record…</div>")+
      "<div class=lab>ALSO ON THE CHART (NOT TESTED HERE)</div>"+
      also.map(function(id){ return row(id); }).join("")+
      "<div class=lab style='white-space:normal;text-transform:none;letter-spacing:0;line-height:1.35'>% right = share of signals that came within the window around a real "+(side==="rev"?"trend change":side)+"; chance = the same for a signal on any day. Tap ? for the full record.</div>";
    openMenu(btn, html);
    var m=document.getElementById("menu");
    if(m){ m.style.minWidth="300px"; m.style.maxWidth="380px"; m.setAttribute("data-turn", side); }
    function again(){ openTurnMenu(btn, side); }
    function done(){ saveLay(); if(lastBars.length) paint(lastBars); again(); }
    document.querySelectorAll("#menu [data-tog]").forEach(function(b){
      b.onclick=function(e){ e.preventDefault(); e.stopPropagation(); var it=findStudy(b.getAttribute("data-tog")); if(!it) return; it.on=!it.on;
        if(it.on && OSC.indexOf(it)>=0 && OSC.filter(function(o){ return o.on; }).length>6) toast("6 panes max — "+it.n+" is armed and waits");
        done(); };
    });
    document.querySelectorAll("#menu [data-why]").forEach(function(b){
      b.onclick=function(e){ e.preventDefault(); e.stopPropagation(); var x=mine.filter(function(y){ return y.id===b.getAttribute("data-why"); })[0]; if(x) toast(x.note.split("\n").slice(0,3).join(" · ")); };
    });
    var all=document.querySelector("#menu [data-turnall]"), off=document.querySelector("#menu [data-turnoff]");
    if(all) all.onclick=function(e){ e.preventDefault(); e.stopPropagation(); mine.forEach(function(x){ var it=findStudy(x.id); if(it) it.on=1; }); toast(title+": "+mine.length+" tested indicators on"); done(); };
    if(off) off.onclick=function(e){ e.preventDefault(); e.stopPropagation(); mine.forEach(function(x){ var it=findStudy(x.id); if(it) it.on=0; }); done(); };
  }
  function findStudy(id){
    return INDS.find(function(i){ return i.id===id; }) || OSC.find(function(o){ return o.id===id; });
  }
  function openIndMenu(btn){
    ensureChartUi();
    function favIds(){
      if(window.jhIndFavList) return window.jhIndFavList();
      try{ var x=JSON.parse(localStorage.getItem("jh-chart-ind-favs")||"null"); if(Array.isArray(x)) return x; }catch(e){}
      return [];
    }
    function favOn(id){
      if(window.jhIndFavHas) return !!window.jhIndFavHas(id);
      return favIds().indexOf(id)>=0;
    }
    function row(id, label){
      var it=findStudy(id);
      var on=!!(it&&it.on);
      var star=favOn(id);
      return "<div class='irow"+(on?" on":"")+"'><button type=button class=nm data-tog='"+id+"'>"+(on?"✓  ":"")+(label||(it&&it.n)||id)+"</button><button type=button class='fv"+(star?" on":"")+"' data-fav='"+id+"' title='Favorite'>★</button><button type=button class=gr data-gear='"+id+"' title='Inputs and colors'>⚙</button></div>";
    }
    var favHtml="", seen={}, favsNow=favIds().slice(-6), fi, fid;
    for(fi=0;fi<favsNow.length;fi++){
      fid=favsNow[fi];
      if(seen[fid]||!findStudy(fid)) continue;
      seen[fid]=1;
      favHtml+=row(fid);
    }
    var html=(favHtml?"<div class=lab>FAVORITES</div>"+favHtml:"")+
      "<div class=lab>CORE SIX</div>"+
      row("xrun","Run (distance from base)")+
      row("xvol","Volatility")+
      row("xchop","Choppiness")+
      row("xspr","Spread (with and without wicks)")+
      row("xpve","Price vs effort")+
      row("xtrend","Trend (up, down, sideways)")+
      row("xbeta","Beta vs leaders (high beta running, leaders sideways)")+
      row("xyoy","YoY turn forecast (where the year change is heading)")+
      "<button type=button data-six-all style='margin:2px 0 6px'>Show all six</button>"+
      "<div class=lab>S&amp;P 500</div><button type=button data-spx-box>S&amp;P 500 ▾ direction, profits, big money, economy, credit, risk</button>"+
      "<div class=lab>TREND REVERSAL (TESTED SINCE 1996)</div>"+
      row("xcrsi","Connors RSI: short-term washouts (tested edge)")+
      row("xwt","WaveTrend (reference, no edge)")+
      row("xstc","Schaff Trend Cycle (reference, no edge)")+
      row("xspk","Special K, Pring (reference, no edge)")+
      row("xelder","Elder Impulse (reference, no edge)")+
      row("xqqe","QQE (reference, no edge)")+
      row("xlag","Laguerre RSI (reference, no edge)")+
      "<div class=lab>MARKET BREADTH (S&amp;P 500 MEMBERS SINCE 1998)</div>"+
      row("xbmco","McClellan oscillator: back up through -80 (tested edge, bottoms)")+
      row("xbp200","% above 200-day: back above 15% (tested edge, bottoms)")+
      row("xbp50","% above 50-day (reference)")+
      row("xbnhl","New highs minus new lows, High-Low index (reference)")+
      row("xbadl","Advance-decline line and summation index")+
      row("xbtrin","Arms index, TRIN 10-day (reference)")+
      row("xbzbt","Zweig breadth thrust gauge (reference)")+
      "<div class=lab>QUANT (HEDGE FUND TOOLS)</div>"+
      row("xmom","12-1 momentum (trend funds' signal)")+
      row("xmomy","12-1 momentum, change on a year")+
      row("xvoly","Volume, change on a year")+
      row("xspry","Price spread (and its change on a year)")+
      row("xvt","Vol target size (how much to hold)")+
      row("xgarch","GARCH volatility forecast")+
      row("xreg","Market regime: calm, stressed, crisis")+
      row("xhurst","Hurst exponent (trending or snapping back)")+
      row("xcarry","Carry (rate gap, curve, carry basket)")+
      row("kalm","Kalman trend line (on price)")+
      row("xcvar","CVaR: average loss on the worst 5% of days")+
      row("xvrp","Volatility risk premium (VIX vs GARCH)")+
      row("xcorr","Correlation & crash link with the S&P 500")+
      row("xcusum","Trend breaks (CUSUM)")+
      row("xcred","Credit spread trend (CCC & lower high yield)")+
      row("xpain","Drawdown & Ulcer (Martin, Sortino, Calmar)")+
      row("xfrag","Fragility: absorption ratio and turbulence")+
      row("xpick","Picking models: value + momentum + quality, defensive")+
      row("xcal","Calendar: turn of month, pre-holiday, FOMC days")+
      row("xvts","VIX term structure: VIX over the 3-month VIX")+
      row("xskew","SKEW: priced crash risk")+
      row("xrai","Risk appetite: risk-on / risk-off index")+
      row("xval","CAPE valuation and 10-year forecast")+
      row("xliq","Fed net liquidity")+
      row("xscore","Combined score: one buy, hold or sell read")+
      row("xeps","S&P 500 earnings: growing vs falling companies")+
      row("xdxy","Dollar index (DXY) vs S&P 500 earnings growth")+
      row("xrgm","Market regime verdict: risk on or off, inflation, growth")+
      "<div class=lab>INDICATORS</div>"+
      row("bb","Bollinger Bands")+
      row("pspread","Price Spread")+
      row("relvol","Relative Volatility")+
      row("macd","MACD")+
      row("rsi","RSI")+
      row("fibauto","Fibonacci Retracement")+
      "<div class=lab>PRO CHART TOOLS</div>"+
      row("xrng","Expected range (volatility cone)")+
      row("anrt","Analyst price target")+
      "<div class=lab style='white-space:normal;text-transform:none;letter-spacing:0;line-height:1.35'>Drawing tools: Regression trend (Channels) and Fixed range volume profile (Measure) on the left bar.</div>"+
      "<div class=lab>MOVING AVERAGES</div>"+
      row("sma9","SMA 9")+row("sma20","SMA 20")+row("sma50","SMA 50")+row("sma100","SMA 100")+row("sma200","SMA 200")+
      row("ema9","EMA 9")+row("ema21","EMA 21")+row("ema50","EMA 50")+row("ema200","EMA 200")+
      row("wma20","WMA 20")+row("hull20","Hull MA")+row("vwma20","VWMA 20")+
      row("dema20","DEMA 20")+row("tema20","TEMA 20")+row("wilder","Wilder MA")+
      row("kama","Kaufman AMA")+row("htfma","Weekly SMA 10/40")+row("ribbon","EMA Ribbon")+
      "<div class=lab>LEVELS</div>"+
      row("sr","Support & Resistance")+
      row("resarea","Resistance area")+
      row("suparea","Support area")+
      row("sweep","Liquidity Sweep")+
      row("oblock","Order Blocks")+
      row("hvn","HVN / LVN")+
      "<div class=lab>EDGE</div>"+
      row("svwaps","Swing VWAP")+
      row("pvwap","Period VWAP")+
      row("keylv","Session levels")+
      row("fvg","Fair Value Gaps")+
      row("struct","Market Structure")+
      row("or15","Opening Range")+
      row("cvd","CVD (est.)")+
      row("piv","Pivots")+
      row("vwap","VWAP")+
      "<div class=lab>TREND</div>"+
      row("ich","Ichimoku")+
      row("st","Supertrend")+
      row("adx","ADX")+
      row("atr","ATR")+
      "<div class=lab>VOLUME</div>"+
      row("voldd","Relative Volume")+
      row("rvol","RVOL")+
      "<div class=lab>TREND REVERSAL</div>"+
      row("erev","Early reversal radar")+
      row("erevs","Reversal score")+
      row("tdseq","TD Sequential 9 / 13")+
      row("choch","Change of character")+
      row("wvf","Williams VIX Fix (bottoms)")+
      row("velo","Velocity (candle size × volume)")+
      row("rsline","RS line rollover (vs SPY)")+
      row("rsl","RS Line (market top warning)")+
      row("rsidiv","Divergence")+
      row("pat","Candle patterns")+
      row("pats","Chart patterns")+
      row("wyckoff","Wyckoff phases")+
      row("accum","Accumulation")+
      row("distrib","Distribution")+
      row("sar","Parabolic SAR")+
      "<div class=lab>BLOOMBERG STUDIES</div>"+
      row("bb","Bollinger Bands (BOLL)")+
      row("macd","MACD")+
      row("rsi","RSI")+
      row("adx","DMI / ADX")+
      row("stoch","Stochastics (STO)")+
      row("cci","Commodity Channel (CMCI)")+
      row("willr","Williams %R (WLPR)")+
      row("env","MA Envelopes (MAE)")+
      row("kc","Keltner (KLTN)")+
      row("ich","Ichimoku (GOC)")+
      row("roc","Rate of Change (ROC)")+
      row("mom","Momentum (MOM)")+
      row("chaikin","Chaikin (CHKO)")+
      row("obv","On-Balance Volume")+
      row("mfi","Money Flow (MFI)")+
      row("tdcombo","TD Combo 13")+
      row("tdst","TD Lines (TDST)")+
      row("tdrei","TD REI")+
      row("dem","TD DeMarker")+
      row("demark","TD Pivots")+
      row("mao","MA Oscillator (MAO)")+
      row("vhf","Vertical Horizontal Filter")+
      row("chop","Choppiness")+
      row("stdev","Standard Deviation")+
      row("hv","Historical Volatility")+
      "<button type=button data-fib>Draw Fibonacci</button>"+
      "<button type=button data-all>All indicators…</button>";
    openMenu(btn, html);
    var m=document.getElementById("menu");
    if(m){ m.style.minWidth="280px"; m.style.maxWidth="340px"; }
    document.querySelectorAll("#menu [data-tog]").forEach(function(b){
      b.onclick=function(e){
        e.preventDefault(); e.stopPropagation();
        var it=findStudy(b.getAttribute("data-tog"));
        if(!it) return;
        it.on=!it.on;
        if(it.on && OSC.indexOf(it)>=0){
          var nOn=OSC.filter(function(o){ return o.on; }).length;
          if(nOn>6) toast("6 panes max — "+it.n+" is armed and waits");
        }
        saveLay();
        if(lastBars.length) paint(lastBars);
        var again=document.getElementById("btn-ind");
        if(again) openIndMenu(again);
      };
    });
    document.querySelectorAll("#menu [data-fav]").forEach(function(b){
      b.onclick=function(e){
        e.preventDefault(); e.stopPropagation();
        var id=b.getAttribute("data-fav");
        if(window.jhIndFavToggle) window.jhIndFavToggle(id);
        var again=document.getElementById("btn-ind");
        if(again) openIndMenu(again);
        var it=findStudy(id);
        toast((window.jhIndFavHas&&window.jhIndFavHas(id)?"Favorited ":"Removed ")+(it?it.n:id));
      };
    });
    document.querySelectorAll("#menu [data-gear]").forEach(function(b){
      b.onclick=function(e){
        e.preventDefault(); e.stopPropagation();
        var it=findStudy(b.getAttribute("data-gear"));
        closeMenu();
        if(!it || !window.jhInduxSet) return;
        window.jhInduxSet(it, OSC.indexOf(it)>=0);
      };
    });
    var fibB=document.querySelector("#menu [data-fib]");
    if(fibB) fibB.onclick=function(e){
      e.preventDefault(); e.stopPropagation();
      tool="fib"; closeMenu(); renderRail();
      toast("Fibonacci retracement — two clicks, high then low");
    };
    var allB=document.querySelector("#menu [data-all]");
    if(allB) allB.onclick=function(e){ e.preventDefault(); e.stopPropagation(); closeMenu(); openInd(); };
  }
  function openInd(){
    if(window.jhInduxOpen){ window.jhInduxOpen(); return; }
    var m=document.getElementById("modal"), box=document.getElementById("mbox");
    box.innerHTML="<h3>Indicators</h3><input id=indq placeholder='Search'><div id=indbody></div><div style='margin-top:10px;text-align:right'><button id=indok>Apply</button></div>";
    m.className="on";
  }
  function openCmp(){
    openSymSearch("", "compare");
  }
  function openDataType(at){
    if(window.jhOpenDataType){
      window.jhOpenDataType(at, {
        active:active, quotes:quotes, lastBars:lastBars, finCache:finCache,
        PROXY:PROXY, fmt:fmt, fmtBig:fmtBig, fmtVol:fmtVol, numish:numish,
        bare:bare, chartId:chartId, klines:klines, UP:UP, DN:DN, displayTicker:displayTicker,
        logoColor:logoColor, classifySym:classifySym
      });
      return;
    }
    showInfo("fin");
  }
  function openSet(){
    var m=document.getElementById("modal"), box=document.getElementById("mbox");
    box.innerHTML="<h3>Chart settings</h3>"+
      "<label class=indrow><span>Grid</span><input type=checkbox id=s-grid "+(gridOn?"checked":"")+"></label>"+
      "<label class=indrow><span>Symbol watermark</span><input type=checkbox id=s-wm "+(watermark?"checked":"")+"></label>"+
      "<label class=indrow><span>Magnet</span><input type=checkbox id=s-mag "+(magnet?"checked":"")+"></label>"+
      "<label class=indrow><span>Invert scale</span><input type=checkbox id=s-inv "+(invert?"checked":"")+"></label>"+
      "<label class=indrow><span>High / low marks</span><input type=checkbox id=s-hl "+(hiLo?"checked":"")+"></label>"+
      "<label class=indrow><span>Crosshair magnet</span><input type=checkbox id=s-xh "+(crossMode===1?"checked":"")+"></label>"+
      "<label class=indrow><span>Dark theme</span><input type=checkbox id=s-dark "+(dark?"checked":"")+"></label>"+
      "<label class=indrow><span>Auto refresh</span><input type=checkbox id=s-live "+(liveOn?"checked":"")+"></label>"+
      "<label class=indrow><span>Data window</span><input type=checkbox id=s-dwin "+(dwinOn?"checked":"")+"></label>"+
      "<label class=indrow><span>Left scale</span><input type=checkbox id=s-left "+(leftOn?"checked":"")+"></label>"+
      "<label class=indrow><span>Crosshair magnet</span><input type=checkbox id=s-xh "+(crossMode===1?"checked":"")+"></label>"+
      "<div class=indrow><span>Timezone</span><select id=s-tz>"+TZS.map(function(z){return "<option value='"+z[1]+"'"+(z[0]===tzName?" selected":"")+">"+z[0]+"</option>";}).join("")+"</select></div>"+
      "<div class=icat>SAVE / LOAD</div><input id=tpln placeholder='Layout name' style='width:100%;border:1px solid var(--line);padding:6px;border-radius:4px'><div style='margin-top:6px'><button id=tplsave>Save layout</button></div><div id=tpls></div>"+
      "<div class=icat>NOT ON THIS DESK</div><div class=cell>Pine editor / community scripts — Chart Pro</div><div class=cell>Broker tickets / server alerts — Chart Pro</div>"+
      "<div style='margin-top:10px;text-align:right'><button id=setok>Save</button></div>";
    m.className="on";
    var tpls=loadJSON(TPL_KEY,{});
    document.getElementById("tpls").innerHTML=Object.keys(tpls).map(function(n){ return "<div class=cell><span>"+n+"</span><span><button data-l='"+n+"'>Load</button> <button data-x='"+n+"'>×</button></span></div>"; }).join("")||"<div class=cell>No saved layouts</div>";
    document.getElementById("tplsave").onclick=function(){ var n=document.getElementById("tpln").value.trim()||("Layout "+new Date().toISOString().slice(0,16)); tpls[n]={kind:kind,tf:tf,scaleMode:scaleMode,inds:INDS.map(function(i){return {id:i.id,on:i.on};}), osc:OSC.map(function(o){return {id:o.id,on:o.on};}), compare:compare.slice(), layout:layout}; saveJSON(TPL_KEY,tpls); toast("Saved "+n); openSet(); };
    document.querySelectorAll("#tpls [data-l]").forEach(function(b){ b.onclick=function(){ var t=tpls[b.dataset.l]; if(!t) return; kind=t.kind||kind; tf=t.tf||tf; scaleMode=t.scaleMode||0; if(t.inds) t.inds.forEach(function(x){ var i=INDS.find(function(i){return i.id===x.id;}); if(i) i.on=x.on; }); if(t.osc) t.osc.forEach(function(x){ var o=OSC.find(function(o){return o.id===x.id;}); if(o) o.on=x.on; }); compare=t.compare||[]; setLayout(t.layout||1); m.className=""; renderTf(); load(); }; });
    document.querySelectorAll("#tpls [data-x]").forEach(function(b){ b.onclick=function(){ delete tpls[b.dataset.x]; saveJSON(TPL_KEY,tpls); openSet(); }; });
    document.getElementById("setok").onclick=function(){
      gridOn=document.getElementById("s-grid").checked; watermark=document.getElementById("s-wm").checked; magnet=document.getElementById("s-mag").checked;
      invert=document.getElementById("s-inv").checked; hiLo=document.getElementById("s-hl").checked; crossMode=document.getElementById("s-xh").checked?1:0;
      dark=document.getElementById("s-dark").checked; liveOn=document.getElementById("s-live").checked;
      dwinOn=document.getElementById("s-dwin").checked; miniOn=false; /* 2026-12-16 the navigator strip is gone; he asked to remove it */ leftOn=document.getElementById("s-left").checked;
      var tz=TZS.filter(function(z){ return String(z[1])===document.getElementById("s-tz").value; })[0]||TZS[0];
      tzOff=tz[1]; tzName=tz[0]; document.getElementById("tzlab").textContent=tzName;
      var el=document.getElementById("dwin"); if(el) el.className=dwinOn?"on":"";
      var mn=document.getElementById("mini"); if(mn) mn.className=miniOn?"on":"";
      syncLivePill();
      saveLay(); m.className=""; applyTheme(true); renderTf();
    };
  }
  /* 2026-12-22 (Khalid: "check my entire system for bugs"): the time frame, the change view and the Log / % scale were lost on leaving the
     chart and coming back. They are kept now; a scale the chart picked by itself (compare, the All range) is not. */
  function keptScale(){ return compare.length?(scaleBeforeCmp||0):scaleBeforeAll!=null?scaleBeforeAll:scaleMode; }
  var keptSig=null;
  function keepView(){ var sig=[tf,mode,keptScale(),kind].join("|"); if(keptSig===null){ keptSig=sig; return; } if(sig!==keptSig){ keptSig=sig; saveLay(); } }
  function saveLay(){
    function snap(arr){
      return arr.filter(function(i){ return i.on || i.hide || i.ob!=null || i.os!=null || i.p2!=null; }).map(function(i){
        return {id:i.id,on:!!i.on,hide:!!i.hide,p:i.p,p2:i.p2,p3:i.p3,ob:i.ob,os:i.os,mult:i.mult,c:i.c,c2:i.c2,c3:i.c3,w:i.w,h:i.h,src:i.src};
      });
    }
    saveJSON(LAY_KEY,{kindV:3,gridV:2,gridOn:gridOn,watermark:watermark,magnet:magnet,magnetMode:magnetMode,layout:layout,kind:kind,tf:tf,invert:invert,hiLo:hiLo,crossMode:crossMode,tzName:tzName,tzOff:tzOff,stayTool:stayTool,mode:mode,scale:keptScale(),volOn:volOn,volOff:!volOn,volHide:volHide,dark:dark,liveOn:liveOn,dwinOn:dwinOn,miniOn:miniOn,leftOn:leftOn,inds:snap(INDS),osc:snap(OSC)});
    mirrorStudio(null);
  }
  function openCtx(x,y,s){
    var el=document.getElementById("ctx");
    el.style.display="block"; el.style.left=x+"px"; el.style.top=y+"px";
    el.innerHTML="<button data-a=open>Open chart</button><button data-a=fin>Financials</button><button data-a=note>Notes</button><button data-a=add>Add to list</button><button data-a=cmp>Compare</button><button data-a=al>Alert at aggregate close</button><button data-a=tab>Add tab</button><button data-a=fav>Favorite</button><button data-a=flag>Cycle flag</button>";
    el.querySelectorAll("button").forEach(function(b){
      b.onclick=async function(){
        var revision=watchlistVersion;
        if(b.dataset.a==="open"||b.dataset.a==="tab") goSymbol(s,"chart");
        if(b.dataset.a==="fin") goSymbol(s,"fin");
        if(b.dataset.a==="note") goSymbol(s,"notes");
        if(b.dataset.a==="add") addToList(s);
        if(b.dataset.a==="cmp"){ addCompareSym(bare(s)); if(lastBars.length) paint(lastBars); }
        if(b.dataset.a==="al"){ var q=(window.__jhTvWatch||window.__jhTvWatch2)&&window.jhWatchlistQuote?window.jhWatchlistQuote.get(s):quotes[s];if(!q||typeof q.last!=="number"||!Number.isFinite(q.last)){toast("Matching aggregate close unavailable; no alert created");return;}addAlert(s,q.last); }
        if(b.dataset.a==="flag"){ var cols=["#2962ff","#089981","#f23645","#ff6d00","#ab47bc",""], cur=flags[s]||""; var ix=cols.indexOf(cur); var nextFlags=Object.assign(Object.create(null),flags);var color=cols[(ix+1)%cols.length];if(color)nextFlags[s]=color;else delete nextFlags[s];if(!await saveWatchlist(FLAG_KEY,nextFlags,revision))return;renderList(); }
        if(b.dataset.a==="fav"){ toggleFav(s); }
        el.style.display="none";
      };
    });
  }

  function cmdItems(q){
    q=(q||"").trim().toLowerCase();
    var out=[], i;
    function push(kind, label, run, extra){ if(!q || label.toLowerCase().indexOf(q)>=0 || (extra||"").toLowerCase().indexOf(q)>=0) out.push({kind:kind,label:label,run:run,extra:extra||""}); }
    if(q.indexOf("sym ")===0) q=q.slice(4);
    TABS.forEach(function(s){ push("tab", s, function(){ active=s; loadDraw(); renderTabs(); load(); }, "open tab"); });
    for(i=0;i<lists.length && out.length<80;i++){
      var arr=lists[i].symbols||[];
      var scan=q?arr:arr.slice(0,16);
      scan.forEach(function(s){ if(out.length>=80) return; push("sym", s, function(){ if(TABS.indexOf(bare(s))<0) TABS.push(bare(s)); active=bare(s); loadDraw(); renderTabs(); load(); }, lists[i].name); });
    }
    INDS.forEach(function(ind){ push("ind", ind.n, function(){ window.jhToggleIndicator(ind.id); }, "indicator · "+ind.cat); });
    OSC.forEach(function(o){ push("osc", o.n, function(){ window.jhToggleIndicator(o.id); }, "oscillator · "+o.cat); });
    if(window.jhBbGo && window.jhBbGo.catalog){
      window.jhBbGo.catalog().forEach(function(f){
        push("go", f.id+"  "+f.n, function(){ window.jhBbGo.run(f.id, active); }, "GO · "+f.g);
      });
    }
    allTools().forEach(function(t){ push("draw", t[2], function(){ tool=t[0]; renderRail(); }, "drawing"); });
    Object.keys(notes).forEach(function(s){ var t=noteObj(s).text; if(t) push("note", s+" · "+t.slice(0,40), function(){ goSymbol(s,"notes"); }, "note"); });
    [["Financials",function(){ goSymbol(active,"fin"); }],["Notes",function(){ goSymbol(active,"notes"); }],["Symbol search",function(){ openSymSearch(""); }],["Indicators",openInd],["Compare",openCmp],["Replay",startReplay],["Snapshot",shot],["Settings",openSet],["CSV",exportCSV],["Fullscreen",function(){ toggleChartFs(); }],["Layout 1",function(){ setLayout(1); renderTf(); }],["Layout 2",function(){ setLayout(2); renderTf(); }],["Layout 4",function(){ setLayout(4); renderTf(); }],["Screener",function(){ wtab="screen"; renderWtabs(); renderScreen(); }],["Paper trade",function(){ wtab="trade"; renderWtabs(); renderTrade(); }],["Strategy",function(){ wtab="test"; renderWtabs(); renderTest(); }],["Overview",function(){ wtab="over"; renderWtabs(); if(lastBars.length) renderOver(lastBars); }],["Hotkeys",openKeys],["Theme",function(){ dark=!dark; applyTheme(true); renderTf(); }]].forEach(function(x){ push("cmd", x[0], x[1], "command"); });
    KINDS.forEach(function(k){ push("kind", k[1]+" chart", function(){ kind=k[0]; renderTf(); if(lastBars.length) paint(lastBars); }, "type"); });
    if(q && /^[A-Z0-9:.\-]{1,16}$/i.test(q) && out.length<90){ var s=q.toUpperCase(); push("sym", s, function(){ if(TABS.indexOf(s)<0) TABS.push(s); active=s; loadDraw(); renderTabs(); load(); }, "type to open"); }
    return out.slice(0,80);
  }
  var cmdSel=0, cmdCache=[];
  function renderCmd(q){
    cmdCache=cmdItems(q); if(cmdSel>=cmdCache.length) cmdSel=0;
    document.getElementById("cmdres").innerHTML=cmdCache.map(function(it,i){ return "<button class='"+(i===cmdSel?"on":"")+"' data-i='"+i+"'><b>"+escHtml(it.label)+"</b><span>"+escHtml(it.kind)+(it.extra?" · "+escHtml(it.extra):"")+"</span></button>"; }).join("")||"<div class=cell style=padding:12px>No matches</div>";
    document.querySelectorAll("#cmdres [data-i]").forEach(function(b){ b.onclick=function(){ runCmd(+b.dataset.i); }; });
  }
  function runCmd(i){ var it=cmdCache[i]; document.getElementById("cmdk").className=""; if(it&&it.run) it.run(); }
  function openCmd(pre){
    document.getElementById("cmdk").className="on";
    var inp=document.getElementById("cmdin"); inp.value=pre||""; inp.focus(); cmdSel=0; renderCmd(inp.value);
  }
  function showType(){
    var el=document.getElementById("typeq"); if(!el) return;
    if(!typeBuf){ el.className=""; el.innerHTML=""; return; }
    el.className="on";
    var items=cmdItems(typeBuf).slice(0,12);
    el.innerHTML="<div class=lab>Type to open</div>"+items.map(function(it,i){ return "<button data-i='"+i+"'><b>"+escHtml(it.label)+"</b><span>"+escHtml(it.kind)+(it.extra?" · "+escHtml(it.extra):"")+"</span></button>"; }).join("")||"<div class=cell style=padding:8px>No match</div>";
    el.querySelectorAll("[data-i]").forEach(function(b){ b.onclick=function(){ var it=items[+b.dataset.i]; typeBuf=""; showType(); if(it&&it.run) it.run(); }; });
  }
  function openChartCtx(x,y,px){
    var el=document.getElementById("ctx");
    el.style.display="block"; el.style.left=x+"px"; el.style.top=y+"px";
    el.innerHTML="<button data-a=al>Alert at "+fmt(px)+"</button><button data-a=hl>Horizontal at "+fmt(px)+"</button><button data-a=cp>Copy price</button><button data-a=ms>Measure (Shift+click)</button><button data-a=rst>Reset view</button><button data-a=fav>Favorite "+escHtml(active)+"</button>";
    el.querySelectorAll("button").forEach(function(b){
      b.onclick=function(){
        if(b.dataset.a==="al" && px!=null) addAlert(active, px);
        if(b.dataset.a==="hl" && px!=null){
          var id=uid(), d={id:id,kind:"hline",points:[{time:lastBars.length?lastBars[lastBars.length-1].time:0,price:px}],color:drawColor,w:drawW};
          drawings.push(d); undo.push({op:"add",id:id,item:d}); saveDraw(); drawSVG();
        }
        if(b.dataset.a==="cp" && px!=null){ try{ navigator.clipboard.writeText(String(px)); toast("Copied "+fmt(px)); }catch(e){ toast(fmt(px)); } }
        if(b.dataset.a==="ms"){ tool="measure"; renderRail(); }
        if(b.dataset.a==="rst"){ try{ setViewMode("screen"); }catch(e){} }
        if(b.dataset.a==="fav") toggleFav(active);
        el.style.display="none";
      };
    });
  }

  function startReplay(){
    if(observationId(active)){toast("Observation replay unavailable: source availability times are not established");return;}
    if(!lastBars.length && !(replay.full&&replay.full.length)) return;
    if(!replay.full.length) replay.full=lastBars.slice();
    replay.on=true; replay.i=Math.max(30, replay.full.length-80); replay.speed=replay.speed||1;
    document.getElementById("replay").className="on";
    var scrub=document.getElementById("rp-scrub"); scrub.max=replay.full.length-1; scrub.value=replay.i;
    function show(){ paint(replay.full.slice(0,replay.i+1)); document.getElementById("rp-label").textContent=new Date(replay.full[replay.i].time*1000).toISOString().slice(0,10); scrub.value=replay.i; }
    document.getElementById("rp-play").onclick=function(){
      if(replay.timer){ clearInterval(replay.timer); replay.timer=null; this.textContent="Play"; return; }
      this.textContent="Pause";
      replay.timer=setInterval(function(){ replay.i=Math.min(replay.full.length-1, replay.i+1); show(); if(replay.i>=replay.full.length-1){ clearInterval(replay.timer); replay.timer=null; document.getElementById("rp-play").textContent="Play"; } }, 400/replay.speed);
    };
    document.getElementById("rp-step").onclick=function(){ replay.i=Math.min(replay.full.length-1, replay.i+1); show(); };
    document.getElementById("rp-back").onclick=function(){ replay.i=Math.max(10, replay.i-1); show(); };
    document.getElementById("rp-speed").onchange=function(){ replay.speed=+this.value; };
    document.getElementById("rp-date").onchange=function(){ var t=Math.floor(Date.parse(this.value+"T00:00:00Z")/1000); var i=0; while(i<replay.full.length && replay.full[i].time<t) i++; replay.i=i; show(); };
    scrub.oninput=function(){ replay.i=+this.value; show(); };
    document.getElementById("rp-exit").onclick=function(){ if(replay.timer) clearInterval(replay.timer); replay.on=false; document.getElementById("replay").className=""; paint(replay.full); };
    show();
  }
  function shot(){
    try{
      var url=chart.takeScreenshot().toDataURL("image/png");
      var a=document.createElement("a"); a.href=url; a.download=active+"-"+tf+".png"; a.click();
      if(navigator.clipboard && window.ClipboardItem){
        fetch(url).then(function(r){ return r.blob(); }).then(function(b){ return navigator.clipboard.write([new ClipboardItem({"image/png":b})]); }).then(function(){ toast("Snapshot copied"); }).catch(function(){});
      }
    } catch(e){ toast("Snapshot unavailable"); }
  }
  function exportCSV(){
    var rows=["time,open,high,low,close,volume"].concat(lastBars.map(function(b){ return [new Date(b.time*1000).toISOString(),b.open,b.high,b.low,b.close,b.volume].join(","); }));
    if(observationId(active))rows=["display_coordinate_utc,scalar_value,source_record_ordinals"].concat(lastBars.map(function(b){return [new Date(b.time*1000).toISOString(),b.close,(b.observation_ordinals||[]).join(";")].join(",");}));
    var a=document.createElement("a"); a.href=URL.createObjectURL(new Blob([rows.join("\n")],{type:"text/csv"})); a.download=active+".csv"; a.click();
  }
  function countdown(last){
    var el=document.getElementById("cd"); if(!el) return;
    if(observationId(active)){
      var frame=barEvidence.get(lastBars),packet=frame&&frame.symbol===active&&frame.interval===tf&&frame.observations&&frame.observations.whole_packet;
      el.textContent=packet&&packet.provider==="regionalfed"&&/^regionalfed:cleveland-/i.test(String(packet.id||""))?"Source observations · publisher interpolation flagged; release time unavailable":"Source observations; release time unavailable";return;
    }
    var id=spec(tf)[0], sec= id==="1d"?86400: id==="1w"?604800: id==="1h"?3600: id==="1m"?60: id==="5m"?300: id==="15m"?900: id==="30m"?1800: id==="4h"?14400:86400;
    var end=last.time+sec, left=end-Math.floor(Date.now()/1000); if(left<0) left=0;
    var h=Math.floor(left/3600), m=Math.floor((left%3600)/60), s=left%60;
    el.textContent="bar "+h+":"+String(m).padStart(2,"0")+":"+String(s).padStart(2,"0");
  }

  /* candle-clarity-20261112 */
  function barReadout(time, seriesPt){
    var hud=document.getElementById("hud"), ohlc=document.getElementById("ohlc");
    if(observationId(active)) return;
    if(!lastBars||!lastBars.length) return;
    var ix=-1, bar=null, iH;
    if(time!=null){
      for(iH=0;iH<lastBars.length;iH++) if(lastBars[iH].time===time){ bar=lastBars[iH]; ix=iH; break; }
    }
    var pin=!bar;
    if(pin){ bar=lastBars[lastBars.length-1]; ix=lastBars.length-1; time=bar.time; seriesPt=null; }
    var o,h,l,c, cvLab=null, cvVal=null;
    /* 2026-12-13: in a Change view the hovered point is a single value; show it by name and keep the real bar's O H L C beside it */
    if(seriesPt&&seriesPt.open==null&&seriesPt.value!=null&&typeof mode!=="undefined"&&mode!=="price"&&typeof CHG!=="undefined"){ cvVal=seriesPt.value; cvLab=typeof chgLabel==="function"?chgLabel(mode):(CHG.filter(function(t){return t[0]===mode;})[0]||[0,mode])[1]; seriesPt=null; }
    if(seriesPt){
      o=seriesPt.open!=null?seriesPt.open:seriesPt.value;
      h=seriesPt.high!=null?seriesPt.high:seriesPt.value;
      l=seriesPt.low!=null?seriesPt.low:seriesPt.value;
      c=seriesPt.close!=null?seriesPt.close:seriesPt.value;
    } else {
      o=bar.open; h=bar.high; l=bar.low; c=bar.close;
    }
    var extra="", prev=ix>0?lastBars[ix-1]:null;
    var curR=roundTick(c), prevR=prev?roundTick(prev.close):null;
    if(prevR!=null && isFinite(prevR) && prevR!==0 && isFinite(curR)){
      var dlt=curR-prevR, up=dlt>=0;
      extra+="  <span class="+(up?"up":"dn")+">"+(up?"+":"")+fmt(dlt)+" "+fmtXs(dlt/prevR)+"</span>";
    }
    extra+="  Vol "+fmtVol(reportedVolume(bar.volume));
    var rH=rvolAt(lastBars,ix,20);
    var atrV=valAt(lastAtrPts, time);
    var vwH=valAt(lastHudVwap, time);
    extra+="  ATR "+(atrV!=null?fmt(atrV):"—")+"  RVOL "+(rH!==null?(rH>0&&rH<0.01?"<0.01":rH.toFixed(2))+"x":"Unavailable");
    if(vwH!=null && c) extra+="  VWAP "+((c-vwH)>=0?"+":"")+((c-vwH)/vwH*100).toFixed(2)+"%";
    if(lastVP.poc!=null) extra+="  POC "+fmt(lastVP.poc)+(c>lastVP.vah?" ↑VA": c<lastVP.val?" ↓VA":" inVA");
    if(lastAdr && lastAdr.adr) extra+="  ADR "+lastAdr.used.toFixed(0)+"%";
    var body=(cvLab!=null?cvLab+" "+(typeof rightPriceFormatter==="function"?rightPriceFormatter(cvVal):String(cvVal))+"  ":"")+"O "+fmt(o)+" H "+fmt(h)+" L "+fmt(l)+" C "+fmt(c)+extra;
    if(hud){
      if(pin) hud.style.display="none";
      else {
        hud.style.display="block";
        hud.innerHTML=new Date((time+tzOff*3600)*1000).toISOString().slice(0,16).replace("T"," ")+" "+tzName+"  "+body;
      }
    }
    if(ohlc) ohlc.innerHTML=body;
  }
  chart.subscribeCrosshairMove(function(param){
    var hud=document.getElementById("hud"), ohlc=document.getElementById("ohlc");
    if(observationId(active)){if(hud){hud.style.display="";hud.textContent=observationText(lastBars,param&&param.time);}if(ohlc)ohlc.textContent=observationText(lastBars,param&&param.time);renderDwin(param);return;}
    if(!param||!param.time||!mainSeries){ try{ barReadout(null); }catch(e){} if(dwinOn){ var dw=document.getElementById("dwin"); if(dw) dw.style.opacity=".55"; } return; }
    var d=param.seriesData.get(mainSeries); if(!d){ try{ barReadout(null); }catch(e2){} return; }
    try{ barReadout(param.time, d); }catch(e3){}
    renderLegend(param.time);
    renderDwin(param);
  });
  chart.timeScale().subscribeVisibleLogicalRangeChange(function(){ drawSVG(); paintVolTape(); paintPat(); refreshHiLoVP(); });
  document.getElementById("chart").addEventListener("click", onChartClick);
  document.getElementById("chart").addEventListener("contextmenu", function(ev){
    ev.preventDefault();
    if(!mainSeries) return;
    var box=document.getElementById("chart").getBoundingClientRect();
    var y=ev.clientY-box.top;
    var p=mainSeries.coordinateToPrice(y);
    openChartCtx(ev.clientX, ev.clientY, p==null?null:Number(p));
  });
  document.getElementById("chart").addEventListener("dblclick", function(ev){ if(tool==="polyline" && pending){ finishTool(); saveDraw(); drawSVG(); } });
  function chartXY(ev){
    var box=document.getElementById("chart").getBoundingClientRect();
    return {x:ev.clientX-box.left, y:ev.clientY-box.top, box:box};
  }
  function nearestHandle(x,y){
    if(!selDraw) return null;
    var d=drawings.find(function(z){return z.id===selDraw;}); if(!d) return null;
    var pts=(d.points||[]).map(function(p){ return xy(p.time,p.price); });
    for(var i=0;i<pts.length;i++) if(pts[i] && Math.hypot(pts[i].x-x,pts[i].y-y)<9) return {d:d, idx:i};
    var hit=nearestDraw(x,y); if(hit && hit.id===selDraw) return {d:hit, idx:-1};
    return null;
  }
  document.getElementById("chart").addEventListener("mousedown", function(ev){
    if(ev.button!==0 || !mainSeries) return;
    var p=chartXY(ev);
    if(tool==="cursor" && selDraw){
      var h=nearestHandle(p.x,p.y);
      if(h){ dragState={id:h.d.id, idx:h.idx, sx:p.x, sy:p.y, origin:JSON.parse(JSON.stringify(h.d.points))}; ev.preventDefault(); }
    }
  });
  document.getElementById("chart").addEventListener("mousemove", function(ev){
    var p=chartXY(ev);
    if(dragState && (ev.buttons&1) && mainSeries){
      var t=chart.timeScale().coordinateToTime(p.x); var pr=mainSeries.coordinateToPrice(p.y);
      if(t==null||pr==null) return;
      var d=drawings.find(function(x){return x.id===dragState.id;}); if(!d) return;
      if(dragState.idx>=0) d.points[dragState.idx]=snapPt(t, Number(pr));
      else {
        var t0=chart.timeScale().coordinateToTime(dragState.sx), p0=mainSeries.coordinateToPrice(dragState.sy);
        if(t0==null||p0==null) return;
        var dt=Number(t)-Number(t0), dp=Number(pr)-Number(p0);
        d.points=dragState.origin.map(function(pt){ return {time:pt.time+dt, price:pt.price+dp}; });
      }
      drawSVG(); return;
    }
    if((tool==="brush"||tool==="highlight")&&pending&&(ev.buttons&1)){ onChartClick(ev); return; }
    if(pending && pending.points.length===1 && needPts(tool)>=2 && mainSeries){
      var t2=chart.timeScale().coordinateToTime(p.x); var pr2=mainSeries.coordinateToPrice(p.y);
      if(t2!=null && pr2!=null){ ghostPt=snapPt(t2, Number(pr2)); drawSVG(); }
    }
  });
  document.addEventListener("mouseup", function(){
    if(dragState){ saveDraw(); dragState=null; }
    if((tool==="brush"||tool==="highlight"||tool==="path"||tool==="curve") && pending) finishTool();
    ghostPt=null; drawSVG();
  });

  document.addEventListener("click", function(e){
    var el=document.getElementById("ctx"); if(el && !el.contains(e.target)) el.style.display="none";
    var m=document.getElementById("modal"); if(e.target===m) m.className="";
    var fly=document.getElementById("fly"); if(fly && !fly.contains(e.target) && !e.target.closest(".gbtn")) closeFly();
    var menu=document.getElementById("menu"); if(menu && !menu.contains(e.target) && !e.target.closest(".drop")) closeMenu();
    var cmd=document.getElementById("cmdk"); if(e.target===cmd) cmd.className="";
    var ss=document.getElementById("symsearch"); if(e.target===ss) closeSymSearch();
  });
  document.getElementById("cmdin").addEventListener("input", function(){ cmdSel=0; renderCmd(this.value); });
  document.getElementById("cmdin").addEventListener("keydown", function(e){
    if(e.key==="ArrowDown"){ e.preventDefault(); cmdSel=Math.min(cmdCache.length-1, cmdSel+1); renderCmd(this.value); }
    if(e.key==="ArrowUp"){ e.preventDefault(); cmdSel=Math.max(0, cmdSel-1); renderCmd(this.value); }
    if(e.key==="Enter"){ e.preventDefault(); runCmd(cmdSel); }
    if(e.key==="Escape") document.getElementById("cmdk").className="";
  });

  document.addEventListener("keydown", function(e){
    if(e.target && e.target.closest && e.target.closest("#watch") && [" ","Delete","Backspace","ArrowDown","ArrowUp"].indexOf(e.key)>=0)return;
    if(e.target && /input|textarea|select/i.test(e.target.tagName)) {
      if(e.key==="Escape") e.target.blur();
      return;
    }
    if((e.ctrlKey||e.metaKey) && (e.key==="k"||e.key==="K")){ e.preventDefault(); openCmd(""); return; }
    if(e.key==="/" && !e.metaKey && !e.ctrlKey){ e.preventDefault(); openSymSearch(""); return; }
    if(e.key==="Escape"){ tool="cursor"; pending=null; typeBuf=""; showType(); document.getElementById("modal").className=""; document.getElementById("cmdk").className=""; closeSymSearch(); closeFly(); selDraw=null; renderRail(); renderProps(); return; }
    if(e.altKey && (e.key==="t"||e.key==="T")) { tool="trend"; renderRail(); return; }
    if(e.altKey && (e.key==="h"||e.key==="H")) { tool="hline"; renderRail(); return; }
    if(e.altKey && (e.key==="f"||e.key==="F")) { tool="fib"; renderRail(); return; }
    if(e.altKey && (e.key==="v"||e.key==="V")) { tool="vline"; renderRail(); return; }
    if(e.altKey && (e.key==="r"||e.key==="R")) { tool="rect"; renderRail(); return; }
    if(e.altKey && (e.key==="e"||e.key==="E")) { tool="eraser"; renderRail(); return; }
    if(e.altKey && (e.key==="i"||e.key==="I"||e.code==="KeyI")) { e.preventDefault(); window.jhSetInvert(); return; }
    if((e.ctrlKey||e.metaKey) && e.key==="z"){ e.preventDefault(); undoDraw(); return; }
    if((e.ctrlKey||e.metaKey) && (e.key==="y"||(e.shiftKey&&e.key==="Z"))){ e.preventDefault(); redoDraw(); return; }
    if((e.ctrlKey||e.metaKey) && e.key==="s"){ e.preventDefault(); shot(); return; }
    if((e.ctrlKey||e.metaKey) && e.key==="i"){ e.preventDefault(); var bi=document.getElementById("btn-ind"); if(bi) bi.click(); else openInd(); return; }
    if((e.ctrlKey||e.metaKey) && e.key==="c"){ if(selDraw){ var d=drawings.find(function(x){return x.id===selDraw;}); if(d){ clipDraw=JSON.parse(JSON.stringify(d)); toast("Copied drawing"); } } return; }
    if((e.ctrlKey||e.metaKey) && e.key==="v"){
      if(clipDraw){ var n=JSON.parse(JSON.stringify(clipDraw)); n.id=uid(); n.points=(n.points||[]).map(function(p){ return {time:p.time+86400, price:p.price}; }); drawings.push(n); undo.push({op:"add",id:n.id,item:n}); saveDraw(); drawSVG(); toast("Pasted drawing"); }
      return;
    }
    if(e.key==="Delete"||e.key==="Backspace"){ if(selDraw){ var gone=drawings.find(function(d){return d.id===selDraw;}); drawings=drawings.filter(function(d){return d.id!==selDraw;}); if(gone) undo.push({op:"del",item:gone}); selDraw=null; saveDraw(); drawSVG(); renderProps(); } return; }
    if(e.key===" "){ e.preventDefault(); if(replay.on) document.getElementById("rp-play").click(); else startReplay(); return; }
    if(e.key==="+"||e.key==="="){ e.preventDefault(); zoomChart(1); return; }
    if(e.key==="-"||e.key==="_"){ e.preventDefault(); zoomChart(-1); return; }
    if(e.key==="0" || (e.shiftKey && e.code==="Digit0")){ e.preventDefault(); try{ setViewMode(e.shiftKey?"all":"screen"); }catch(err){ try{ chart.timeScale().fitContent(); }catch(e2){} } return; }
    if(e.key==="?"||(e.shiftKey && e.key==="/")){ e.preventDefault(); openKeys(); return; }
    if(e.altKey && e.key==="1"){ setLayout(1); renderTf(); return; }
    if(e.altKey && e.key==="2"){ setLayout(2); renderTf(); return; }
    if(e.altKey && e.key==="4"){ setLayout(4); renderTf(); return; }
    if(e.altKey && (e.key==="d"||e.key==="D")){ dark=!dark; applyTheme(true); renderTf(); return; }
    if(!e.ctrlKey && !e.metaKey && !e.altKey && /^[a-zA-Z0-9.:]$/.test(e.key)){
      typeBuf+=e.key.toUpperCase();
      clearTimeout(typeT); typeT=setTimeout(function(){ typeBuf=""; showType(); }, 2800);
      showType();
      return;
    }
    if(e.key==="Enter" && typeBuf){
      var items=cmdItems(typeBuf);
      typeBuf=""; showType();
      if(items[0]&&items[0].run) items[0].run();
    }
  });

  function writeState(){
    try{
      var q="s="+encodeURIComponent(active)+"&tf="+tf+"&k="+kind+"&m="+mode+(dark?"&th=d":"");
      history.replaceState(null,"",location.pathname+"#"+q);
    }catch(e){}
  }
  function readState(){
    try{
      var qs=new URLSearchParams(String(location.search||"").replace(/^\?/,""));
      var hs=new URLSearchParams(String(location.hash||"").replace(/^#/,""));
      function pick(k){ return qs.get(k) || hs.get(k); }
      var s=pick("s")||pick("symbol");
      if(!s && !pick("tf") && !pick("k") && !pick("m")) return;
      if(s) active=(typeof fmIs==="function")&&fmIs(s)?fmNorm(s):observationId(s)?String(s):String(s).toUpperCase();
      if(pick("tf")) tf=pick("tf");
      if(pick("k")) kind=pick("k");
      if(pick("m")) mode=pick("m");
      if(pick("th")==="d") dark=true;
      if(TABS.indexOf(bare(active))<0) TABS.unshift(bare(active));
    }catch(e){}
  }
  var miniChart=null, miniSeries=null;
  function paintMini(d){
    var el=document.getElementById("mini"); if(!el) return;
    el.className=miniOn?"on":"";
    if(!miniOn) return;
    var p=pal();
    if(!miniChart){
      miniChart=LW.createChart(el,{ autoSize:true, height:52, layout:{background:{type:"solid",color:p.bg},textColor:"transparent",fontSize:1}, grid:{vertLines:{visible:false},horzLines:{visible:false}}, timeScale:{visible:false,borderVisible:false}, rightPriceScale:{visible:false,borderVisible:false}, handleScroll:false, handleScale:false, crosshair:{vertLine:{visible:true,labelVisible:false},horzLine:{visible:false}} });
      miniChart.subscribeClick(function(param){
        if(!param||param.time==null||!lastBars.length) return;
        var t=param.time, span=Math.max(20, Math.floor(lastBars.length*0.12))* (lastBars[1]&&lastBars[0]? lastBars[1].time-lastBars[0].time:86400);
        try{ chart.timeScale().setVisibleRange({from:t-span, to:t+span*0.2}); }catch(e){}
      });
    } else {
      try{ miniChart.applyOptions({ layout:{background:{type:"solid",color:p.bg}} }); }catch(e){}
    }
    var scalar=observationId(active);
    if(miniSeries&&((miniSeries.seriesType()==="Line")!==scalar)){miniChart.removeSeries(miniSeries);miniSeries=null;}
    if(!miniSeries)miniSeries=scalar?
      miniChart.addLineSeries({color:ACC,lineWidth:1,lastValueVisible:false,priceLineVisible:false}):
      miniChart.addAreaSeries({ lineColor:ACC, topColor:"rgba(41,98,255,.25)", bottomColor:"rgba(41,98,255,.02)", lineWidth:1, lastValueVisible:false, priceLineVisible:false });
    if(miniSeries) miniSeries.setData(d.map(function(b){ return {time:b.time,value:b.close}; }));
  }
  function paperFill(side, qty){
    if(observationId(active)){toast("Paper trading unavailable for scalar source observations");return;}
    qty=+qty; if(!qty||qty<=0){ toast("Enter quantity"); return; }
    var px=lastBars.length?lastBars[lastBars.length-1].close:0; if(!px) return;
    var pos=paper.positions[active]||{qty:0,avg:0};
    if(side==="buy"){
      var cost=px*qty; if(cost>paper.cash+1e-9){ toast("Insufficient cash"); return; }
      var nq=pos.qty+qty; pos.avg=nq?(pos.avg*pos.qty+cost)/nq:0; pos.qty=nq; paper.cash-=cost;
    } else {
      var sell=Math.min(qty, pos.qty); if(!sell){ toast("No position"); return; }
      paper.cash+=px*sell; paper.realized+=(px-pos.avg)*sell; pos.qty-=sell; if(!pos.qty) pos.avg=0;
    }
    paper.positions[active]=pos;
    paper.trades.unshift({t:Date.now(),sym:active,side:side,qty:qty,px:px});
    paper.trades=paper.trades.slice(0,80);
    saveJSON(PAPER_KEY, paper);
    renderTrade();
    if(lastBars.length) paint(lastBars);
    toast((side==="buy"?"Bought":"Sold")+" "+qty+" "+active+" @ "+fmt(px));
  }
  function paperMtm(){
    var mtm=paper.cash, k;
    for(k in paper.positions){
      var p=paper.positions[k]; if(!p||!p.qty) continue;
      var px=(k===active && lastBars.length)?lastBars[lastBars.length-1].close:(quotes[k]&&quotes[k].last)||p.avg;
      mtm+=p.qty*px;
    }
    return mtm;
  }
  function renderTrade(){
    if(scalarPanel("trade"))return;
    var el=document.getElementById("trade"); if(!el) return;
    var pos=paper.positions[active]||{qty:0,avg:0};
    var px=lastBars.length?lastBars[lastBars.length-1].close:0;
    var u=(pos.qty&&px)?(px-pos.avg)*pos.qty:0;
    var eq=paperMtm();
    var eqUp=eq>=100000;
    el.innerHTML="<b>PAPER · 100k start</b>"+
      "<div class=cell><span>Cash</span><span>"+fmt(paper.cash)+"</span></div>"+
      "<div class=cell><span>Equity</span><span class="+(eqUp?"up":"dn")+">"+fmt(eq)+" ("+(eqUp?"+":"")+((eq/100000-1)*100).toFixed(2)+"%)</span></div>"+
      "<div class=cell><span>Realized</span><span class="+(paper.realized>=0?"up":"dn")+">"+fmt(paper.realized)+"</span></div>"+
      "<div class=cell><span>"+escHtml(active)+" pos</span><span>"+(pos.qty?pos.qty+" @ "+fmt(pos.avg):"flat")+"</span></div>"+
      "<div class=cell><span>Unrealized</span><span class="+(u>=0?"up":"dn")+">"+fmt(u)+"</span></div>"+
      "<div style='display:flex;gap:8px;align-items:center;margin:10px 0'><button class='tbtn sellx' id=psell>Sell</button><input class=tqty id=pqty type=number min=0 step=any placeholder='qty'><button class='tbtn buyx' id=pbuy>Buy</button></div>"+
      "<div class=sbar><button id=p25>25%</button><button id=p50>50%</button><button id=p100>100%</button><button id=pflat>Flatten</button><button id=preset>Reset</button></div>"+
      "<div class=icat>BLOTTER</div>"+(paper.trades.length?paper.trades.slice(0,12).map(function(t){ return "<div class=cell><span class="+(t.side==="buy"?"up":"dn")+">"+escHtml(t.side.toUpperCase())+" "+escHtml(t.sym)+"</span><span>"+t.qty+" @ "+fmt(t.px)+"</span></div>"; }).join(""):"<div class=cell>No fills yet</div>");
    function qtyFromPct(pct){ var px=lastBars.length?lastBars[lastBars.length-1].close:0; if(!px) return 0; return Math.floor((paper.cash*pct/px)*10000)/10000; }
    var qel=document.getElementById("pqty");
    document.getElementById("pbuy").onclick=function(){ paperFill("buy", qel.value||qtyFromPct(1)); };
    document.getElementById("psell").onclick=function(){ paperFill("sell", qel.value||(paper.positions[active]&&paper.positions[active].qty)||0); };
    document.getElementById("p25").onclick=function(){ qel.value=qtyFromPct(0.25); };
    document.getElementById("p50").onclick=function(){ qel.value=qtyFromPct(0.5); };
    document.getElementById("p100").onclick=function(){ qel.value=qtyFromPct(1); };
    document.getElementById("pflat").onclick=function(){ var p=paper.positions[active]; if(p&&p.qty) paperFill("sell", p.qty); };
    document.getElementById("preset").onclick=function(){ paper={cash:100000,positions:{},trades:[],realized:0}; saveJSON(PAPER_KEY,paper); renderTrade(); toast("Paper reset"); };
  }
  function runStrat(id, d){
    d=d||lastBars; if(!d||d.length<60) return null;
    var cash=10000, qty=0, entry=0, trades=[], equity=[], fee=0.0005, i;
    var s20=sma(d,20), s50=sma(d,50), s9=ema(d,9), s21=ema(d,21), r=rsi(d,14), m=macd(d), st=supertrend(d), bb=bbands(d,20,2);
    function map(arr){ var o={}; for(var i=0;i<arr.length;i++) o[arr[i].time]=arr[i].value!=null?arr[i].value:arr[i].hist; return o; }
    var m20=map(s20), m50=map(s50), m9=map(s9), m21=map(s21), mr=map(r), mm=map(m.map(function(p){return {time:p.time,value:p.macd};})), ms=map(m.map(function(p){return {time:p.time,value:p.signal};})), mst=map(st), mup=map(bb.up), mdn=map(bb.dn);
    function sig(i){
      var t=d[i].time, p=d[i].close;
      if(id==="sma") return (m20[t]!=null && m50[t]!=null) ? (m20[t]>m50[t]?1:-1) : 0;
      if(id==="ema") return (m9[t]!=null && m21[t]!=null) ? (m9[t]>m21[t]?1:-1) : 0;
      if(id==="rsi"){ if(mr[t]==null) return 0; if(mr[t]<30) return 1; if(mr[t]>70) return -1; return 0; }
      if(id==="macd") return (mm[t]!=null && ms[t]!=null) ? (mm[t]>ms[t]?1:-1) : 0;
      if(id==="st") return mst[t]!=null ? (p>mst[t]?1:-1) : 0;
      if(id==="bb"){ if(mdn[t]==null) return 0; if(p<mdn[t]) return 1; if(p>mup[t]) return -1; return 0; }
      return 0;
    }
    var prev=0;
    for(i=50;i<d.length;i++){
      var s=sig(i), px=d[i].close;
      if(id==="rsi"||id==="bb"){
        if(s>0 && qty===0){ qty=cash*(1-fee)/px; cash=0; entry=px; trades.push({t:d[i].time,side:"buy",px:px}); }
        else if(s<0 && qty>0){ cash=qty*px*(1-fee); trades.push({t:d[i].time,side:"sell",px:px,pnl:(px-entry)/entry}); qty=0; }
      } else {
        if(s!==prev && s!==0){
          if(qty>0 && s<0){ cash=qty*px*(1-fee); trades.push({t:d[i].time,side:"sell",px:px,pnl:(px-entry)/entry}); qty=0; }
          if(qty===0 && s>0){ qty=cash*(1-fee)/px; cash=0; entry=px; trades.push({t:d[i].time,side:"buy",px:px}); }
        }
        if(s) prev=s;
      }
      equity.push({time:d[i].time,value:cash+qty*px});
    }
    if(qty && d.length){ var px=d[d.length-1].close; cash=qty*px*(1-fee); trades.push({t:d[d.length-1].time,side:"sell",px:px,pnl:(px-entry)/entry}); qty=0; equity[equity.length-1]={time:d[d.length-1].time,value:cash}; }
    var wins=trades.filter(function(t){ return t.pnl>0; }).length, n=trades.filter(function(t){ return t.pnl!=null; }).length;
    var gp=0, gl=0; trades.forEach(function(t){ if(t.pnl>0) gp+=t.pnl; else if(t.pnl<0) gl+=-t.pnl; });
    var peak=-1e99, dd=0; equity.forEach(function(p){ if(p.value>peak) peak=p.value; var x=peak?p.value/peak-1:0; if(x<dd) dd=x; });
    var ret=cash/10000-1;
    var bh=d[50]&&d[50].close? d[d.length-1].close/d[50].close-1 : 0;
    return {id:id, trades:trades, equity:equity, stats:{ret:ret, wr:n?wins/n:0, pf:gl?gp/gl:(gp?99:0), n:n, dd:dd, bh:bh, end:cash}};
  }
  function renderTest(){
    if(scalarPanel("test"))return;
    var el=document.getElementById("test"); if(!el) return;
    var names=[["sma","SMA 20/50"],["ema","EMA 9/21"],["rsi","RSI 30/70"],["macd","MACD cross"],["st","Supertrend"],["bb","BB mean-rev"]];
    var s=lastTest && lastTest.stats;
    el.innerHTML="<b>STRATEGY TESTER</b><p style=color:var(--mut);font-size:10px>All-in, 5 bps fee, local bars. Not advice.</p><div class=sbar>"+names.map(function(n){ return "<button data-st='"+n[0]+"' class='"+(lastTest&&lastTest.id===n[0]?"on":"")+"'>"+n[1]+"</button>"; }).join("")+"</div>"+
      (s?("<div class=cell><span>Return</span><span class="+(s.ret>=0?"up":"dn")+">"+(s.ret*100).toFixed(2)+"%</span></div>"+
        "<div class=cell><span>Buy & hold</span><span class="+(s.bh>=0?"up":"dn")+">"+(s.bh*100).toFixed(2)+"%</span></div>"+
        "<div class=cell><span>Win rate</span><span>"+(s.wr*100).toFixed(1)+"%</span></div>"+
        "<div class=cell><span>Profit factor</span><span>"+s.pf.toFixed(2)+"</span></div>"+
        "<div class=cell><span>Trades</span><span>"+s.n+"</span></div>"+
        "<div class=cell><span>Max DD</span><span class=dn>"+(s.dd*100).toFixed(2)+"%</span></div>"+
        "<div class=cell><span>End equity</span><span>"+fmt(s.end)+" / 10,000</span></div>"+
        "<div class=icat>LAST FILLS</div>"+lastTest.trades.slice(-8).reverse().map(function(t){ return "<div class=cell><span class="+(t.side==="buy"?"up":"dn")+">"+t.side+"</span><span>"+fmt(t.px)+(t.pnl!=null?" · "+(t.pnl*100).toFixed(2)+"%":"")+"</span></div>"; }).join("")):"<div class=cell>Pick a strategy</div>");
  }
  function renderScreen(){
    var el=document.getElementById("screen"); if(!el) return;
    var L=lists.find(function(x){return x.id===listId;})||{symbols:[],name:""};
    var rows=(L.symbols||[]).map(function(s){
      var q=quotes[s]||quotes[bare(s)]||{};
      return {s:s, last:q.last, chg:q.chg, rsi:q.rsi, vs50:q.vs50, vs200:q.vs200};
    });
    if(screenFilt==="up") rows=rows.filter(function(r){ return r.chg>0; });
    if(screenFilt==="dn") rows=rows.filter(function(r){ return r.chg<0; });
    if(screenFilt==="os") rows=rows.filter(function(r){ return r.rsi!=null && r.rsi<30; });
    if(screenFilt==="ob") rows=rows.filter(function(r){ return r.rsi!=null && r.rsi>70; });
    if(screenFilt==="a200") rows=rows.filter(function(r){ return r.vs200!=null && r.vs200>0; });
    if(screenFilt==="b200") rows=rows.filter(function(r){ return r.vs200!=null && r.vs200<0; });
    rows.sort(function(a,b){ return (b.chg||0)-(a.chg||0); });
    el.innerHTML="<b>SCREENER · "+escHtml(L.name||"")+"</b><div class=sbar>"+[["","All"],["up","Up"],["dn","Down"],["os","RSI<30"],["ob","RSI>70"],["a200",">200"],["b200","<200"]].map(function(x){ return "<button class='"+(screenFilt===x[0]?"on":"")+"' data-f='"+x[0]+"'>"+x[1]+"</button>"; }).join("")+"</div>"+
      "<div class=srow style=color:var(--mut)><span>Sym</span><span>Last</span><span>Chg%</span><span>RSI</span><span>vs200</span></div>"+
      rows.slice(0,80).map(function(r){ var up=r.chg>=0; return "<button class=srow data-s='"+escHtml(r.s)+"'><span>"+escHtml(r.s)+"</span><span>"+(r.last!=null?fmt(r.last):"—")+"</span><span class="+(up?"up":"dn")+">"+(r.chg!=null?((r.chg>=0?"+":"")+(r.chg*100).toFixed(2)+"%"):"—")+"</span><span>"+(r.rsi!=null?r.rsi.toFixed(0):"—")+"</span><span class="+(r.vs200>=0?"up":"dn")+">"+(r.vs200!=null?r.vs200.toFixed(1)+"%":"—")+"</span></button>"; }).join("")||"<div class=cell>No rows</div>";
    el.querySelectorAll("[data-f]").forEach(function(b){ b.onclick=function(){ screenFilt=b.dataset.f; renderScreen(); }; });
    el.querySelectorAll("[data-s]").forEach(function(b){ b.onclick=function(){ var s=b.dataset.s; if(TABS.indexOf(bare(s))<0) TABS.push(bare(s)); active=bare(s); loadDraw(); renderTabs(); load(); }; });
    (L.symbols||[]).slice(0,24).forEach(function(s){
      if(quotes[s] && quotes[s].rsi!=null) return;
      klines(s,"1d",true).then(function(d){
        if(!d||d.length<30) return;
        var last=d[d.length-1], prev=d[d.length-2]||last;
        var q=quotes[s]||{}; q.last=last.close; q.chg=prev.close?(last.close-prev.close)/prev.close:0; q.rsi=lastOsc(rsi(d,14));
        var s50=lastOsc(sma(d,50)), s200=lastOsc(sma(d,200));
        q.vs50=s50?(last.close/s50-1)*100:null; q.vs200=s200?(last.close/s200-1)*100:null;
        quotes[s]=q; quotes[bare(s)]=q; if(wtab==="screen") renderScreen();
      });
    });
  }
  function renderOver(d){
    if(scalarPanel("over"))return;
    var el=document.getElementById("over"); if(!el||!d||!d.length) return;
    var last=d[d.length-1], now=last.time;
    var r1=retCal(d,30), r3=retCal(d,91), r6=retCal(d,182), r12=retCal(d,365);
    var s20=lastOsc(sma(d,20)), s50=lastOsc(sma(d,50)), s200=lastOsc(sma(d,200));
    var atrv=lastOsc(atr(d,14)), rsi14=lastOsc(rsi(d,14));
    var dd=maxdd(d.filter(function(b){ return b.time>now-365*86400; }));
    var streak=0, i; for(i=d.length-1;i>0;i--){ var up=d[i].close>=d[i-1].close; if(i===d.length-1) streak=up?1:-1; else if((streak>0 && up)||(streak<0 && !up)) streak+=streak>0?1:-1; else break; }
    el.innerHTML="<b>OVERVIEW · "+escHtml(active)+"</b>"+
      "<div class=cell><span>1M</span><span class="+(r1>=0?"up":"dn")+">"+(r1!=null?r1.toFixed(2)+"%":"—")+"</span></div>"+
      "<div class=cell><span>3M</span><span class="+(r3>=0?"up":"dn")+">"+(r3!=null?r3.toFixed(2)+"%":"—")+"</span></div>"+
      "<div class=cell><span>6M</span><span class="+(r6>=0?"up":"dn")+">"+(r6!=null?r6.toFixed(2)+"%":"—")+"</span></div>"+
      "<div class=cell><span>1Y</span><span class="+(r12>=0?"up":"dn")+">"+(r12!=null?r12.toFixed(2)+"%":"—")+"</span></div>"+
      "<div class=cell><span>vs SMA20</span><span>"+(s20?((last.close/s20-1)*100).toFixed(2)+"%":"—")+"</span></div>"+
      "<div class=cell><span>vs SMA50</span><span>"+(s50?((last.close/s50-1)*100).toFixed(2)+"%":"—")+"</span></div>"+
      "<div class=cell><span>vs SMA200</span><span>"+(s200?((last.close/s200-1)*100).toFixed(2)+"%":"—")+"</span></div>"+
      "<div class=cell><span>ATR %</span><span>"+(atrv&&last.close?(100*atrv/last.close).toFixed(2)+"%":"—")+"</span></div>"+
      "<div class=cell><span>RSI 14</span><span>"+(rsi14!=null?rsi14.toFixed(1):"—")+"</span></div>"+
      "<div class=cell><span>1Y max DD</span><span class=dn>"+(dd*100).toFixed(2)+"%</span></div>"+
      "<div class=cell><span>Streak</span><span>"+streak+" bars</span></div>"+
      "<div class=cell><span>Bars</span><span>"+d.length+" · "+escHtml(lastSource)+"</span></div>";
  }
  function renderSeason(d){
    if(scalarPanel("season"))return;
    var el=document.getElementById("season"); if(!el||!d||d.length<40) { if(el) el.innerHTML="<b>SEASONALITY</b><div class=cell>Need more bars</div>"; return; }
    var buckets={}, i, names=["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];
    for(i=1;i<d.length;i++){ var m=new Date(d[i].time*1000).getUTCMonth(); var ret=d[i-1].close?(d[i].close/d[i-1].close-1):0; (buckets[m]=buckets[m]||[]).push(ret); }
    var cells="";
    for(i=0;i<12;i++){
      var a=buckets[i]||[], avg=a.length?a.reduce(function(s,x){return s+x;},0)/a.length:0, wr=a.length?a.filter(function(x){return x>0;}).length/a.length:0;
      var bg=avg>=0?"rgba(8,153,129,"+Math.min(0.55,0.12+Math.abs(avg)*8)+")":"rgba(242,54,69,"+Math.min(0.55,0.12+Math.abs(avg)*8)+")";
      cells+="<div class=scell style='background:"+bg+"'><div>"+names[i]+"</div><div>"+(avg*100).toFixed(2)+"%</div><div style=font-size:9px;opacity:.85>"+(wr*100).toFixed(0)+"% wr</div></div>";
    }
    el.innerHTML="<b>SEASONALITY · "+escHtml(active)+"</b><div class=season>"+cells+"</div>";
  }
  async function renderCorr(){
    if(scalarPanel("corr"))return;
    var wanted=active,wantedTf=tf,wantedGeneration=loadGen;
    var el=document.getElementById("corr"); if(!el) return;
    var syms=TABS.slice(0,8); el.innerHTML="<b>CORR · open tabs</b><div class=cell>Computing…</div>";
    var series=[], i, j;
    for(i=0;i<syms.length;i++){ try{ if(observationId(syms[i])){series.push({s:syms[i],r:[]});continue;} var d=await klines(syms[i], tf==="1d"?tf:"1d", true); series.push({s:syms[i], r:retsByTime(d)}); }catch(e){ series.push({s:syms[i], r:[]}); } }
    var html="<b>CORR · "+escHtml(tf)+"</b><div class=corm style='grid-template-columns:64px repeat("+syms.length+",1fr)'><span></span>"+syms.map(function(s){return "<span>"+escHtml(bare(s).slice(0,5))+"</span>";}).join("");
    for(i=0;i<series.length;i++){
      html+="<span>"+escHtml(bare(series[i].s).slice(0,6))+"</span>";
      for(j=0;j<series.length;j++){
        var allowed=!observationId(series[i].s)&&!observationId(series[j].s);
        var pair=allowed&&i!==j?alignedRets(series[i].r, series[j].r, 120):null;
        var c=!allowed?null:i===j?1:pearson(pair[0], pair[1]);
        var bg=c==null?"var(--chip)": c>=0?"rgba(8,153,129,"+Math.min(0.7,Math.abs(c))+")":"rgba(242,54,69,"+Math.min(0.7,Math.abs(c))+")";
        html+="<span style='background:"+bg+";text-align:center;padding:4px;color:#fff'>"+(c==null?"—":c.toFixed(2))+"</span>";
      }
    }
    if(active!==wanted || tf!==wantedTf || loadGen!==wantedGeneration)return;
    html+="</div>"; el.innerHTML=html;
  }
  function openKeys(){
    var m=document.getElementById("modal"), box=document.getElementById("mbox");
    box.innerHTML="<h3>Hotkeys</h3><div class=kgrid>"+
      [["Ctrl/Cmd+K","Command palette"],[" / ","Symbol search"],["Click ticker","Open search"],["Type ticker","Quick open"],["Alt+T / H / F / V / R","Trend / H-line / Fib / Vert / Rect"],["Alt+E","Eraser"],["Ctrl+Z / Y","Undo / Redo"],["Ctrl+S","Snapshot"],["Ctrl+I","Indicators"],["Ctrl+C / V","Copy / paste drawing"],["Delete","Remove selected"],["Space","Replay"],["+ / − / 0","Zoom in / out / screen"],["Shift+0","All history"],["Alt+1 / 2 / 4","Layouts"],["Shift+click","Measure"],["Shift+legend","Edit MA period"],["Esc","Cursor / close"],["?","This sheet"]].map(function(r){ return "<span>"+r[0]+"</span><span>"+r[1]+"</span>"; }).join("")+
      "</div><div style='margin-top:12px;text-align:right'><button id=kok>Close</button></div>";
    m.className="on"; document.getElementById("kok").onclick=function(){ m.className=""; };
  }
  function renderDock(){
    var tabs=document.getElementById("dtabs"), body=document.getElementById("dockbody"), dock=document.getElementById("dock");
    if(!tabs) return;
    var items=[["screen","Stock Screener"],["trade","Trading Panel"],["test","Strategy Tester"],["over","Overview"],["fin","Financials"],["notes","Pine Editor"],["season","Season"],["corr","Corr"],["keys","Hotkeys"]];
    tabs.innerHTML="<span id=rngbar></span>"+items.map(function(t){ return "<button class='"+(dockTab===t[0]?"on":"")+"' data-d='"+t[0]+"'>"+t[1]+"</button>"; }).join("");
    paintRng();
    dock.className=dockTab?"on":"";
    tabs.querySelectorAll("[data-d]").forEach(function(b){ b.onclick=function(){
      var id=b.dataset.d;
      if(id==="keys"){ openKeys(); return; }
      dockTab=dockTab===id?"":id;
      renderDock();
      if(!dockTab) return;
      if(dockTab==="screen"){ wtab="screen"; renderWtabs(); renderScreen(); body.innerHTML=document.getElementById("screen").innerHTML; }
      else if(dockTab==="trade"){ wtab="trade"; renderWtabs(); renderTrade(); body.innerHTML=document.getElementById("trade").innerHTML; }
      else if(dockTab==="test"){ wtab="test"; renderWtabs(); renderTest(); body.innerHTML=document.getElementById("test").innerHTML; }
      else if(dockTab==="over"&&lastBars.length){ renderOver(lastBars); body.innerHTML=document.getElementById("over").innerHTML; }
      else if(dockTab==="fin"){ wsub="data"; wtab="fin"; renderWtabs(); renderFin(); body.innerHTML="<b>FINANCIALS</b><div class=cell>Opened in the right Data pane</div>"; }
      else if(dockTab==="notes"){ wsub="info"; wtab="notes"; renderWtabs(); renderNotes(); body.innerHTML="<b>NOTES</b><div class=cell>Opened in the right Info pane</div>"; }
      else if(dockTab==="season"&&lastBars.length){ renderSeason(lastBars); body.innerHTML=document.getElementById("season").innerHTML; }
      else if(dockTab==="corr"){ renderCorr(); body.innerHTML="<b>CORR</b><div class=cell>See right panel Corr tab for the matrix</div>"; wtab="corr"; renderWtabs(); renderCorr(); }
    }; });
  }
  function renderDwin(param){
    var el=document.getElementById("dwin"); if(!el) return;
    if(!dwinOn){ el.className=""; return; }
    el.className="on";
    if(observationId(active)){el.textContent=observationText(lastBars,param&&param.time);return;}
    if(!param||!param.time||!mainSeries){ return; }
    var d=param.seriesData.get(mainSeries);
    var o=d&&(d.open!=null?d.open:d.value), h=d&&(d.high!=null?d.high:d.value), l=d&&(d.low!=null?d.low:d.value), c=d&&(d.close!=null?d.close:d.value);
    var t=param.time;
    var rows=[["Time", new Date((t+tzOff*3600)*1000).toISOString().slice(0,16).replace("T"," ")],["Open",fmt(o)],["High",fmt(h)],["Low",fmt(l)],["Close",fmt(c)]];
    INDS.forEach(function(ind){ if(!ind.on) return; var v=valAt(overlayMap[ind.id], t); if(v!=null) rows.push([ind.n, fmt(v)]); });
    var bar=null; for(var i=0;i<lastBars.length;i++) if(lastBars[i].time===t) bar=lastBars[i];
    if(bar) rows.push(["Volume", fmtVol(bar.volume)]);
    el.innerHTML="<b>DATA WINDOW</b>"+rows.map(function(r){ return "<div class=cell><span>"+r[0]+"</span><span>"+r[1]+"</span></div>"; }).join("");
  }
  /* 2026-12-16 (ops 8107; Khalid: "4 hour chart is extremely slow to move"): every 15 s a live tick repainted the whole chart, all studies
     included, and a new bar list made the page paint it a second time; on Bitcoin's years of 4h and 1h bars that kept the page busy
     most of the time, so dragging and zooming lagged. When only the last two bars moved, they are written straight into the candles
     and the volume, in place; a new bar, an older revision or any other chart type still repaints in full. */
  function liveLight(d){
    if(!mainSeries||mode!=="price"||kind!=="candles"||!lastBars.length||!d||d.length!==lastBars.length||d.length<3) return false;
    var n=d.length, i, a, b, k;
    /* jh-chart-bbfix.js rescales a coin's volume in place (lastBars.__jhVol), so a fresh fetch never matches the shown frame's
       volume (ops 8109: every 15 s tick became a whole new frame). Such a frame is compared on prices, and a live volume is put
       on the frame's scale: bbfix turns coin-unit bars (volume/close under 100) into dollars by multiplying by the close. */
    var scaled=!!lastBars.__jhVol;
    for(i=0;i<n;i++){
      a=lastBars[i]; b=d[i];
      if(!a||!b||a.time!==b.time) return false;
      if(i<n-2&&(a.open!==b.open||a.high!==b.high||a.low!==b.low||a.close!==b.close||(!scaled&&a.volume!==b.volume))) return false;
    }
    var old=null, oldV=null;
    try{ old=mainSeries.data(); oldV=volSeries?volSeries.data():null; }catch(e){ return false; }
    if(!old||old.length!==n) return false;
    try{
      for(k=n-2;k<n;k++){
        a=lastBars[k]; b=d[k];
        if(scaled&&a.close>0&&a.volume>0&&b.close>0&&b.volume>0&&a.volume/a.close>=100&&b.volume/b.close<100){
          var bs={}, kk; for(kk in b) bs[kk]=b[kk]; bs.volume=b.volume*b.close; b=bs;
        }
        if(a.open===b.open&&a.high===b.high&&a.low===b.low&&a.close===b.close&&a.volume===b.volume) continue;
        var rb=roundBar(b), pt={}, key;
        for(key in old[k]) pt[key]=old[k][key];
        pt.open=rb.open; pt.high=rb.high; pt.low=rb.low; pt.close=rb.close;
        mainSeries.update(pt);
        if(oldV&&oldV.length===n&&reportedVolume(b.volume)!==null){
          var vp={}; for(key in oldV[k]) vp[key]=oldV[k][key];
          vp.value=b.volume; if(vp.time==null) vp.time=b.time;
          volSeries.update(vp);
        }
        lastBars[k]=b;
      }
      try{ quoteUI(lastBars); }catch(eQ){}
    }catch(e2){ return false; }
    return true;
  }
  async function tickLive(){
    if(!liveOn || replay.on) return;
    try{
      var want=active,wantTf=tf,gen=loadGen;
      var key=resolveSym(want).ticker+"|"+wantTf;
      if(barCache[key]) delete barCache[key];
      var d=await klines(want, wantTf);
      if(gen!==loadGen||want!==active||wantTf!==tf||replay.on) return;
      if(!d.length) return;
      // Volume or interior-bar revisions also invalidate the retained frame.
      var light=false; try{ light=liveLight(d); }catch(eL){ light=false; }
      if(!light && JSON.stringify(lastBars)!==JSON.stringify(d)){ await paint(d); }
      if(gen!==loadGen||want!==active||wantTf!==tf||replay.on)return;
      loadTape(false);
    }catch(e){}
  }

  function clock(){
    var el=document.getElementById("clock");
    if(el){ var d=new Date(Date.now()+tzOff*3600*1000); el.textContent=d.toISOString().slice(11,19)+" "+tzName; }
    if(lastBars.length) countdown(lastBars[lastBars.length-1]);
    syncLivePill();
  }
  function lastPrintAgeSec(){
    if(!tape||tape.sym!==active||!Array.isArray(tape.prints))return null;
    var now=Date.now(),latest=null;
    if(!Number.isFinite(now)||now<=0)return null;
    for(var i=0;i<tape.prints.length;i++){
      var t=tape.prints[i]&&tape.prints[i].t;
      if(typeof t!=="number"||!Number.isFinite(t)||t<=0)continue;
      var ms=t>1e12?t:t*1000;
      if(!Number.isFinite(ms)||ms>now)continue;
      if(latest===null||ms>latest)latest=ms;
    }
    return latest===null?null:(now-latest)/1000;
  }
  function syncLivePill(){
    var el=document.getElementById("livepill");
    if(!el)return;
    var replaying=!!(replay&&replay.on),enabled=!!liveOn&&!replaying,age=lastPrintAgeSec();
    var setting=replaying?"Replay is active; automatic price refresh is suspended.":enabled?"Automatic refresh is enabled.":"Automatic refresh is paused.";
    var detail=age===null?"No usable timestamped tape entry for the selected symbol.":"Newest usable tape entry: "+Math.floor(age)+" seconds ago by its reported timestamp.";
    var meaning="Refresh settings and tape-entry age do not establish real-time chart prices or exchange-session status.";
    el.className=enabled?"on":"";
    el.innerHTML="<i></i> "+(replaying?"REPLAY":enabled?"AUTO":"PAUSED");
    el.title=setting+" "+detail+" "+meaning;
    el.setAttribute("aria-label",setting+" "+meaning);
    el.setAttribute("tabindex","0");
  }
  function clickStrat(id){
    if(!lastBars || lastBars.length<60){ toast("Need 60 bars for a backtest"); return; }
    lastTest=runStrat(id, lastBars);
    renderTest();
    if(dockTab==="test"){
      var body=document.getElementById("dockbody"), src=document.getElementById("test");
      if(body && src) body.innerHTML=src.innerHTML;
    }
    if(lastBars.length) paint(lastBars);
    toast("Backtest "+id+" · "+(lastTest&&lastTest.stats? (lastTest.stats.ret*100).toFixed(1)+"%":"—"));
  }
  loadAlerts();
  notes=loadJSON(NOTE_KEY,{}); flags=loadJSON(FLAG_KEY,{}); favs=loadJSON(FAV_KEY,[]); if(!Array.isArray(favs)) favs=[];
  TZS[1][1]=nyOffset();
  loadDraw();
  if(window.innerWidth<720){ watchOpen=false; }
  applyTheme(false);
  try{ window.INDS=INDS; window.OSC=OSC; window.volOn=volOn; window.paint=paint; }catch(e){}
  renderTabs(); renderTf(); renderRail(); renderLetters(); renderWtabs(); renderLegend(); renderDock(); renderQR();
  var dwin=document.getElementById("dwin"); if(dwin) dwin.className=dwinOn?"on":"";
  var mn=document.getElementById("mini"); if(mn) mn.className=miniOn?"on":"";
  syncLivePill();
  if(!document.__jhStBound){
    document.__jhStBound=true;
    document.addEventListener("click", function(e){
      var t=e.target;
      while(t && t!==document && !(t.getAttribute && t.getAttribute("data-st"))) t=t.parentNode;
      if(!t || t===document) return;
      var id=t.getAttribute("data-st");
      if(id) clickStrat(id);
    });
  }
  var fab=document.getElementById("listfab");
  if(fab) fab.onclick=function(){ setWatch(!watchOpen); fab.textContent=watchOpen?"Chart":"List"; };
  var hk=document.getElementById("btn-keys"); if(hk) hk.onclick=openKeys;
  var zp=document.getElementById("z-plus"); if(zp) zp.onclick=function(){ zoomChart(1); };
  var zm=document.getElementById("z-minus"); if(zm) zm.onclick=function(){ zoomChart(-1); };
  window.jhShowInfo=showInfo;
  window.jhSetVol=function(v){ volOn=!!v; if(volOn) volHide=false; try{window.volOn=volOn;}catch(e){} if(lastBars.length) paint(lastBars); saveLay(); };
  window.jhSaveLay=saveLay;
  try{ window.volOn=volOn; }catch(e){}
  window.jhRenderCorr=renderCorr;
  window.jhOpenSearch=function(){ openSymSearch(""); };
  window.jhAddCompare=function(s){
    if(addCompareSym(s) && lastBars.length) paint(lastBars);
    renderList(); renderTf();
  };
  window.jhDelCompare=function(s){
    delCompareSym(s);
    if(lastBars.length) paint(lastBars);
    renderList(); renderTf();
  };
  window.jhToggleCompare=function(s){
    s=chartId(s);
    if(compare.indexOf(s)>=0 || compare.indexOf(bare(s))>=0) window.jhDelCompare(s);
    else window.jhAddCompare(s);
  };
  window.jhOpenCmp=openCmp;
  window.jhOpenDataTypeMenu=openDataType;
  window.jhGoSymbol=goSymbol;
  // The asynchronously loaded watchlist may already own qualified navigation.
  if(typeof window.jhWatchlistOpen!=="function") window.jhWatchlistOpen=function(s){goSymbol(s);};
  window.jhQx={tickSize:tickSize,tickFromBars:tickFromBars,tickPrec:tickPrec,roundTick:roundTick,roundBar:roundBar,roundBars:roundBars,pxFormat:pxFormat,hollowPaint:hollowPaint,volCandlePaint:volCandlePaint,rvolAt:rvolAt,crossedAlert:crossedAlert,retCal:retCal,barsFitTf:barsFitTf,escHtml:escHtml,medianGap:medianGap,expectedGap:expectedGap,safeHref:safeHref,retsByTime:retsByTime,alignedRets:alignedRets,isCryptoTape:isCryptoTape};
  window.jhFmtXs=fmtXs;
  /* 2026-12-11: indicators and panes can be switched from outside the page (the desktop app's Chart tools menu). */
  window.jhToggleIndicator=function(id,on){
    var it=INDS.filter(function(i){return i.id===id;})[0]||OSC.filter(function(o){return o.id===id;})[0];
    if(!it) return null;
    var was=!!it.on;
    it.on=on==null?!it.on:!!on; it.hide=false;
    if(it.on && !was && OSC.indexOf(it)>=0 && it.externalPane!==true) paneRoomFor(it);
    if(lastBars.length) paint(lastBars);
    try{ saveLay(); }catch(e){}
    if(it.on && !was && OSC.indexOf(it)>=0) paneShow(it.id);
    return !!it.on;
  };
  /* 2026-12-19 (Khalid: "Trebd breaks cusum dont work", then CVaR, Hurst, GARCH, VolT, Mom): only six indicator windows
     fit under the chart and they were taken in list order, so a Quant icon pressed with six windows already open (or
     sitting late in the list) turned blue and drew nothing. A window switched on from an icon or the desktop app now
     always shows: the oldest window opened from an icon closes to make room (the chart's own windows last), and the
     new window scrolls into view with a short flash. */
  var paneSeq=0;
  function paneRoomFor(it){
    it.onSeq=++paneSeq;
    var on=OSC.filter(function(o){ return o.on && o.externalPane!==true; });
    if(on.length<=6) return;
    var others=on.filter(function(o){ return o!==it; });
    var fromIcons=others.filter(function(o){ return o.onSeq; }).sort(function(a,b){ return a.onSeq-b.onSeq; });
    var rest=others.filter(function(o){ return !o.onSeq; });
    var drop=fromIcons.concat(rest).slice(0, on.length-6);
    drop.forEach(function(o){ o.on=false; o.hide=false; });
    try{ toast("Six indicator windows fit: closed "+drop.map(function(o){ return o.n; }).join(", ")+" to show "+it.n); }catch(eT){}
  }
  function paneShow(id){
    paneFocus={id:id, until:Date.now()+6000};
    setTimeout(function(){
      try{
        var el=document.querySelector('#oscwrap .osc[data-oid="'+id+'"]'); if(!el) return;
        el.scrollIntoView({block:"nearest"});
        el.style.transition="box-shadow .3s"; el.style.boxShadow="inset 0 0 0 2px #00e5ff";
        setTimeout(function(){ el.style.boxShadow=""; }, 1200);
      }catch(eS){}
    }, 60);
  }
  /* 2026-12-19 (ops 11203): Carry, Corr, Picks, Cal and Score read a file of their own and redraw the windows when it lands, which
     put the list back at the top; for six seconds after a press the window just opened is kept in view through those redraws. */
  var paneFocus=null;
  function paneKeepInView(){
    if(!paneFocus || Date.now()>paneFocus.until) return;
    var el=document.querySelector('#oscwrap .osc[data-oid="'+paneFocus.id+'"]'); if(!el) return;
    el.scrollIntoView({block:"nearest"});
  }
  window.jhIndicatorOn=function(id){ var it=INDS.filter(function(i){return i.id===id;})[0]||OSC.filter(function(o){return o.id===id;})[0]; return !!(it&&it.on); };
  window.jhReversalSummary=function(){ var r=reversalScan(lastBars); return r?{text:reversalSummary(r),latest:r.latest,stats:r.stats,events:r.events.slice(-12)}:null; };
  window.jhSetKind=function(k){ if(!k) return; kind=k; renderTf(); if(lastBars.length) paint(lastBars); saveLay(); };
  window.jhDrawCore={ /* 2026-12-17 jh-chart-drawpro.js places, paints and edits drawings through this */
    chart:function(){ return chart; }, series:function(){ return mainSeries; }, bars:function(){ return lastBars; },
    drawings:function(){ return drawings; }, tool:function(){ return tool; }, setTool:function(t){ return window.jhSetTool(t); }, finish:function(){ finishTool(); },
    sel:function(id){ if(arguments.length){ selDraw=id||null; renderProps(); drawSVG(); } return selDraw; },
    add:function(d){ drawings.push(d); undo.push({op:"add",id:d.id,item:d}); redo=[]; saveDraw(); drawSVG(); return d; },
    remove:function(id){ var g=drawings.find(function(x){ return x.id===id; }); if(!g) return false; drawings=drawings.filter(function(x){ return x.id!==id; }); undo.push({op:"del",item:g}); if(selDraw===id) selDraw=null; saveDraw(); drawSVG(); renderProps(); return true; },
    save:function(){ saveDraw(); }, redraw:function(){ drawSVG(); },
    opts:function(){ return {dark:dark, lock:lockDraw, hide:hideDraw, magnetMode:magnetMode, stay:stayTool, color:drawColor, w:drawW, symbol:active}; },
    need:needPts, name:toolName, fmt:fmt, uid:uid, toast:toast, alert:function(p){ addAlert(active, p); },
    groups:function(){ return GROUPS; }, rail:function(){ renderRail(); },
    undo:function(){ undoDraw(); }, redo:function(){ redoDraw(); }, history:function(){ return {undo:undo.length, redo:redo.length, last:undo.length?undo[undo.length-1].op:null}; }
  };
  window.jhGetTool=function(){ return tool; }; /* 2026-12-17 the main chart's icon rail (jh-chart-railkit.js) reads the tool */
  window.jhChartTools=function(){ return GROUPS.map(function(g){ return {id:g.id,n:g.n,tools:g.tools.map(function(t){ return [t[0],t[2]]; })}; }); };
  window.jhSetTool=function(t){ if(!allTools().some(function(x){ return x[0]===t; })) return false; tool=t; pending=null; try{ closeFly(); }catch(e){} renderRail(); return true; };
  window.jhSetMode=function(m){ if(m==="_rev"||(!CHG.some(function(t){return t[0]===m;})&&!(typeof fredDef==="function"&&fredDef(m)))) return false; mode=m; renderTf(); if(lastBars.length) paint(lastBars); return true; };
  window.jhGetView=function(){ return {symbol:active,tf:tf,kind:kind,mode:mode,scale:scaleMode,invert:!!invert}; };
  window.jhChgDrawn=function(){ var L=lastChgBars||[]; return L.length?{n:L.length,first:L[0].time,last:L[L.length-1].time}:null; }; /* 2026-12-28: what a change view drew, for live checks */
  /* 2026-12-28 (Khalid: "Also add invert chart tool to my chart"): flip the price axis of the price chart, Alt+I or the Inv button */
  function applyInvert(){
    [chart,chart2,chart3,chart4].forEach(function(c){ if(c) try{ c.priceScale("right").applyOptions({invertScale:!!invert}); }catch(e){} });
    try{ document.documentElement.classList.toggle("jh-inverted", !!invert); }catch(e){}
    try{ drawSVG(); paintPat(); }catch(e){} setTimeout(function(){ try{ drawSVG(); paintPat(); }catch(e){} }, 80);
    try{ window.dispatchEvent(new CustomEvent("jh-invert",{detail:{on:!!invert}})); }catch(e){}
  }
  window.jhSetInvert=function(v){ invert=v==null?!invert:!!v; invSym=active; applyInvert(); saveLay(); return invert; };
  /* watchlist quotes for symbols the warehouse quote endpoint cannot price: the same bar resolver the chart draws with (2026-10-06) */
  window.jhKlines=function(sym,tfId){ return klines(String(sym||""), tfId||"1d", true); };
  window.jhSetScale=function(m){ scaleMode=+m||0; renderTf(); if(lastBars.length) paint(lastBars); saveLay(); };
  window.jhSetTf=function(t){ if(!t) return; tf=t; renderTf(); load(); };
  window.jhSetLayout=function(n){ setLayout(n); renderTf(); };
  window.jhDisplayTicker=displayTicker;
  window.jhLogoColor=logoColor;
  window.jhChartId=chartId;
  window.jhBare=bare;
  window.jhFmt=fmt;
  window.jhFmtBig=fmtBig;
  window.jhNumish=numish;
  window.klines=klines;
  if(window.jhWatchSet) window.jhWatchSet(false);
  ensureCqOsc();
  if(layout>1) setLayout(layout);
  // Row navigation is usable before the remote list catalogue finishes loading.
  bindChartInput();
  loadLists().then(function(){ renderList(); fillStack(); });
  loadIntel(); loadNews();
  TABS.forEach(function(s){ lastPx(s).then(function(px){ if(px){ quotes[s]=px; renderTabs(); } }); });
  load();
  clock(); setInterval(clock,1000);
  liveT=setInterval(tickLive, 15000);
  /* 2026-11-20 (Khalid: "there are a lot of tabs that open automatically but they don't update automatically"): every open
     tab's last price and day change used to be read once, when the page opened, and never again. They are now re-read
     every 30 seconds while auto refresh is on and the page is on screen: US stocks and ETFs in one small /quotes call
     (the 15-minute delayed Polygon snapshot the chart's forming candle is built from), anything that snapshot does not
     carry (crypto, indices, macro series) from its own daily bars. A tab opened later gets its figures within seconds.
     The figures are patched in place, so a click on a tab or its x is never torn down by a refresh. */
  var tabQ={busy:false, at:0, n:0, changed:0, tried:{}, noSnap:{}, src:{}, last:null};
  function tabUsTicker(s){ s=String(s||""); return !observationId(s) && s.indexOf(":")<0 && /^[A-Z]{1,5}([.\-][A-Z])?$/.test(s) && !tabQ.noSnap[s]; }
  function tabQuoteText(q){ var up=q.chg>=0; return fmt(q.last)+" "+(up?"+":"")+(q.chg*100).toFixed(2)+"%"; }
  function paintTabQuotes(){
    var strip=document.getElementById("tabs"); if(!strip) return;
    var tabs=strip.querySelectorAll(".tab[data-id]"), i, missing=false;
    for(i=0;i<tabs.length;i++){
      var q=quotes[tabs[i].getAttribute("data-id")]; if(!q) continue;
      var sp=tabs[i].querySelector("span.up,span.dn");
      if(!sp){ missing=true; break; }
      var txt=tabQuoteText(q), cls=q.chg>=0?"up":"dn";
      if(sp.textContent!==txt) sp.textContent=txt;
      if(sp.className!==cls) sp.className=cls;
    }
    if(missing) renderTabs();
  }
  function tabQuoteSet(s, q, src){
    var old=quotes[s];
    if(!q.spark && old && old.spark) q.spark=old.spark;
    if(!old || old.last!==q.last || old.chg!==q.chg) tabQ.changed++;
    quotes[s]=q; if(bare(s)!==s) quotes[bare(s)]=q;
    tabQ.src[s]=src;
  }
  async function refreshTabQuotes(onlyMissing){
    if(tabQ.busy || replay.on || document.hidden) return; /* 2026-12-17 Khalid: tabs show the live price and day change even with chart auto refresh off */
    tabQ.busy=true;
    try{
      var now=Date.now(), list=TABS.slice().filter(function(s){ return !onlyMissing || !quotes[s]; });
      var us=list.filter(tabUsTicker).slice(0,60), map=null;
      list.forEach(function(s){ tabQ.tried[s]=now; });
      if(us.length){
        try{
          var r=await fetch(PROXY+"/quotes?tickers="+encodeURIComponent(us.map(function(s){ return s.replace("-","."); }).join(",")));
          var d=r.ok?await r.json():null; map=d&&d.tickers?d.tickers:null;
        }catch(e){ map=null; }
        if(map) us.forEach(function(s){
          var q=map[s.replace("-",".")];
          if(!q){ tabQ.noSnap[s]=true; return; }                         /* not a US stock or ETF: its own daily bars from now on */
          if(q.price>0 && q.prevClose>0 && q.dayClose>0) tabQuoteSet(s, {last:q.price, chg:(q.price-q.prevClose)/q.prevClose, chgv:q.price-q.prevClose, at:q.updatedTs||0}, "snapshot");
        });
      }
      /* the rest, and a tab the snapshot gave nothing for yet: daily bars (klines keeps them 60 seconds) */
      var rest=list.filter(function(s){ return !observationId(s) && (!tabUsTicker(s) || !quotes[s]); });
      await Promise.all(rest.map(function(s){ return lastPx(s).then(function(px){ if(px) tabQuoteSet(s, px, "daily bars"); }).catch(function(){}); }));
      if(!onlyMissing) tabQ.at=now;
      tabQ.n++; tabQ.last=now;
      paintTabQuotes();
    }catch(e){}
    tabQ.busy=false;
  }
  function tabQuoteTick(){
    var now=Date.now(), missing=TABS.some(function(s){ return !quotes[s] && !(tabQ.tried[s] && now-tabQ.tried[s]<60000); });
    if(now-tabQ.at>=30000) refreshTabQuotes(false); else if(missing) refreshTabQuotes(true);
  }
  setInterval(tabQuoteTick, 5000);
  document.addEventListener("visibilitychange", function(){ if(!document.hidden) tabQuoteTick(); });
  window.jhTabQuotes=function(){ return {passes:tabQ.n, changed:tabQ.changed, last:tabQ.last, every_ms:30000,
    tabs:TABS.map(function(s){ var q=quotes[s]; return {s:s, last:q?q.last:null, chg:q?q.chg:null, src:tabQ.src[s]||null}; })}; };
  tapeT=setInterval(function(){ if(liveOn && !replay.on && /USDT$|BUSD$|USDC$/.test(resolveSym(active).ticker)) loadTape(false); }, 4000);
  if(window.Notification && Notification.permission==="default") Notification.requestPermission().catch(function(){});
})();
