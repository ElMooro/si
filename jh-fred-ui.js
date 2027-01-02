/* jh-fred-ui.js -- FRED-style "Units" and "Modify frequency" beside the ticker on both charts.
 *
 * Khalid, 2026-12-16: "On my main chart right next to the ticker name and time frame add: value, yoy%, and all these in units from
 * the picture (make sure they actually work and they actually transform the data just like in fred chart) and below it add frequency
 * just like in the picture and again make sure they work just like in fred. Add them to both my main chart and second chart".
 *
 * The math is jh-fred-units.js (window.JHFredUnits), checked against FRED's own output (ops 8114). This file only draws the two
 * menus and hands the choice to each chart:
 *   - main chart (chart.html): registers "fu_<unit>" change modes in JHChartTransforms.DEF and routes them through
 *     JHFredUnits.compute, then calls window.jhSetMode. The engine draws them like its other change views.
 *   - second chart (chart-pro.html): wraps NativeChart.createChart, keeps each pane's main series and its data, and while a unit or
 *     frequency other than Levels/native is picked, hides the price series and draws the transformed line on the same axis.
 * Khalid, 2026-12-17: "On the main chart next to the ticker next value add icons for change from a year ago, % change from a year ago,
 * and in frequency: add W: for Weekly ending Monday, B : for Biweekly ending Monday, M: for Monthly, Q: Quarterly, S: Semiannual,
 * A : Annual . Also keep both drop menu". So the main chart's ticker line also carries one-click icons (QUICK_UNITS, QUICK_FREQS)
 * beside the Units menu; a second click on a lit icon goes back to Levels / the native frequency. Both menus stay as they were.
 * Khalid, 2026-12-17: "Also add any popular char features like this that hedge funds and institutions use to my chart". The main chart's
 * frequency row now also carries one-click pro views that the chart did not have (PRO_QUICK): 3M / 6M annualized rate, Z-score and
 * percentile in the series' own history, drawdown from the record high (math in jh-fred-units.js, PRO_UNITS), plus Log scale and grey
 * US recession bands (NBER, from FRED USREC; Rec is off until clicked and remembered in localStorage jh-main-rec). The same views are in
 * the Units menu under "Pro views". The engine's own change menu already had YTD, From high/low (52 weeks), 20-bar stretch z-score,
 * vs 50/200-bar average and vs SPX, so those are not repeated.
 * FRED's order: the frequency is rolled up first (Average by default, Sum or End of Period), then the unit is applied.
 */
(function () {
  "use strict";
  if (typeof window === "undefined" || window.__jhFredUi) return;
  window.__jhFredUi = "1.11.0";
  var W = window, D = document;
  var PRO = /chart-pro\.html/i.test(location.pathname || "");

  /* shared choice for this page: unit, frequency ("" = native), roll-up method, index date (day number) */
  var sel = { unit: "lin", freq: "", method: "avg", indexDay: null }, baseDay = null;
  var PCT = { pch: 1, pc1: 1, pca: 1, cch: 1, cca: 1, c3a: 1, c6a: 1, pct: 1, ddh: 1 }, SIGNED = { chg: 1, ch1: 1, pch: 1, pc1: 1, pca: 1, cch: 1, cca: 1, c3a: 1, c6a: 1, zsc: 1, ddh: 1, yac: 1, cop: 1, c3y: 1, yzs: 1 };
  var ENGINE_LABEL = { price: "Value", dod: "DoD %", wow: "WoW %", mom: "MoM %", qoq: "QoQ %", yoy: "YoY %", yoyd: "Chg from yr ago", pch: "% Chg", chg: "Change", ytd: "YTD %", fromhigh: "From high", fromlow: "From low", vsspy: "vs SPX" };

  /* one-click icons on the main chart's ticker line (2026-12-17) */
  var QUICK_UNITS = [["ch1", "\u0394YoY", "Change from a year ago"], ["pc1", "%YoY", "Percent change from a year ago"],
    /* 2026-12-27 (Khalid: "add a permanent icon for copp next to yoy and %yoy"): the Turns line's Coppock, always one tap away */
    ["cop", "Copp", "Coppock curve (classic monthly): weighted 10-month average of the 14-month and 11-month % change. The buy signal is a turn up below 0.\n" +
      "Tested since 1996: S&P 500 had 4 signals in 1996-2010 (+2.2% three months later, up 50%) and 2 in 2011-2026 (+5.9%); 78 markets +2.8% and +4.1% vs +3.9% and +4.0% in any month.\n" +
      "Verdict: too few S&P signals to trust and no edge across markets; read it as a picture of the long trend turning."],
    /* 2026-12-28 (Khalid: "Add a permanent icon next to copp for Zscore vs own History and another ucon fit Yoy Zscore vs Its own history
       (to date)"): both one tap away; the Frequency row's Z and the Turns line's YoY Z moved here, so each shows once */
    ["zsc", "Z", "Z-score vs own history, to date: how many standard deviations today sits from the series' own history up to each date (5 years needed; lines at \u22122 and +2).\n" +
      "Prices and other series that grow over the years (all values above 0, growth over 2% a year) are read as the log value against their own long-run trend line; rates, spreads and the rest as the level against its own average.\n" +
      "Tested since 1996 (month-end, 80 markets): at \u22122 or below the next 3 months gained +4.3% (1996-2010) and +5.7% (2011-2026) vs +3.9% and +4.1% in any month, but 10% dips came 39% and 39% of the time vs 37% and 31%; many markets reach \u22122 in the same crashes, so it is weaker than it looks. S&P 500: 14 such months before 2011 (+7.7% three months later), 1 after. At +2 or above: no sell signal.\n" +
      "Verdict: a stretch gauge with a lean toward bounces, not a proven edge."],
    ["yzs", "YoY Z", "YoY z-score: how far today's YoY is from its own history up to that date, in standard deviations (5 years of YoY needed; lines at \u22122 and +2).\n" +
      "Tested since 1996 as a risk gauge (78 markets): below \u22121.5 a dip of more than 10% within 3 months came 51% (1996-2010) and 46% (2011-2026) of the time, vs 37% and 31% in any month; " +
      "above +2 it came 45% and 35%. It did not forecast direction.\n" +
      "Verdict: a risk gauge, not a timing signal."]];
  /* 2027-01-02 (Khalid: "Add whatever other metrics that my system dont have that measure percentage change as cappock" and "Also add any
     trend reversal tools that my system dont have"): one small menu right after YoY Z with the 13 new windows (jh-chart-turnx.js), best record
     first. Each opens in its own window under the chart; its turns show in a strip at the foot of that window, never on the price line. */
  var LIKE_COPP = [["Change, like Copp", [["xrocs", "ROC set (1, 3, 6, 12 months)", "leans right both ways, not proven"], ["xram", "Risk-adjusted momentum", "reference"],
      ["xsroc", "Smoothed ROC", "reference"], ["xpmo", "PMO (DecisionPoint)", "reference"], ["xrmi", "RMI (Altman)", "reference"]]],
    ["Trend reversal", [["xitl", "Ehlers trendline", "reference"], ["xrenko", "Renko turns", "reference"], ["xmasl", "200-day slope turns", "reference"],
      ["xha", "Heikin Ashi turns", "reference"], ["xfail", "Failed breakouts", "reference"], ["xadxpk", "ADX peak (trend tiring)", "reference"],
      ["xroof", "Ehlers roofing filter", "reference"], ["xtline", "Trendline breaks", "reference"]]]];
  var LIKE_COPP_NOTE = "13 tried on daily bars since 1996, the S&P 500 and 82 other markets, 1998, 2008 and 2020 on their own. None did better than chance after its turns; Copp's own turns up did better than any of them. Several turn near the big turns more often than random dates, mostly just after. They add information; Copp stays the rule for buys.";
  var likeOpen = null;
  function likeCoppButton() {
    var b = D.createElement("button"); b.type = "button"; b.className = "jhfu-b jhfu-like"; b.setAttribute("data-jhfu", "1"); b.setAttribute("data-like", "1");
    b.title = "More tools like Copp: percent change and trend reversal (13, each tested since 1996)"; b.textContent = "More \u25be";
    b.addEventListener("click", function (e) {
      e.preventDefault(); e.stopPropagation();
      if (likeOpen) { likeOpen.remove(); likeOpen = null; return; }
      var r = b.getBoundingClientRect(), m = D.createElement("div"); m.className = "jhfu-likem"; m.setAttribute("data-jhfu", "1");
      m.style.cssText = "position:fixed;z-index:2147483000;left:" + Math.max(4, Math.min(r.left, (W.innerWidth || 800) - 290)) + "px;top:" + (r.bottom + 4) + "px;width:280px;max-height:70vh;overflow:auto;background:#0b0b0b;border:1px solid #2c2c2c;border-radius:6px;padding:6px 0;font:500 11.5px/1.45 'IBM Plex Mono',ui-monospace,monospace;color:#e8e8e8;box-shadow:0 6px 24px rgba(0,0,0,.6)";
      var on = {}; try { LIKE_COPP.forEach(function (g) { g[1].forEach(function (t) { if (W.jhIndicatorOn && W.jhIndicatorOn(t[0])) on[t[0]] = 1; }); }); } catch (e2) {}
      var ev = W.jhChartEvidence; if (ev && ev.observations) { var nx = D.createElement("div"); nx.textContent = "These read price bars; on an economic series use Copp, YoY and the Turns line."; nx.style.cssText = "padding:4px 10px;color:#f0b429;font-size:10.5px"; m.appendChild(nx); }
      LIKE_COPP.forEach(function (g) {
        var h = D.createElement("div"); h.textContent = g[0]; h.style.cssText = "padding:4px 10px 2px;color:#8a8a8a;font-size:10px;text-transform:uppercase;letter-spacing:.04em"; m.appendChild(h);
        g[1].forEach(function (t) {
          var it = D.createElement("button"); it.type = "button"; it.setAttribute("data-like-id", t[0]);
          it.style.cssText = "all:unset;box-sizing:border-box;display:flex;justify-content:space-between;gap:8px;width:100%;padding:3px 10px;cursor:pointer" + (on[t[0]] ? ";color:#22d3ee" : "");
          it.innerHTML = "<span>" + t[1] + "</span><span style='color:" + (t[2] === "reference" ? "#6b6b6b" : "#f0b429") + ";font-size:10px;white-space:nowrap'>" + t[2] + "</span>";
          it.addEventListener("mouseenter", function () { it.style.background = "#161616"; }); it.addEventListener("mouseleave", function () { it.style.background = ""; });
          it.addEventListener("click", function (e3) { e3.preventDefault(); e3.stopPropagation(); if (typeof W.jhToggleIndicator === "function") W.jhToggleIndicator(t[0]); if (likeOpen) { likeOpen.remove(); likeOpen = null; } });
          m.appendChild(it);
        });
      });
      var f = D.createElement("div"); f.textContent = LIKE_COPP_NOTE; f.style.cssText = "padding:6px 10px 2px;color:#8a8a8a;font-size:10px;line-height:1.4;border-top:1px solid #1f1f1f;margin-top:4px"; m.appendChild(f);
      D.body.appendChild(m); likeOpen = m;
      var close = function (e4) { if (likeOpen && !likeOpen.contains(e4.target) && e4.target !== b) { likeOpen.remove(); likeOpen = null; D.removeEventListener("mousedown", close, true); D.removeEventListener("touchstart", close, true); } };
      setTimeout(function () { D.addEventListener("mousedown", close, true); D.addEventListener("touchstart", close, true); }, 0);
    });
    return b;
  }
  var QUICK_FREQS = [["wem", "W", "Weekly, ending Monday"], ["bwem", "B", "Biweekly, ending Monday"], ["m", "M", "Monthly"], ["q", "Q", "Quarterly"],
    ["sa", "S", "Semiannual"], ["a", "A", "Annual"]];
  /* one-click pro views on the main chart's frequency row (2026-12-17) */
  var PRO_QUICK = [["unit", "c3a", "3M", "3-month annualized rate of change"], ["unit", "c6a", "6M", "6-month annualized rate of change"],
    ["unit", "pct", "%ile", "Percentile in the series' own history up to each date"],
    ["unit", "ddh", "DD", "Drawdown from the record high"], ["sep"], ["x", "log", "Log", "Log price scale"],
    /* 2026-12-28 (Khalid: "Also add invert chart tool to my chart"): the engine's Invert scale, one press (or Alt+I); a new ticker opens the right way up */
    ["x", "inv", "Inv", "Invert the price scale (Alt+I): the price chart reads upside down, so a fall looks like a rise. Drawings, levels and compared lines flip with it; indicator windows and volume do not. A new ticker opens the right way up."], ["x", "rec", "Rec", "Grey bands for US recessions (NBER, FRED USREC)"]];
  /* YoY turn icons, right under the year-ago icons (2026-12-18, Khalid: "Add all 4 and put icons for them right below yoy icons for easy
     access"). Each title carries its test since 1996: month-end readings, rules looked at on 1996-2010 and checked on 2011-2026, the
     S&P 500, 78 stocks / funds / metals / bitcoin, and 41 US economic series from FRED. Weak ones say so. */
  var TURN_QUICK = [
    ["unit", "yac", "Accel", "YoY acceleration: the YoY now minus the YoY 3 months earlier; crossing 0 means the year change has turned.\n" +
      "Tested since 1996: S&P 500 three months after an up-cross +2.6% (1996-2010) and +3.1% (2011-2026) vs +1.6% and +2.9% in any month; " +
      "78 markets +4.3% and +4.0% vs +3.9% and +4.0%. On economic series it called the next 6 months' YoY direction 55% and 54% (chance about 50%).\n" +
      "Verdict: shows the turn as it happens; it does not forecast the next move."],
    ["unit", "c3y", "3M\u2212Y", "3-month annualized rate minus the YoY. Above 0 means the recent pace is faster than the past year, so the YoY tends to rise.\n" +
      "Tested since 1996: on 41 US economic series it called the YoY's direction 6 months ahead 65% (1996-2010) and 61% (2011-2026), against about 50% by chance; " +
      "35 of 41 beat chance after 2010. On prices the cross gave no edge for the next 3 months (S&P 500 +0.8% and +3.1% vs +1.6% and +2.9%).\n" +
      "Verdict: useful for economic data; for prices use the YoY turn forecast (Fcst)."],
    ["x", "yoyf", "Fcst", "YoY turn forecast pane: where the YoY is heading in 3 and 6 months, by phase, with turn arrows.\n" +
      "Tested since 1996: called the YoY's direction 3 months ahead 71% on economic series, 74% on the S&P 500 and 75% on 78 markets after 2010 (68%, 69% and 74% before). " +
      "For prices it forecasts the YoY line, not the price."]];

  /* Quant icon line, right under the Turns icons (2026-12-19, Khalid: "Test and add all 8"): one press turns each tool's pane
     on or off (Kalman draws on the price). Titles carry the record since 1996 (picked on 1996-2010, checked on 2011-2026); the
     full numbers are on each pane's hover and on /quant-tools.html. */
  var QUANT_QUICK = [
    ["ind", "xmom", "Mom", "12-1 momentum: price change from 12 months ago to 1 month ago, the signal trend-following funds use.\n" +
      "Tested since 1996 on 85 markets: holding only while it is up cut the worst drop (-38% vs -47% after 2010) but did not beat holding after 2010 (next month +1.06% after up signals vs +1.11% after down).\nVerdict: cuts risk, no return edge since 2011."],
    ["ind", "xmomy", "MomYoY", "12-1 momentum's change on a year: today's 12-1 momentum minus its reading 12 months earlier (is the trend gaining or losing strength).\n" +
      "Tested since 1996 on 35 markets, rule picked on 1996-2010: with momentum still up but weaker than a year ago, it turned negative within 6 months 29% of the time vs 21% after 2010 (23% vs 19% before). Half a position while it is negative cut the worst drop on 86% of markets after 2010 (S&P 500 -19% vs -24%) but return per unit of risk was better on only 31%.\nVerdict: an early warning that cuts risk; it does not add return."],
    ["ind", "xvoly", "VolYoY", "Volume change on a year: the last month's average trading volume against the same month a year earlier; green = volume confirms a rising price, red = heavy volume while the price fell.\n" +
      "Tested since 1996 on 82 large US stocks and funds: volume up 25%+ with the price up beat the average by 6.9 pts over the next 3 months after 2010, but only 1.4 pts before (ahead in 48% of quarters); for the S&P 500 it did not time the market.\nVerdict: no tested edge you can rely on; shown for reference."],
    ["ind", "xspry", "Spread", "Price spread: each bar's high minus its low as % of the prior close, averaged over the last month; the window has two views, the spread itself or its % change from a year ago (buttons inside the window).\n" +
      "Tested since 1996 on 83 markets, rule picked on 1996-2010: half a position while the spread is up 50%+ on a year cut the worst drop on 83% of markets after 2010 (S&P 500 -24% vs -34%), but return per unit of risk was better on only 42%.\nVerdict: cuts risk; it does not add return."],
    ["ind", "xvt", "VolT", "Volatility target size: how much of a normal position to hold so it carries its usual risk (normal volatility / GARCH forecast, max 2x).\n" +
      "Tested since 1996 on 82 markets: worst drop smaller on 74% after 2010; S&P 500 worst drop -17% vs -34%, same return per unit of risk.\nVerdict: cuts risk; it does not add return."],
    ["ind", "xgarch", "GARCH", "GARCH(1,1) forecast of the next 21 trading days' volatility.\n" +
      "Tested since 1996: beat last month's volatility on 100% of 82 markets and the exponential average on 99% after 2010 (forecast error 0.30 vs 0.46 and 0.38).\nVerdict: a tested edge."],
    ["ind", "xreg", "Regime", "Market regime: calm, stressed or crisis from a hidden Markov model on S&P 500 daily moves.\n" +
      "Tested since 1996: in the crisis state a dip of more than 5% within a month came 45-53% of the time vs 7-10% when calm; 100/50/25% stocks by state cut the worst drop to -14% vs -34% after 2010 at the same return per unit of risk.\nVerdict: cuts risk."],
    ["ind", "xhurst", "Hurst", "Hurst exponent over 252 bars: above 0.55 trending, below 0.45 snapping back.\n" +
      "Tested since 1996 on 85 markets: trends paid more when it was high in 1996-2010 but less in 2011-2026.\nVerdict: no tested edge; shown for reference."],
    ["ind", "xcarry", "Carry", "Carry: rate gap with the dollar for currencies, 10-year minus 3-month bill for Treasuries, the currency carry basket for anything else.\n" +
      "Tested since 1996: the basket (long the 4 highest payers, short the 4 lowest) scored Sharpe 0.77 in 1996-2010 and 0.50 in 2011-2026.\nVerdict: a tested edge."],
    ["ind", "kalm", "Kalman", "Kalman trend line on the price, green while its slope is up.\n" +
      "Tested since 1996: turned 26 trading days after big S&P 500 tops and bottoms vs 34 for the 200-day average; S&P worst drop -22% vs -34% after 2010 with half the switches of the 200-day average.\nVerdict: cuts risk; no return edge on single stocks."],
    ["ind", "xcvar", "CVaR", "CVaR: the average loss on the worst 5% of days (filtered historical simulation).\n" +
      "Tested since 1996 on 85 markets: losses passed its VaR on 5.07% of days after 2010 (right = 5%) and averaged 1.01x its CVaR (right = 1); the normal curve understates tails (1.17x).\nVerdict: a tested edge."],
    /* second batch (2026-12-19 04:49 UTC, Khalid: "I loveeeee these mathematical formulas keep adding whatever ones that you think
       would improve my system"); records = qt_records.RECORD_MORE, full numbers on each pane's hover and on /quant-tools.html */
    ["ind", "xvrp", "VRP", "Volatility risk premium: the VIX minus GARCH's forecast of the S&P 500's next 21 days' volatility.\n" +
      "Tested since 1996: holding the S&P 500 only while it is above 0 made 11.3% a year vs 11.7% holding after 2010 while invested 84% of the time (Sharpe 0.79 vs 0.73, worst drop -20% vs -34%), and 8.1% vs 4.9% in 1996-2010.\nVerdict: a tested edge."],
    ["ind", "xcorr", "Corr", "Correlation with the S&P 500 over the next 3 months (exponential average blended with 10 years) and the crash link: the move on the S&P's worst 5% of days.\n" +
      "Tested since 1996 on 73 markets: beat last year's correlation on 96% after 2010 (average miss 0.139 vs 0.148); the crash link ranked next year's crash-day losses as well as beta (0.83).\nVerdict: a tested edge."],
    ["ind", "xcusum", "CUSUM", "Trend breaks (CUSUM): daily moves over their own GARCH volatility, added up until they pass 12 standard deviations down (break down) or up.\n" +
      "Tested since 1996 on 64 markets: half a position after a break down cut the worst drop on 95% of markets after 2010 (median 9 pts) but raised return per unit of risk on only 30%.\nVerdict: cuts risk; it does not add return."],
    ["ind", "xcred", "Credit", "Credit spread trend: the ICE BofA CCC & lower high-yield spread (the riskiest junk bonds), against its 1-year average.\n" +
      "Tested since 1998 (CCC history starts at the end of 1996): half the S&P 500 while widening cut the worst drop to -20% vs -34% in 2011-2026 (Sharpe 0.84 vs 0.73, 9.5% vs 11.7% a year; the Baa version: -21%, 0.77, 9.0%); dips of 5%+ came 11.2% of the time while widening vs 7.6%.\nVerdict: cuts risk."],
    ["ind", "xpain", "Pain", "Drawdown from the high and the Ulcer index, with the Martin, Sortino and Calmar ratios.\n" +
      "Tested since 1996 on 74 markets: the Ulcer index ranked next year's worst drops (0.57) but plain volatility did better (0.72); ranking by the ratios did not pick next year's winners in 1996-2010.\nVerdict: no tested edge; shown for reference."],
    ["ind", "xfrag", "Frag", "Fragility: absorption ratio shift across 41 large US stocks and financial turbulence across 13 markets (Kritzman's systemic risk measures).\n" +
      "Tested since 1996: halving the S&P 500 on a high absorption shift worked in 1996-2010 (Sharpe 0.50 vs 0.33) but not after (0.68 vs 0.73); turbulence added nothing beyond last month's volatility.\nVerdict: no tested edge; shown for reference."],
    /* picking models (2026-12-19 06:27 UTC, Khalid: "Next batch is hedge funds and institutional investors tools to pick up stock and
       etfs and different asset classes"): the stock's ranks on the justhodl-pick-models blends; every model's record on /pick-models.html */
    ["ind", "xpick", "Picks", "Picking models: where this S&P 500 stock ranks each month since 1996 on the value + momentum + quality blend (green) and the defensive blend (blue), 100 = best.\n" +
      "Tested since 1996 on S&P 500 members (top fifth held a month): the value + momentum + quality blend beat all members in 1996-2010 and again in 2011-2026 (about +1.6 points a year: 13.5% vs 11.9%); the defensive blend (value, momentum, quality, low beta) cut the worst fall from 2011 to about -20% vs -27% at the same return.\n" +
      "Verdict: value + momentum + quality = tested edge; defensive = cuts risk. All 17 models, with ETFs, countries, commodities and bonds, on /pick-models.html."],
    /* third batch (2026-12-19 12:57 UTC, Khalid: "Add more proven hedge funds and institutional investors tools that my system dont
       have. Start with the most popular ones"): six timing tools; records = qt_records.RECORD_TIMING, numbers on each pane's hover */
    ["ind", "xcal", "Cal", "Calendar effects: this chart's moves on turn-of-month days (last trading day + first 3) and FOMC announcement days against other days, with the next dates.\nTested on the S&P 500 since 1996: FOMC days averaged +36.5 bp vs +2.4 bp in 1996-2010 but +11.4 vs +5.5 in 2011-2026; turn of month +9.8 vs +2.0, then +6.2 vs +5.5; the Santa window and November-April faded too.\nVerdict: no tested edge since 2011; shown for reference."],
    ["ind", "xvts", "VIXc", "VIX term structure: the VIX over the 3-month VIX; above 1 (backwardation) = short-dated fear is high.\nTested since 2008 (the 3-month VIX starts in Dec 2007): cash while at or above 1 made 11.9% a year vs 14.2% holding in 2016-2026 with Sharpe 0.72 vs 0.7 and a worst drop of -29.0% vs -33.7%; recent panics bounced fast (+9.23% in 3 months after backwardation).\nVerdict: cuts risk a little; it does not add return."],
    ["ind", "xskew", "SKEW", "SKEW: Cboe's index of priced crash risk in S&P 500 options, with its percentile since 1990.\nTested since 1996: the top fifth was followed by 2.96% in 3 months vs 1.01% for the bottom fifth in 1996-2010 but 1.7% vs 4.94% in 2011-2026, and dips of 5%+ were no more common after high readings.\nVerdict: no tested edge; shown for reference."],
    ["ind", "xrai", "RiskOn", "Risk appetite: seven-part risk-on / risk-off index (stocks vs Treasuries, small vs large, copper vs gold, Aussie dollar vs yen, cyclicals vs defensives, credit, VIX).\nTested since 1996: dips of 5%+ came 23.2% of the time in its lowest fifth vs 14.7% overall after 2010 (34.0% vs 22.5% before), but returns there were higher too; cutting stocks below 0 lost return in 1996-2010.\nVerdict: a risk gauge, no timing edge."],
    ["ind", "xval", "CAPE", "CAPE valuation: Shiller's cyclically adjusted P/E, the excess CAPE yield and the 10-year real return it forecasts.\nTested since 1996: the 10-year forecast explained 52% of what followed for forecasts made in 1996-2010 but did worse than the plain average for 2011-2016 (actual beat it by 4.7 pts a year).\nVerdict: no timing edge; a long-run reference."],
    ["ind", "xliq", "Liq", "Fed net liquidity: Fed balance sheet minus the Treasury's account minus reverse repos, with its 4-week change.\nTested since 2003: holding the S&P 500 only the week after a 4-week rise scored Sharpe 0.4 vs 0.37 in 2003-2012 and 0.85 vs 0.79 in 2013-2026 (12.4% vs 14.0% a year, invested 56% of weeks).\nVerdict: a small tested edge in return per unit of risk."],
    /* combined score (2026-12-19 14:02 UTC, Khalid: "Build all six"): justhodl-combined-score, every market and the full record on
       /combined-score.html */
    ["ind", "xscore", "Score", "Combined score: every tested tool blended into one 0-100 read per market, each tool weighted by its 1996-2010 edge and frozen; 70 and up = buy, 30 and under = sell.\n" +
      "Tested on 2011-2026, which it never saw: markets read buy made 11.9% a year over cash in the next month vs 6.4% for sell reads; the top third of 52 markets made 13.3% a year vs 9.3% for all (Sharpe 0.86 vs 0.76). Used to sit in cash on its own market it cut the median worst fall (-33% to -25%) but not return.\n" +
      "Verdict: a tested edge for ranking markets. S&P 500 stocks use the picking models' value + momentum + quality rank (blending more tools did not beat it)."],
    /* S&P 500 earnings growth desk (2026-12-19 15:37 UTC, Khalid: "Add an icon under go that tracks different companies sp500
       earnings growth or flat or dump", then "Also add Dxy as indicator"): justhodl-earnings-growth, /earnings-growth.html */
    ["ind", "xeps", "EPS", "S&P 500 earnings breadth: how many members have growing (above +5%), flat or falling (below \u22125%) earnings over their last four quarters against the four before, every month since 1996, with S&P 500 earnings growth on a year. On a stock it adds that company's read.\n" +
      "Each breadth and growth gauge was tested as a rule for holding the S&P 500 (picked on 1996-2010, checked on 2011-2026); the pane's hover carries each record.\n" +
      "Every company, sectors and the gauges funds watch: /earnings-growth.html"],
    ["ind", "xdxy", "DXY", "Dollar index (DXY) against S&P 500 earnings growth: the dollar's change on a year (ICE weights on the Federal Reserve's exchange rates) and earnings growth on a year, monthly since 1990.\n" +
      "Tested since 1996 as a lead for earnings growth 6 and 12 months out and as a rule for holding the S&P 500 (picked on 1996-2010, checked on 2011-2026); the pane's hover carries the record."],
    /* Market regime verdict (2026-12-20; Khalid, 2026-12-19 17:48 UTC: "consolidate all my engines to be able to come up with one
       unified decision ... risk on , risk off, inflation, deflation etc"): justhodl-regime-verdict, /regime-verdict.html */
    ["ind", "xrgm", "Verdict", "Market regime verdict: one call from every engine. Bars: the risk score (green = risk on, red = risk off); lines: the inflation and growth scores, monthly since 1996, the same on every chart.\n" +
      "Each of 83 readings (quant tools, combined score, beta vs leaders, earnings growth, the regime engine, the regime board, US cycle, FRED) is weighted by its tested edge on 1996-2010 and judged on 2011 onward: the inflation call held up, the risk call cuts risk (risk-off months came before more 7% falls), growth is a weak edge.\n" +
      "Every reading, each axis and the full record: /regime-verdict.html"]];

  function U() { return W.JHFredUnits || null; }
  function isDefault() { return (sel.unit || "lin") === "lin" && !sel.freq; }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function methodLabel(m) { var M = U() ? U().METHODS : []; for (var i = 0; i < M.length; i++) if (M[i][0] === m) return M[i][1]; return "Average"; }
  function selFor(points) {
    var s = { unit: sel.unit, freq: sel.freq, method: sel.method };
    if (sel.unit === "idx" && sel.indexDay != null) s.indexTime = sel.indexDay * 86400;
    return s;
  }
  /* the period the index really rests on (after a roll-up it is the period holding the chosen date) */
  function noteBase(r) { var p = r && r.points && r.points[0]; baseDay = sel.unit === "idx" && p && p.base_time != null && U() ? U().dayOf(p.base_time) : null; }
  function shortLabel() {
    var fu = U(); if (!fu) return "Value";
    var t = fu.shortLabel(sel.unit);
    if (sel.unit === "idx" && sel.indexDay != null) t = "Index " + fu.iso(baseDay != null ? baseDay : sel.indexDay) + "=100";
    return t;
  }
  function fmtNum(v, unit) {
    if (v == null || !isFinite(v)) return "";
    if (Math.abs(v) < 1e-9) v = 0;
    var a = Math.abs(v), t = a >= 1e6 ? v.toLocaleString("en-US", { maximumFractionDigits: 0 }) : a >= 1000 ? v.toLocaleString("en-US", { maximumFractionDigits: 2 }) : a >= 1 ? v.toFixed(2) : a >= 0.01 ? v.toFixed(4) : String(+v.toPrecision(4));
    return (SIGNED[unit] && v > 0 ? "+" : "") + t + (PCT[unit] ? "%" : "");
  }

  /* ---------------- styles + popup menu ---------------- */
  function css() {
    if (D.getElementById("jhfu-css")) return;
    var st = D.createElement("style"); st.id = "jhfu-css";
    st.textContent =
      ".jhfu-u{display:inline-flex;align-items:center;gap:4px;margin-left:8px;vertical-align:middle;pointer-events:auto}" +
      ".jhfu-b{all:unset;box-sizing:border-box;cursor:pointer;pointer-events:auto;display:inline-flex!important;align-items:center;gap:3px;font:600 11px/1.5 'IBM Plex Mono',ui-monospace,monospace;color:#e8e8e8;background:#0c0c0c;border:1px solid #2c2c2c;border-radius:4px;padding:0 6px!important;white-space:nowrap}" +
      ".jhfu-b:hover,.jhfu-b.open{border-color:#22d3ee;color:#fff}.jhfu-b.on{color:#22d3ee;border-color:#0e7490}" +
      ".jhfu-b i{font-style:normal;opacity:.6;font-size:9px}" +
      ".jhfu-q{display:inline-flex;align-items:center;gap:2px;margin-left:4px;flex-wrap:wrap;pointer-events:auto}" +
      ".jhfu-q.jhfu-ql{display:flex;margin:3px 0 2px;width:max-content}" +
      ".jhfu-q .jhfu-b{padding:0 4px!important;min-width:18px;justify-content:center;font-weight:600;font-size:10.5px}" +
      ".jhfu-q .jhfu-sep{width:1px;height:12px;background:#2c2c2c;margin:0 3px}" +
      ".jhfu-q .jhfu-b.off{opacity:.3;cursor:default}.jhfu-q .jhfu-b.off:hover{border-color:#2c2c2c;color:#e8e8e8}" +
      ".jhfu-q .jhfu-b.jhfu-r{color:#ff1744;border-color:#7f1d1d;font-weight:700;margin-left:3px}.jhfu-q .jhfu-b.jhfu-r:hover{color:#ff5c7a;border-color:#ff1744}" +
      ".jhfu-f{display:flex;align-items:center;gap:6px;margin-top:3px;font:500 10.5px/1.5 'IBM Plex Mono',ui-monospace,monospace;color:#8a8a8a;pointer-events:auto;flex-wrap:wrap}" +
      ".jhfu-f .jhfu-b{font-weight:500;font-size:10.5px}.jhfu-v{color:#cfcfcf;font-weight:600}" +
      ".jhfu-fc{margin-left:6px;color:#22d3ee;font-weight:600;white-space:nowrap}.jhfu-q.jhfu-t{flex-basis:100%;margin-left:0}.jhfu-tl{margin-right:4px;color:#8a8a8a}.jhfu-q.jhfu-t .jhfu-b{color:#7dd3fc}.jhfu-q.jhfu-t .jhfu-b.on{color:#22d3ee}" +
      /* 1.5.11 (Khalid, 2026-12-20 14:21 UTC): a small eye beside Turns, Quant and Frequency shows or hides that row's icons */
      ".jhfu-eye{all:unset;cursor:pointer;box-sizing:border-box;display:inline-flex;align-items:center;justify-content:center;width:16px;height:14px;margin:0 4px 0 -2px;font-size:11px;line-height:1;color:#22d3ee;border-radius:3px;flex:none}.jhfu-eye:hover{background:#151515}.jhfu-eye.off{color:#5a5a5a}" +
      /* 1.6.0: verdict groups; a reference icon that is on stays in view while the group is closed */
      ".jhfu-gl{margin:0 3px 0 5px;font-size:9.5px;letter-spacing:.02em;white-space:nowrap}.jhfu-gp{color:#22c55e}.jhfu-gr{color:#38bdf8}" +
      ".jhfu-t .jhfu-rt{all:unset;box-sizing:border-box;cursor:pointer;margin:0 3px 0 6px;padding:0 6px!important;width:auto!important;border:1px dashed #3a3a3a;border-radius:3px;font-size:10px;color:#9a9a9a;white-space:nowrap}.jhfu-t .jhfu-rt:hover,.jhfu-t .jhfu-rt:focus-visible{color:#e8e8e8;border-color:#6a6a6a}" +
      ".jhfu-q.jhfu-t .jhfu-b.jhfu-rf:not(.on){color:#8f8f8f}.jhfu-rfc>.jhfu-rf:not(.on){display:none!important}.jhfu-t.jhfu-hid>.jhfu-gl,.jhfu-t.jhfu-hid>.jhfu-rt{display:none!important}" +
      ".jhfu-t.jhfu-hid>.jhfu-b,.jhfu-t.jhfu-hid>.jhfu-fc,.jhfu-t.jhfu-hid>.jhfu-sep,.jhfu-f.jhfu-hidf>.jhfu-b,.jhfu-f.jhfu-hidf>.jhfu-p,.jhfu-f.jhfu-hidf>.jhfu-v{display:none!important}" +
      ".jhfu-fold{display:none!important}@media(max-width:620px){.jhfu-fold{display:inline-flex!important}.jhfu-folded #legend .jhfu-ql,.jhfu-folded #legend .jhfu-f{display:none!important}" +
      "html:not(.jhfu-folded) #legend .jhfu-f,html:not(.jhfu-folded) #legend .jhfu-ql{background:rgba(0,0,0,.82)}html[data-theme=light]:not(.jhfu-folded) #legend .jhfu-f,html[data-theme=light]:not(.jhfu-folded) #legend .jhfu-ql{background:rgba(255,255,255,.88)}}" +
      ".jhfu-pin{display:none!important;align-items:center;gap:2px;margin-left:3px;pointer-events:auto}.jhfu-pin .jhfu-b{padding:0 4px!important;min-width:18px;justify-content:center;font-weight:600;font-size:10.5px}" +
      "@media(max-width:620px){.jhfu-folded #legend .jhfu-pin{display:inline-flex!important}}" +
      ".jhfu-invb{display:none!important;pointer-events:auto}html.jh-inverted #legend .jhfu-invb{display:inline-flex!important;background:#ffb300!important;color:#000!important;border-color:#ffb300!important;font-weight:700}" +
      "@media(max-width:620px){#legend .jhfu-invb .jhfu-invw{display:none}html.jh-inverted.jhfu-folded #legend .jhfu-u>.jhfu-invb{display:none!important}" +
      ".jhfu-folded #legend .leg-sym{position:relative;margin-bottom:26px}.jhfu-folded #legend .jhfu-pin{position:absolute;left:0;top:calc(100% + 4px);white-space:nowrap;z-index:9}}" +
      "html.jh-inverted #chart::after{content:'';position:absolute;inset:0;border:2px solid rgba(255,179,0,.85);pointer-events:none;z-index:30}" +
      ".jhfu-m{position:fixed;z-index:2147483000;min-width:230px;max-width:min(92vw,380px);max-height:70vh;overflow:auto;background:#050505;border:1px solid #2f2f2f;border-radius:6px;box-shadow:0 10px 30px rgba(0,0,0,.7);padding:4px;font:12px/1.4 'IBM Plex Sans',system-ui,sans-serif;color:#e6e6e6}" +
      ".jhfu-m .h{font:600 10px/1 'IBM Plex Mono',monospace;letter-spacing:.06em;text-transform:uppercase;color:#7a7a7a;padding:8px 8px 4px}" +
      ".jhfu-m button{all:unset;box-sizing:border-box;display:block;width:100%;cursor:pointer;padding:6px 8px;border-radius:4px;color:#e6e6e6}" +
      ".jhfu-m button:hover{background:#151515}.jhfu-m button.on{color:#22d3ee}.jhfu-m button.on:before{content:'\\2713  '}" +
      ".jhfu-m .note{padding:6px 8px;color:#8a8a8a;font-size:11px}.jhfu-m input{background:#0d0d0d;color:#eee;border:1px solid #333;border-radius:4px;padding:3px 6px;font:12px 'IBM Plex Mono',monospace}";
    (D.head || D.documentElement).appendChild(st);
  }
  /* 1.7.0 (2026-12-22): on a phone the icon rows lay over half of the candles. They fold into one "Tools" button beside the units menu;
     a tap opens every row in its usual order and the choice is remembered on this device. Wider screens are as they were. */
  var FOLD_KEY = "jhfu_phone_open";
  function foldOpen() { try { return (W.localStorage && W.localStorage.getItem(FOLD_KEY)) === "1"; } catch (e) { return false; } }
  function foldButton() {
    var b = D.createElement("button"), root = D.documentElement, n = 0; b.type = "button"; b.className = "jhfu-b jhfu-fold";
    function show() {
      var open = foldOpen();
      if (root && root.classList) root.classList.toggle("jhfu-folded", !open);
      var h = "Tools" + (n ? " " + n : "") + " <i>" + (open ? "&#9652;" : "&#9662;") + "</i>";
      if (b.__h !== h) { b.__h = h; b.innerHTML = h; b.title = open ? "Fold the icon rows" : "Open the Turns, Quant and Frequency icons"; b.setAttribute("aria-expanded", open ? "true" : "false"); }
    }
    ["mousedown", "pointerdown", "touchstart", "dblclick"].forEach(function (ev) { b.addEventListener(ev, function (e) { e.stopPropagation(); }, { passive: true }); });
    b.addEventListener("click", function (e) {
      e.preventDefault(); e.stopPropagation();
      try { W.localStorage && W.localStorage.setItem(FOLD_KEY, foldOpen() ? "0" : "1"); } catch (e2) {}
      show();
    });
    b.lit = function (k) { if (k !== n) { n = k; show(); } };
    show();
    return b;
  }
  var ROWS_KEY = "jhfu_rows";
  function rowsHidden() { try { return JSON.parse((W.localStorage && W.localStorage.getItem(ROWS_KEY)) || "{}") || {}; } catch (e) { return {}; } }
  function eye(host, key, name, cls) {
    /* the eye stays when the row's icons are hidden, so one more click brings them back; saved on this device */
    var b = D.createElement("button"); b.type = "button"; b.className = "jhfu-eye"; b.setAttribute("data-jhrow", key);
    function show(hid) {
      host.classList.toggle(cls, hid); b.classList.toggle("off", hid);
      b.textContent = hid ? "\u25cb" : "\u25c9"; b.title = (hid ? "Show the " : "Hide the ") + name + " icons";
      b.setAttribute("aria-pressed", hid ? "false" : "true");
    }
    show(!!rowsHidden()[key]);
    ["mousedown", "pointerdown", "touchstart", "dblclick"].forEach(function (ev) { b.addEventListener(ev, function (e) { e.stopPropagation(); }, { passive: true }); });
    b.addEventListener("click", function (e) {
      e.preventDefault(); e.stopPropagation();
      var h = rowsHidden(); h[key] = !h[key]; if (!h[key]) delete h[key];
      try { W.localStorage && W.localStorage.setItem(ROWS_KEY, JSON.stringify(h)); } catch (e2) {}
      show(!!h[key]);
    });
    return b;
  }
  /* 1.6.0 (Khalid, 2026-12-21 22:02 UTC, "Build all three": proven tools first, the ones that showed no edge in a reference group):
     the Turns and Quant icons in groups by today's test verdicts (jh-tool-verdicts.js, data/tool-verdicts.json): proven, then cuts
     risk, then "Reference n", which opens and closes with one click (remembered on this device). A lit icon always stays in view, no
     icon is ever removed, and without the document the line keeps its old order. */
  var REF_KEY = "jhfu_ref";
  function refOpen() { try { return JSON.parse((W.localStorage && W.localStorage.getItem(REF_KEY)) || "{}") || {}; } catch (e) { return {}; } }
  function verdictGroups(host, key) {
    function tag(cls2, text, title) { var x = D.createElement("span"); x.className = "jhfu-gl " + cls2; x.textContent = text; x.title = title; return x; }
    function arrange() {
      var TV = W.JHToolVerdicts; if (!TV || !TV.groupIcons) return;
      var by = {}, ids = [];
      Array.prototype.forEach.call(host.children, function (c) { if (c.__q) { by[c.__q.id] = c; } });
      host.__ids = host.__ids || Object.keys(by); ids = host.__ids;
      var g = TV.groupIcons(ids); if (!g) return;
      Array.prototype.slice.call(host.children).forEach(function (c) { if (c.classList.contains("jhfu-gl") || c.classList.contains("jhfu-rt")) host.removeChild(c); });
      var rest = Array.prototype.filter.call(host.children, function (c) { return !c.__q && !c.classList.contains("jhfu-tl") && !c.classList.contains("jhfu-eye"); });
      function put(id, ref) { by[id].classList.toggle("jhfu-rf", ref); host.appendChild(by[id]); }
      if (g.proven.length) { host.appendChild(tag("jhfu-gp", "Proven", "Held up in testing on years they had not seen")); g.proven.forEach(function (id) { put(id, false); }); }
      if (g.risk.length) { host.appendChild(tag("jhfu-gr", "Cuts risk", "Made the falls smaller in testing, without adding return")); g.risk.forEach(function (id) { put(id, false); }); }
      if (g.ref.length) {
        var t = D.createElement("button"); t.type = "button"; t.className = "jhfu-rt"; t.setAttribute("data-jhref", key);
        var show = function (open) {
          host.classList.toggle("jhfu-rfc", !open); t.textContent = "Reference " + g.ref.length + (open ? " \u25be" : " \u25b8"); t.setAttribute("aria-expanded", open ? "true" : "false");
          t.title = (open ? "Hide" : "Show") + " the " + g.ref.length + " tools that were tested and showed no edge";
        };
        show(!!refOpen()[key]);
        ["mousedown", "pointerdown", "touchstart", "dblclick"].forEach(function (ev) { t.addEventListener(ev, function (e) { e.stopPropagation(); }, { passive: true }); });
        t.addEventListener("click", function (e) {
          e.preventDefault(); e.stopPropagation();
          var o = refOpen(); o[key] = !o[key]; if (!o[key]) delete o[key];
          try { W.localStorage && W.localStorage.setItem(REF_KEY, JSON.stringify(o)); } catch (e2) {}
          show(!!o[key]);
        });
        host.appendChild(t); g.ref.forEach(function (id) { put(id, true); });
      } else host.classList.remove("jhfu-rfc");
      rest.forEach(function (c) { host.appendChild(c); });
    }
    if (W.JHToolVerdicts) { W.JHToolVerdicts.on(arrange); return; }
    if (!W.__jhTvWait) {
      W.__jhTvWait = [];
      if (D.head && D.head.appendChild) {
        var sc = D.createElement("script"); sc.src = "/jh-tool-verdicts.js?v=20261221a"; sc.defer = true;
        sc.onload = function () { var TV = W.JHToolVerdicts; if (!TV) return; W.__jhTvWait.forEach(function (f) { TV.on(f); }); W.__jhTvWait = []; if (TV.watchMenu) TV.watchMenu(); };
        D.head.appendChild(sc);
      }
    }
    W.__jhTvWait.push(arrange);
  }
  var menuEl = null, menuBtn = null;
  function closeMenu() { if (menuEl) { menuEl.remove(); menuEl = null; } if (menuBtn) { menuBtn.classList.remove("open"); menuBtn = null; } }
  function openMenu(btn, html, onPick) {
    closeMenu(); css();
    menuEl = D.createElement("div"); menuEl.className = "jhfu-m"; menuEl.setAttribute("data-jh-findbar", "1"); menuEl.innerHTML = html;
    D.body.appendChild(menuEl); menuBtn = btn; btn.classList.add("open");
    var r = btn.getBoundingClientRect(), mw = menuEl.offsetWidth, mh = menuEl.offsetHeight;
    var left = Math.max(6, Math.min(r.left, W.innerWidth - mw - 6)), top = r.bottom + 4;
    if (top + mh > W.innerHeight - 6) top = Math.max(6, r.top - mh - 4);
    menuEl.style.left = left + "px"; menuEl.style.top = top + "px";
    menuEl.addEventListener("click", function (e) {
      var b = e.target.closest("button[data-v]"); if (!b) return;
      e.preventDefault(); e.stopPropagation();
      var k = b.getAttribute("data-k"), v = b.getAttribute("data-v"); closeMenu(); onPick(k, v);
    });
    menuEl.addEventListener("change", function (e) {
      var inp = e.target; if (!inp || inp.getAttribute("data-k") !== "indexDate" || !inp.value) return;
      var d = U().dayOf(inp.value); if (isFinite(d)) { closeMenu(); onPick("indexDate", d); }
    });
  }
  D.addEventListener("mousedown", function (e) { if (menuEl && !menuEl.contains(e.target) && !(menuBtn && menuBtn.contains(e.target))) closeMenu(); }, true);
  D.addEventListener("keydown", function (e) { if (e.key === "Escape") closeMenu(); });

  function unitsMenu(pro) {
    var fu = U(), h = "<div class=h>Units</div>";
    fu.UNITS.forEach(function (u) { h += "<button data-k=unit data-v='" + u[0] + "' class='" + (u[0] === sel.unit ? "on" : "") + "'>" + esc(u[1]) + "</button>"; });
    if (pro && fu.PRO_UNITS) {
      h += "<div class=h>Pro views</div>";
      fu.PRO_UNITS.forEach(function (u) { h += "<button data-k=unit data-pro=1 data-v='" + u[0] + "' class='" + (u[0] === sel.unit ? "on" : "") + "'>" + esc(u[1]) + "</button>"; });
    }
    if (sel.unit === "idx") h += "<div class=note>Index date <input type=date data-k=indexDate value='" + (sel.indexDay != null ? fu.iso(sel.indexDay) : "") + "'></div>";
    return h;
  }
  function freqMenu(native) {
    var fu = U(), ch = fu.choices(native), h = "<div class=h>Modify frequency</div>";
    h += "<button data-k=freq data-v='' class='" + (!sel.freq ? "on" : "") + "'>" + esc(native.label) + " (native)</button>";
    ch.forEach(function (c) { h += "<button data-k=freq data-v='" + c.id + "' class='" + (c.id === sel.freq ? "on" : "") + "'>" + esc(c.label) + "</button>"; });
    if (!ch.length) h += "<div class=note>" + (native.intraday ? "Pick a daily or longer time frame to roll this series up." : "This is the lowest frequency; FRED only rolls a series up.") + "</div>";
    return h;
  }
  function methodMenu() {
    var h = "<div class=h>Aggregation method</div>";
    U().METHODS.forEach(function (m) { h += "<button data-k=method data-v='" + m[0] + "' class='" + (m[0] === sel.method ? "on" : "") + "'>" + esc(m[1]) + "</button>"; });
    return h;
  }
  /* a quick frequency icon only rolls up: it is live when FRED would list it for this series */
  function freqOk(id, native) {
    var fu = U(); if (!fu || !native) return false;
    var ch = fu.choices(native); for (var i = 0; i < ch.length; i++) if (ch[i].id === id) return true;
    return false;
  }
  function pick(k, v, points) {
    if (k === "unit") {
      sel.unit = v;
      if (v === "idx" && sel.indexDay == null) {
        /* FRED asks for a date; the first point of the plotted series is the default, the date box moves it */
        var fu = U(), first = points && points.length ? fu.dayOf(points[0].time) : null; sel.indexDay = isFinite(first) ? first : null;
      }
    } else if (k === "freq") sel.freq = v;
    else if (k === "method") sel.method = v;
    else if (k === "indexDate") sel.indexDay = v;
  }

  /* DOM writes only when something changed, so the legend's MutationObserver never feeds itself */
  function set(el, html) { if (el.__h !== html) { el.__h = html; el.innerHTML = html; } }
  function cls(el, c, on) { if (el.classList.contains(c) !== !!on) el.classList.toggle(c, !!on); }
  /* builds the two controls; get() returns {points, native, last, engineMode} for the series on screen */
  /* quick: true for the main chart's icons; xtra: {log:{on,toggle}, rec:{on,toggle}} for its Log and Rec icons */
  function controls(get, apply, quick, xtra) {
    var wrap = D.createElement("span"); wrap.className = "jhfu-u"; wrap.setAttribute("data-jhfu", "1");
    var ub = D.createElement("button"); ub.type = "button"; ub.className = "jhfu-b"; ub.title = "Units (FRED): Levels, Change, Percent Change, from Year Ago, annual rates, Index";
    wrap.appendChild(ub);
    var qs = null, qb = [], fold = null;
    if (quick) {
      fold = foldButton(); wrap.appendChild(fold);
      /* phone (2026-12-27): with the icon rows folded, YoY, %YoY and Copp still sit on the ticker line */
      var pin = D.createElement("span"); pin.className = "jhfu-pin"; pin.setAttribute("data-jhfu", "1");
      QUICK_UNITS.forEach(function (q) {
        var b = D.createElement("button"); b.type = "button"; b.className = "jhfu-b"; b.title = q[2]; b.textContent = q[1];
        b.setAttribute("data-q", "unit:" + q[0]); b.__q = { kind: "unit", id: q[0] }; pin.appendChild(b); qb.push(b);
      });
      pin.appendChild(likeCoppButton());
      wrap.appendChild(pin);
      /* 2026-12-28: while the scale is inverted a lit badge says so on every screen size; a tap turns it back. On a folded phone the
         five pinned icons and this badge sit on their own line under the ticker */
      var mkInv = function () {
        var x = D.createElement("button"); x.type = "button"; x.className = "jhfu-b jhfu-invb"; x.setAttribute("data-jhfu", "1"); x.setAttribute("data-inv", "1");
        x.title = "The price scale is inverted: up on the chart is down in price. Tap to turn it back (Alt+I)."; x.innerHTML = "\u21c5<span class=jhfu-invw> Inverted</span>";
        x.addEventListener("click", function (e) { stop(e); if (typeof W.jhSetInvert === "function") W.jhSetInvert(false); });
        return x;
      };
      wrap.appendChild(mkInv()); pin.appendChild(mkInv());
      qs = D.createElement("span"); qs.className = "jhfu-q"; qs.setAttribute("data-jhfu", "1");
      var mk = function (kind, q) {
        var b = D.createElement("button"); b.type = "button"; b.className = "jhfu-b"; b.title = q[2]; b.textContent = q[1];
        b.setAttribute("data-q", kind + ":" + q[0]); b.__q = { kind: kind, id: q[0] };
        qs.appendChild(b); qb.push(b); return b;
      };
      QUICK_UNITS.forEach(function (q) { mk("unit", q); });
      qs.appendChild(likeCoppButton());
      var sep = D.createElement("span"); sep.className = "jhfu-sep"; qs.appendChild(sep);
      QUICK_FREQS.forEach(function (q) { mk("freq", q); });
      if (xtra && xtra.reset) {
        /* red R (2026-12-17): back to the chart exactly as it was before the first icon was clicked */
        var rb = mk("x", ["reset", "R", "Reset: back to the candles exactly as they were before the icons"]); rb.classList.add("jhfu-r");
      }
      wrap.appendChild(qs);
    }
    var row = D.createElement("div"); row.className = "jhfu-f"; row.setAttribute("data-jhfu", "1");
    row.innerHTML = "<span>Frequency</span>";
    if (quick) row.appendChild(eye(row, "f", "Frequency", "jhfu-hidf"));
    var fb = D.createElement("button"); fb.type = "button"; fb.className = "jhfu-b"; fb.title = "Modify frequency (FRED): roll the series up to a lower frequency";
    var mb = D.createElement("button"); mb.type = "button"; mb.className = "jhfu-b"; mb.title = "Aggregation method";
    var vv = D.createElement("span"); vv.className = "jhfu-v";
    row.appendChild(fb); row.appendChild(mb);
    if (quick) {
      var ps = D.createElement("span"); ps.className = "jhfu-q jhfu-p"; ps.setAttribute("data-jhfu", "1");
      PRO_QUICK.forEach(function (q) {
        if (q[0] === "sep") { var sp = D.createElement("span"); sp.className = "jhfu-sep"; ps.appendChild(sp); return; }
        if (q[0] === "x" && !(xtra && xtra[q[1]])) return;
        var b = D.createElement("button"); b.type = "button"; b.className = "jhfu-b"; b.title = q[3]; b.textContent = q[2];
        b.setAttribute("data-q", q[0] + ":" + q[1]); b.__q = { kind: q[0], id: q[1] };
        ps.appendChild(b); qb.push(b);
      });
      row.appendChild(ps);
      var tl = D.createElement("span"); tl.className = "jhfu-q jhfu-t"; tl.setAttribute("data-jhfu", "1");
      tl.innerHTML = "<span class=jhfu-tl>Turns</span>";
      tl.appendChild(eye(tl, "t", "Turns", "jhfu-hid"));
      TURN_QUICK.forEach(function (q) {
        if (q[0] === "x" && !(xtra && xtra[q[1]])) return;
        var b = D.createElement("button"); b.type = "button"; b.className = "jhfu-b"; b.title = q[3]; b.textContent = q[2];
        b.setAttribute("data-q", q[0] + ":" + q[1]); b.__q = { kind: q[0], id: q[1] };
        tl.appendChild(b); qb.push(b);
      });
      if (xtra && xtra.yoyf && xtra.yoyf.mount) xtra.yoyf.mount(tl);
      verdictGroups(tl, "t");
      row.insertBefore(tl, row.firstChild);
      if (xtra && xtra.quant) {
        var ql = D.createElement("span"); ql.className = "jhfu-q jhfu-t jhfu-qt"; ql.setAttribute("data-jhfu", "1");
        ql.innerHTML = "<span class=jhfu-tl>Quant</span>";
        ql.appendChild(eye(ql, "q", "Quant", "jhfu-hid"));
        QUANT_QUICK.forEach(function (q) {
          var b = D.createElement("button"); b.type = "button"; b.className = "jhfu-b"; b.title = q[3]; b.textContent = q[2];
          b.setAttribute("data-q", q[0] + ":" + q[1]); b.__q = { kind: q[0], id: q[1] };
          ql.appendChild(b); qb.push(b);
        });
        verdictGroups(ql, "q");
        row.insertBefore(ql, tl.nextSibling);
        xtra.quant.el = ql;
      }
    }
    row.appendChild(vv);
    function stop(e) { e.preventDefault(); e.stopPropagation(); }
    ["mousedown", "pointerdown", "touchstart", "dblclick"].forEach(function (ev) { [ub, fb, mb].concat(qb).forEach(function (b) { b.addEventListener(ev, function (e) { e.stopPropagation(); }, { passive: true }); }); });
    qb.forEach(function (b) {
      b.addEventListener("click", function (e) {
        stop(e); closeMenu();
        var q = b.__q, g = get();
        if (q.kind === "x" && q.id === "reset") { xtra.reset.run(); setTimeout(paint, 0); return; }
        if (q.kind === "ind") { if (typeof W.jhToggleIndicator === "function") W.jhToggleIndicator(q.id, !(W.jhIndicatorOn && W.jhIndicatorOn(q.id))); setTimeout(paint, 0); setTimeout(paint, 600); return; }
        if (xtra && xtra.before) xtra.before();
        if (q.kind === "unit") {
          /* a lit icon goes back to Levels; from an engine change view (YoY %, DoD...) it switches to the FRED unit */
          var eng = g.engineMode && g.engineMode !== "price" && !/^fu_/.test(g.engineMode);
          pick("unit", !eng && sel.unit === q.id ? "lin" : q.id, g.points);
        } else if (q.kind === "x") {
          xtra[q.id].toggle(); setTimeout(paint, 0); return;
        } else {
          if (!freqOk(q.id, g.native)) return;
          pick("freq", sel.freq === q.id ? "" : q.id, g.points);
        }
        apply();
      });
    });
    ub.addEventListener("click", function (e) { stop(e); if (menuBtn === ub) return closeMenu(); var g = get(); openMenu(ub, unitsMenu(!!quick), function (k, v) { if (xtra && xtra.before) xtra.before(); pick(k, v, g.points); apply(); }); });
    fb.addEventListener("click", function (e) { stop(e); if (menuBtn === fb) return closeMenu(); var g = get(); openMenu(fb, freqMenu(g.native), function (k, v) { if (xtra && xtra.before) xtra.before(); pick(k, v, g.points); apply(); }); });
    mb.addEventListener("click", function (e) { stop(e); if (menuBtn === mb) return closeMenu(); var g = get(); openMenu(mb, methodMenu(), function (k, v) { if (xtra && xtra.before) xtra.before(); pick(k, v, g.points); apply(); }); });
    function paint() {
      var g = get(), fu = U(); if (!fu) return;
      var eng = g.engineMode && g.engineMode !== "price" && !/^fu_/.test(g.engineMode);
      set(ub, esc(eng ? (ENGINE_LABEL[g.engineMode] || g.engineMode) : shortLabel()) + " <i>&#9662;</i>");
      cls(ub, "on", eng || sel.unit !== "lin");
      var nat = g.native, f = sel.freq && fu.FREQS[sel.freq] && nat && fu.FREQS[sel.freq][1] > nat.rank ? sel.freq : "";
      set(fb, esc(f ? fu.FREQS[f][0] : (nat ? nat.label : "Native")) + " <i>&#9662;</i>");
      cls(fb, "on", !!f);
      if (mb.style.display !== (f ? "" : "none")) mb.style.display = f ? "" : "none";
      set(mb, esc(methodLabel(sel.method)) + " <i>&#9662;</i>");
      if (xtra && xtra.quant && xtra.quant.el) { var qs2 = xtra.quant.show() ? "" : "none"; if (xtra.quant.el.style.display !== qs2) xtra.quant.el.style.display = qs2; }
      var vt = !eng && !isDefault() && g.last != null ? fmtNum(g.last, sel.unit) : "";
      if (vv.textContent !== vt) vv.textContent = vt;
      qb.forEach(function (b) {
        var q = b.__q;
        if (q.kind === "unit") { cls(b, "on", !eng && sel.unit === q.id); return; }
        if (q.kind === "x") { if (q.id !== "reset") cls(b, "on", !!xtra[q.id].on()); return; }
        if (q.kind === "ind") { cls(b, "on", !!(W.jhIndicatorOn && W.jhIndicatorOn(q.id))); return; }
        var ok = freqOk(q.id, nat);
        cls(b, "off", !ok); cls(b, "on", ok && f === q.id);
        var t = q.id && fu.FREQS[q.id] ? fu.FREQS[q.id][0] : "";
        var tt = ok ? t.replace(", Ending", ", ending") : t + " (not available: " + (nat && nat.intraday ? "pick a daily or longer time frame" : "this series is already " + (nat ? nat.label.toLowerCase() : "at this frequency") + " or lower") + ")";
        if (b.title !== tt) b.title = tt;
      });
      if (fold) fold.lit(qb.filter(function (b) { return b.classList.contains("on"); }).length);
    }
    return { unit: wrap, row: row, paint: paint, quick: qs };
  }

  /* ================= grey US recession bands on the main chart (2026-12-17) ================= */
  /* NBER peaks and troughs since 1948 (month after the peak .. trough month), used until FRED USREC answers */
  var NBER = [["1948-12", "1949-10"], ["1953-08", "1954-05"], ["1957-09", "1958-04"], ["1960-05", "1961-02"], ["1970-01", "1970-11"],
    ["1973-12", "1975-03"], ["1980-02", "1980-07"], ["1981-08", "1982-11"], ["1990-08", "1991-03"], ["2001-04", "2001-11"],
    ["2008-01", "2009-06"], ["2020-03", "2020-04"]];
  function monthSec(ym, add) { var p = String(ym).split("-"); return Date.UTC(+p[0], (+p[1] || 1) - 1 + (add || 0), 1) / 1000; }
  /* USREC observations -> [start, end) periods in seconds, one per run of months valued 1 */
  function recPeriods(obs) {
    var out = [], cur = null;
    (obs || []).forEach(function (o) {
      var d = Array.isArray(o) ? o[0] : o && (o.date || o.d), v = Array.isArray(o) ? o[1] : o && (o.value != null ? o.value : o.v);
      if (!d) return;
      var ym = String(d).slice(0, 7), on = +v >= 0.5;
      if (on && !cur) cur = [monthSec(ym), monthSec(ym, 1)];
      else if (on && cur) cur[1] = monthSec(ym, 1);
      else if (!on && cur) { out.push(cur); cur = null; }
    });
    if (cur) out.push(cur);
    return out;
  }
  function tSec(t) {
    if (typeof t === "number") return t > 1e12 ? t / 1000 : t;
    if (typeof t === "string") { var ms = Date.parse(t.length <= 10 ? t + "T00:00:00Z" : t); return isNaN(ms) ? null : ms / 1000; }
    if (t && typeof t === "object" && t.year) return Date.UTC(t.year, (t.month || 1) - 1, t.day || 1) / 1000;
    return null;
  }
  function recessionBands(view) {
    var KEY = "jh-main-rec", R = { on: false, periods: NBER.map(function (x) { return [monthSec(x[0]), monthSec(x[1], 1)]; }), source: "NBER list" };
    try { R.on = localStorage.getItem(KEY) === "1"; } catch (e) {}
    var layer = null, chartRef = null, loaded = false, raf = 0;
    function load() {
      if (loaded) return; loaded = true;
      fetch("https://justhodl-data-proxy.raafouis.workers.dev/series?id=FRED%3AUSREC").then(function (r) { return r.json(); }).then(function (d) {
        var per = recPeriods(d && (d.obs || d.observations || d.data));
        if (per.length >= 5) { R.periods = per; R.source = "FRED USREC"; draw(); }
      }).catch(function () {});
    }
    /* the times now plotted: the FRED view's points when one is on, else the bars */
    function times() {
      var v = view(), res = W.jhFredUnits && W.jhFredUnits.last ? W.jhFredUnits.last() : null;
      var src = /^fu_/.test(v.mode || "") && res && res.points && res.points.length ? res.points : W.lastBars || [];
      return src.map(function (b) { return tSec(b.time); });
    }
    function lowerIdx(a, v) { var lo = 0, hi = a.length; while (lo < hi) { var m = (lo + hi) >> 1; if (a[m] < v) lo = m + 1; else hi = m; } return lo; }
    function draw() {
      raf = 0;
      var ch = W.jhDeskChart;
      if (!ch || typeof ch.chartElement !== "function") { if (layer) layer.innerHTML = ""; return; }
      var host = ch.chartElement().parentNode; if (!host) return;
      if (chartRef !== ch) {
        chartRef = ch;
        try { ch.timeScale().subscribeVisibleLogicalRangeChange(function () { if (R.on && !raf) raf = requestAnimationFrame(draw); }); } catch (e) {}
      }
      if (!layer || layer.parentNode !== host) {
        if (layer) layer.remove();
        layer = D.createElement("div"); layer.className = "jh-rec-layer"; layer.setAttribute("data-jhfu", "1");
        layer.style.cssText = "position:absolute;left:0;top:0;pointer-events:none;z-index:2;overflow:hidden";
        if (W.getComputedStyle(host).position === "static") host.style.position = "relative";
        host.appendChild(layer);
      }
      var v = view(), ts = times(), n = ts.length, html = "";
      if (!R.on || n < 2 || ts[n - 1] - ts[0] < 200 * 86400 || /^\d+[smh]$/.test(String(v.tf || ""))) { layer.innerHTML = ""; layer.removeAttribute("data-bands"); return; }
      var tsc = ch.timeScale(), el = ch.chartElement(), pw = 0, th = 0;
      try { pw = ch.priceScale("right").width(); } catch (e) {}
      try { th = tsc.height(); } catch (e) {}
      var W0 = el.clientWidth - pw, H0 = el.clientHeight - th;
      layer.style.width = Math.max(0, W0) + "px"; layer.style.height = Math.max(0, H0) + "px";
      layer.style.left = (el.offsetLeft || 0) + "px"; layer.style.top = (el.offsetTop || 0) + "px";
      var count = 0;
      function xAt(i, dir) { for (var k = 0; k < 40 && i >= 0 && i < n; k++, i += dir) { var x = tsc.timeToCoordinate(ts[i]); if (x != null && isFinite(x)) return x; } return null; }
      var spacing = 6; try { spacing = Math.max(1, tsc.options().barSpacing || 6); } catch (e) {}
      R.periods.forEach(function (per) {
        if (per[1] <= ts[0] || per[0] > ts[n - 1]) return;
        var a = lowerIdx(ts, per[0]), z = lowerIdx(ts, per[1]) - 1;
        if (z < a) return;
        var x0 = xAt(a, 1), x1 = xAt(z, -1);
        if (x0 == null || x1 == null) return;
        x0 = Math.max(0, x0 - spacing / 2); x1 = Math.min(W0, x1 + spacing / 2);
        if (x1 - x0 < 1) return;
        count++;
        html += '<i data-from="' + new Date(per[0] * 1000).toISOString().slice(0, 7) + '" data-to="' + new Date((per[1] - 86400) * 1000).toISOString().slice(0, 7) +
          '" style="position:absolute;top:0;bottom:0;left:' + x0.toFixed(1) + "px;width:" + (x1 - x0).toFixed(1) + 'px;background:rgba(160,160,160,.16)"></i>';
      });
      if (layer.__h !== html) { layer.__h = html; layer.innerHTML = html; }
      layer.setAttribute("data-bands", String(count));
      layer.title = "US recessions (" + R.source + ")";
    }
    R.set = function (on) { R.on = !!on; try { localStorage.setItem(KEY, R.on ? "1" : "0"); } catch (e) {} if (R.on) load(); draw(); };
    R.draw = draw;
    R.state = function () { return { on: R.on, source: R.source, periods: R.periods.length, bands: layer ? +(layer.getAttribute("data-bands") || 0) : 0, list: layer ? Array.prototype.map.call(layer.querySelectorAll("i"), function (i) { return i.getAttribute("data-from") + ".." + i.getAttribute("data-to"); }) : [] }; };
    if (R.on) load();
    var sig = "";
    setInterval(function () {
      if (!R.on) { if (layer && layer.innerHTML) draw(); return; }
      var ts = times(), v = view(), s2 = ts.length + ":" + ts[ts.length - 1] + ":" + v.mode + ":" + v.tf + ":" + (W.jhDeskChart ? 1 : 0) + ":" + W.innerWidth;
      if (s2 !== sig) { sig = s2; draw(); }
    }, 700);
    if (W.addEventListener) W.addEventListener("resize", function () { if (R.on) draw(); });
    return R;
  }

  /* ================= main chart (chart.html) ================= */
  function mainChart() {
    var TX = W.JHChartTransforms, fu = U();
    if (!TX || !TX.DEF || !fu || typeof W.jhSetMode !== "function") return false;
    fu.UNITS.concat(fu.PRO_UNITS || []).forEach(function (u) {
      TX.DEF["fu_" + u[0]] = { fred: true, pct: !!PCT[u[0]], signed: !!SIGNED[u[0]], zero: u[0] === "idx" ? 100 : u[0] === "lin" ? null : u[0] === "pct" ? 50 : 0, compare: u[0] === "idx", label: u[2], lines: u[0] === "zsc" || u[0] === "yzs" ? [-2, 2] : null };
    });
    var change = TX.change, lastRes = null;
    TX.change = function (points, mode) {
      if (typeof mode === "string" && mode.indexOf("fu_") === 0) {
        var s = selFor(points); s.unit = mode.slice(3);
        var r = fu.compute(points, s); lastRes = r; noteBase(r); return r.points;
      }
      return change.apply(this, arguments);
    };
    function bars() { var b = W.lastBars; return b && b.length ? b : []; }
    function points() { return bars().map(function (b) { return { time: b.time, value: b.close != null ? b.close : b.value }; }); }
    function view() { try { return W.jhGetView ? W.jhGetView() : {}; } catch (e) { return {}; } }
    var cache = { n: -1, t: null, native: null };
    function get() {
      var p = points(), lt = p.length ? p[p.length - 1].time : null;
      if (cache.n !== p.length || cache.t !== lt) { cache = { n: p.length, t: lt, native: p.length > 1 ? fu.nativeOf(p) : null }; }
      var v = view(), last = null;
      if (/^fu_/.test(v.mode || "") && lastRes && lastRes.points.length) last = lastRes.points[lastRes.points.length - 1].value;
      return { points: p, native: cache.native, last: last, engineMode: v.mode };
    }
    function label() {
      var lab = shortLabel();
      if (sel.freq && fu.FREQS[sel.freq]) lab += " · " + fu.FREQS[sel.freq][0] + (sel.method !== "avg" ? " (" + methodLabel(sel.method) + ")" : "");
      return lab;
    }
    /* whole record in the icon views (2026-12-17, his "it should cover the entire history"): lightweight-charts keeps every
       bar at least minBarSpacing (0.5 px) wide, so a daily series only zoomed out ~2,700 bars (2016 on a 1,372 px chart,
       March 2018 on a narrower one; ops 8883). While an icon view is on the floor drops so the whole record fits. */
    function ts() { try { return W.jhDeskChart ? W.jhDeskChart.timeScale() : null; } catch (e) { return null; } }
    var origMin = null, wide = false;
    function widen() {
      var t = ts(); if (!t) return;
      if (!wide) { try { origMin = t.options().minBarSpacing; } catch (e) { origMin = 0.5; } wide = true; }
      t.applyOptions({ minBarSpacing: 0.001 });
    }
    function narrow() { var t = ts(); if (!t || !wide) return; wide = false; t.applyOptions({ minBarSpacing: origMin != null ? origMin : 0.5 }); }
    function fitAll() { var t = ts(); if (!t) return; widen(); t.fitContent(); }
    function refit() { [350, 900].forEach(function (ms) { setTimeout(function () { if (!isDefault()) fitAll(); }, ms); }); }
    var shownKey = "", shownView = "";
    function apply() {
      if (isDefault()) { W.jhSetMode("price"); narrow(); shownKey = ""; }
      else {
        TX.DEF["fu_" + sel.unit].label = label(); W.jhSetMode("fu_" + sel.unit);
        var key = sel.unit + "|" + (sel.freq || "") + "|" + sel.method;
        if (key !== shownKey) { shownKey = key; widen(); refit(); }
      }
      setTimeout(ensure, 0);
    }
    /* snapshot taken on the first icon or menu click; R puts all of it back */
    var snap = null;
    function before() {
      if (snap) return;
      var v = view(), t = ts(), lr = null, mn = null;
      try { lr = t ? t.getVisibleLogicalRange() : null; } catch (e) { lr = null; }
      try { mn = t ? t.options().minBarSpacing : null; } catch (e) { mn = null; }
      snap = { symbol: v.symbol, tf: v.tf, kind: v.kind, mode: v.mode || "price", scale: v.scale, rec: REC.on, range: lr ? { from: lr.from, to: lr.to } : null,
        minBar: mn, sel: JSON.parse(JSON.stringify(sel)) };
    }
    function reset() {
      var s = snap; snap = null;
      sel.unit = "lin"; sel.freq = ""; sel.method = "avg"; sel.indexDay = null;
      if (s && s.sel) Object.assign(sel, s.sel);
      shownKey = "";
      var mode = s && s.mode && !/^fu_/.test(s.mode) ? s.mode : "price";
      if (!isDefault()) { TX.DEF["fu_" + sel.unit].label = label(); mode = "fu_" + sel.unit; }
      if (!W.jhSetMode(mode)) W.jhSetMode("price");
      var t = ts();
      if (t) { wide = false; t.applyOptions({ minBarSpacing: s && s.minBar != null ? s.minBar : (origMin != null ? origMin : 0.5) }); }
      var v = view();
      if (s && s.kind && v.kind !== s.kind && typeof W.jhSetKind === "function") W.jhSetKind(s.kind);
      if (s && s.scale != null && +v.scale !== +s.scale && typeof W.jhSetScale === "function") W.jhSetScale(+s.scale);
      if (s && REC.on !== !!s.rec) REC.set(!!s.rec);
      if (s && s.range && s.symbol === v.symbol && s.tf === v.tf) {
        var put = function () { var t2 = ts(); if (t2) try { t2.setVisibleLogicalRange({ from: s.range.from, to: s.range.to }); } catch (e) {} };
        put(); setTimeout(put, 350); setTimeout(put, 900);
      }
      setTimeout(ensure, 0);
    }
    var REC = recessionBands(view);
    /* Fcst icon: the YoY turn forecast pane on market charts; FRED and other observation charts show no indicator panes, so there
       it switches the line to YoY % and writes the forecast beside the Turns icons (same math, economy record on hover) */
    var FC = (function () {
      var obsOn = false, el = null;
      function obsChart() { var e = W.jhChartEvidence; return !!(e && e.observations); }
      function refresh() {
        if (!el) return;
        var show = obsOn && obsChart() && W.JHYoYTurn && (W.lastBars || []).length > 30, txt = "", tip = "";
        if (show) {
          try {
            var r = W.JHYoYTurn.calc(W.lastBars), lv = r.live || {};
            var sg = function (x) { return (x >= 0 ? "+" : "\u2212") + Math.abs(x).toFixed(1) + "%"; };
            if (lv && isFinite(lv.f3)) txt = "3M ahead " + sg(lv.f3) + (isFinite(lv.f6) ? " \u00b7 6M " + sg(lv.f6) : "") + (lv.call > 0 ? " \u00b7 turn up ahead" : lv.call < 0 ? " \u00b7 turn down ahead" : "");
            else txt = "forecast needs 5 years of history";
            tip = W.JHYoYTurn.tipText("economy", lv);
          } catch (e) { txt = ""; }
        }
        if (el.textContent !== txt) el.textContent = txt;
        if (el.title !== tip) el.title = tip;
        el.style.display = txt ? "" : "none";
      }
      return {
        mount: function (tl) { el = D.createElement("span"); el.className = "jhfu-fc"; el.style.display = "none"; tl.appendChild(el); },
        on: function () { var o = obsChart() ? obsOn : !!(W.jhIndicatorOn && W.jhIndicatorOn("xyoy")); refresh(); return o; },
        toggle: function () {
          if (obsChart()) { obsOn = !obsOn; if (obsOn && sel.unit !== "pc1") { sel.unit = "pc1"; apply(); } refresh(); return; }
          if (typeof W.jhToggleIndicator === "function") W.jhToggleIndicator("xyoy", !(W.jhIndicatorOn && W.jhIndicatorOn("xyoy")));
        },
        state: function () { return { obs: obsChart(), obsOn: obsOn, text: el ? el.textContent : "" }; }
      };
    })();
    var C = controls(get, apply, true, {
      log: { on: function () { return +view().scale === 1; }, toggle: function () { if (typeof W.jhSetScale === "function") W.jhSetScale(+view().scale === 1 ? 0 : 1); } },
      inv: { on: function () { return !!view().invert; }, toggle: function () { if (typeof W.jhSetInvert === "function") W.jhSetInvert(); } },
      rec: { on: function () { return REC.on; }, toggle: function () { REC.set(!REC.on); } },
      yoyf: FC,
      quant: { show: function () { var e = W.jhChartEvidence; return !(e && e.observations); } },
      reset: { run: reset },
      before: before
    });
    function chartBox() {
      var ch = W.jhDeskChart, el = null; try { el = ch && ch.chartElement && ch.chartElement(); } catch (e) {}
      if (!el) el = D.getElementById("chart");
      return el && el.getBoundingClientRect ? el.getBoundingClientRect() : null;
    }
    /* phone (2026-12-17): on a narrow chart the year-ago / frequency icons get a line of their own under the ticker,
       starting at the legend's left edge, so they end before the price axis and its high/low labels */
    function isNarrow() { var b = chartBox(); return !!b && b.width > 0 && b.width < 700; }
    function ensure() {
      var host = D.getElementById("legend"); if (!host) return;
      var sym = host.querySelector(".leg-sym"), nar = isNarrow(), q = C.quick;
      if (q) {
        if (nar && !q.classList.contains("jhfu-ql")) q.classList.add("jhfu-ql");
        if (!nar && q.classList.contains("jhfu-ql")) q.classList.remove("jhfu-ql");
        if (!nar && q.parentNode !== C.unit) { C.unit.appendChild(q); q.style.maxWidth = ""; }
      }
      if (sym) {
        if (C.unit.parentNode !== sym) sym.appendChild(C.unit);
        if (nar && q) {
          if (q.parentNode !== host || q.previousSibling !== sym) sym.parentNode.insertBefore(q, sym.nextSibling);
          if (C.row.parentNode !== host || C.row.previousSibling !== q) host.insertBefore(C.row, q.nextSibling);
        } else if (C.row.parentNode !== host || C.row.previousSibling !== sym) sym.parentNode.insertBefore(C.row, sym.nextSibling);
      } else {
        /* plain-text legend (FRED and other observation series): the text is the ticker line */
        if (C.unit.parentNode !== host) host.appendChild(C.unit);
        if (nar && q) {
          if (q.parentNode !== host || q.previousSibling !== C.unit) host.insertBefore(q, C.unit.nextSibling);
          if (C.row.parentNode !== host || C.row.previousSibling !== q) host.insertBefore(C.row, q.nextSibling);
        } else if (C.row.parentNode !== host || C.row.previousSibling !== C.unit) host.insertBefore(C.row, C.unit.nextSibling);
      }
      C.paint();
      keepOffAxis(host);
      var v = view(), vk = (v.symbol || "") + "|" + (v.tf || "");
      if (vk !== shownView) { var had = shownView; shownView = vk; if (had && !isDefault()) refit(); }
    }
    /* phone (2026-12-17): the icon rows stop short of the price axis and the high/low labels that hang
       about 70 px left of it, and wrap onto a second line instead of running under them */
    function keepOffAxis(host) {
      var b = chartBox(); if (!b || !(b.width > 0)) return;
      var axis = 60; try { var ch = W.jhDeskChart; if (ch) axis = ch.priceScale("right").width() || 60; } catch (e) {}
      var limit = b.right - axis - 72;
      [C.quick, C.row && C.row.querySelector(".jhfu-p"), C.row && C.row.querySelector(".jhfu-t")].forEach(function (el) {
        if (!el || !el.getBoundingClientRect) return;
        var left = el.getBoundingClientRect().left, mw = Math.max(150, Math.floor(limit - left)) + "px";
        if (el.style.maxWidth !== mw) el.style.maxWidth = mw;
      });
    }
    if (W.addEventListener) W.addEventListener("resize", function () { if (D.getElementById("legend")) ensure(); });
    if (W.addEventListener) W.addEventListener("jh-invert", function () { try { C.paint(); } catch (e) {} });
    var busy = false;
    var mo = new MutationObserver(function () { if (busy) return; busy = true; try { ensure(); } finally { busy = false; } });
    function watch() { var host = D.getElementById("legend"); if (host) { mo.observe(host, { childList: true, characterData: true, subtree: true }); ensure(); return true; } return false; }
    if (!watch()) { var tries = 0, iv = setInterval(function () { if (watch() || ++tries > 60) clearInterval(iv); }, 500); }
    setInterval(function () { if (!menuEl) ensure(); }, 2000); /* time frame or symbol switches that leave the legend text alone */
    W.jhFredUnits = { get: function () { return JSON.parse(JSON.stringify(sel)); }, set: function (s) { Object.assign(sel, s || {}); apply(); }, last: function () { return lastRes; },
      rec: function (on) { if (on != null) REC.set(on); return REC.state(); },
      reset: reset, fcst: function () { return FC.state(); }, snapshot: function () { return snap ? JSON.parse(JSON.stringify(snap)) : null; },
      quick: function () { return C.quick ? Array.prototype.map.call(C.quick.querySelectorAll(".jhfu-b"), function (b) { return { q: b.getAttribute("data-q"), on: b.classList.contains("on"), off: b.classList.contains("off") }; }) : []; } };
    return true;
  }

  /* ================= second chart (chart-pro.html) ================= */
  function proChart() {
    var N = null; try { N = typeof NativeChart !== "undefined" ? NativeChart : null; } catch (e) { N = null; } // eslint-disable-line no-undef
    var fu = U(); if (!N || !fu || typeof N.createChart !== "function") return false;
    var panes = {}, building = false;
    function paneOf(el) {
      var c = el && el.closest ? el.closest("[id^='tv-container-']") : null;
      return c ? c.id.replace("tv-container-", "") : (el && el.id ? el.id.replace(/^nch-chart-/, "") : "0");
    }
    var make = N.createChart;
    N.createChart = function (el, opts) {
      var ch = make.call(N, el, opts);
      try { track(el, ch); } catch (e) {}
      return ch;
    };
    var KINDS = ["addCandlestickSeries", "addBarSeries", "addLineSeries", "addAreaSeries", "addBaselineSeries", "addHistogramSeries"];
    function track(el, ch) {
      if (!ch) return;
      var p = paneOf(el), H = { el: el, ch: ch, main: null, data: null, all: [], fu: null };
      panes[p] = H;
      KINDS.forEach(function (k) {
        var add = ch[k]; if (typeof add !== "function") return;
        ch[k] = function (o) {
          var s = add.apply(ch, arguments);
          if (building || !s) return s;
          var scale = o && o.priceScaleId, onRight = !scale || scale === "right";
          H.all.push({ s: s, k: k, right: onRight });
          var mainKind = k === "addCandlestickSeries" || k === "addBarSeries" || k === "addLineSeries" || k === "addAreaSeries" || k === "addBaselineSeries";
          if (!H.main && mainKind && onRight) {
            H.main = s;
            var setData = s.setData;
            s.setData = function (rows) {
              var r = setData.apply(s, arguments);
              try { H.data = rows; H.fu = null; schedule(p); } catch (e) {}
              return r;
            };
          }
          return s;
        };
      });
    }
    var timers = {};
    function schedule(p) { clearTimeout(timers[p]); timers[p] = setTimeout(function () { applyPane(p); }, 30); }
    function points(H) {
      return (H.data || []).map(function (b) { return { time: b.time, value: b.close != null ? b.close : b.value }; }).filter(function (q) { return q.value != null && isFinite(q.value); });
    }
    function restore(H) {
      if (!H.fu) return;
      try { H.ch.removeSeries(H.fu.s); } catch (e) {}
      H.fu.hidden.forEach(function (h) { try { h.s.applyOptions(h.pf ? { visible: true, priceFormat: h.pf } : { visible: true }); } catch (e) {} });
      try { if (H.fu.mode != null) H.ch.priceScale("right").applyOptions({ mode: H.fu.mode }); } catch (e) {}
      H.fu = null;
    }
    function applyPane(p) {
      var H = panes[p]; if (!H || !H.main || !H.el || !H.el.isConnected) return;
      restore(H);
      if (!isDefault()) {
        var pts = points(H); if (pts.length < 2) return;
        var res = fu.compute(pts, selFor(pts)), unit = sel.unit; noteBase(res);
        var hidden = [], pfFU = { type: "custom", minMove: 0.0001, formatter: function (v) { return fmtNum(v, unit); } };
        // the axis labels follow the first series on the scale, which is the hidden price series, so it borrows the unit's format
        H.all.forEach(function (x) { if (x.right) { var pf = null; try { pf = JSON.parse(JSON.stringify(x.s.options().priceFormat || null)); } catch (e) {}
          try { x.s.applyOptions({ visible: false, priceFormat: pfFU }); hidden.push({ s: x.s, pf: pf }); } catch (e) { try { x.s.applyOptions({ visible: false }); hidden.push({ s: x.s, pf: null }); } catch (e2) {} } } });
        var mode = null; try { mode = H.ch.priceScale("right").options().mode; } catch (e) {}
        building = true;
        var s;
        try {
          s = H.ch.addLineSeries({ color: "#22d3ee", lineWidth: 2, priceScaleId: "right", lastValueVisible: true, priceLineVisible: false, pointMarkersVisible: res.points.length <= 80,
            priceFormat: pfFU });
        } finally { building = false; }
        s.setData(res.points.map(function (q) { return { time: q.time, value: q.value }; }));
        var zero = unit === "idx" ? 100 : unit === "lin" ? null : 0;
        if (zero != null) try { s.createPriceLine({ price: zero, color: "rgba(160,160,160,.5)", lineWidth: 1, lineStyle: 2, axisLabelVisible: false }); } catch (e) {}
        try { H.ch.priceScale("right").applyOptions({ mode: 0 }); } catch (e) {}
        H.fu = { s: s, hidden: hidden, mode: mode, res: res };
        if (!res.points.length) H.fu.empty = true;
      }
      paintHead(p);
    }
    var ctl = {};
    function headOf(p) { var c = D.getElementById("tv-container-" + p); return c ? c.querySelector(".native-chart-head") : null; }
    function paintHead(p) {
      var head = headOf(p); if (!head) return;
      var C = ctl[p];
      if (!C) {
        C = ctl[p] = controls(function () {
          var H = panes[p], pts = H ? points(H) : [];
          var last = H && H.fu && H.fu.res.points.length ? H.fu.res.points[H.fu.res.points.length - 1].value : null;
          return { points: pts, native: pts.length > 1 ? fu.nativeOf(pts) : null, last: last, engineMode: "" };
        }, function () {
          Object.keys(panes).forEach(function (q) {
            var H = panes[q];
            if (H && H.main && H.data) applyPane(q);
            else if (H && H.el && H.el.isConnected && !reRendered[q]) { reRendered[q] = 1; try { N.render(State.activeTicker); } catch (e) {} } // eslint-disable-line no-undef
          });
          Object.keys(ctl).forEach(paintHead);
        });
      }
      var sym = head.querySelector(".nch-sym"), meta = head.querySelector(".nch-meta");
      if (sym && C.unit.parentNode !== sym) sym.appendChild(C.unit);
      var after = meta || sym;
      if (after && (C.row.parentNode !== head || C.row.previousSibling !== after)) head.insertBefore(C.row, after.nextSibling);
      C.paint();
    }
    var reRendered = {};
    function sweep() {
      D.querySelectorAll("[id^='tv-container-']").forEach(function (c) {
        if (!c.querySelector(".native-chart-head")) return;
        var p = c.id.replace("tv-container-", "");
        paintHead(p);
      });
    }
    setInterval(function () { if (!menuEl) sweep(); }, 800);
    sweep();
    /* a chart drawn before this file loaded has no captured data: draw the symbol again once so the choice can apply */
    setTimeout(function () {
      var active = null; try { active = State.activeTicker; } catch (e) {} // eslint-disable-line no-undef
      var any = Object.keys(panes).some(function (q) { return panes[q].main; });
      if (active && !any) { try { N.render(active); } catch (e) {} }
    }, 1500);
    W.jhFredUnits = { get: function () { return JSON.parse(JSON.stringify(sel)); }, set: function (s) { Object.assign(sel, s || {}); Object.keys(panes).forEach(applyPane); },
      pane: function (p) { var H = panes[p == null ? Object.keys(panes)[0] : p]; return H && H.fu ? H.fu.res : null; }, panes: function () { return Object.keys(panes); } };
    return true;
  }

  function loadUnits(cb) {
    if (U()) return cb();
    var s = D.querySelector("script[src*='jh-fred-units']");
    if (!s) { s = D.createElement("script"); s.src = "/jh-fred-units.js?v=20261216b"; (D.head || D.documentElement).appendChild(s); }
    s.addEventListener("load", function () { cb(); });
    var n = 0, iv = setInterval(function () { if (U() || ++n > 100) { clearInterval(iv); if (U()) cb(); } }, 100);
  }
  var started = false;
  function start() {
    if (started) return; css();
    /* 2026-12-21: change from a year ago and % on a year in every indicator window of the main chart (jh-chart-indyoy.js) */
    if (!PRO && !D.querySelector("script[src*='jh-chart-indyoy']")) { var iy = D.createElement("script"); iy.src = "/jh-chart-indyoy.js?v=202701013"; (D.head || D.documentElement).appendChild(iy);
      var it = D.createElement("script"); it.src = "/jh-chart-indturn.js?v=3"; (D.head || D.documentElement).appendChild(it); } /* 2027-01-01: early turns on those windows */
    /* 2027-01-01: each classic indicator's own record since 1996 in the list and behind its "?", and a Source that works (jh-chart-ind-record.js) */
    if (!PRO && !D.querySelector("script[src*='jh-chart-ind-record']")) { var ir = D.createElement("script"); ir.src = "/jh-chart-ind-record.js?v=2"; (D.head || D.documentElement).appendChild(ir); }
    var ok = PRO ? proChart() : mainChart();
    if (ok) started = true;
    return ok;
  }
  loadUnits(function () {
    if (start()) return;
    var n = 0, iv = setInterval(function () { if (start() || ++n > 120) clearInterval(iv); }, 250);
  });
})();
