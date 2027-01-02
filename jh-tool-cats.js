/* jh-tool-cats.js -- one icon for each tools category, and the drag that puts icons where Khalid wants them.
 *
 * Khalid, 2026-12-19 15:22 UTC: "Put an icon for each tools category below go and other icosn also i should be able to drag and
 * change icons location".
 *
 * One file, two places, byte for byte (tests/tool-cats.test.js checks they match):
 *   - the site:        /jh-tool-cats.js, read by jh-nav-drawer.js (the side drawer on every page, phone too)
 *   - the Windows app: desktop/src/shared/toolcats.js, read by the app's left bar (desktop/src/renderer/shell.js)
 *
 * CATS: the tested tools built 2026-12-18/19 (quant risk tools, timing tools, picking models, combined score and alerts,
 * allocation, turns and cycles; 2026-12-19 15:37 UTC: earnings growth; 17:48 UTC: market regime; 2026-12-21 14:45 UTC: final decisions; 2026-12-21 16:59 UTC: buy checklist, placed right under GO; 2026-12-21 22:02 UTC: proven tools; 2026-12-24 00:10 UTC: quarter-end and expiry; 2026-12-24 01:57 UTC: Sharadar data; 14:21 UTC: Treasury auctions), one icon each, opening that category's pages and sections.
 * Every link is a page on the site.
 * order(): his saved order over the icons a surface has; icons he never moved keep their default place.
 * dragSort(): press and drag with the mouse; on a phone or touch screen press and hold, then drag, so a normal tap still opens.
 * The order is one record { order: [...ids], ts } kept by both surfaces; the newer copy wins (site: account sync key "navicons";
 * app: its settings file, and the two swap it through window.jhDesktop when a site page opens inside the app).
 */
(function (root) {
  "use strict";
  var LINK_NOTE = "Each tool also has an icon on the chart's Quant line.";
  /* stroke icons, 24 x 24, same style as the app's own set */
  var SVG = {
    medal: '<circle cx="12" cy="14.5" r="6"/><path d="M8.5 9.6L5.5 3h4l2.5 5.4L14.5 3h4l-3 6.6"/><path d="M9.8 14.6l1.6 1.6 3-3.2"/>',
    shield: '<path d="M12 3l7 3v5c0 4.6-3 8.2-7 10-4-1.8-7-5.4-7-10V6z"/><path d="M8.5 12l2.4 2.4 4.6-4.8"/>',
    timer: '<circle cx="12" cy="13" r="7.5"/><path d="M12 13V9M10 2.5h4M18.5 6.5l1.5-1.5"/>',
    target: '<circle cx="12" cy="12" r="8.5"/><circle cx="12" cy="12" r="4.5"/><circle cx="12" cy="12" r="1"/>',
    dial: '<path d="M4 17a8 8 0 1 1 16 0"/><path d="M12 17l3.5-6"/><path d="M6.5 17h1.5M16 17h1.5M12 9V7.5"/>',
    pie: '<path d="M12 3v9h9a9 9 0 1 1-9-9z"/><path d="M15 3.5A9 9 0 0 1 20.5 9H15z"/>',
    code: '<rect x="3" y="4.5" width="18" height="15" rx="2.5"/><path d="M9.5 9.5L7 12l2.500 2.500M14.500 9.500L17 12l-2.500 2.500M12.800 8.800l-1.600 6.400"/>',
    video: '<rect x="3" y="3.5" width="18" height="11.5" rx="3"/><path d="M10.2 6.6v5.300l4.600-2.650z"/><path d="M4 18.300h16M4 21h10.500"/>',
    assist: '<path d="M4 5h16v10H10.5L6.5 19v-4H4z"/><path d="M8.5 9h7M8.5 11.7h4.5"/>',
    turn: '<path d="M3 17c3-1 4-8 8-8s4 7 7 7"/><path d="M16 12.5l2 3.5 3.5-2"/>',
    earn: '<path d="M4 20v-5M9 20v-8M14 20v-6M19 20v-11"/><path d="M4 10l5-4 4 3 6-5"/><path d="M16 4h3v3"/>',
    scale: '<path d="M12 4v16M7 20h10M5 7h14"/><path d="M5 7l-3 6a3 3 0 0 0 6 0zM19 7l-3 6a3 3 0 0 0 6 0z"/>',
    decide: '<rect x="3" y="3" width="18" height="18" rx="3"/><path d="M7 12.5l3.2 3.2L17 9"/>',
    buy: '<path d="M4 5h2l2.2 10h9.6L20 8H7.2"/><circle cx="10" cy="19" r="1.4"/><circle cx="17" cy="19" r="1.4"/><path d="M11 11l1.8 1.8L16 9.6"/>',
    curves: '<path d="M4 4v16h16"/><path d="M7 16.5C9.5 10.5 13.5 8 20 7"/><path d="M7 8.5c4 3.6 8 5.4 13 6"/>',
    qend: '<rect x="3.5" y="5" width="17" height="15.5" rx="2.5"/><path d="M3.5 9.5h17M8 3v4M16 3v4"/><path d="M8 15.5h8M13.5 13l2.5 2.5-2.5 2.5"/>',
    gavel: '<path d="M13.5 4l6.5 6.5M9.5 8L16 14.5M14.8 5.3L10.8 9.3M18.7 9.2l-4 4M12.4 11.6L4 20"/><path d="M12.5 20.5h8.5"/>',
    fin: '<path d="M4 15.5C8.5 14.5 11 6 18.5 3.5c-2 4-1.6 8.5.8 12"/><path d="M2.5 19.5c1.6-1.4 3.2-1.4 4.8 0s3.2 1.4 4.8 0 3.2-1.4 4.8 0 3.1 1.4 4.6 0"/>',
    model: '<rect x="6" y="6" width="12" height="12" rx="3"/><path d="M9.5 6V3M14.5 6V3M9.5 21v-3M14.5 21v-3M6 9.5H3M6 14.5H3M21 9.5h-3M21 14.5h-3"/><path d="M8.8 14l2.2-2.6 1.7 1.6 2.6-3.4"/>',
    cycle: '<path d="M2.5 15.5C5 4.5 8.6 4.5 12 12s7 7.5 9.5-3.5"/><path d="M2.5 20.5h19" stroke-dasharray="2 2.4"/><circle cx="7.2" cy="7.1" r="1.7"/><circle cx="16.7" cy="17" r="1.7"/>',
    signs: '<path d="M4 19.500v-6M9 19.500v-10M14 19.500v-15M19.200 8.500v10.500m-2.600-2.700 2.600 2.700 2.600-2.700"/>',
    crypto: '<circle cx="9.200" cy="14.300" r="6.700"/><path d="M12.700 4.300a6.700 6.700 0 1 1 6.200 11.300"/><path d="M7.500 11.300h2.300a1.500 1.500 0 0 1 0 3H7.500h2.700a1.500 1.500 0 0 1 0 3H7.500zM8.900 10v1.300M8.900 17.300v1.300"/>',
    xpost: '<path d="M3.500 4h17v12.500h-9L7 20.500v-4H3.500z"/><path d="M9 7.300l6 6M15 7.300l-6 6"/>',
    screen: '<path d="M3 4h18l-7 8v6l-4 2v-8z"/><path d="M16 17l2 2 4-4.500"/>',
    maps: '<circle cx="12" cy="12" r="9"/><path d="M3 12h18M12 3c3 2.500 4 5.500 4 9s-1 6.500-4 9c-3-2.500-4-5.500-4-9s1-6.500 4-9"/><path d="M4.500 7.500h15M4.500 16.500h15" stroke-dasharray="2 2"/>',
    compare: '<path d="M3 17l5-7 4 4 8.500-10"/><path d="M3 7.500l6 7.500 5-8.500 7 9.500" stroke-dasharray="2.200 2"/>',
    orders: '<path d="M5.500 3.500h13v17l-2.200-1.600-2.150 1.600L12 18.900l-2.150 1.600L7.700 18.900l-2.200 1.600zM8.500 8h7M8.500 11.200h3.200"/><path d="m12 14.600 1.700 1.700 3-3.300"/>',
    lead: '<path d="M2.500 17.500C6 17.500 6.500 7 10.500 7s4 8 7.500 5.500 2-3.500 3.500-4.500"/><path d="M8 20.500c3.500 0 4-7 7-7s3.500 4.500 6.500 3" stroke-dasharray="2 2.200"/><circle cx="10.500" cy="7" r="1.700"/><path d="M10.500 5.300V2.500"/>',
    journal: '<path d="M6.200 3.500h11.300A1.500 1.500 0 0 1 19 5v14a1.500 1.500 0 0 1-1.500 1.500H6.200z"/><path d="M4 7.500h2.200M4 12h2.200M4 16.500h2.200"/><path d="M9 15l2.400-3.400 2.200 1.800 2.900-4.900"/>',
    launch: '<rect x="3.500" y="3.500" width="7" height="7" rx="1.800"/><rect x="13.500" y="3.500" width="7" height="7" rx="1.800"/><rect x="3.500" y="13.500" width="7" height="7" rx="1.800"/><path d="M14 20.500l6.500-6.500M15.300 13.800h5.200V19"/>',
    hot: '<path d="M12.3 2.6c.9 3.9 5.6 6 5.6 11.4a5.9 5.9 0 0 1-11.8 0c0-2.3 1.1-3.9 2.5-5.2.2 1.9 1 2.8 2.1 3.3-.5-3.5.1-6.9 1.6-9.5z"/>',
    khalid: '<path d="M3 9.500h10.500M3 17.500h10.500"/><path d="M3.500 15.500l2.300-4 2.300 4 2.300-4 2 3.500 3.200-10 2 4 3.400-6"/><path d="M17.800 3h3.200v3.200"/>',
    fallen: '<path d="M3 4.500l5.500 6 3.500-3 6.500 9"/><path d="M19.200 11.500v5.700h-5.700M3 20.800h18"/>',
    boom: '<path d="M12 2.2l1.9 5 5-2.3-2.3 5 5 1.9-5 1.9 2.3 5-5-2.3-1.9 5-1.9-5-5 2.3 2.3-5-5-1.9 5-1.9-2.3-5 5 2.3z"/><path d="M12 14.3v-4.6M10.2 11.3L12 9.5l1.8 1.8"/>',
    onoff: '<rect x="2.5" y="6.5" width="19" height="11" rx="5.5"/><circle cx="15.8" cy="12" r="2.9"/><path d="M5.8 12h4M7.8 10v4"/>',
    ways: '<path d="M3 12h5.5c4 0 3.5-7 8.5-7h3.5M8.5 12c4 0 3.5 7 8.5 7h3.5M8.5 12h12"/><path d="M18 2.6L20.6 5 18 7.4M18 9.6l2.6 2.4-2.6 2.4M18 16.6l2.6 2.4-2.6 2.4"/>',
    hide: '<path d="M12 2.8v2.4M3.500 13.200a8.500 8 0 0 1 17 0z"/><path d="M12 13.200v5.600a2.200 2.200 0 0 1-4.400 0"/><path d="M9 13.200c0-3.800 1.200-6.500 3-8 1.800 1.500 3 4.200 3 8"/>',
    season: '<circle cx="12" cy="12" r="4.2"/><path d="M12 2.800v2.800M12 18.400v2.800M2.800 12h2.800M18.400 12h2.800M5.500 5.500l2 2M16.500 16.500l2 2M18.500 5.500l-2 2M7.500 16.500l-2 2"/>',
    star: '<path d="M12 3.2l2.6 5.5 6 .8-4.4 4.2 1.1 6-5.3-2.9-5.3 2.9 1.1-6L3.4 9.5l6-.8z"/>',
    fedbuy: '<path d="M3 9l9-5.5L21 9z"/><path d="M5.5 9v6M9.5 9v3M14.5 9v3M18.5 9v6"/><path d="M12 14v7M8.8 17.9l3.2 3.2 3.2-3.2"/>',
    money: '<rect x="2.400" y="7" width="19.200" height="10.800" rx="1.600"/><circle cx="12" cy="12.400" r="2.700"/><path d="M5.600 10v.02M18.400 14.800v.02M5 4.200h14M5 20.600h14"/>',
    qe: '<path d="M3 20.600h18M6 17v-3.600M10 17V8M14 17V4M18 17v-6"/><path d="M3.200 9.400 6.400 5l2.600 1.600"/>',
    alarm: '<path d="M6.500 17.500v-5.200a5.500 5.500 0 0 1 11 0v5.200"/><path d="M4.500 17.500h15v3h-15z"/><path d="M12 3.200V1.800M5.600 5.800l-1-1M18.400 5.800l1-1M12 10.200v3.600M12 15.600v.02"/>',
    repo: '<path d="M4 9a8.5 8.5 0 0 1 15-1.5M20 15a8.5 8.5 0 0 1-15 1.5"/><path d="M19.5 3.5v4.2h-4.2M4.5 20.5v-4.2h4.2"/><path d="M14.2 10c-.4-.8-1.2-1.2-2.2-1.2-1.3 0-2.2.6-2.2 1.6 0 2.2 4.4 1 4.4 3.2 0 1-.9 1.6-2.2 1.6-1 0-1.8-.4-2.2-1.2M12 7.4v9.2"/>',
  };
  var CATS = [
    /* Khalid, 2026-12-21 22:02 UTC: "Build all three": proven tools first, the ones that showed no edge in a reference group
       (justhodl-tool-verdicts, /proven-tools.html). The panels of every category below are grouped the same way (jh-tool-verdicts.js). */
    { id: "t-proven", label: "Proven tools", icon: "medal", rgb: "253,230,138",
      tip: "Every tool by its test: proven, cuts risk, tested with no edge (reference), never tested",
      note: "Read every day from each tool's own test record, so a tool changes group by itself when its test changes.",
      links: [
        ["/proven-tools.html#s-proven", "Proven tools: held up in testing"],
        ["/proven-tools.html#s-strict", "Strict test: after costs, survivors, luck bar"],
        ["/proven-tools.html#s-risk", "Tools that cut risk"],
        ["/proven-tools.html#s-ref", "Reference: tested, no edge"],
        ["/proven-tools.html#s-untested", "Not tested yet"],
        ["/proven-tools.html#s-map", "Picture: more return, or smaller falls?"],
        ["/proven-tools.html#s-rules", "Single rules behind the tools"],
        ["/proven-tools.html#s-changes", "Tools that changed group"]] },
    { id: "t-risk", label: "Risk tools", icon: "shield", rgb: "16,185,129",
      tip: "Quant risk tools: GARCH, vol targeting, CVaR, market regime, CUSUM breaks, credit trend, correlation, momentum, Kalman",
      note: "Tested since 1996: picked on 1996-2010, checked on 2011-2026. " + LINK_NOTE,
      links: [
        ["/quant-tools.html#s-today", "Quant tools today, S&P 500 first"],
        ["/quant-tools.html#s-score", "Tested scorecard: every tool's record"],
        ["/quant-tools.html#s-regime", "Market regime: calm, stressed, crisis"],
        ["/quant-tools.html#s-board", "Every market: GARCH, vol target, CVaR, momentum"],
        ["/quant-tools.html#s-more", "VRP, correlation, CUSUM, credit, pain, fragility"],
        ["/quant-tools.html#s-gauges", "Market risk gauges since 1996"],
        ["/quant-tools.html#s-rboard", "Every market, risk view"],
        ["/quant-tools.html#s-mom", "Time-series momentum portfolio"],
        ["/quant-tools.html#s-carry", "Carry across assets"],
        ["/futures-curves.html", "Futures curves: backwardation, contango, roll yield"],
        ["/debt-due.html", "Debt due within a year: who must borrow again"],
        ["/value-bands.html", "Valuation bands: each company against its own ten years"],
        ["/who-buys.html", "Who is buying: insiders and big funds, tested"],
        ["/risk-engine.html", "Risk engine"],
        ["/crisis-score.html", "Crisis score"],
        ["/barometers.html", "Your watchlists as barometers"],
        ["/alarm-board.html", "Alarm board"],
        ["/regime-map.html", "Risk map: booming vs destroyed"]] },
    { id: "t-timing", label: "Timing tools", icon: "timer", rgb: "14,165,233",
      tip: "Timing tools: VRP, Fed net liquidity, VIX term structure, SKEW, risk appetite, CAPE, calendar effects, when to sell",
      note: "Fed net liquidity and VRP held up after 2010; the rest are shown as gauges. " + LINK_NOTE,
      links: [
        ["/quant-tools.html#s-timing", "Six timing tools today"],
        ["/quant-tools.html#s-timing-hist", "Timing gauges since 1996"],
        ["/sell.html", "When to sell: 19 sell rules tested since 1996"],
        ["/liquidity.html", "Liquidity"],
        ["/liquidity.html#liquidity-turn", "Liquidity turn signal"],
        ["/qe-qt.html#s-next", "Is QE next? The 30-year yield and every sign"],
        ["/news-tape.html?part=sentiment", "Sentiment"],
        ["/economic-surprise.html", "Economic surprise index"],
        ["/canaries.html", "Canaries: early warning"]] },
    { id: "t-picks", label: "Picking models", icon: "target", rgb: "129,140,248",
      tip: "Hedge fund picking models: value + momentum + quality for S&P 500 stocks, ETFs, countries, commodities and bonds",
      note: "17 models tested since 1996; the value + momentum + quality blend beat the S&P 500 members in both halves.",
      links: [
        ["/best-trades.html", "Best trades today, from every method that kept working"],
        ["/pick-models.html#s-today", "Today's picks, S&P 500 first"],
        ["/pick-models.html#s-score", "Tested scorecard: all 17 models"],
        ["/pick-models.html#s-stocks", "S&P 500 stocks, leaders first"],
        ["/pick-models.html#s-etf", "ETFs: sector rotation and dual momentum"],
        ["/pick-models.html#s-country", "Countries: value + momentum"],
        ["/pick-models.html#s-commodity", "Commodities: value and momentum"],
        ["/pick-models.html#s-bond", "Government bonds: carry + value + momentum"],
        ["/asset-picker.html", "Asset picker: every asset by return for the risk"],
        ["/opportunity-finder.html", "Opportunity finder: big upside, small downside"],
        ["/factor-model.html", "Factor model: value, momentum, quality"],
        ["/hf-crowding.html", "Hedge fund crowding"]] },
    { id: "t-score", label: "Score & alerts", icon: "dial", rgb: "244,63,94",
      tip: "Combined score: every tested tool in one 0-100 read per market, signal alerts, trend fund replica, earnings drift",
      note: "Checked on 2011-2026, which it never saw: buy reads beat sell reads by about 5.5 points a year.",
      links: [
        ["/combined-score.html#s-today", "Combined score today, S&P 500 first"],
        ["/combined-score.html#s-board", "Every market, leaders first"],
        ["/combined-score.html#s-record", "Tested record"],
        ["/combined-score.html#s-tools", "The tools and their weights"],
        ["/combined-score.html#s-stocks", "S&P 500 stocks, leaders first"],
        ["/combined-score.html#s-alerts", "Signal alerts: tested signals that flipped"],
        ["/combined-score.html#s-trend", "Trend-following fund replica"],
        ["/combined-score.html#s-earn", "Earnings surprise drift"],
        ["/live-scorecard.html", "Live scorecard: every pick and decision against the S&P 500"],
        ["/live-scorecard.html#s-calls", "Every logged call, right and wrong"],
        ["/accuracy.html?part=signal-scorecard", "Signal scorecard: how each signal did"],
        ["/market-extremes.html?part=top-signals", "Top signals"]] },
    { id: "t-alloc", label: "Allocation", icon: "pie", rgb: "203,213,225",
      tip: "Allocation: risk parity, Black-Litterman on the score, portfolio builder, risk versus reward, strategy portfolios",
      note: "Black-Litterman on the score: 9.5% a year since 2011 with a worst fall of -18%.",
      links: [
        ["/portfolio-engine.html", "Portfolio: weights, forecasts, scenarios, hedges"],
        ["/start-of-day.html", "Start of day: your book, what needs you, pre-trade check"],
        ["/combined-score.html#s-alloc", "Risk parity and Black-Litterman on the score"],
        ["/portfolio-builder.html", "Portfolio builder: risk parity, risk budgets"],
        ["/risk-reward.html", "Risk versus reward meter"],
        ["/live-scorecard.html?part=strategy-portfolio", "Strategy portfolio: proven strategies combined"],
        ["/live-scorecard.html?part=proven-portfolio", "Proven-edge portfolio"],
        ["/strategy-backtest.html", "Strategy backtest: test a rule on any symbol"],
        ["/systematic-flows.html", "Systematic flows: trend funds, vol control"],
        ["/carry-trade.html", "Carry trade and unwind risk"]] },
    { id: "t-turns", label: "Turns & cycles", icon: "turn", rgb: "202,138,4",
      tip: "Turns and cycles: trend turns, the year-over-year turn forecast on the chart, business and industry cycles, recession odds",
      note: "The YoY turn forecast (Fcst) and the Turns icons sit on the chart under the ticker.",
      links: [
        ["/trend-turns.html", "Trend turns: who is turning up or down"],
        ["/trend-turns.html#s-test", "Trend turns: tested record"],
        ["/industry-cycle.html", "Industry cycle"],
        ["/global-cycle.html", "Global business cycle"],
        ["/global-recession.html", "Global recession odds"],
        ["/altseason.html?part=rotation-radar", "Rotation radar"],
        ["/bottom.html", "Bottom desk"]] },
    /* Khalid, 2026-12-19 15:37 UTC: "Add an icon under go that tracks different companies sp500 earnings growth or flat or dump",
       then "Also add Dxy as indicator" (justhodl-earnings-growth, /earnings-growth.html) */
    { id: "t-earn", label: "Earnings growth", icon: "earn", rgb: "0,229,255",
      tip: "S&P 500 earnings: which companies grow, hold flat or fall, breadth since 1996, beats, margins, earnings yield, dollar index",
      note: "Each company's last four quarters against the four before; the EPS and DXY icons sit on the chart's Quant line.",
      links: [
        ["/earnings-growth.html#s-today", "Earnings growth today, S&P 500 first"],
        ["/earnings-growth.html#s-breadth", "Growing, flat or falling since 1996"],
        ["/earnings-growth.html#s-eps", "S&P 500 earnings growth and acceleration"],
        ["/earnings-growth.html#s-sectors", "Sectors, leaders first"],
        ["/earnings-growth.html#s-companies", "Every company, leaders first"],
        ["/earnings-growth.html#s-gauges", "Fund gauges: beats, margins, earnings yield"],
        ["/earnings-growth.html#s-dxy", "Dollar index against earnings"],
        ["/earnings-growth.html#s-record", "Tested record of the earnings gauges"],
        ["/earnings-season.html", "Earnings season scorecard"],
        ["/earnings.html", "Earnings calendar"],
        ["/earnings-quality.html", "Earnings quality"]] },
    /* Khalid, 2026-12-31 01:14 UTC: "Add a risk engine and page that shows risk on and risk off based on metrics of course"
       (justhodl-risk-on-off, /risk-on-off.html). Market regime, Final decisions and Best trades take this call. */
    { id: "t-onoff", label: "Risk on, risk off", icon: "onoff", rgb: "0,214,143",
      tip: "Is today risk on or risk off: 28 metrics that held up in 1998, 2008 and 2020 vote once each, since when, and what would flip it, with every switch since 1996",
      note: "It says how rough the road may be, not which way prices go. Market regime, Final decisions and Best trades take the same call.",
      links: [
        ["/risk-on-off.html", "Today's call and the votes behind it"],
        ["/risk-on-off.html#s-crises", "Each metric in the crises of 1998, 2008 and 2020"],
        ["/risk-on-off.html#s-lists", "Every ticker of your own risk on, risk off lists, tested"],
        ["/risk-on-off.html#s-flip", "What would flip it"],
        ["/risk-on-off.html#s-votes", "Every metric and its vote"],
        ["/risk-on-off.html#s-one", "One metric over time, with change on a year"],
        ["/risk-on-off.html#s-map", "Every vote since 1996"],
        ["/risk-on-off.html#s-past", "Every call since 1996 and the S&P 500 after it"],
        ["/risk-on-off.html#s-assets", "What each market did under each call"],
        ["/risk-on-off.html#s-record", "How far to trust it"],
        ["/risk-on-off.html#s-others", "What your other risk readings say today"]] },
    /* Khalid, 2026-12-19 17:48 UTC: "consolidate all my engines to be able to come up with one unified decision ... risk on , risk
       off, inflation, deflation etc" (justhodl-regime-verdict, /regime-verdict.html) */
    { id: "t-regime", label: "Market regime", icon: "scale", rgb: "249,115,22",
      tip: "One decision from every engine: risk on or off, growth, inflation or disinflation, liquidity, credit, rates, dollar, tested since 1996",
      note: "Each reading weighted by its tested edge on 1996-2010 and judged on 2011 onward; the Regime icon sits on the chart's Quant line.",
      links: [
        ["/regime-verdict.html#s-today", "The decision today: risk on or off, growth, inflation"],
        ["/regime-verdict.html#s-axes", "Every reading behind each call, with its weight"],
        ["/regime-verdict.html#s-history", "Each call since 1996, with change on a year"],
        ["/regime-verdict.html#s-engines", "Every other engine today, S&P 500 first"],
        ["/regime-verdict.html#s-record", "Tested record of each call"],
        ["/regime-board.html", "Regime board: best assets for today's regime"],
        ["/regime-board.html?part=regime", "Regime engine: growth and inflation quadrant"],
        ["/regime-map.html", "Risk map: booming vs destroyed"],
        ["/crisis-score.html", "Crisis score"],
        ["/combined-score.html", "Combined score"]] },
    /* Khalid, 2026-12-21 14:45 UTC: "one final decision that takes all the data from all the the different engines for that topic.
       Analyze them all , rank them based on their importance and grade them all and finally come up with one final conclusion"
       (justhodl-decision-desk, /decisions.html) */
    { id: "t-decide", label: "Final decisions", icon: "decide", rgb: "163,230,53",
      tip: "One graded decision per topic from every engine: S&P 500, tech, world, emerging, bonds, gold, oil, copper, bitcoin, sectors, macro, and one conclusion",
      note: "Every engine on a topic ranked by importance and graded A to F from its tested record (weights set 1996-2010, judged 2011 on).",
      links: [
        ["/decisions.html#s-today", "The final conclusion: stance, favor and reduce"],
        ["/decisions.html#s-glance", "The conclusion at a glance: every call, reward vs risk, who agrees"],
        ["/decisions.html#s-overall", "The overall call since 1996, and what followed each"],
        ["/decisions.html#s-topics", "One decision per topic, graded"],
        ["/decisions.html#s-engines", "Every engine on a topic, ranked and graded"],
        ["/decisions.html#s-map", "Which engines agree: every engine against every topic"],
        ["/decisions.html#s-history", "Each decision since 1996, with change on a year"],
        ["/decisions.html#s-heat", "Every decision since 1996 as one heat map"],
        ["/decisions.html#s-record", "Tested record of every decision"],
        ["/decisions.html#s-sectors", "US sectors, leaders first"],
        ["/live-scorecard.html#s-decisions", "Live scorecard: how the decisions are doing"],
        ["/regime-verdict.html", "Market regime verdict"],
        ["/combined-score.html", "Combined score"],
        ["/risk-reward.html", "Risk versus reward meter"],
        ["/sell.html", "When to sell"]] },
    /* Khalid, 2027-01-01 20:57 UTC: "put in an icon for it under go icon so that i can just access whatever i feel like. But make aure this one only
       have the biggest features so.this way it justify its spot and it has a unique purpose": the first icon under GO, one press opens the page. */
    { id: "t-launch", label: "Launcher", icon: "launch", rgb: "255,210,74", top: true, open: "/launcher.html",
      tip: "Your biggest tools on one page: big cards, each over its own latest data",
      note: "Only the biggest tools stand here; everything else is in GO.",
      links: [
        ["/launcher.html", "Launcher: your biggest tools at a glance"],
        ["/best-trades.html", "Best trades"],
        ["/risk-on-off.html", "Risk on, risk off"],
        ["/whats-hot.html", "What's hot"],
        ["/market-map.html", "S&P 500 heat map"],
        ["/compare-graphs.html", "Compare graphs"],
        ["/indicator-screener.html", "Stock screener"],
        ["/institutional-money.html", "Money in and out"],
        ["/crypto-desk.html", "Crypto"],
        ["/world-curves.html", "Yield curves"],
        ["/repo.html", "Repo and the Fed"],
        ["/market-calendar.html", "Calendar"],
        ["/news-flow.html", "News flow"]] },
    /* Khalid, 2026-12-21 16:59 UTC: "Add 2 engines: first that would help me analyze a stock , etf or any other asset class i wanna buy ...
       Put the icon for it below go"; 17:03 UTC: "The 2nd engine would give a list of stocks and etfs and asset classes that fit that
       criteria" (justhodl-buy-check, /buy-check.html and /buy-screener.html). top: true puts it right under GO by default. */
    { id: "t-buy", label: "Buy checklist", icon: "buy", rgb: "236,72,153", top: true,
      tip: "Should I buy it? Your market rules and the asset's own rules for any stock, ETF or asset, and the screener of everything that fits",
      note: "Market rules read every Friday since 1996 (set on 1996-2010, judged on 2011 on); asset rules run on the chart's own technical math.",
      links: [
        ["/best-trades.html#s-picks", "Best trades today: one short list, proven methods only"],
        ["/best-trades.html#s-record", "Best trades: does the list beat the S&P 500?"],
        ["/buy-check.html#s-verdict", "Buy checklist: should I buy it, and if not why"],
        ["/copp-rule.html", "Copp buy rule: may stocks be bought today?"],
        ["/copp-rule.html#s-crises", "Copp buy rule in 1998, 2008 and 2019 to 2020"],
        ["/copp-rule.html#s-options", "S&P 500 options volume beside Copp"],
        ["/buy-check.html#s-macro", "The market rules today, each with its record"],
        ["/buy-check.html#s-asset", "The asset's own rules: trend, sector, money, base, technicals"],
        ["/buy-check.html#s-company", "Financials, share issuance, money and news"],
        ["/buy-check.html#s-mchart", "Each market rule since 1996, with change on a year"],
        ["/buy-check.html#s-record", "Tested record of every rule"],
        ["/buy-screener.html#s-list", "Buy screener: every stock, ETF and asset that fits"],
        ["/buy-screener.html#s-head", "Screener today: what fits and what is one rule away"],
        ["/decisions.html", "Final decisions"],
        ["/crisis-score.html", "Crisis score"]] },
    /* Khalid, 2027-01-02 02:17 UTC: "never suggest buying a stock or etf whdn Dxy rising in Coppock ... Dxy and ice boa ccc semiworst rising on copp is a
       major major warning sign ... sofr repo rate starting to spike overnight is your final straw to flash red crisis" (justhodl-crisis-alarm). */
    { id: "t-alarm", label: "Crisis alarm", icon: "alarm", rgb: "255,23,23", top: true,
      tip: "The dollar's Copp, the CCC bonds' Copp and overnight repo, as one alarm: no buys, major warning, or red and all in cash",
      note: "Red came the morning Lehman failed in 2008. In 1998, September 2019 and March 2020 the dollar's Copp was falling and no alarm came.",
      links: [
        ["/crisis-alarm.html", "Today's level and the three readings"],
        ["/crisis-alarm.html#s-hist", "Every level since 1996, against the S&P 500"],
        ["/crisis-alarm.html#s-test", "What obeying it cost and saved"],
        ["/crisis-alarm.html#s-crises", "1998, 2008, 2019 and 2020, and six other falls"],
        ["/crisis-alarm.html#s-red", "Every start of an alarm, false ones too"],
        ["/crisis-alarm.html#r2008", "Replay: the red alarm of September 15, 2008"],
        ["/crisis-alarm.html#s-others", "What your other stress engines say today"],
        ["/crisis-alarm.html#s-rules", "The exact rules, and what cash means"],
        ["/crisis-score.html", "Crisis score"],
        ["/repo.html", "Repo market"]] },
    /* Khalid, 2027-01-01 17:15 UTC: "Im going to add pictures of cool features and easy icons to find them . Comparing two or 3 graphs is
       extremely important to me". */
    { id: "t-compare", label: "Compare graphs", icon: "compare", rgb: "92,160,255", top: true,
      tip: "Two, three or more graphs on one chart, stacked or side by side: prices, company numbers, economies and yield curves, on the same dates",
      note: "The same button stands on every chart, and beside it at the right edge.",
      links: [
        ["/compare-graphs.html", "Compare any graphs"],
        ["/compare-graphs.html#r-fed", "S&P 500 and the Fed's balance sheet"],
        ["/compare-graphs.html#r-tech", "NVIDIA, Microsoft and Apple"],
        ["/compare-graphs.html#r-sales", "Apple and Google: sales by quarter"],
        ["/compare-graphs.html#r-bulls", "Bull markets lined up at their start"],
        ["/compare-graphs.html#r-curves", "Yield curves: US, Germany, Japan, UK"],
        ["/compare-graphs.html#r-uscurve", "The US curve now, a year ago and in 2007"],
        ["/fundamental-graphs.html", "One company's numbers over time"],
        ["/compare.html", "Companies side by side"]] },
    /* Khalid, 2027-01-01 19:55 UTC: "In both desktop and mobile app you should highlist hottest themes, hottest etfs, hottest stocks. Etfs and
       stocks with biggest inflows and outflows. Stocks and etfs and themes witn biggest mentions". */
    { id: "t-hot", label: "What's hot", icon: "hot", rgb: "255,87,34", top: true,
      tip: "The hottest themes, ETFs and stocks today, the biggest inflows and outflows, and who is talked about most",
      note: "Hot is not a reason to buy: the 20 hottest stocks trailed the S&P 500 since 2011.",
      links: [
        ["/whats-hot.html", "What's hot today: the whole list"],
        ["/whats-hot.html#s-hot", "Hottest themes, ETFs and stocks"],
        ["/whats-hot.html#s-money", "Biggest inflows and outflows"],
        ["/whats-hot.html#s-talk", "Most mentioned, against a usual week"],
        ["/whats-hot.html#s-test", "Does buying what's hot pay?"],
        ["/theme-heat.html", "Every theme by heat"],
        ["/retail-flow.html", "What small investors buy and sell"],
        ["/news-flow.html", "News flow"]] },
    /* Khalid, 2027-01-01 17:15 UTC, a photo of TradingView's Macro maps: "Im going to add pictures of cool features and easy icons to find them". */
    { id: "t-maps", label: "Macro maps", icon: "maps", rgb: "70,205,215", top: true,
      tip: "The world on one map, with a slider through time: inflation, interest rates, growth, unemployment, 10-year yields, debt and more",
      note: "Pick countries on the map to draw them together, or send them to Compare graphs.",
      links: [
        ["/macro-maps.html", "World map with a time slider"],
        ["/macro-maps.html#inflation", "Inflation"],
        ["/macro-maps.html#rate", "Central bank interest rates"],
        ["/macro-maps.html#gdp", "Economic growth"],
        ["/macro-maps.html#jobless", "Unemployment"],
        ["/macro-maps.html#yield10", "10-year government yields"],
        ["/macro-maps.html#debt", "Government debt"],
        ["/market-calendar.html#economy", "Calendar: economic releases, week by week"],
        ["/global-markets.html", "Stock markets of the world on a map"]] },
    /* Khalid, 2027-01-01 17:15 UTC, photos of TradingView's ETF screener, Pine screener and News Flow. */
    { id: "t-screen", label: "Screeners", icon: "screen", rgb: "90,214,140", top: true,
      tip: "Find funds by kind, return, risk, flows or yield, and stocks by any indicator with your own settings",
      note: "Tick two or three names in a screener and press Compare to draw them together.",
      links: [
        ["/fund-screener.html", "Fund screener: every US fund"],
        ["/fund-screener.html#best-five", "Funds: best five years"],
        ["/fund-screener.html#income", "Funds: income"],
        ["/fund-screener.html#money-in", "Funds: money coming in"],
        ["/indicator-screener.html", "Indicator screener: your own settings"],
        ["/indicator-screener.html#golden", "Indicators: golden cross"],
        ["/indicator-screener.html#dip", "Indicators: dip in an uptrend"],
        ["/indicator-screener.html#high", "Indicators: new one-year high"],
        ["/buy-screener.html#s-list", "Buy screener: what passes your checklist"],
        ["/crypto-screener.html", "Coin screener"],
        ["/news-flow.html#watchlist", "News flow: your watchlists"]] },
    /* Khalid, 2027-01-01 17:11 UTC: "I just came across a cool feature: Trading journal" (justhodl-trade-journal, /trade-journal.html). Right after the
       buy checklist: first whether to buy, then what came of it. */
    { id: "t-journal", label: "Trading journal", icon: "journal", rgb: "170,240,220", top: true,
      tip: "Your own trades: what they made beside the same dollars in the S&P 500, a calendar, your habits and your risk. Type a trade or load your broker's file",
      note: "Private to your account. Nothing is connected to your broker.",
      links: [
        ["/trade-journal.html", "My trading journal"],
        ["/trade-journal.html#add", "Add a trade"],
        ["/trade-journal.html#file", "Load a broker's file"],
        ["/trade-journal.html#s-cal", "Calendar: every day's result"],
        ["/trade-journal.html#s-list", "All my trades"],
        ["/trade-journal.html#s-spx", "Against the S&P 500"],
        ["/trade-journal.html#s-said", "What JustHodl said the day I bought"],
        ["/trade-journal.html#s-habits", "My habits: what makes and what costs money"],
        ["/trade-journal.html#s-risk", "Risk, stops and bad luck"],
        ["/journal.html", "Decision journal: calls I locked in, graded later"]] },
    /* Khalid, 2026-12-23 19:31 UTC: "Add another engine for yield curves it should cover all important yields curves worlwide ...
       and make sure you ads an icon forit belowe go". */
    { id: "t-curves", label: "Yield curves", icon: "curves", rgb: "192,132,252", top: true,
      tip: "Yield curves worldwide: US slopes, BTP-Bund and every European gap, carry trade gaps, each country's own curve",
      note: "Every line has its full history, most of it from 1996 or earlier, and its change on a year.",
      links: [
        ["/world-curves.html", "World yield curves: today in four sentences"],
        ["/world-curves.html#s-hist", "Any curve or gap, full history, compare up to four"],
        ["/world-curves.html#s-all", "Every line: US, Europe, carry trade, 40 countries"],
        ["/world-curves.html#s-years", "When each country's curve turned upside down"],
        ["/world-curves.html#s-carry", "What the carry trade paid, by currency"],
        ["/world-curves.html#s-shape", "Whole curves today against a year ago"],
        ["/world-curves.html#s-rec", "What followed when the US curve turned upside down"],
        ["/yield-curve.html", "US yield curve in depth"],
        ["/carry-trade.html", "Carry trade desk"],
        ["/bonds.html", "Bond desk"],
        ["/bond-map.html", "Bond map"]] },
    /* Khalid, 2026-12-24 00:10 UTC: "pay great attention to and add a specific engine for it is end of quarter balancing anf
       buying and selling and huge options expiration dates". */
    { id: "t-qend", label: "Quarter-end & expiry", icon: "qend", rgb: "205,140,105", top: true,
      tip: "Quarter-ends, month-ends and options expiries: who has to buy or sell, how much, and what held since 1996",
      note: "Sizes are estimates and say so. Only patterns that held in both halves of the record count.",
      links: [
        ["/flow-dates.html", "The next date: who has to buy or sell"],
        ["/flow-dates.html#s-ahead", "Every date ahead: quarter-ends, expiries, index changes"],
        ["/flow-dates.html#s-who", "Who may have to trade, and how much"],
        ["/flow-dates.html#s-opt", "Options that end, by date and by strike"],
        ["/flow-dates.html#s-pattern", "The month-end pattern that held since 1996"],
        ["/flow-dates.html#s-tests", "Everything that was tested"],
        ["/flow-dates.html#s-plans", "Pension plans: should have traded, and did"],
        ["/flow-dates.html#s-hedge", "The big quarter-end hedge and its strikes"],
        ["/flow-dates.html#s-fund", "Overnight cash at quarter-ends"],
        ["/systematic-flows.html#s-cal", "Flow calendar: buybacks and systematic funds"],
        ["/dealer-gamma.html", "Dealer gamma"]] },
    /* Khalid, 2026-12-24 01:57 UTC: "Make sure you put an icon for sharadar under go so i can review its data". */
    { id: "t-shar", label: "Sharadar data", icon: "fin", rgb: "255,158,145", top: true,
      tip: "The Sharadar bundle you pay for: every table, any stock or fund, prices, statements, insiders and big funds",
      note: "The figures are licensed to you alone, so they open after you sign in.",
      links: [
        ["/sharadar.html#s-now", "The bank today: how fresh, how much, what is missing"],
        ["/sharadar.html#s-board", "Every company and fund, S&P 500 first"],
        ["/sharadar.html#s-one", "One ticker: prices, statements, insiders, funds"],
        ["/sharadar.html#s-tables", "Every table: what it holds and since when"],
        ["/sharadar.html#s-cover", "How much it covers, year by year since 1997"],
        ["/sharadar.html#s-rows", "Raw rows of any table, and save them"],
        ["/who-buys.html", "Who is buying: insiders and big funds, tested"],
        ["/value-bands.html", "Valuation bands"]] },
    /* Khalid, 2026-12-24 14:21 UTC: "improve the engine that track us treasury auctions daily ... and add an icon to it below go". */
    { id: "t-auct", label: "Treasury auctions", icon: "gavel", rgb: "120,255,250", top: true,
      tip: "Every US Treasury auction on the day it is held, beside market tops, crashes and times when money dried up",
      note: "Read once each weekday after the afternoon results. The record starts in October 1979.",
      links: [
        ["/auctions.html", "The day's sales: who bid, who bought"],
        ["/auctions.html#s-now", "Every maturity now, against its last twelve sales"],
        ["/auctions.html#s-crisis", "Tops with ample liquidity, crashes without, and today"],
        ["/auctions.html#s-map", "Is money easy, and are bids close together?"],
        ["/auctions.html#s-line", "The whole record since 1981 with the S&P 500"],
        ["/auctions.html#s-test", "Did auctions ever warn first?"],
        ["/auctions.html#s-term", "One maturity through time"],
        ["/auctions.html#s-who", "Who bought"],
        ["/auctions.html#s-size", "How much the government sold"],
        ["/auctions.html#s-next", "What is sold next"],
        ["/auctions.html#s-back", "The Treasury buying back its own debt"],
        ["/treasury-buyers.html", "Who holds and buys Treasuries"]] },
    /* Khalid, 2026-12-24 14:21 UTC: "also build another engine and icon below go for fed buying of us treasuries i want to know how
       much they bought that day whats their current total purchases and whats their futures planned purchases". */
    { id: "t-fedbuy", label: "Fed Treasury buying", icon: "fedbuy", rgb: "134,239,172", top: true,
      tip: "What the Fed bought today, what it owns and will buy next, and its repo, reverse repo and swaps since the 1990s",
      note: "Every figure is the New York Fed's own. Nothing past its published schedule is guessed.",
      links: [
        ["/fed-buying.html", "Today: bought, total so far, owned, planned"],
        ["/fed-buying.html#s-day", "The last operation, bond by bond"],
        ["/fed-buying.html#s-plan", "The published plan: dates, maturities, largest sizes"],
        ["/fed-buying.html#s-totals", "Running totals: purchases beside holdings"],
        ["/fed-buying.html#s-hist", "What the Fed owns since the 1990s, change on a year"],
        ["/fed-buying.html#s-repo", "Repo: cash the Fed lends, today and since 1945"],
        ["/fed-buying.html#s-rrp", "Reverse repo: cash parked at the Fed since 1996"],
        ["/fed-buying.html#s-swaps", "Swaps: dollars lent to foreign central banks"],
        ["/fed-buying.html#s-numbers", "Repo, reverse repo and swaps: every number"],
        ["/fed-buying.html#s-months", "Every purchase since 2005, by month and by day"],
        ["/fed-buying.html#s-due", "What falls due over the next year"],
        ["/fed-buying.html#s-prog", "Past buying programmes and what markets did"],
        ["/treasury-buyers.html", "Who buys Treasuries"],
        ["/securities-held-outright.html", "All Fed holdings"]] },
    /* Khalid, 2027-01-02 02:56 UTC: "I want you to build an engine and page that tracks only QE and QT", and 02:53 "Us treasury 30 yesy yield dumping hard
       always suggest fed is about to start qe. Also add any metric that precede and force fed to restart QE". */
    { id: "t-qe", label: "QE and QT", icon: "qe", rgb: "57,135,229", top: true,
      tip: "Only QE and QT: what the Fed is doing with its bonds now, every program since 2008, and how near the next one is",
      note: "The 30-year yield dumped hard before every QE, and four times for nothing. There have been only four QE programs.",
      links: [
        ["/qe-qt.html", "Today: QE, QT or neither"],
        ["/qe-qt.html#s-hist", "The Fed's balance sheet since 1996, QE and QT shaded"],
        ["/qe-qt.html#s-kinds", "Pace: long Treasuries, mortgage bonds, bills"],
        ["/qe-qt.html#s-prog", "Every QE and QT program and what markets did"],
        ["/qe-qt.html#s-next", "Is QE next? The 30-year yield and every sign"],
        ["/qe-qt.html#s-dump", "Your sign: every hard dump and what followed"],
        ["/qe-qt.html#s-signs", "Every sign and its record"],
        ["/qe-qt.html#s-crises", "The signs in 1998, 2008, 2019 and 2020"],
        ["/qe-qt.html#s-forced", "Forced by a cash shortage, or by choice"],
        ["/qe-qt.html#s-qt", "Is QT next?"],
        ["/qe-qt.html#s-world", "Other central banks"],
        ["/liquidity.html", "Liquidity"]] },
    /* Khalid, 2026-12-24 14:44 UTC, on the repo engine: "enhance it and add as many visuals as needed", like the auctions one. */
    { id: "t-repo", label: "Repo market", icon: "repo", rgb: "223,255,0", top: true,
      tip: "What overnight cash costs today, who lends and borrows it, beside market tops, crashes and money squeezes",
      note: "Read once each evening. The daily US record starts in February 1998, Britain's in January 1996.",
      links: [
        ["/repo.html", "Today: is cash easy or tight?"],
        ["/repo.html#s-day", "Every overnight rate between the Fed's floor and ceiling"],
        ["/repo.html#s-like", "Tops with plenty of money, crashes without, and today"],
        ["/repo.html#s-path", "Three months before and after each of them"],
        ["/repo.html#s-hist", "Any measure through time, change on a year"],
        ["/repo.html#s-tests", "Did repo ever warn first?"],
        ["/repo.html#s-fed", "What the Fed lent and took in, day by day"],
        ["/repo.html#s-who", "Who borrows and who lends since 1980"],
        ["/repo.html#s-coll", "What is pledged, and the safety margins"],
        ["/repo.html#s-turns", "Month, quarter and year ends since 1998"],
        ["/repo.html#s-table", "Every measure today"],
        ["/repo.html#s-board", "All 1,800 series"]] },
    /* Khalid, 2027-01-01 20:46 UTC: "build an engine and page that track money markets. And have that in my desktop app and phone app". */
    { id: "t-money", label: "Money markets", icon: "money", rgb: "159,175,90", top: true,
      tip: "Is cash easy or scarce today: overnight rates, Treasury bills, commercial paper, CDs, money funds, the Fed and 28 markets abroad",
      note: "The warning signs came early in 2007 only. In 1998, 2019 and 2020 they turned once the trouble had started.",
      links: [
        ["/money-markets.html", "Today: calm or short of cash"],
        ["/money-markets.html#s-all", "What moved: every rate and amount"],
        ["/money-markets.html#s-hist", "Any line through time, change on a year"],
        ["/money-markets.html#s-over", "Overnight cash against the Fed's range"],
        ["/money-markets.html#s-spike", "Spikes, newest and biggest since 1998"],
        ["/money-markets.html#s-cp", "Commercial paper and CDs"],
        ["/money-markets.html#s-funds", "Money market funds: flows, holdings, yields"],
        ["/money-markets.html#s-fed", "Bank reserves and emergency cash from the Fed"],
        ["/money-markets.html#s-world", "Money markets abroad"],
        ["/money-markets.html#s-test", "Did the signs work in 1998, 2008, 2019 and 2020?"],
        ["/repo.html", "Repo market"],
        ["/inflows-outflows.html", "Money fund inflows and outflows"]] },
    /* Khalid, 2026-12-24 19:03 UTC: "build an engine that would pick stocks and etfs and different assets classes and allocations based
       on different famous investors style ... make sure the engine explained why these stocks and etfs were picked". */
    { id: "t-famous", label: "Famous investors", icon: "star", rgb: "184,196,255", top: true,
      tip: "What the published rules of Buffett, Soros, Livermore, Wyckoff, Druckenmiller, Burry and seven more would own today, and why",
      note: "Styles from what each investor wrote or said, never their own picks. Tested since 2000 against the S&P 500.",
      links: [
        ["/investor-styles.html", "Today: what each style owns and its record"],
        ["/investor-styles.html#s-orders", "What they buy and sell at the next close, and why"],
        ["/investor-styles.html#s-style", "One style: every holding, its reason and its exit"],
        ["/investor-styles.html#s-mix", "How each style spreads the money"],
        ["/investor-styles.html#s-agree", "Where the styles agree and disagree"],
        ["/investor-styles.html#s-test", "Would the rules have worked since 2000?"],
        ["/investor-styles.html#s-track", "The live record"],
        ["/pick-models.html", "Picking models"],
        ["/institutional-money.html", "Institutional money"],
        ["/wyckoff-desk.html", "Wyckoff desk"]] },
    /* Khalid, 2026-12-30 16:20 UTC: "i can type in CCC andnit would give me all the different etfs, stocks and ways to invest in that ...
       also it ahould always scan for the best opportunities to invest in the market throughout all the different market classes". */
    { id: "t-ways", label: "Ways to invest", icon: "ways", rgb: "0,255,150", top: true,
      tip: "Type anything, like CCC, gold, Japan or NVDA: every fund and stock that gets you in, how much of it each really holds, and the best one",
      note: "The pick is the cheapest fund that is almost all the thing you typed. It gets you that market; it doesn't make it a good buy.",
      links: [
        ["/ways-in.html", "Type anything, see every way in and the best one"],
        ["/ways-in.html#s-scan", "Every market today: rising, turning up, pulled back"],
        ["/ways-in.html#s-board", "All 98 markets, S&P 500 first"],
        ["/ways-in.html#s-record", "Does picking markets this way work? Since 1996"],
        ["/opportunity-finder.html", "Opportunity finder: tested setups in every asset class"],
        ["/best-trades.html", "Best trades today"],
        ["/etf-holdings.html", "What one ETF holds"],
        ["/sell.html", "When to sell"]] },
    /* Khalid, 2026-12-30 20:27 UTC: "build engines and pages that would give us and edge and intel to predict which stocks would.boom ... demand
       for different metals ... manufacturing capacities and transportstion of those metals and backup orders". */
    { id: "t-signs", label: "Booms and busts ahead", icon: "signs", rgb: "255,122,89", top: true,
      tip: "Which industries' orders, prices, customers and freight point to a boom or a bust, metal by metal, and the stocks inside them",
      note: "Trust the bust side more: the worst-scored industries lagged the S&P 500 badly since 2011. The lead of the best could still be luck.",
      links: [
        ["/boom-signs.html", "Today: signs of a boom and of a bust"],
        ["/boom-signs.html#s-all", "Every industry, best signs first"],
        ["/boom-signs.html#s-one", "One industry: what lifts it, who buys from it"],
        ["/boom-signs.html#s-metals", "Metal by metal: price and demand"],
        ["/boom-signs.html#s-series", "Orders, freight and building"],
        ["/boom-signs.html#s-stocks", "Stocks inside those industries"],
        ["/boom-signs.html#s-test", "How far to trust it"],
        ["/boom-signs.html#s-signs", "Every sign, tested alone"],
        ["/industry-cycle.html", "Strong and weak industries: factories and jobs"],
        ["/port-cargo.html", "Port cargo"]] },
    /* Khalid, 2026-12-31 18:02 UTC: "The next engine and page i want you to build is New orders. My tradingview has a list of New orders tickers
       that you can add to my engine and page . Make sure the page has an icon in go". */
    { id: "t-orders", label: "New orders", icon: "orders", rgb: "96,165,170", top: true,
      tip: "What customers just ordered from factories: the US by industry, 43 countries and every ticker of your New orders lists",
      note: "Orders show factory output about five months ahead. They didn't time the S&P 500 in the tests.",
      links: [
        ["/new-orders.html", "What orders say now"],
        ["/new-orders.html#s-chart", "History since 1952, and the change on a year"],
        ["/new-orders.html#s-ind", "US industries: orders and work in hand"],
        ["/new-orders.html#s-world", "Around the world: map and 43 countries"],
        ["/new-orders.html#s-his", "Your New orders tickers"],
        ["/new-orders.html#s-test", "What orders told investors, tested"],
        ["/forward-orders.html", "Companies by the orders they hold"],
        ["/manufacturing.html", "US manufacturing"],
        ["/industry-cycle.html", "Strong and weak industries"]] },
    /* Khalid, 2026-12-31 18:04 UTC: "Do the same for Leading indicators. There is also a tradinview list for that one too" (his New orders
       ask before it: "Make sure the page has an icon in go"). scripts/leading_indicators, once a day. */
    { id: "t-lead", label: "Leading indicators", icon: "lead", rgb: "178,255,89", top: true,
      tip: "Your 62 leading indicators: how many countries are rising, who is slowing or recovering, and how early each one really turned",
      note: "Each one is graded on what was published at the time, before recessions and falls of the S&P 500.",
      links: [
        ["/leading-indicators.html", "Today: what the leading indicators say"],
        ["/leading-indicators.html#s-breadth", "Countries rising, beside the S&P 500"],
        ["/leading-indicators.html#s-clock", "Where each country stands in its cycle"],
        ["/leading-indicators.html#s-map", "Every country, every month since 1996"],
        ["/leading-indicators.html#s-list", "Your 62 tickers"],
        ["/leading-indicators.html#s-us", "The US leading index, rebuilt"],
        ["/leading-indicators.html#s-score", "Which ones really led"],
        ["/leading-indicators.html#s-lead", "How many months ahead, fall by fall"],
        ["/recession-odds.html", "US recession odds"]] },
    /* Khalid, 2026-12-30 17:17 UTC: "tracks the stocks the most explosive stocks and etfs the ones that once they pump or dump. They pump
       or dump big". */
    { id: "t-boom", label: "Most explosive", icon: "boom", rgb: "255,176,0", top: true,
      tip: "The stocks and ETFs that pump big and dump big: how far each one usually runs, how often, and which ones are moving now",
      note: "Explosive names stay explosive, but holding them didn't pay in the test since 1998. Size them small.",
      links: [
        ["/explosive.html", "The most explosive stocks and ETFs today"],
        ["/explosive.html#s-list", "The whole list: usual and biggest pump and dump"],
        ["/explosive.html#s-moving", "Pumping and dumping right now"],
        ["/explosive.html#s-one", "One name: every pump and dump since 1998"],
        ["/explosive.html#s-market", "How explosive the whole market is, by month"],
        ["/explosive.html#s-test", "Does explosive stay explosive, and does it pay?"],
        ["/stock-volatility.html", "Volatility desk: daily swings of every stock"],
        ["/sell.html", "When to sell"]] },
    /* Khalid, 2027-01-01 20:42 UTC: "Build an engine and page that tracks the biggest names in sp500 with the biggest declines and also how
       far are they from their all time low ... when their bollinger band tightens too much ... double bottom on weeekly ... below their 250". */
    { id: "t-fallen", label: "Fallen giants", icon: "fallen", rgb: "190,75,75", top: true,
      tip: "The S&P 500's biggest names: how far each one fell, how far it stands over its lowest price, squeezes, weekly double bottoms and the 250-week average",
      note: "None of these signals beat the average S&P 500 company since 1998. Use the page to find names worth a look.",
      links: [
        ["/fallen-giants.html", "The biggest falls today"],
        ["/fallen-giants.html#s-news", "New signals, and what is about to trigger"],
        ["/fallen-giants.html#s-list", "Every company, sorted by any figure"],
        ["/fallen-giants.html#only=sq", "In a weekly Bollinger squeeze"],
        ["/fallen-giants.html#only=db1", "Weekly double bottoms forming"],
        ["/fallen-giants.html#only=db2", "Weekly double bottoms finished"],
        ["/fallen-giants.html#only=ma", "Under their 250-week average"],
        ["/fallen-giants.html#s-one", "One company since its record began"],
        ["/fallen-giants.html#s-breadth", "How many giants are down, since 1998"],
        ["/fallen-giants.html#s-test", "Did these signals work in 1998, 2008 and 2019?"],
        ["/drawdowns.html", "Drawdowns: every fall of the S&P 500"]] },
    /* Khalid, 2026-12-30 17:17 UTC: "Another one called market cycle that tracks the length of asset classes bull and bear markets and how
       many days or month they still have in that cycle also it tracks their turning points". */
    { id: "t-cycle", label: "Market cycle", icon: "cycle", rgb: "72,118,255", top: true,
      tip: "How old every bull and bear market is, how much time may be left, and where they turned: 45 markets since 1927, the S&P 500 first",
      note: "Time left is a range from past cycles, never a date. Confirmed turns stand apart from possible ones.",
      links: [
        ["/market-cycle.html", "Today: the S&P 500's cycle, its age and time left"],
        ["/market-cycle.html#s-board", "Every market: age, days left, what would end it"],
        ["/market-cycle.html#s-map", "Every bull and bear market since 1927"],
        ["/market-cycle.html#s-one", "One market: price, cycles, change on a year"],
        ["/market-cycle.html#s-turns", "Turning points: confirmed, possible, near misses"],
        ["/market-cycle.html#s-test", "How far to trust the time left"],
        ["/market-cycle.html#s-follow", "Does it pay to act on a confirmed turn?"],
        ["/drawdowns.html", "Drawdowns: every fall of the S&P 500"],
        ["/btc-cycle.html", "Bitcoin cycle bands"],
        ["/global-cycle.html", "Global business cycle"]] },
    /* Khalid, 2026-12-30 17:17 UTC: "add another engine and page called where to hide for stocks and etfs and asset classes that are the
       least volatile and they dump the least during any crisis". */
    { id: "t-hide", label: "Where to hide", icon: "hide", rgb: "124,88,255", top: true,
      tip: "Stocks, ETFs and asset classes that swing least and fell least in every drop of 10% or more of the S&P 500 since 1987",
      note: "Nothing is safe for certain. The page shows each crisis by itself, and whether hiding places held the next time.",
      links: [
        ["/where-to-hide.html", "Best hiding places today"],
        ["/where-to-hide.html#s-assets", "Asset classes in every crisis since 1987"],
        ["/where-to-hide.html#s-price", "What each hiding place paid"],
        ["/where-to-hide.html#s-etfs", "ETFs, by kind"],
        ["/where-to-hide.html#s-stocks", "Stocks, by sector"],
        ["/where-to-hide.html#s-find", "Look up a stock or ETF"],
        ["/where-to-hide.html#s-test", "Does hiding work twice?"],
        ["/where-to-hide.html#s-cost", "What hiding costs in good years"],
        ["/where-to-hide.html#s-past", "Who hid best each time"],
        ["/drawdowns.html", "Drawdowns of every asset"],
        ["/fortress.html", "Fortress: stocks that hold on bad days"]] },
    /* Khalid, 2026-12-30 17:17 UTC: "another engine and page called season which tracks stocks and etfs seasonality and how much they
       pump or dump during that season". */
    { id: "t-season", label: "Season", icon: "season", rgb: "255,176,240", top: true,
      tip: "When in the year each stock and ETF tends to pump or dump, by how much, and how often it really did",
      note: "Pump seasons of stocks repeat a little. Dump seasons and ETF seasons did not repeat in the test.",
      links: [
        ["/season.html", "In season now and next"],
        ["/season.html#s-pump", "Pump season: biggest usual gains"],
        ["/season.html#s-dump", "Dump season: biggest usual falls"],
        ["/season.html#s-year", "The year at a glance"],
        ["/season.html#s-one", "One stock or ETF, year by year"],
        ["/season.html#s-test", "Do seasons repeat?"],
        ["/season.html#s-live", "The live record"],
        ["/flow-dates.html", "Quarter-end and expiry days"],
        ["/commodity-monitor.html#s-season", "Commodity seasons"]] },
    /* Khalid, 2026-12-31 21:14 UTC: "The next big gap i think my system need coverage on is crypto tool. My system barely have any crypto tool"; 21:46 UTC:
       "Also you need to add bitcoin dominance, stable coins dominance. Bitcoin miners eelling and capitulation,  huge transfers into exchanges, altseason metrics". */
    { id: "t-crypto", label: "Crypto", icon: "crypto", rgb: "247,147,26", top: true,
      tip: "Every crypto tool in one place: tested rules, dominance and altseason, miners and exchange transfers, 800 coins, funds, options, funding, Ether, fees, mood, yields",
      note: "Trend rules made Bitcoin's falls smaller. Dominance, altseason, miners and transfers had no lasting edge in the tests.",
      links: [
        ["/crypto-desk.html", "Crypto desk: every tool and what it says today"],
        ["/crypto-strategies.html", "Strategies tested, and how much Bitcoin to hold"],
        ["/crypto-dominance.html", "Bitcoin and stablecoin dominance, altseason"],
        ["/crypto-miners.html", "Miners giving up, and huge transfers into exchanges"],
        ["/crypto-screener.html", "Coin screener: 800 coins"],
        ["/crypto-fees.html", "Fees and revenue of protocols and chains"],
        ["/crypto-seasons.html", "Halvings, seasons and big falls"],
        ["/crypto-together.html", "What Bitcoin moves with"],
        ["/crypto-options.html", "Options desk: expected moves, what a fall costs to insure, big bets"],
        ["/crypto-funds.html", "Funds and treasury companies: who is buying"],
        ["/crypto-funding.html", "Funding map: what it costs to stay long"],
        ["/ether-desk.html", "Ether: staking, supply, use and layer 2s"],
        ["/crypto-mood.html", "Mood and odds: fear and greed, attention, bettors"],
        ["/crypto-yields.html", "Yields against Treasury bills, and hacks"],
        ["/crypto-cycle.html", "Cycle signals: every top and bottom indicator, tested"],
        ["/crypto-holders.html", "Holders: who owns Bitcoin, what they paid, who sells"],
        ["/crypto-network.html", "Bitcoin network: mining power, pools, fees, lightning"],
        ["/crypto-traders.html", "Big traders: what they hold and where they are wiped out"],
        ["/crypto-exchanges.html", "Exchanges: coins held, runs, who trades most"],
        ["/crypto-chains.html", "Chains and DeFi: money locked, trading, fees"],
        ["/crypto-stocks.html", "Crypto stocks against Bitcoin"],
        ["/crypto-tools.html", "Drip buying calculator and CME gaps"],
        ["/crypto-buzz.html", "Buzz and builders: talk, searches, code"],
        ["/alts-vs-btc.html", "Altcoins against Bitcoin"],
        ["/altseason.html", "Altseason checks"],
        ["/crypto-positioning.html", "Leverage and positioning"],
        ["/crypto-pressure.html", "Buying and selling pressure"],
        ["/onchain.html", "On-chain value"],
        ["/btc-cycle.html", "Bitcoin cycle bands"],
        ["/crypto-liquidity.html", "Crypto cash: stablecoins"],
        ["/crypto-risk.html", "Dump risk"],
        ["/crypto-narratives.html", "Themes"],
        ["/crypto-map.html", "Heat map of coins"],
        ["/crypto-opportunities.html", "Volume surges"],
        ["/crypto-emergence.html", "New coins"]] },
    /* Khalid, 2027-01-01 00:04 UTC: "I should have the option to post charts directly on x and chat about them. I dont see that feature". */
    { id: "t-x", label: "Post to X", icon: "xpost", rgb: "255,255,255", top: true,
      tip: "Post a chart to X with your view, come back to each post's replies, and open the accounts you follow",
      note: "Every chart has its own white Post to X button. You press Post on X yourself.",
      links: [
        ["/x-desk.html#s-post", "Post a chart"],
        ["/x-desk.html#s-mine", "Your posts and their replies"],
        ["/x-desk.html#s-find", "Search X for a ticker or a topic"],
        ["/x-desk.html#s-list", "Accounts, lists and searches you follow"],
        ["/x-desk.html#s-official", "Official accounts to add"],
        ["/chart.html", "Your chart: the button is on its ticker line"]] },
    /* Khalid, 2027-01-02 02:02 UTC: "Add an icon for khalid engine looking for stocks, etfs and opportunities in all asset classes and put its
       icon below the chart icon". One press opens his best setup, the first section of his engine (open). Not the Khalid indicators menu. */
    { id: "t-khalid", label: "Khalid engine", icon: "khalid", rgb: "240,180,41", under: "home", open: "/khalid.html#bases",
      tip: "Khalid engine: long tight bases, strong breakouts and retests that hold, in stocks, funds, indexes, commodities, currencies and coins",
      note: "A name is a buy setup only while the S&P 500, its sector and the stock itself rise in Copp and the dollar doesn't. Else it is a watch.",
      links: [
        ["/khalid.html#bases", "Your best setup today, by stage"],
        ["/khalid.html#kb-test", "Does it pay? The test since 1998"],
        ["/khalid.html#opportunities", "Biggest underappreciated opportunities"],
        ["/khalid.html#assets", "Every asset class"],
        ["/khalid.html#k-sniper", "Sniper: one name, every gate"],
        ["/khalid.html#command", "Capital decision"],
        ["/khalid.html#risk", "Risk radar"]] },
    /* Khalid, 2026-12-27 17:47 UTC: "it should learn how to be my personal assistant sitting in justhodl app so i can ask it questions
       or ask it to go research something for me or do projects for me". */
    { id: "t-assist", label: "My assistant", icon: "assist", rgb: "0,208,255", under: "home",
      tip: "Your own assistant: ask it a question, send it to research something, or give it a project. Every figure shows where it comes from",
      note: "It runs on your computer, in the Windows app. It can't trade, spend money or send anything.",
      links: [
        ["/assistant.html", "Ask it something"],
        ["/assistant.html#learned", "What it learned, and its test"],
        ["/ai-progress.html", "My AI model"],
        ["/brain.html", "My brain notes"]] },
    /* Khalid, 2026-12-27 04:05 UTC: "my ai model should n have an icon under go and it should show me its progress daily as of what
       did it learn that day and up until now". */
    { id: "t-model", label: "My AI model", icon: "model", rgb: "57,255,20", under: "home",
      tip: "What your AI learned today and up until now: what was new, what it tested, what it kept or threw out, and whether it got better",
      note: "One lesson a night in markets and one in coding. A day that taught it nothing says so.",
      links: [
        ["/ai-progress.html", "Today: what it learned, day by day"],
        ["/ai-progress.html#s-brain", "What your brain taught it"],
        ["/ai-progress.html#s-next", "What it expects next: a day, a week, four weeks"],
        ["/ai-progress.html#s-misses", "What it got wrong, and why"],
        ["/ai-progress.html#s-reward", "Best risk to reward across markets"],
        ["/ai-progress.html#s-ways", "Ways to make money, tested on history"],
        ["/ai-progress.html#s-claims", "What it read, checked against JustHodl's data"],
        ["/ai-progress.html#s-health", "Its own repairs"],
        ["/ai-progress.html#code", "Writing code: what it practiced, day by day"],
        ["/ai-progress.html#c-score", "What it can code today, and its exam"],
        ["/ai-progress.html#s-total", "Up until now, since its first day"],
        ["/ai-progress.html#s-better", "Is it better than on its first day?"],
        ["/ai-progress.html#s-models", "Its longer predictions, and their exams"],
        ["/ai-progress.html#s-ideas", "Ideas it found in your notes and videos"],
        ["/ai-progress.html#s-how", "How it learns, and what it can't do"],
        ["/ai.html#mai", "Its predictions and their record"],
        ["/brain.html", "My brain notes"],
        ["/assistant.html#learned", "What your assistant learned, and its test"],
        ["/brain-check.html", "Ideas from the notes, tested since 1996"]] },
    /* His coding AI (Khalid, 2026-12-27 14:00 UTC: "My ai should also learn and practice how to code EVERYTHING") has its own icon since
       he asked for his AI icons in one place. */
    { id: "t-code", label: "My coding AI", icon: "code", rgb: "214,140,255", under: "home",
      tip: "What your coding AI practiced today, what it can code, and whether it got better than on its first day",
      note: "It practices on your computers while JustHodl is open. Turn that on or off on its page.",
      links: [
        ["/ai-progress.html#code", "What it practiced, day by day"],
        ["/ai-progress.html#c-home", "Practice on this computer: on or off"],
        ["/ai-progress.html#c-score", "What it can code today, and its exam"],
        ["/ai-progress.html#c-better", "Is it better than on its first day?"],
        ["/ai-progress.html#c-total", "Up until now, since its first day"],
        ["/ai-progress.html#c-rules", "Rules it learned from its own mistakes"],
        ["/ai-progress.html#c-read", "What it reads on the web"],
        ["/ai-progress.html#c-work", "Code it wrote"],
        ["/ai-progress.html#c-how", "How it practices, and what it can't do"]] },
    /* Khalid, 2026-12-28 01:47 UTC: "Put the youtube transcript icon right below the ai icon". One press opens the place itself (open). */
    { id: "t-yt", label: "YouTube transcripts", icon: "video", rgb: "255,72,48", under: "home", open: "/brain.html#yt-box",
      tip: "Paste a YouTube link: what is said in the video is written out, ready to copy, and saved to your brain. Your earlier videos are there too",
      note: "The videos you pasted and their full text.",
      links: [
        ["/brain.html#yt-box", "Paste a link, read and copy your transcripts"],
        ["/brain.html", "My brain notes"],
        ["/ai-progress.html#s-ideas", "Ideas your AI found in your notes and videos"]] }];

  function svg(name, cls) {
    return '<svg class="ic ' + (cls || "") + '" viewBox="0 0 24 24" aria-hidden="true">' + (SVG[name] || SVG.target) + "</svg>";
  }
  function byId(id) { for (var i = 0; i < CATS.length; i++) if (CATS[i].id === id) return CATS[i]; return null; }
  var ID_RE = /^[A-Za-z0-9_-]{1,24}$/;
  /* the icons a surface has, in their first places: GO, the ones marked top, Chart, the ones marked under Chart, then the rest.
     Khalid, 2026-12-27 21:23 UTC: "Pur my ai icons right underneath the chart icon for easy access". */
  function firstOrder(ids) {
    var mark = {}; CATS.forEach(function (c) { mark[c.id] = c.top ? "top" : c.under || ""; });
    var pick = function (m) { return ids.filter(function (id) { return mark[id] === m; }); }, rest = ids.filter(function (id) { return id !== "go" && id !== "home" && !mark[id]; });
    return ids.filter(function (id) { return id === "go"; }).concat(pick("top"), ids.filter(function (id) { return id === "home"; }), pick("home"), rest);
  }
  /* an order he made before that day never placed these icons under Chart: they leave it once and go to their first place.
     One he drags afterwards stays where he puts it. */
  var UNDER_SINCE = Date.UTC(2026, 11, 27, 22, 0), UNDER = {}; CATS.forEach(function (c) { if (c.under) UNDER[c.id] = 1; });
  /* a stored order record, cleaned: { order: [ids], ts } */
  function clean(rec) {
    var o = rec && typeof rec === "object" ? rec : {};
    var seen = {}, list = [];
    (Array.isArray(o.order) ? o.order : []).forEach(function (id) { if (typeof id === "string" && ID_RE.test(id) && !seen[id] && list.length < 80) { seen[id] = 1; list.push(id); } });
    var ts = +o.ts; if (!isFinite(ts) || ts < 0) ts = 0;
    if (ts < UNDER_SINCE) list = list.filter(function (id) { return !UNDER[id]; });
    return { order: list, ts: Math.round(ts) };
  }
  /* his order over the icons this surface has: saved ids first, in his order; an icon he never placed keeps its default
     neighbour (it goes right after the nearest icon before it in the default list) */
  function order(defaults, saved) {
    var have = {}; defaults.forEach(function (id) { have[id] = 1; });
    var out = [], inOut = {};
    clean({ order: saved, ts: UNDER_SINCE }).order.forEach(function (id) { if (have[id] && !inOut[id]) { inOut[id] = 1; out.push(id); } });
    defaults.forEach(function (id, i) {
      if (inOut[id]) return;
      var at = 0;
      for (var j = i - 1; j >= 0; j--) { var k = out.indexOf(defaults[j]); if (k >= 0) { at = k + 1; break; } }
      out.splice(at, 0, id); inOut[id] = 1;
    });
    return out;
  }
  function same(a, b) { return a.length === b.length && a.every(function (x, i) { return x === b[i]; }); }

  /* Drag to reorder inside one container. Mouse: press and move 6 px. Touch: press and hold 400 ms, then drag (a tap still
     clicks). Esc puts everything back. opts: { item: selector, idOf(el), scroller, onStart(), onEnd(changed, ids) } */
  function dragSort(box, opts) {
    if (!box || box.__jhDragSort) return; box.__jhDragSort = 1;
    var D = box.ownerDocument, W = D.defaultView;
    var st = null, suppress = 0, timer = 0;
    function items() { return [].slice.call(box.querySelectorAll(opts.item)); }
    function ids() { return items().map(opts.idOf); }
    function itemOf(t) { var el = t && t.closest ? t.closest(opts.item) : null; return el && box.contains(el) ? el : null; }
    function begin() {
      var el = st.el, r = el.getBoundingClientRect();
      st.on = true; st.start = ids(); st.dx = st.x - r.left; st.dy = st.y - r.top;
      var g = el.cloneNode(true); g.removeAttribute("id");
      g.className += " jh-drag-ghost"; g.setAttribute("aria-hidden", "true");
      g.style.cssText += ";position:fixed;left:0;top:0;width:" + r.width + "px;height:" + r.height + "px;margin:0;z-index:2147483646;pointer-events:none;opacity:.92;" +
        "box-shadow:0 8px 24px rgba(0,0,0,.55);transform:translate(" + r.left + "px," + r.top + "px)";
      D.body.appendChild(g); st.ghost = g;
      el.classList.add("jh-drag-src"); D.documentElement.classList.add("jh-dragging");
      try { if (W.navigator.vibrate && st.touch) W.navigator.vibrate(12); } catch (e) {}
      if (opts.onStart) opts.onStart();
    }
    function move(x, y) {
      st.ghost.style.transform = "translate(" + (x - st.dx) + "px," + (y - st.dy) + "px)";
      var sc = opts.scroller;
      if (sc) { var sr = sc.getBoundingClientRect(); if (y < sr.top + 28) sc.scrollTop -= 10; else if (y > sr.bottom - 28) sc.scrollTop += 10; }
      var src = st.el, best = null, bd = 1e9;
      items().forEach(function (it) {
        if (it === src) return;
        var r = it.getBoundingClientRect(), cx = r.left + r.width / 2, cy = r.top + r.height / 2;
        var inside = x >= r.left && x <= r.right && y >= r.top && y <= r.bottom;
        var d = inside ? -1 : Math.abs(x - cx) + Math.abs(y - cy) * 1.5;
        if (d < bd) { bd = d; best = { el: it, r: r, cx: cx, cy: cy }; }
      });
      if (!best || bd > 120) return;
      var sr2 = src.getBoundingClientRect(), sameRow = Math.abs(sr2.top - best.r.top) < 4;
      var after = sameRow ? x > best.cx : y > best.cy;
      if (after) { if (best.el.nextSibling !== src) best.el.parentNode.insertBefore(src, best.el.nextSibling); }
      else if (src.nextSibling !== best.el) best.el.parentNode.insertBefore(src, best.el);
    }
    function end(cancel) {
      clearTimeout(timer); timer = 0;
      if (!st) return;
      var was = st; st = null;
      W.removeEventListener("touchmove", onTouchMove, { passive: false });
      if (!was.on) return;
      suppress = Date.now();
      if (was.ghost && was.ghost.parentNode) was.ghost.parentNode.removeChild(was.ghost);
      was.el.classList.remove("jh-drag-src"); D.documentElement.classList.remove("jh-dragging");
      if (cancel) {
        var map = {}; items().forEach(function (it) { map[opts.idOf(it)] = it; });
        was.start.forEach(function (id) { if (map[id]) map[id].parentNode.appendChild(map[id]); });
      }
      var now = ids();
      if (opts.onEnd) opts.onEnd(!cancel && !same(now, was.start), now);
    }
    /* mouse and pen */
    box.addEventListener("pointerdown", function (e) {
      suppress = 0;   /* a new press is a new gesture: only the click that ends a drag is swallowed */
      if (e.pointerType === "touch" || e.button !== 0) return;
      var el = itemOf(e.target); if (!el) return;
      st = { el: el, x: e.clientX, y: e.clientY, on: false, touch: false };
    });
    W.addEventListener("pointermove", function (e) {
      if (!st || st.touch) return;
      if (!st.on) { if (Math.abs(e.clientX - st.x) + Math.abs(e.clientY - st.y) < 6) return; begin(); }
      e.preventDefault(); move(e.clientX, e.clientY);
    });
    W.addEventListener("pointerup", function (e) { if (st && !st.touch) end(false); });
    W.addEventListener("pointercancel", function () { if (st && !st.touch) end(true); });
    /* touch: hold, then drag */
    function onTouchMove(e) {
      if (!st || !st.touch) return;
      var t = e.touches[0]; if (!t) return;
      if (!st.on) {
        if (Math.abs(t.clientX - st.x) + Math.abs(t.clientY - st.y) > 10) { clearTimeout(timer); timer = 0; st = null; W.removeEventListener("touchmove", onTouchMove, { passive: false }); }
        return;
      }
      e.preventDefault(); move(t.clientX, t.clientY);
    }
    box.addEventListener("touchstart", function (e) {
      if (e.touches.length !== 1) return;
      var el = itemOf(e.target); if (!el) return;
      suppress = 0;
      var t = e.touches[0];
      st = { el: el, x: t.clientX, y: t.clientY, on: false, touch: true };
      W.addEventListener("touchmove", onTouchMove, { passive: false });
      clearTimeout(timer);
      timer = setTimeout(function () { timer = 0; if (st && st.touch && !st.on) { begin(); move(st.x, st.y); } }, 400);
    }, { passive: true });
    box.addEventListener("touchend", function (e) { if (st && st.touch) { var on = st.on; end(false); if (on && e.cancelable) e.preventDefault(); } });
    box.addEventListener("touchcancel", function () { if (st && st.touch) end(true); });
    /* a press that became a drag is not also a click; a long press shows no menu */
    box.addEventListener("click", function (e) { if (suppress && Date.now() - suppress < 600 && itemOf(e.target)) { e.preventDefault(); e.stopPropagation(); } suppress = 0; }, true);
    box.addEventListener("contextmenu", function (e) { if (st && st.touch && itemOf(e.target)) e.preventDefault(); });
    D.addEventListener("keydown", function (e) { if (e.key === "Escape" && st && st.on) { e.preventDefault(); end(true); } }, true);
    box.__jhDragActive = function () { return !!(st && st.on); };
  }


  root.JHToolCats = { version: "1.3.0", cats: CATS, byId: byId, svg: svg, order: order, firstOrder: firstOrder, clean: clean, same: same, dragSort: dragSort };
  if (typeof module !== "undefined" && module.exports) module.exports = root.JHToolCats;
})(typeof window !== "undefined" ? window : typeof self !== "undefined" ? self : this);
