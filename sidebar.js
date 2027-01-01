(function(){
if(document.getElementById("sb_root"))return;
// No plans (Khalid, 2026-12-02: "a personal website for personal use ... remove all the different plans"): a link to the
// old plans page left in a page whose file other work holds byte for byte is taken out of its navigation here.
try{var gone=function(){var a=document.querySelectorAll('a[href="/pricing.html"],a[href="pricing.html"]');for(var i=0;i<a.length;i++){var n=a[i].nextSibling;if(n&&n.nodeType===3&&/^\s*·\s*$/.test(n.nodeValue))n.parentNode.removeChild(n);a[i].parentNode.removeChild(a[i]);}};gone();document.addEventListener("DOMContentLoaded",gone);}catch(e){}
var CORE=["index.html", "why.html", "earnings.html", "tape-truth.html", "sp500.html", "spx-beaters.html", "capital-flow.html", "foreign-flows.html", "global-flows.html", "hot-money.html", "catalyst.html", "invest.html", "repo.html", "sectors.html", "heatmap.html", "panels.html", "status.html", "glossary.html"],ALL=["10kq-filings.html", "13f.html", "8k-items.html", "about.html", "accum-composite.html", "accumulation.html", "accuracy.html", "activist-13d.html", "activity-nowcast.html", "agreement-terminations.html", "ai-rerating.html", "ai.html", "ai_predictions.html", "alerts.html", "allocator.html", "alpha-atlas.html", "alpha-compass.html", "alpha-council.html", "alpha-families.html", "alpha-scoreboard.html", "altseason.html", "analogs.html", "analyst-actions.html", "analytics.html", "apac.html", "apex.html", "api-docs.html", "approvals.html", "ark.html", "ask.html", "asset-compass.html", "asymmetric.html", "ath.html", "attention.html", "auction-crisis.html", "auctions.html", "audit.html", "backlog.html", "backtest.html", "backtests.html", "baggers.html", "beneish.html", "benzinga.html", "best-ideas.html", "billings-crpo.html", "bis-crossborder.html", "blackout.html", "blackswan-watch.html", "bls.html", "boj-detail.html", "bond-desk.html", "bond-vol.html", "bonds.html", "boom-board.html", "boom-radar.html", "boom-stage.html", "bottleneck-boom.html", "bottleneck.html", "bottom-signals.html", "brain-compiler.html", "brain.html", "breadth-thrust.html", "brief.html", "btc-cycle.html", "buyback-scanner.html", "buybacks.html", "buzz-velocity.html", "calibration-fleet.html", "calls.html", "canaries.html", "capex-pulse.html", "capital-flow-radar.html", "capital-flow.html", "capital-inflows.html", "capital-return.html", "capture-gap.html", "carry-surface.html", "carry.html", "cash-conversion-cycle.html", "cash-profitability.html", "catalyst-calendar.html", "catalyst.html", "catalysts.html", "catch-up.html", "cb-injection.html", "cds-monitor.html", "cds.html", "census.html", "cftc.html", "chart-macro.html", "chart-patterns.html", "chart-pro.html", "charts.html", "ciss.html", "cockpit.html", "comeback.html", "compare.html", "compass.html", "compound-signals.html", "compounders.html", "confluence.html", "consolidation.html", "construction-housing.html", "consumer-pulse.html", "contact.html", "convergence-desk.html", "conviction.html", "correlation.html", "cot-extremes.html", "credit-before-equity.html", "credit-desk.html", "crisis.html", "cross-asset-rv.html", "cross-asset.html", "crypto-confluence.html", "crypto-emergence.html", "crypto-liquidity.html", "crypto-narratives.html", "crypto-opportunities.html", "crypto-risk.html", "crypto.html", "cycle-clock.html", "dark-pool.html", "data-census.html", "data-quality.html", "data-sources.html", "data.html", "deal-scanner.html", "dealer-survey.html", "debt-wall.html", "deep-value-overlap.html", "deep-value.html", "defcon.html", "deferred-revenue.html", "delisting-notices.html", "dep-graph.html", "desk-allocator.html", "desk-v2.html", "desk.html", "dex.html", "digest-archive.html", "digest-trends.html", "dilution.html", "directory.html", "dislocations.html", "distribution-composite.html", "divergence-v2.html", "dividend-growth.html", "dollar.html", "dossier.html", "download.html", "downloads.html", "dxy-predict.html", "dxy.html", "early-signals.html", "earnings-quality.html", "earnings-whisper.html", "earnings.html", "eba-risk-dashboard.html", "ecb-detail.html", "ecb-history.html", "ecb.html", "econ-calendar.html", "edge-discovery.html", "edge.html", "eia.html", "engine-leaderboard.html", "engine.html", "engines.html", "episode-compass.html", "eps-velocity.html", "epu.html", "equity-chokepoint.html", "equity-confluence.html", "equity-cyclical-bagger.html", "errors.html", "esma-ratings.html", "estimate-revisions.html", "etf-census.html", "eu-dump-radar.html", "euro-fragmentation.html", "eurodollar.html", "eva.html", "event-study.html", "factor-regime.html", "factor-returns.html", "factor-risk.html", "fao-food-price-index.html", "fdic-bankfind.html", "fed-speak.html", "feedback.html", "fhfa-hpi.html", "filing-activity.html", "filing-cycle-tape.html", "filing-redflags.html", "financial-obligations.html", "finviz-signals.html", "firm-book.html", "firm-risk-board.html", "firm-stress.html", "fixed-income-census.html", "fleet-audit.html", "fleet-edge.html", "fleet-health.html", "fleet-map.html", "flow-confluence.html", "flow-lookthrough.html", "flow.html", "flows.html", "fmp.html", "fomc.html", "foreign-flows.html", "forensic.html", "forward-orders.html", "fragile-states-index.html", "fred.html", "freight-pulse.html", "frontrun.html", "fund-filings.html", "fundamental-census.html", "fundamental-graphs.html", "fundamentals.html", "funding-plumbing.html", "future-intel.html", "gdelt.html", "geo-risk.html", "gf-value.html", "global-cycle.html", "global-flow-desk.html", "global-flows.html", "global-macro.html", "global-recession.html", "global-sovereign.html", "global-stress.html", "global-tide.html", "glossary.html", "gov-sources.html", "grid-queue.html", "groups.html", "gsi-calibration.html", "harvest-monitor.html", "health.html", "heatmap.html", "hedge-planner.html", "hedge-pnl.html", "highs-lows.html", "hiring-velocity.html", "horizons-gsi.html", "horizons.html", "hot-money.html", "hot-stocks.html", "ici-flows.html", "ignition.html", "impairments-8k.html", "implied-prob.html", "import-canary.html", "index-recon.html", "index.html", "industry-rotation.html", "inflection.html", "insider-buys.html", "insider-clusters.html", "insider-desk.html", "insider-drawdown.html", "insider-industry-cluster.html", "insider.html", "insiders.html", "institutional-footprint.html", "integrity.html", "intelligence.html", "interpretation-scorecard.html", "inventory-drawdown.html", "invest.html", "investor.html", "ipo-pipeline.html", "journal.html", "jsi.html", "kill-theses.html", "lce.html", "leverage.html", "liq-indicators.html", "liquidity-capacity.html", "liquidity-reversal.html", "liquidity.html", "live-pulse.html", "live.html", "llm-cost.html", "lobbying.html", "ma-crosses.html", "ma-reversion.html", "ma200-radar.html", "macro-data.html", "macro-frontrun.html", "macro-leads.html", "macro-predict.html", "magic-formula.html", "market-extremes.html", "market-internals.html", "market-leaders.html", "market-machine.html", "market-map.html", "master-allocator.html", "master-board.html", "master-rank.html", "material-agreements.html", "materials-orders.html", "merger-arb-risk.html", "merger-arb.html", "metals-miners.html", "methodology.html", "ml-predictions.html", "momentum.html", "my-portfolio.html", "narrative.html", "nasdaq-datalink.html", "news.html", "nobrainers.html", "notifications.html", "nowcast-desk.html", "ny-fed.html", "nyfed-cmdi.html", "nyfed-hhdc.html", "observability.html", "officer-change.html", "official-orders.html", "ofr.html", "onchain.html", "opex-calendar.html", "opportunities.html", "options-analytics.html", "options-confluence.html", "options-flow.html", "options-scanner.html", "options.html", "orderbook.html", "pairs-arb.html", "pairs-scanner.html", "pairs.html", "panels.html", "paper-book.html", "patent-velocity.html", "patterns.html", "pead-signals.html", "performance.html", "phases.html", "physical-economy.html", "physical-trade.html", "pjm-grid.html", "plumbing.html", "pm-decision.html", "pnl-attribution.html", "political.html", "port-cargo.html", "portfolio-manager.html", "portfolio.html", "portwatch.html", "position-sizer.html", "positioning.html", "ppi-acceleration.html", "pre-pump-radar.html", "predictability.html", "primary-dealers.html", "privacy.html", "private-markets.html", "proof.html", "proven-alpha.html", "proven-portfolio.html", "provider.html", "purchase-obligations.html", "quality-cycle.html", "quantum-desk.html", "read.html", "readthrough.html", "rebalance-radar.html", "regime-map.html", "regime.html", "repo.html", "reports.html", "research.html", "reserves-production.html", "resilience.html", "retail-edges.html", "risk-desk.html", "risk-gate.html", "risk-monitor.html", "risk-radar.html", "risk-regime.html", "risk.html", "risk-sizer.html", "rotation-chains.html", "rotation-dashboard.html", "rotation-radar.html", "russell-recon.html", "rv-iv-scanner.html", "scarcity-radar.html", "scorecard.html", "sec-filings.html", "sector-emergence.html", "sector-flow.html", "sector-tilt.html", "sectors.html", "sentiment.html", "settings.html", "share-flows.html", "short-book.html", "short-pressure.html", "signal-board.html", "signal-genealogy.html", "signal-halflife.html", "signal-intelligence.html", "signal-orthogonality.html", "signal-replay.html", "signal-scorecard.html", "signals.html", "sizing.html", "skill.html", "smart-beta.html", "smart-money-13f.html", "smart-money.html", "snb-detail.html", "sovereign-stress.html", "sovereign.html", "sp500.html", "spinoff-desk.html", "spx-beaters.html", "squeeze-fuel.html", "squeeze.html", "stablecoin-flow.html", "starmine.html", "status.html", "stock-buying.html", "strategist.html", "strategy-portfolio.html", "stress.html", "supply-chain.html", "supply-inflection.html", "switzerland.html", "system-health.html", "system.html", "systemic-stress.html", "tail-hedge.html", "tail-risk.html", "tape-reader.html", "tape-truth.html", "targets.html", "tax-plan.html", "term-premium.html", "terms.html", "theme-tiers.html", "themes.html", "theses.html", "ticker.html", "today.html", "top-signals.html", "track-public.html", "track-record.html", "trade-journal.html", "trading-signals.html", "tradingview.html", "treasury-auctions.html", "treasury-desk.html", "treasury-noise.html", "treasury-rehypo.html", "trend-engine.html", "trend-reversal.html", "tv-notes.html", "tv-workbench.html", "upside-radar.html", "uptime.html", "us-cycle.html", "us-data-desk.html", "valuations-macro.html", "valuations.html", "vix-capitulation.html", "vix-curve.html", "vol-radar.html", "vol-regime.html", "vol-target-unwind.html", "vol.html", "volatility.html", "vrp.html", "watchlist.html", "watchlists.html", "wealth-plan.html", "weights.html", "welcome.html", "whales.html", "why-cross-signal.html", "why-now.html", "why.html", "world-uncertainty-index.html", "worldbank-wgi.html", "write-downs.html", "yen-carry.html", "yield-curve.html"];
var lab=function(p){return p.slice(0,-5).replace(/-/g," ")};
var btn=document.createElement("button");
btn.id="sb_btn";btn.innerHTML="&#9776;";
btn.setAttribute("style","position:fixed;top:10px;left:10px;z-index:99998;width:36px;height:36px;border-radius:8px;border:1px solid #2a3850;background:#0d1420;color:#e6ecf5;font-size:16px;cursor:pointer;opacity:.85");
var panel=document.createElement("div");
panel.id="sb_root";
panel.setAttribute("style","position:fixed;top:0;left:-290px;width:280px;height:100vh;z-index:99999;background:#0b111c;border-right:1px solid #223047;transition:left .18s;overflow-y:auto;font-family:ui-monospace,Menlo,monospace;font-size:12px;padding:12px;box-sizing:border-box;color:#e6ecf5");
var open=false;
function toggle(v){open=(v===undefined)?!open:v;panel.style.left=open?"0":"-290px";}
btn.onclick=function(){toggle();};
document.addEventListener("keydown",function(e){if(e.key==="Escape")toggle(false);});
var h='<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px"><b>JUSTHODL &middot; all desks</b><span id="sb_x" style="cursor:pointer;padding:2px 8px">&times;</span></div>';
h+='<input id="sb_q" placeholder="filter '+ALL.length+' pages..." style="width:100%;box-sizing:border-box;background:#101827;border:1px solid #2a3850;color:#e6ecf5;padding:6px 8px;border-radius:6px;margin-bottom:10px">';
h+='<div style="font-size:10px;opacity:.6;margin-bottom:4px">CORE DESKS</div><div id="sb_core"></div>';
h+='<div style="font-size:10px;opacity:.6;margin:10px 0 4px">ALL PAGES A&ndash;Z</div><div id="sb_all"></div>';
panel.innerHTML=h;
document.body.appendChild(btn);document.body.appendChild(panel);
var here=location.pathname.split("/").pop()||"index.html";
function row(p){return '<a href="/'+p+'" style="display:block;padding:4px 6px;border-radius:5px;color:'+(p===here?"#26ffaf":"#c7d2e3")+';text-decoration:none" onmouseover="this.style.background=\'#131c2b\'" onmouseout="this.style.background=\'\'">'+lab(p)+'</a>';}
function render(q){
  q=(q||"").toLowerCase();
  document.getElementById("sb_core").innerHTML=CORE.filter(function(p){return lab(p).indexOf(q)>=0}).map(row).join("");
  document.getElementById("sb_all").innerHTML=ALL.filter(function(p){return lab(p).indexOf(q)>=0}).map(row).join("");}
render("");
document.getElementById("sb_q").addEventListener("input",function(e){render(e.target.value);});
document.getElementById("sb_x").onclick=function(){toggle(false);};
})();
(function(){
  if(window.__jhTickerDesksHook)return;
  window.__jhTickerDesksHook=true;
  var page=(location.pathname.split("/").pop()||"").toLowerCase();
  if(page==="inventory-drawdown.html")return;
  var q="";
  try{var p=new URLSearchParams(location.search);q=p.get("symbol")||p.get("s")||p.get("ticker")||"";}catch(e){}
  if(page!=="ticker.html"&&!q)return;
  var s=document.createElement("script");
  s.src="/jh-ticker-desks.js";
  document.head.appendChild(s);
})();

(function(){
  /* 2026-12-11 (Khalid: "check all data generated be engine is viewable and available in engine feont page"): every
     engine page gets an "Engine data" section listing each document its engines write (jh-engine-pages.js decides
     whether this page is one; jh-engine-data.js draws it). */
  if(window.__jhEnginePagesHook)return;
  window.__jhEnginePagesHook=true;
  var s=document.createElement("script");
  s.src="/jh-engine-pages.js?v=20261211a";
  s.defer=true;
  document.head.appendChild(s);
})();
(function(){
  /* 2026-12-22: a page that still loads a retired engine's last file says so at the top, with the day it stopped. */
  if(window.__jhStoppedFilesHook)return;
  window.__jhStoppedFilesHook=true;
  var s=document.createElement("script");
  s.src="/jh-stopped-files.js?v=20261222a";
  s.defer=true;
  document.head.appendChild(s);
})();
(function(){
  /* 2027-01-01 (Khalid: "it blocks the most current data"): the small floating buttons stand in one row under the title. */
  if(window.__jhToolRowHook)return;
  window.__jhToolRowHook=true;
  var s=document.createElement("script");
  s.src="/jh-tool-row.js?v=20270101a";
  s.defer=true;
  document.head.appendChild(s);
})();
(function(){
  /* 2026-12-22: on a phone, a table or row wider than the screen slides in its own box, not the whole page; on any
     screen the corner buttons do not lie on each other. */
  if(window.__jhPhoneFitHook)return;
  window.__jhPhoneFitHook=true;
  var s=document.createElement("script");
  s.src="/jh-phone-fit.js?v=20261222c";
  s.defer=true;
  document.head.appendChild(s);
})();
(function(){
  /* 2026-12-24 (Khalid: "a feature of you can view and post charts on x"): the Post button on pages without the drawer. */
  if(window.__jhPostXHook)return;
  window.__jhPostXHook=true;
  try{if(document.querySelector("script[src*='jh-post-x.js']"))return;}catch(e){}
  var s=document.createElement("script");
  s.src="/jh-post-x.js?v=20270101b";
  s.defer=true;
  document.head.appendChild(s);
})();
/* What his watchlists say here (jh-watch-edge.js, 2026-12-26), on the engine pages that have no jh-nav-drawer.js of their own. */
(function(){
  if(window.JHWatchEdge||!/^\/(repo|primary-dealers|eurodollar|liquidity-reversal)(\.html)?$/.test(location.pathname))return;
  var s=document.createElement("script");s.src="/jh-watch-edge.js?v=20261227-3";s.defer=true;document.head.appendChild(s);
})();
/* 2026-12-28 (his photo: the menu button covered the J of JustHodl): a page header that stays at the top starts after the button. */
(function(){
  if(typeof window.addEventListener!=="function")return;
  function room(){
    var b=document.getElementById("sb_btn");if(!b||innerWidth<761)return;
    var r=b.getBoundingClientRect();if(!r.width)return;
    [].forEach.call(document.querySelectorAll("header"),function(h){
      var p=getComputedStyle(h).position,q=h.getBoundingClientRect(),f=h.firstElementChild;
      if((p!=="sticky"&&p!=="fixed")||!f||q.left>=r.right||h.__jhRoom)return;
      var x=f.getBoundingClientRect().left;if(x>=r.right+4)return;
      h.__jhRoom=1;h.style.paddingLeft=Math.round((parseFloat(getComputedStyle(h).paddingLeft)||0)+r.right+10-x)+"px";
    });
  }
  if(document.readyState==="complete")room();else window.addEventListener("load",room);
  window.setTimeout(room,1500);window.addEventListener("resize",room);
})();
