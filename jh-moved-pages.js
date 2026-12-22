/* Pages that were renamed or folded into another one. An old link or bookmark lands on 404.html, which sends it on from here. */
(function(){
  "use strict";
  var MOVED={
    "best-setups.html":"/master-board.html","master-ranker.html":"/master-rank.html","eurodollar-plumbing.html":"/plumbing.html",
    "chokepoint.html":"/equity-chokepoint.html","fx-intelligence.html":"/fx-research.html","labor-leading.html":"/unemployment.html",
    "dealer-gex.html":"/dealer-gamma.html","insider-radar.html":"/insider-desk.html","china-liquidity.html":"/china-money.html",
    "bank-stress.html":"/plumbing.html","leading-markets.html":"/world-indices.html","repo-market.html":"/repo.html",
    "report.html":"/reports.html","internals.html":"/market-internals.html","desk-returns.html":"/strategy-portfolio.html",
    "peer-comparison.html":"/valuations.html","jh-chart.html":"/chart.html"
  };
  function to(path){
    var name=String(path||"").replace(/^\/+/,"").replace(/\/+$/,"").toLowerCase();
    if(!name) return "";
    return MOVED[name]||MOVED[name+".html"]||"";
  }
  if(typeof module!=="undefined"&&module.exports){ module.exports={MOVED:MOVED,to:to}; return; }
  var next=to(location.pathname);
  if(next) location.replace(next+location.search+location.hash);
})();
