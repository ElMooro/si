// Exact byte reversal of the 2026-10-05 macro line/candles/change-modes, auto-hide workspace and file-import change only.
// 2026-10-12: peel the Effort & Spread script tag before that reversal. The tag is the only new chart.html byte.
// 2026-10-13: peel the Correlation Matrix heatmap hook in jh-chart-tvrail.js before the census hash.
// 2026-10-14: peel the Auction tab (engine button, rail meta, chart.html cache) before that census.
// 2026-10-14: peel the heatmap cache-bust so the auction census still sees the prior bytes.
// 2026-10-21: peel the auto-hide cache-bust (session pin, position-based hiding) before the CDS census.
// 2026-11-05: peel the Leaders tab (engine button + click beside 13F, rail meta, chart.html cache) before every older peel.
// 2026-11-10: peel the Inflows & outflows desk button (engine button + click beside Macro, rail meta) before every older peel.
const fs=require('node:fs'),path=require('node:path'),assert=require('node:assert/strict'),crypto=require('node:crypto');
const R=path.resolve(__dirname,'../..'),transition=require('../fixtures/chart-macro-line/transition.json'),hash=s=>crypto.createHash('sha256').update(s).digest('hex');
const EVR_TAG='<script src="/jh-chart-evr.js?v=20261012evr"></script>\n';
const EVR_AFTER='e27c4f331af871ee8d71835631d6276a0328ba8e301e72a38302fe016e141385';
const EVR_BEFORE='566c14540edf2bc18ba28bb86310510794651f431b1ccd121521d69ed4b11af9';
function peelEvr(raw,file){
 if(file!=='chart.html'||hash(raw)!==EVR_AFTER)return raw;
 assert.equal(raw.split(EVR_TAG).length,2,'chart.html Effort & Spread tag');
 raw=raw.replace(EVR_TAG,'');
 assert.equal(hash(raw),EVR_BEFORE,'chart.html');
 return raw;
}
const SOS_FROM='src="/jh-chart-distribution.js?v=20261012sosoff"';
const SOS_TO='src="/jh-chart-distribution.js?v=20260925-dist"';
const SOS_AFTER='cd53800c27da1e73f840a63906da4cdfe65a4cd55d7d6b99bdff929dc18db9d9';
const SOS_BEFORE='e27c4f331af871ee8d71835631d6276a0328ba8e301e72a38302fe016e141385';
function peelSos(raw,file){
 if(file!=='chart.html'||hash(raw)!==SOS_AFTER)return raw;
 assert.equal(raw.split(SOS_FROM).length,2,'chart.html SOS/DIST cache');
 raw=raw.replace(SOS_FROM,SOS_TO);
 assert.equal(hash(raw),SOS_BEFORE,'chart.html');
 return raw;
}
const CORR_AFTER='64df1eb0c10f2b69708c6e840bdc64f31e904e7aa9c328f63cc423f0f495e546';
const CORR_BEFORE='0f28ea95d3899708d4f0f4967670a97070a9aa70a0bbd3554d795a1f4800bce0';
const CORR_FROM="    if (kind === \"corr\") {\n      var host = document.getElementById(\"ws-corr\");\n      host.style.padding = \"0\";\n      host.style.overflow = \"auto\";\n      host.style.background = \"#131722\";\n      host.innerHTML = \"<div style='padding:16px;color:#787b86'>Loading SPY decline heatmaps\u2026</div>\";\n      var run = function () {\n        if (window.jhCorrAlert) window.jhCorrAlert(host);\n        else host.innerHTML = \"<div style='padding:16px;color:#f23645'>Heatmap script did not start.</div>\";\n      };\n      if (window.jhCorrAlert) run();\n      else {\n        var s = document.createElement(\"script\");\n        s.src = \"/jh-chart-corr-alert.js?v=20261012spyheat\";\n        s.onload = run;\n        s.onerror = function () {\n          host.innerHTML = \"<div style='padding:16px;color:#f23645'>Could not load the heatmap.</div>\";\n        };\n        document.head.appendChild(s);\n      }\n    }";
const CORR_TO="    if (kind === \"corr\") {\n      var host = document.getElementById(\"ws-corr\");\n      host.style.padding = \"16px\";\n      host.style.overflow = \"auto\";\n      host.innerHTML = \"<div style='padding:16px;color:#787b86'>Computing watchlist correlations\u2026</div>\";\n      if (window.jhRenderCorr) {\n        Promise.resolve(window.jhRenderCorr()).then(function () {\n          var src = document.getElementById(\"corr\");\n          if (src) host.innerHTML = src.innerHTML;\n        });\n      } else {\n        host.innerHTML = \"<iframe src='/correlation.html' style='width:100%;height:100%;border:0'></iframe>\";\n      }\n    }";
function peelCorr(raw,file){
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==CORR_AFTER)return raw;
 assert.equal(raw.split(CORR_FROM).length,2,'jh-chart-tvrail.js corr heatmap');
 raw=raw.replace(CORR_FROM,CORR_TO);
 assert.equal(hash(raw),CORR_BEFORE,'jh-chart-tvrail.js');
 return raw;
}

const KIND_AFTER='fc98db4059553575fe80cf484f1e2a65463410466b22fb7a1a5d8ead7876afdc';
const KIND_BEFORE='e4b0b6584723968373644f9e9f07e2dc88d278933df1f6f865d65672b0de629a';
function peelKind(raw,file){
 if(file!=='jh-chart-engine.js'||hash(raw)!==KIND_AFTER)return raw;
 const pairs=[
  ['kind="candles", scaleMode=0; /* default chart type: candles */','kind="line", scaleMode=0; /* default chart type: line (2026-10-05) */'],
  ['if(lay.kind && lay.kindV===3) kind=lay.kind;','if(lay.kind && lay.kindV===2) kind=lay.kind;'],
  ['saveJSON(LAY_KEY,{kindV:3,','saveJSON(LAY_KEY,{kindV:2,']
 ];
 for(const pair of pairs){assert.equal(raw.split(pair[0]).length,2,'engine '+pair[0].slice(0,48));raw=raw.replace(pair[0],pair[1]);}
 assert.equal(hash(raw),KIND_BEFORE,'jh-chart-engine.js');
 return raw;
}
const HTML_KIND_FROM='src="/jh-chart-engine.js?v=20261002ac-shelves&line=20261005&watch=watchlist-transaction-v1&macro=20261006&candles=20261013"';
const HTML_KIND_TO='src="/jh-chart-engine.js?v=20261002ac-shelves&line=20261005&watch=watchlist-transaction-v1&macro=20261006"';
const HTML_KIND_AFTER='9291b0dcb516c792bd5dab6a37f2fe862d56d924cbdb5a97e73b0686829ee01b';
const HTML_KIND_BEFORE='cd53800c27da1e73f840a63906da4cdfe65a4cd55d7d6b99bdff929dc18db9d9';
function peelKindHtml(raw,file){
 if(file!=='chart.html'||hash(raw)!==HTML_KIND_AFTER)return raw;
 assert.equal(raw.split(HTML_KIND_FROM).length,2,'chart.html candles cache');
 raw=raw.replace(HTML_KIND_FROM,HTML_KIND_TO);
 assert.equal(hash(raw),HTML_KIND_BEFORE,'chart.html');
 return raw;
}
const AUC_ENGINE_AFTER='245e9b8d541a5c7de5d96bd3990d07ecfc6735c6f41f2604b455a0ff3585c993';
const AUC_ENGINE_BEFORE='fc98db4059553575fe80cf484f1e2a65463410466b22fb7a1a5d8ead7876afdc';
const AUC_BTN='      "<button class=\'wsico wsdesk\' id=btn-auc title=\'Treasury Auctions\'><span class=g>Auc</span><span class=l>Auction</span></button>"+\n';
const AUC_CLICK='    var bauc=document.getElementById("btn-auc"); if(bauc) bauc.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("auction"); };\n';
function peelAucEngine(raw,file){
 if(file!=='jh-chart-engine.js'||hash(raw)!==AUC_ENGINE_AFTER)return raw;
 assert.equal(raw.split(AUC_BTN).length,2,'jh-chart-engine.js auction button');
 assert.equal(raw.split(AUC_CLICK).length,2,'jh-chart-engine.js auction click');
 raw=raw.replace(AUC_BTN,'').replace(AUC_CLICK,'');
 assert.equal(hash(raw),AUC_ENGINE_BEFORE,'jh-chart-engine.js');
 return raw;
}
const AUC_HTML_AFTER='82504fa7fad057eb4def8da4487515974b2b7ff05fb3043053ad0fe82c3c96f3';
const AUC_HTML_BEFORE='9291b0dcb516c792bd5dab6a37f2fe862d56d924cbdb5a97e73b0686829ee01b';
const AUC_HTML_FROM='&auc=20261014';
function peelAucHtml(raw,file){
 if(file!=='chart.html'||hash(raw)!==AUC_HTML_AFTER)return raw;
 assert.equal(raw.split(AUC_HTML_FROM).length,3,'chart.html auction cache');
 raw=raw.split(AUC_HTML_FROM).join('');
 assert.equal(hash(raw),AUC_HTML_BEFORE,'chart.html');
 return raw;
}
const AUC_RAIL_AFTER='7cb3b9eb3b5dca7c5184e24e4fa46910c865d997dc1c3bb60d0f8dc475de2bc7';
const AUC_RAIL_BEFORE='64df1eb0c10f2b69708c6e840bdc64f31e904e7aa9c328f63cc423f0f495e546';
const AUC_RAIL_LINE='      auction: ["Treasury Auctions", "/auctions.html"],\n';
function peelAucRail(raw,file){
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AUC_RAIL_AFTER)return raw;
 assert.equal(raw.split(AUC_RAIL_LINE).length,2,'jh-chart-tvrail.js auction meta');
 raw=raw.replace(AUC_RAIL_LINE,'');
 assert.equal(hash(raw),AUC_RAIL_BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelHeatHtml(raw,file){
 const AFTER='edc3fb88fa09756baeccf417bb3afbad86dbd83f8aa1a38beac3c5c6cb7caa7a';
 const BEFORE='82504fa7fad057eb4def8da4487515974b2b7ff05fb3043053ad0fe82c3c96f3';
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 const from='&heat=20261014b';
 assert.equal(raw.split(from).length,2,'chart.html heat cache');
 raw=raw.replace(from,'');
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
function peelHeatRail(raw,file){
 const AFTER='33c541f77bf942b178814ea115bb51aa65407e89dfe4d5daa3dd3cee5aabd1c3';
 const BEFORE='7cb3b9eb3b5dca7c5184e24e4fa46910c865d997dc1c3bb60d0f8dc475de2bc7';
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 const from='heat: ["Universe Heatmap", "/universe-heatmap.html?v=20261014b"],';
 const to='heat: ["Universe Heatmap", "/universe-heatmap.html"],';
 assert.equal(raw.split(from).length,2,'heat rail');
 raw=raw.replace(from,to);
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}

function peelCdsHtml(raw,file){
 const AFTER='43e361e7de3e46fd7c557a7e1b6cf3063a85c3a6c86af812de15adb40c89e5e9';
 const BEFORE='edc3fb88fa09756baeccf417bb3afbad86dbd83f8aa1a38beac3c5c6cb7caa7a';
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 const from='&cds=20261015';
 assert.equal(raw.split(from).length,3,'chart.html cds cache');
 raw=raw.split(from).join('');
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
function peelCdsEngine(raw,file){
 const AFTER='7754e62723a02db9a310408d0ab2e1becdd25da18322190a076f4512c3c5ae3c';
 const BEFORE='245e9b8d541a5c7de5d96bd3990d07ecfc6735c6f41f2604b455a0ff3585c993';
 const BTN='      "<button class=\'wsico wsdesk\' id=btn-cds title=\'Credit default swaps\'><span class=g>CDS</span><span class=l>CDS</span></button>"+\n';
 const CLICK='    var bcds=document.getElementById("btn-cds"); if(bcds) bcds.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("cds"); };\n';
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js cds button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js cds click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelCdsRail(raw,file){
 const AFTER='34a1101d55ae2e2eeb91b5f06c801aaf1ca85c34040ac4dce680a48b120d062b';
 const BEFORE='33c541f77bf942b178814ea115bb51aa65407e89dfe4d5daa3dd3cee5aabd1c3';
 const LINE='      cds: ["CDS · credit default swaps", "/cds.html"],\n';
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js cds meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
// 2026-10-21: peel the auto-hide cache-bust (jh-chart-autohide.js v=20261021-ah2: session-scoped pin, position-based hiding) before the CDS census.
function peelAutohideHtml(raw,file){
 const AFTER='8267de4a5c4158ca0b2803fc854f20f83c5f0615bedce8bb04f27787106e5543';
 const BEFORE='43e361e7de3e46fd7c557a7e1b6cf3063a85c3a6c86af812de15adb40c89e5e9';
 const FROM='<script src="/jh-chart-autohide.js?v=20261021-ah2"></script>';
 const TO='<script src="/jh-chart-autohide.js?v=20261005-ah1"></script>';
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(FROM).length,2,'chart.html auto-hide cache');
 raw=raw.replace(FROM,TO);
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-10: peel the forming-bar merge (Khalid: "SPY delayed almost 24 hours") from justhodl-symdir's warehouse_routing.py before every older peel: the today-overlay reader, us_ticker / with_forming_bar / _banks_for helpers and the banked_ohlc wrapper over the renamed _banked_ohlc - nothing else.
function peelFormingBar(raw,file){
 const plan=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-macro-line/forming-bar.edits.json'),'utf8'))[file];
 if(!plan||hash(raw)!==plan.after_sha256)return raw;
 for(const e of [...plan.edits].reverse()){assert.equal(raw.split(e.after).length,2,file+' forming bar: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),plan.before_sha256,file);
 return raw;
}
// 2026-12-01: peel justhodl-tv-bars v1.4 (Khalid: "substitute the data i get from massive"): the append reads a session the warehouse already holds (Massive's own whole-market file or the FMP stand-in at the same key) and asks Massive only for one that is not there; a refusal keeps what the warehouse gave - the helper, the key that may be absent, the fetch loop, the per-bar producer in the merge and four fields of the run's account, nothing else.
function peelWarehouseFirst(raw,file){
 const plan=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-macro-line/tv-bars-warehouse-first.edits.json'),'utf8'))[file];
 if(!plan||hash(raw)!==plan.after_sha256)return raw;
 for(const e of [...plan.edits].reverse()){assert.equal(raw.split(e.after).length,2,file+' warehouse first: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),plan.before_sha256,file);
 return raw;
}
// 2026-11-02: peel the fleet-wide trigger cap (chain_guard v2) from justhodl-tv-bars and justhodl-symdir before every older peel: the chain_guard import, the guarded Lambda client in place of the raw one, chain_guard.begin at handler entry - nothing else.
function peelTriggerCap(raw,file){
 const plan=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-macro-line/trigger-cap.edits.json'),'utf8'))[file];
 if(!plan||hash(raw)!==plan.after_sha256)return raw;
 for(const e of [...plan.edits].reverse()){assert.equal(raw.split(e.after).length,2,file+' trigger cap: '+e.after.slice(0,50));raw=raw.replace(e.after,e.before);}
 assert.equal(hash(raw),plan.before_sha256,file);
 return raw;
}
// 2026-10-25: peel justhodl-tv-bars v1.3 (mode=fmp-append: the non-tape chart names advance from the FMP warehouse, proof-gated - FMP_MAP + banked-list membership + continuity check) before the v1.2 peel.
function peelFmpAppend(raw,file){
 const AFTER='7a246ae6cfca9c0619f5873b5de4d4316effe2dc47716247f521b2d8ce4c8fc7';
 const BEFORE='ff6912c56bffc9c232277c9b29e9fff0e746868c07f059c7bd7a694389b5fbb6';
 const HANDLER='    if event.get("mode") == "fmp-append":\n        return fmp_append(event, context)\n';
 if(file!=='aws/lambdas/justhodl-tv-bars/source/lambda_function.py'||hash(raw)!==AFTER)return raw;
 const BLOCK=fs.readFileSync(path.join(R,'tests/fixtures/chart-macro-line/tv-bars-fmp-append.block.txt'),'utf8');
 assert.equal(raw.split(BLOCK).length,2,'tv-bars fmp-append block');
 assert.equal(raw.split(HANDLER).length,2,'tv-bars fmp-append handler');
 raw=raw.replace(BLOCK,'').replace(HANDLER,'');
 assert.equal(hash(raw),BEFORE,'aws/lambdas/justhodl-tv-bars/source/lambda_function.py');
 return raw;
}
// 2026-10-21: peel justhodl-tv-bars v1.2 (mode=polygon-append: Polygon grouped-daily appends the US sessions TradingView refuses) before the market-repair census.
function peelPolygonAppend(raw,file){
 const AFTER='ff6912c56bffc9c232277c9b29e9fff0e746868c07f059c7bd7a694389b5fbb6';
 const BEFORE='c5f612fb59f9fe7a60b22f1f211ebfdd685cfd4e597612104996f83f1103311c';
 const HANDLER='    if event.get("mode") == "polygon-append":\n        return polygon_append(event, context)\n';
 if(file!=='aws/lambdas/justhodl-tv-bars/source/lambda_function.py'||hash(raw)!==AFTER)return raw;
 const BLOCK=fs.readFileSync(path.join(R,'tests/fixtures/chart-macro-line/tv-bars-polygon-append.block.txt'),'utf8');
 assert.equal(raw.split(BLOCK).length,2,'tv-bars polygon-append block');
 assert.equal(raw.split(HANDLER).length,2,'tv-bars polygon-append handler');
 raw=raw.replace(BLOCK,'').replace(HANDLER,'');
 assert.equal(hash(raw),BEFORE,'aws/lambdas/justhodl-tv-bars/source/lambda_function.py');
 return raw;
}
// 2026-10-21: peel the US-yield route change (Yahoo live index first, Treasury par before FRED, no ^IRX for the 2-year) in jh-chart-engine.js and its cache-bust in chart.html.
function peelUs10yEngine(raw,file){
 const AFTER='032822eebe43777ccd2539654b18271a31f382e0cbc215cc8813101998fcecc4';
 const BEFORE='7754e62723a02db9a310408d0ab2e1becdd25da18322190a076f4512c3c5ae3c';
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 const edits=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-macro-line/engine-us10y-live.edits.json'),'utf8'));
 for(const e of [...edits].reverse()){assert.equal(raw.split(e.after).length,2,'jh-chart-engine.js us10y: '+e.after.slice(0,50));raw=raw.replace(e.after,e.before);}
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelUs10yHtml(raw,file){
 const AFTER='2acc793b989d8cc26247abd58fc97341ca92df6e9ba0e171aec2cd089f0620ee';
 const BEFORE='8267de4a5c4158ca0b2803fc854f20f83c5f0615bedce8bb04f27787106e5543';
 const FROM='&cds=20261015&us10y=20261021"';
 const TO='&cds=20261015"';
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(FROM).length,2,'chart.html us10y cache');
 raw=raw.replace(FROM,TO);
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-10-21 (b): peel the yield-symbol routing (US10Y -> ^TNX, US02Y -> ustpar:2Y, US05Y -> ^FVX, US30Y -> ^TYX) in the engine and the watchlist, and the chart.html cache-bust.
function peelUs10yRouteEngine(raw,file){
 const AFTER='c689e7bb0cf37fe011e6812170c0a5c8ca85b8749f38d148978c3f30f5b81b23';
 const BEFORE='032822eebe43777ccd2539654b18271a31f382e0cbc215cc8813101998fcecc4';
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 const edits=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-macro-line/engine-us10y-route.edits.json'),'utf8'));
 for(const e of [...edits].reverse()){assert.equal(raw.split(e.after).length,2,'jh-chart-engine.js us10y route: '+e.after.slice(0,50));raw=raw.replace(e.after,e.before);}
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelUs10yRouteWatch(raw,file){
 const AFTER='d7dd68f586c33aca02605eec9ed8bd4ef8ecdc067fcb699005e854e67609a55a';
 const BEFORE='36b2ff12f5dd54835fe3593e8e6eba4a42453293e3ea4177e86c05053ecd7f1f';
 if(file!=='jh-chart-tvwatch.js'||hash(raw)!==AFTER)return raw;
 const edits=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-macro-line/tvwatch-us10y-route.edits.json'),'utf8'));
 for(const e of [...edits].reverse()){assert.equal(raw.split(e.after).length,2,'jh-chart-tvwatch.js us10y route: '+e.after.slice(0,50));raw=raw.replace(e.after,e.before);}
 assert.equal(hash(raw),BEFORE,'jh-chart-tvwatch.js');
 return raw;
}
function peelUs10yRouteHtml(raw,file){
 const AFTER='543cc410c98d1b75f252c3f18b8d359d744c57b408fcdc86e16aec8a27016b05';
 const BEFORE='2acc793b989d8cc26247abd58fc97341ca92df6e9ba0e171aec2cd089f0620ee';
 const FROM='&cds=20261015&us10y=20261021c"';
 const TO='&cds=20261015&us10y=20261021"';
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(FROM).length,2,'chart.html us10y route cache');
 raw=raw.replace(FROM,TO);
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
function peelUs10yRouteIdentityTest(raw,file){
 const AFTER='e3e2ee96066b0f6cb89e5f35b309a967cf6897d32ec5420c9d0c51331bf5b86a';
 const BEFORE='dce7c0e2efb8a808f034cc5c5bd928f67e7eb2a4c11f1ebee752847ce0fbc6c5';
 if(file!=='tests/watchlist-identity.test.js'||hash(raw)!==AFTER)return raw;
 const edits=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-macro-line/identity-test-us10y-route.edits.json'),'utf8'));
 for(const e of [...edits].reverse()){assert.equal(raw.split(e.after).length,2,'watchlist-identity test us10y route');raw=raw.replace(e.after,e.before);}
 assert.equal(hash(raw),BEFORE,'tests/watchlist-identity.test.js');
 return raw;
}
function peelUs10yRouteObsTest(raw,file){
 const AFTER='6907c99d3352c781623d8683dcfdcc0609fced425a22d83d352d1b1afe262367';
 const BEFORE='6c82a92f11ff9408cfbdc81e941635a29e66a3e5d79c6795fb135458e1fe56ce';
 if(file!=='tests/warehouse-observations.test.js'||hash(raw)!==AFTER)return raw;
 const edits=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-macro-line/warehouse-observations-test-us10y-route.edits.json'),'utf8'));
 for(const e of [...edits].reverse()){assert.equal(raw.split(e.after).length,2,'warehouse-observations test us10y route');raw=raw.replace(e.after,e.before);}
 assert.equal(hash(raw),BEFORE,'tests/warehouse-observations.test.js');
 return raw;
}
// 2026-11-05: peel the Leaders workspace tab (engine button beside 13F + its click, rail meta, chart.html cache-bust) before every older peel.
function peelLeadersHtml(raw,file){
 const AFTER='a7f076b4c5b328fd2d6832daf4b0e3be74f7f945e1aaa03d76532b5a6ea1a1d6';
 const BEFORE='543cc410c98d1b75f252c3f18b8d359d744c57b408fcdc86e16aec8a27016b05';
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 const from='&ldr=20261105';
 assert.equal(raw.split(from).length,3,'chart.html leaders cache');
 raw=raw.split(from).join('');
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
function peelLeadersEngine(raw,file){
 const AFTER='7fe719832a34061e375cf0868455049d1c8c2565a8fa6b28bb6e262dd9d08028';
 const BEFORE='c689e7bb0cf37fe011e6812170c0a5c8ca85b8749f38d148978c3f30f5b81b23';
 const BTN='      "<button class=\'wsico wsdesk\' id=btn-ldr title=\'Leaders · industry leaders vs S&P 500\'><span class=g>👑</span><span class=l>Leaders</span></button>"+\n';
 const CLICK='    var bldr=document.getElementById("btn-ldr"); if(bldr) bldr.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("leaders"); };\n';
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js leaders button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js leaders click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelLeadersRail(raw,file){
 const AFTER='cde2a7d704a24a5682119d4331e852306c01fdd28c9f2c3e647d7f9157ac3c40';
 const BEFORE='34a1101d55ae2e2eeb91b5f06c801aaf1ca85c34040ac4dce680a48b120d062b';
 const LINE='      leaders: ["Leaders · industry leaders vs S&P 500", "/leaders.html"],\n';
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js leaders meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
// 2026-11-05 (b): peel the Capitulation workspace re-route (rail meta capit -> /capitulation-desk.html, chart.html rail cache-bust) before the Leaders peels.
function peelCapitHtml(raw,file){
 const AFTER='11c209334122515ebe61e6ebb10f76aa3c5f05f2d2b518a82e16325613257827';
 const BEFORE='a7f076b4c5b328fd2d6832daf4b0e3be74f7f945e1aaa03d76532b5a6ea1a1d6';
 const FROM='&cds=20261015&capit=20261105&ldr=20261105"></script>';
 const TO='&cds=20261015&ldr=20261105"></script>';
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(FROM).length,2,'chart.html capitulation rail cache');
 raw=raw.replace(FROM,TO);
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
function peelCapitRail(raw,file){
 const AFTER='2455f7e859dfa18f50d75f669fcd95538eb32944ba9f1e1b5e10dbee38393a79';
 const BEFORE='cde2a7d704a24a5682119d4331e852306c01fdd28c9f2c3e647d7f9157ac3c40';
 const FROM='      capit: ["Capitulation · panic volume at the lows", "/capitulation-desk.html"],\n';
 const TO='      capit: ["Capitulation · panic volume at the lows", "/wyckoff-desk.html?tab=capit"],\n';
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(FROM).length,2,'jh-chart-tvrail.js capitulation meta');
 raw=raw.replace(FROM,TO);
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
// 2026-11-10 (c): peel the Inflows & outflows desk button (engine button + click beside Macro, rail meta) before every older peel.
function peelFlowsEngine(raw,file){
 const AFTER='a31450e192466e529396caff40e57ef177cdb8ab42420e81dc89856c894b0a3e';
 const BEFORE='7fe719832a34061e375cf0868455049d1c8c2565a8fa6b28bb6e262dd9d08028';
 const BTN="      \"<button class='wsico wsdesk' id=btn-flows title='Inflows & outflows'><span class=g>⇄</span><span class=l>Flows</span></button>\"+\n";
 const CLICK="    var bflw=document.getElementById(\"btn-flows\"); if(bflw) bflw.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"flows\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js flows button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js flows click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelFlowsRail(raw,file){
 const AFTER='d0587c69cc2eaa07b5b321af2c8ee48ad2dad0054a496e02695d87d416b2cc92';
 const BEFORE='2455f7e859dfa18f50d75f669fcd95538eb32944ba9f1e1b5e10dbee38393a79';
 const LINE="      flows: [\"Inflows & outflows\", \"/inflows-outflows.html\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js flows meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelCandleClarity(raw,file){
 const expect={
  'jh-chart-engine.js':{now:'5532845c393c4561aab72b10f095961a0c01346fdaff2ca475c47594e638ba20',prior:'c5df7d4d54010ebf1b6ad76a33cffc465086c99b4ae75ec8ab085d428ade27b7',pairs:[{"old": "grid:\"rgba(42,46,57,0.70)\",gridH:\"#2a2e39\"", "new": "grid:\"rgba(42,46,57,0.70)\",gridH:\"rgba(42,46,57,0.70)\"", "n": 1}, {"old": "grid:\"#f0f3fa\",gridH:\"#e8ecf5\"", "new": "grid:\"#f0f3fa\",gridH:\"#f0f3fa\"", "n": 1}, {"old": "var pl=mainSeries.createPriceLine({ price:+px, color:color||\"#787b86\", lineWidth:1, lineStyle:style==null?2:style, axisLabelVisible:true, title:title||\"\" });", "new": "var quiet=key===\"H\"||key===\"L\"||key===\"POC\"||key===\"VAH\"||key===\"VAL\";\n      var pl=mainSeries.createPriceLine({ price:+px, color:color||\"#787b86\", lineWidth:1, lineStyle:style==null?2:style, lineVisible:!quiet, axisLabelVisible:true, title:title||\"\" });", "n": 1}, {"old": "try{ requestAnimationFrame(function(){ if(current())refreshHiLoVP(); }); }catch(eR){}", "new": "try{ requestAnimationFrame(function(){ if(current()){ refreshHiLoVP(); try{ barReadout(null); }catch(eBr){} } }); }catch(eR){}", "n": 1}, {"old": "try{ requestAnimationFrame(function(){ refreshHiLoVP(); }); }catch(e2){}", "new": "try{ requestAnimationFrame(function(){ refreshHiLoVP(); try{ barReadout(null); }catch(eBr){} }); }catch(e2){}", "n": 1}, {"old": "  chart.subscribeCrosshairMove(function(param){\n    var hud=document.getElementById(\"hud\"), ohlc=document.getElementById(\"ohlc\");\n    if(observationId(active)){if(hud){hud.style.display=\"\";hud.textContent=observationText(lastBars,param&&param.time);}if(ohlc)ohlc.textContent=observationText(lastBars,param&&param.time);renderDwin(param);return;}\n    if(!param||!param.time||!mainSeries){ hud.style.display=\"none\"; if(dwinOn){ var dw=document.getElementById(\"dwin\"); if(dw) dw.style.opacity=\".55\"; } return; }\n    var d=param.seriesData.get(mainSeries); if(!d){ hud.style.display=\"none\"; return; }\n    var o=d.open!=null?d.open:d.value, h=d.high!=null?d.high:d.value, l=d.low!=null?d.low:d.value, c=d.close!=null?d.close:d.value;\n    var extra=\"\", iH, bar=null, ix=-1;\n    if(lastBars && lastBars.length){\n      for(iH=0;iH<lastBars.length;iH++) if(lastBars[iH].time===param.time){ bar=lastBars[iH]; ix=iH; break; }\n    }\n    if(bar){\n      var rH=rvolAt(lastBars,ix,20);\n      var atrV=valAt(lastAtrPts, param.time);\n      var vwH=valAt(lastHudVwap, param.time);\n      extra=\"  ATR \"+(atrV!=null?fmt(atrV):\"—\")+\"  RVOL \"+(rH!==null?(rH>0&&rH<0.01?\"&lt;0.01\":rH.toFixed(2))+\"x\":\"Unavailable\");\n      if(vwH!=null && c) extra+=\"  VWAP \"+((c-vwH)>=0?\"+\":\"\")+((c-vwH)/vwH*100).toFixed(2)+\"%\";\n      if(lastVP.poc!=null) extra+=\"  POC \"+fmt(lastVP.poc)+(c>lastVP.vah?\" ↑VA\": c<lastVP.val?\" ↓VA\":\" inVA\");\n      if(lastAdr && lastAdr.adr) extra+=\"  ADR \"+lastAdr.used.toFixed(0)+\"%\";\n    }\n    hud.style.display=\"block\";\n    hud.innerHTML=new Date((param.time+tzOff*3600)*1000).toISOString().slice(0,16).replace(\"T\",\" \")+\" \"+tzName+\"  O \"+fmt(o)+\" H \"+fmt(h)+\" L \"+fmt(l)+\" C \"+fmt(c)+extra;\n    if(ohlc) ohlc.innerHTML=\"O \"+fmt(o)+\"  H <span class=up>\"+fmt(h)+\"</span>  L <span class=dn>\"+fmt(l)+\"</span>  C \"+fmt(c)+extra;\n    renderLegend(param.time);\n    renderDwin(param);\n  });\n", "new": "  /* candle-clarity-20261112 */\n  function barReadout(time, seriesPt){\n    var hud=document.getElementById(\"hud\"), ohlc=document.getElementById(\"ohlc\");\n    if(observationId(active)) return;\n    if(!lastBars||!lastBars.length) return;\n    var ix=-1, bar=null, iH;\n    if(time!=null){\n      for(iH=0;iH<lastBars.length;iH++) if(lastBars[iH].time===time){ bar=lastBars[iH]; ix=iH; break; }\n    }\n    var pin=!bar;\n    if(pin){ bar=lastBars[lastBars.length-1]; ix=lastBars.length-1; time=bar.time; seriesPt=null; }\n    var o,h,l,c;\n    if(seriesPt){\n      o=seriesPt.open!=null?seriesPt.open:seriesPt.value;\n      h=seriesPt.high!=null?seriesPt.high:seriesPt.value;\n      l=seriesPt.low!=null?seriesPt.low:seriesPt.value;\n      c=seriesPt.close!=null?seriesPt.close:seriesPt.value;\n    } else {\n      o=bar.open; h=bar.high; l=bar.low; c=bar.close;\n    }\n    var extra=\"\", prev=ix>0?lastBars[ix-1]:null;\n    var curR=roundTick(c), prevR=prev?roundTick(prev.close):null;\n    if(prevR!=null && isFinite(prevR) && prevR!==0 && isFinite(curR)){\n      var dlt=curR-prevR, up=dlt>=0;\n      extra+=\"  <span class=\"+(up?\"up\":\"dn\")+\">\"+(up?\"+\":\"\")+fmt(dlt)+\" \"+fmtXs(dlt/prevR)+\"</span>\";\n    }\n    extra+=\"  Vol \"+fmtVol(reportedVolume(bar.volume));\n    var rH=rvolAt(lastBars,ix,20);\n    var atrV=valAt(lastAtrPts, time);\n    var vwH=valAt(lastHudVwap, time);\n    extra+=\"  ATR \"+(atrV!=null?fmt(atrV):\"—\")+\"  RVOL \"+(rH!==null?(rH>0&&rH<0.01?\"<0.01\":rH.toFixed(2))+\"x\":\"Unavailable\");\n    if(vwH!=null && c) extra+=\"  VWAP \"+((c-vwH)>=0?\"+\":\"\")+((c-vwH)/vwH*100).toFixed(2)+\"%\";\n    if(lastVP.poc!=null) extra+=\"  POC \"+fmt(lastVP.poc)+(c>lastVP.vah?\" ↑VA\": c<lastVP.val?\" ↓VA\":\" inVA\");\n    if(lastAdr && lastAdr.adr) extra+=\"  ADR \"+lastAdr.used.toFixed(0)+\"%\";\n    var body=\"O \"+fmt(o)+\" H \"+fmt(h)+\" L \"+fmt(l)+\" C \"+fmt(c)+extra;\n    if(hud){\n      if(pin) hud.style.display=\"none\";\n      else {\n        hud.style.display=\"block\";\n        hud.innerHTML=new Date((time+tzOff*3600)*1000).toISOString().slice(0,16).replace(\"T\",\" \")+\" \"+tzName+\"  \"+body;\n      }\n    }\n    if(ohlc) ohlc.innerHTML=body;\n  }\n  chart.subscribeCrosshairMove(function(param){\n    var hud=document.getElementById(\"hud\"), ohlc=document.getElementById(\"ohlc\");\n    if(observationId(active)){if(hud){hud.style.display=\"\";hud.textContent=observationText(lastBars,param&&param.time);}if(ohlc)ohlc.textContent=observationText(lastBars,param&&param.time);renderDwin(param);return;}\n    if(!param||!param.time||!mainSeries){ try{ barReadout(null); }catch(e){} if(dwinOn){ var dw=document.getElementById(\"dwin\"); if(dw) dw.style.opacity=\".55\"; } return; }\n    var d=param.seriesData.get(mainSeries); if(!d){ try{ barReadout(null); }catch(e2){} return; }\n    try{ barReadout(param.time, d); }catch(e3){}\n    renderLegend(param.time);\n    renderDwin(param);\n  });\n", "n": 1}]},
  'chart.html':{now:'7422d4985604ff15f771b05b44bf20239328b03720cb88516028e720a005d8b6',prior:'3a5abb78e73edae965c2a19fbebc943102f7a6cff35b93af81fe46cda81ca59f',pairs:[{"old": "us10y=20261021c&fit=20261112&ldr=20261105", "new": "us10y=20261021c&fit=20261112&wick=20261112&ldr=20261105", "n": 1}]}
 };
 const row=expect[file];
 if(!row||hash(raw)!==row.now)return raw;
 let back=raw;
 for(let i=row.pairs.length-1;i>=0;i--){
  const p=row.pairs[i];
  const hits=back.split(p.new).length-1;
  if(hits!==p.n)throw new Error('candle-clarity peel count '+hits+' wanted '+p.n+' in '+file);
  back=back.split(p.new).join(p.old);
 }
 if(hash(back)!==row.prior)throw new Error('candle-clarity peel hash '+file+' '+hash(back));
 return back;
}

function peelScreenFit(raw,file){
 const expect={
  'jh-chart-engine.js':{now:'c5df7d4d54010ebf1b6ad76a33cffc465086c99b4ae75ec8ab085d428ade27b7',prior:'a31450e192466e529396caff40e57ef177cdb8ab42420e81dc89856c894b0a3e',pairs:[{"old": "timeScale:{ borderColor:p.border, borderVisible:true, timeVisible:true, secondsVisible:sec, rightOffset:12, ticksVisible:true, lockVisibleTimeRangeOnResize:true }", "new": "timeScale:{ borderColor:p.border, borderVisible:true, timeVisible:true, secondsVisible:sec, rightOffset:12, ticksVisible:true, lockVisibleTimeRangeOnResize:false }", "n": 1}, {"old": "if(preserveView&&saved)chart.timeScale().setVisibleLogicalRange(saved);else chart.timeScale().fitContent();", "new": "if(preserveView&&saved)chart.timeScale().setVisibleLogicalRange(saved);else { try{ applyView(); }catch(e){ chart.timeScale().fitContent(); } }", "n": 1}, {"old": "    } else {\n      try{ chart.timeScale().fitContent(); }catch(e){}\n    }\n    try{ requestAnimationFrame(function(){ if(current())refreshHiLoVP(); }); }catch(eR){}", "new": "    } else {\n      try{ applyView(); }catch(e){ try{ chart.timeScale().fitContent(); }catch(e2){} }\n    }\n    try{ requestAnimationFrame(function(){ if(current())refreshHiLoVP(); }); }catch(eR){}", "n": 1}, {"old": "  function showRecentBars(n){", "new": "  /* screen-fit-20261112 */\n  var viewMode=\"screen\";\n  var scaleBeforeAll=null;\n  function plotWidthPx(){\n    var w=(host&&host.clientWidth)||640;\n    var axis=76;\n    try{ var pw=chart&&chart.priceScale(\"right\").width(); if(pw>40) axis=pw; }catch(e){}\n    return Math.max(240, w-axis);\n  }\n  function barTimeSec(b){\n    if(!b) return null;\n    var t=b.time;\n    if(typeof t===\"number\" && isFinite(t)) return t;\n    if(t && typeof t===\"object\" && t.year) return Date.UTC(t.year, (t.month||1)-1, t.day||1)/1000;\n    if(typeof t===\"string\" && /^\\d{4}-\\d{2}-\\d{2}/.test(t)){ var ms=Date.parse(t+\"T00:00:00Z\"); if(isFinite(ms)) return ms/1000; }\n    return null;\n  }\n  function syncScale(){\n    try{ chart.priceScale(\"right\").applyOptions({ mode: rightScaleMode() }); }catch(e){}\n  }\n  function allScaleOk(bars){\n    var i;\n    for(i=0;i<bars.length;i++) if(!(bars[i]&&bars[i].close>0)) return false;\n    return true;\n  }\n  function leaveAllScale(){\n    if(scaleBeforeAll==null) return;\n    scaleMode=scaleBeforeAll;\n    scaleBeforeAll=null;\n    syncScale();\n  }\n  function enterAllScale(){\n    if(mode!==\"price\" || comparingOn() || scaleMode===1) return;\n    if(!allScaleOk(lastBars||[])) return;\n    scaleBeforeAll=scaleMode;\n    scaleMode=1;\n    syncScale();\n  }\n  function applyScreenFit(target){\n    target=target||chart;\n    var bars=lastBars||[];\n    var n=bars.length;\n    var barPx=7, rightPad=12;\n    var slots=Math.max(rightPad+24, Math.floor(plotWidthPx()/barPx));\n    var count=Math.min(n, Math.max(24, slots-rightPad));\n    try{ target.timeScale().applyOptions({ barSpacing:barPx, rightOffset:rightPad, lockVisibleTimeRangeOnResize:false }); }catch(e){}\n    if(n<8){ try{ target.timeScale().fitContent(); }catch(e2){} return; }\n    try{ target.timeScale().setVisibleLogicalRange({ from:n-count, to:(n-1)+rightPad }); }\n    catch(e3){ try{ target.timeScale().fitContent(); }catch(e4){} }\n  }\n  function applyRangeYears(years){\n    var bars=lastBars||[];\n    var n=bars.length;\n    if(n<8 || !chart){ applyScreenFit(); return; }\n    var last=barTimeSec(bars[n-1]);\n    var from=0, i, ts;\n    if(last!=null){\n      var cut=last-years*365.25*86400;\n      for(i=0;i<n;i++){ ts=barTimeSec(bars[i]); if(ts!=null && ts>=cut){ from=i; break; } }\n    } else from=Math.max(0, n-Math.round(years*252));\n    if(n-from<8) from=Math.max(0, n-8);\n    try{ chart.timeScale().applyOptions({ rightOffset:8, lockVisibleTimeRangeOnResize:true }); }catch(e){}\n    try{ chart.timeScale().setVisibleLogicalRange({ from:from, to:(n-1)+8 }); }\n    catch(e2){ try{ chart.timeScale().fitContent(); }catch(e3){} }\n  }\n  function applyAllHistory(){\n    try{ chart.timeScale().applyOptions({ lockVisibleTimeRangeOnResize:true }); }catch(e){}\n    try{ chart.timeScale().fitContent(); }catch(e2){}\n  }\n  function applyView(){\n    if(viewMode===\"6m\") return applyRangeYears(0.5);\n    if(viewMode===\"1y\") return applyRangeYears(1);\n    if(viewMode===\"5y\") return applyRangeYears(5);\n    if(viewMode===\"all\"){\n      if(scaleMode===1 && !allScaleOk(lastBars||[])){\n        scaleMode=scaleBeforeAll!=null?scaleBeforeAll:0;\n        syncScale();\n      }\n      return applyAllHistory();\n    }\n    return applyScreenFit();\n  }\n  function setViewMode(next){\n    next=next||\"screen\";\n    if(next!==\"all\") leaveAllScale();\n    viewMode=next;\n    if(viewMode===\"all\") enterAllScale();\n    applyView();\n    preserveView=true;\n    try{ renderTf(); }catch(e){}\n    try{ requestAnimationFrame(function(){ refreshHiLoVP(); }); }catch(e2){}\n  }\n  function viewChipHtml(){\n    var views=[[\"screen\",\"Screen\",\"Readable window, about 7px per bar. Key 0\"],[\"6m\",\"6M\",\"Six months\"],[\"1y\",\"1Y\",\"One year\"],[\"5y\",\"5Y\",\"Five years\"],[\"all\",\"All\",\"All history, log when every close is positive. Shift+0\"]];\n    return views.map(function(v){\n      return \"<button class='\"+(viewMode===v[0]?\"on\":\"\")+\"' data-view='\"+v[0]+\"' title='\"+v[2]+\"'>\"+v[1]+\"</button>\";\n    }).join(\"\")+\"<span class=sep></span>\";\n  }\n  function copyMainRange(target){\n    try{\n      var vr=chart&&chart.timeScale().getVisibleLogicalRange();\n      if(vr&&vr.from!=null&&vr.to!=null){ target.timeScale().setVisibleLogicalRange(vr); return; }\n    }catch(e){}\n    try{ target.timeScale().fitContent(); }catch(e2){}\n  }\n  function showRecentBars(n){\n", "n": 1}, {"old": "refs[i].timeScale().fitContent()", "new": "copyMainRange(refs[i])", "n": 2}, {"old": "      tfHtml+\n      \"<button class=drop id=btn-tfmore title='All intervals'>\u25be</button>\"+\n      \"<span class=sep></span>\"+", "new": "      tfHtml+\n      \"<button class=drop id=btn-tfmore title='All intervals'>\u25be</button>\"+\n      \"<span class=sep></span>\"+\n      viewChipHtml()+", "n": 1}, {"old": "document.querySelectorAll(\"#tfbar [data-tf]\").forEach(function(b){ b.onclick=function(){ tf=b.dataset.tf; renderTf(); load(); }; });", "new": "document.querySelectorAll(\"#tfbar [data-tf]\").forEach(function(b){ b.onclick=function(){ tf=b.dataset.tf; renderTf(); load(); }; });\n    document.querySelectorAll(\"#tfbar [data-view]\").forEach(function(b){ b.onclick=function(){ setViewMode(b.dataset.view); }; });", "n": 1}, {"old": "if(b.dataset.a===\"rst\"){ try{ chart.timeScale().fitContent(); }catch(e){} }", "new": "if(b.dataset.a===\"rst\"){ try{ setViewMode(\"screen\"); }catch(e){} }", "n": 1}, {"old": "if(e.key===\"0\"){ try{ chart.timeScale().fitContent(); }catch(err){} return; }", "new": "if(e.key===\"0\" || (e.shiftKey && e.code===\"Digit0\")){ e.preventDefault(); try{ setViewMode(e.shiftKey?\"all\":\"screen\"); }catch(err){ try{ chart.timeScale().fitContent(); }catch(e2){} } return; }", "n": 1}, {"old": "[\"+ / \u2212 / 0\",\"Zoom in / out / fit\"]", "new": "[\"+ / \u2212 / 0\",\"Zoom in / out / screen\"],[\"Shift+0\",\"All history\"]", "n": 1}]},
  'chart.html':{now:'3a5abb78e73edae965c2a19fbebc943102f7a6cff35b93af81fe46cda81ca59f',prior:'11c209334122515ebe61e6ebb10f76aa3c5f05f2d2b518a82e16325613257827',pairs:[{"old": "us10y=20261021c&ldr=20261105", "new": "us10y=20261021c&fit=20261112&ldr=20261105", "n": 1}]},
  'tests/helpers/chart-census-additional-preservation.cjs':{now:'7aa34b1a8a74cf1c0f092c1498cc8e557ec29b1e6b5398a85f44f3e1fb65fe0c',prior:'3230411de4b28694ce88a73a87fcb7acb21f59a243f09366a32e73f8f74d1b48',pairs:[{"old": "function normalize(raw,file){raw=require(\"./chart-imf-preservation.cjs\").normalize(raw,file);", "new": "function normalize(raw,file){raw=require(\"./chart-macro-line-preservation.cjs\").peelScreenFit(raw,file);raw=require(\"./chart-imf-preservation.cjs\").normalize(raw,file);", "n": 1}]}
 };
 const row=expect[file];
 if(!row||hash(raw)!==row.now)return raw;
 let back=raw;
 for(let i=row.pairs.length-1;i>=0;i--){
  const p=row.pairs[i];
  const hits=back.split(p.new).length-1;
  if(hits!==p.n)throw new Error('screen-fit peel count '+hits+' wanted '+p.n+' in '+file);
  back=back.split(p.new).join(p.old);
 }
 if(hash(back)!==row.prior)throw new Error('screen-fit peel hash '+file+' '+hash(back));
 return back;
}
// 2026-11-17: peel the three FRED desks (Dollar, Outright, BofA buttons + clicks beside 13F, rail meta) before every older peel.
function peelFredDesksEngine(raw,file){
 const AFTER='84081da5df78c806ae366a771e64533556897a6b1eb39c1fd5f1cdca99887860';
 const BEFORE='5532845c393c4561aab72b10f095961a0c01346fdaff2ca475c47594e638ba20';
 const BTN="      \"<button class='wsico wsdesk' id=btn-usd title='Dollar indexes · the DXY and every FRED dollar index'><span class=g>$</span><span class=l>Dollar</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-soma title='Fed securities held outright · every H.4.1 line on FRED'><span class=g>Fed</span><span class=l>Outright</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-bofa title='ICE BofA indices · spreads, yields and total return'><span class=g>ICE</span><span class=l>BofA</span></button>\"+\n";
 const CLICK="    var busd=document.getElementById(\"btn-usd\"); if(busd) busd.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"dollar\"); };\n    var bsoma=document.getElementById(\"btn-soma\"); if(bsoma) bsoma.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"soma\"); };\n    var bbofa=document.getElementById(\"btn-bofa\"); if(bbofa) bbofa.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"bofa\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js FRED desk buttons');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js FRED desk clicks');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelFredDesksRail(raw,file){
 const AFTER='5b3c7f2cfd7604e34acc56ab0917cb7af99adc4c8f55bf360dc26092f6efdefa';
 const BEFORE='d0587c69cc2eaa07b5b321af2c8ee48ad2dad0054a496e02695d87d416b2cc92';
 const LINE="      dollar: [\"Dollar indexes · DXY and FRED\", \"/dollar-indexes.html\"],\n      soma: [\"Fed securities held outright\", \"/securities-held-outright.html\"],\n      bofa: [\"ICE BofA indices\", \"/ice-bofa-indices.html\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js FRED desk meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
// 2026-11-19: peel the mark-desk wiring (rail meta dist -> /wyckoff-desk.html?tab=dist; the Acc / Bot / Dist marking functions wrapped so a click that
// turns the marks on also opens the all-stock desk, jhEnsureMarks and ?marks=) before the FRED-desk peels. Khalid: "accumulation, bottom,
// distribution engines should be built for the icons there it should show all the corresponding stocks".
// 2026-11-19 "Fix all of them": index ids (I:SPX, NASDAQ:NDX, DJ:DJI ...) take the live index route, a cached frame keeps its own label (engine); one reviewed index table in the
// watchlist router and the route exported for spread legs; the identity test re-applies the router edits. Every edit is a before/after pair under tests/fixtures/chart-index-routes.
function peelIndexRoutes(raw,file){
 const plans={
  'jh-chart-engine.js':{after:'bf37672d6bdd75d04ae60faa1b38e546c9df7831535644cfdbdc8e1b0d6d7989',before:'84081da5df78c806ae366a771e64533556897a6b1eb39c1fd5f1cdca99887860',edits:['engine.edits.json']},
  'jh-chart-tvwatch.js':{after:'73960757ad566281eb496e729cca8e2c1b4aff32f4f42e75b7f6ff05a3dd4a95',before:'15476552696562d0e9c9d0e7f62b49bdc8314fadc5141591b0cab799bb16a9af',edits:['tvwatch.edits.json','tvwatch-export.edits.json']},
  'tests/watchlist-identity.test.js':{after:'9bb2fdc7e091b7673446496d03e577a8495a8a2341300b39bbb6f0dc45a55fa2',before:'869b3cb8b924d7e9d18097a717198ab8de614419b5a5adedde4c0c230fffca89',edits:['identity-test.edits.json']},
  'aws/lambdas/justhodl-symdir/source/lambda_function.py':{after:'75b2e476db1634b4a410e47931d300cc386967f9c12771f69fa1d4018b0d4a53',before:'1c10a8a7e0f794f109bdc70f1c543bdca12e998f0421c3b12a0adce7709b4c22',edits:['symdir.edits.json']}
 },plan=plans[file];
 if(!plan||hash(raw)!==plan.after)return raw;
 const edits=[].concat(...plan.edits.map(f=>JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-index-routes',f),'utf8'))));
 for(const e of [...edits].reverse()){assert.equal(raw.split(e.after).length,2,file+' index routes: '+e.after.slice(0,50));raw=raw.replace(e.after,e.before);}
 assert.equal(hash(raw),plan.before,file);
 return raw;
}
// 2026-11-21 (Khalid: "INDEX:BTCUSD - No supported chart route; chart unchanged. i cant pull btc on chart. investigate why i cant pull symbols out of search bar"): one reviewed crypto
// table at the top of the watchlist router (a spot pair of a banked coin under a crypto venue or INDEX -> the coin's own tape; CME bitcoin / ether futures), which also outranks the
// native route; the engine opens the directory's X:<coin>USD ids on that tape and joins an outside daily series only when it is the same coin; the identity test re-applies the router
// edit and keeps the native-route cases on a coin with no banked bars. Every edit is a before/after pair under tests/fixtures/chart-crypto-routes.
// 2026-11-22: the Sovereign stress desk (button + click after Repo on the chart's bar, its rail entry, and the two cache-busts on chart.html
// so a browser holding the old engine or rail fetches the new one) is peeled before every older peel.
function peelSovDeskEngine(raw,file){
 const AFTER='dcefd93abba4c5523277b7342d8b29a22b59d789904c671f8ace098c07674913';
 const BEFORE='a61ccf2066f6fd2352bb4f71c22583094f65421101760f8ec2edb3f0e0b492cc';
 const BTN="      \"<button class='wsico wsdesk' id=btn-sov title='Sovereign stress · SovCISS, spreads to Germany, TARGET, crisis peaks'><span class=g>Sov</span><span class=l>Sovereign</span></button>\"+\n";
 const CLICK="    var bsov=document.getElementById(\"btn-sov\"); if(bsov) bsov.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"sov\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js Sovereign desk button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js Sovereign desk click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelSovDeskRail(raw,file){
 const AFTER='2f47a463a82cc92badecd64fbc4e2957a26867ef17d90d244b5fc1fc7a38679d';
 const BEFORE='eb7f074d2d5d80ea2a60801d9e0726849a6e430f73e8c911c7e613e14ba3633a';
 const LINE="      sov: [\"Sovereign stress · SovCISS, spreads, TARGET, crisis peaks\", \"/sovereign-desk.html\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js Sovereign desk meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelSovDeskHtml(raw,file){
 const AFTER='46a52f2ac304b333056d4b0a7b0ece2c5b91dbbab093e2864d896dfff450bbf2';
 const BEFORE='ecd5c656a48d07fab61672114af310645c014e140e830f0d22a670f1c36199cf';
 const PAIRS=[["&cds=20261015&marks=20261119&repo=20261121&sov=20261122&capit=20261105&ldr=20261105\"></script>","&cds=20261015&marks=20261119&repo=20261121&capit=20261105&ldr=20261105\"></script>"],
              ["&fit=20261112&wick=20261112&repo=20261121&sov=20261122&ldr=20261105\"></script>","&fit=20261112&wick=20261112&repo=20261121&ldr=20261105\"></script>"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html Sovereign desk cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-21: the Repo desk (button + click after CDS on the chart's bar, its rail entry, and the two cache-busts on chart.html
// so a browser holding the old engine or rail fetches the new one) is peeled before every older peel.
function peelRepoDeskEngine(raw,file){
 const AFTER='a61ccf2066f6fd2352bb4f71c22583094f65421101760f8ec2edb3f0e0b492cc';
 const BEFORE='8860815ca07acac8d1823ff8d99f1139e5bcedf1765d947b36c87efea3740fba';
 const BTN="      \"<button class='wsico wsdesk' id=btn-repo title='Repo · rates, venues, Fed facilities, crisis spikes'><span class=g>Rp</span><span class=l>Repo</span></button>\"+\n";
 const CLICK="    var brepo=document.getElementById(\"btn-repo\"); if(brepo) brepo.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"repo\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js Repo desk button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js Repo desk click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelRepoDeskRail(raw,file){
 const AFTER='eb7f074d2d5d80ea2a60801d9e0726849a6e430f73e8c911c7e613e14ba3633a';
 const BEFORE='60dc58a49a678431cbf3b7559aab662943b3ba62a4ba6c9311f13b4e90ebfe8d';
 const LINE="      repo: [\"Repo · rates, venues, Fed facilities, crisis spikes\", \"/repo.html\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js Repo desk meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelRepoDeskHtml(raw,file){
 const AFTER='ecd5c656a48d07fab61672114af310645c014e140e830f0d22a670f1c36199cf';
 const BEFORE='bb070c3949ec601148624c257e8afc3e29a81a6776061bf0001783b7e1bbff38';
 const PAIRS=[['&cds=20261015&marks=20261119&repo=20261121&capit=20261105&ldr=20261105"></script>','&cds=20261015&marks=20261119&capit=20261105&ldr=20261105"></script>'],
              ['&fit=20261112&wick=20261112&repo=20261121&ldr=20261105"></script>','&fit=20261112&wick=20261112&ldr=20261105"></script>']];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html Repo desk cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
function peelCryptoRoutes(raw,file){
 const plans={
  'jh-chart-engine.js':{after:'8860815ca07acac8d1823ff8d99f1139e5bcedf1765d947b36c87efea3740fba',before:'3e155083ed083a0fe3e4c6cbf9973bc0ce71f3310b564a955c254ed568087272',edits:['engine.edits.json']},
  'jh-chart-tvwatch.js':{after:'9926aca0ef44415b771fe7d382b04e0784f501a600b4adc4a5c3bc70d9cf8d97',before:'73960757ad566281eb496e729cca8e2c1b4aff32f4f42e75b7f6ff05a3dd4a95',edits:['tvwatch.edits.json','tvwatch-route.edits.json']},
  'tests/watchlist-identity.test.js':{after:'7d3429ddc834e7ebf737f752bbfabdb1b5e0204c2dbf666dd34fc9224cb68d32',before:'9bb2fdc7e091b7673446496d03e577a8495a8a2341300b39bbb6f0dc45a55fa2',edits:['identity-test.edits.json']}
 },plan=plans[file];
 if(!plan||hash(raw)!==plan.after)return raw;
 const edits=[].concat(...plan.edits.map(f=>JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-crypto-routes',f),'utf8'))));
 for(const e of [...edits].reverse()){assert.equal(raw.split(e.after).length,2,file+' crypto routes: '+e.after.slice(0,50));raw=raw.replace(e.after,e.before);}
 assert.equal(hash(raw),plan.before,file);
 return raw;
}
function peelSpxCashWatch(raw,file){
 const AFTER='15476552696562d0e9c9d0e7f62b49bdc8314fadc5141591b0cab799bb16a9af';
 const BEFORE='d7dd68f586c33aca02605eec9ed8bd4ef8ecdc067fcb699005e854e67609a55a';
 if(file!=='jh-chart-tvwatch.js'||hash(raw)!==AFTER)return raw;
 const edits=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-spx-cash/tvwatch-spx-cash.edits.json'),'utf8'));
 for(const e of [...edits].reverse()){assert.equal(raw.split(e.after).length,2,'jh-chart-tvwatch.js S&P 500 cash-index route: '+e.after.slice(0,50));raw=raw.replace(e.after,e.before);}
 assert.equal(hash(raw),BEFORE,'jh-chart-tvwatch.js');
 return raw;
}
function peelSpxCashIdentityTest(raw,file){
 const AFTER='869b3cb8b924d7e9d18097a717198ab8de614419b5a5adedde4c0c230fffca89';
 const BEFORE='e3e2ee96066b0f6cb89e5f35b309a967cf6897d32ec5420c9d0c51331bf5b86a';
 if(file!=='tests/watchlist-identity.test.js'||hash(raw)!==AFTER)return raw;
 const edits=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-spx-cash/identity-test-spx-cash.edits.json'),'utf8'));
 for(const e of [...edits].reverse()){assert.equal(raw.split(e.after).length,2,'watchlist-identity test S&P 500 cash route');raw=raw.replace(e.after,e.before);}
 assert.equal(hash(raw),BEFORE,'tests/watchlist-identity.test.js');
 return raw;
}
function peelMarkDesksRail(raw,file){
 const AFTER='09303dcb5f1e693d0efdade211b2e579c8d3b85a0b5157dd33048a7083277ed9';
 const BEFORE='5b3c7f2cfd7604e34acc56ab0917cb7af99adc4c8f55bf360dc26092f6efdefa';
 const LINE="      dist: [\"Distribution · a rally that fails to hold\", \"/wyckoff-desk.html?tab=dist\"],\n";
 const BLOCK="  /* The three icons that mark the chart (Acc, Bot, Dist) also open the desk that lists every stock carrying the mark\n     (justhodl-campaign-scan). Their marking functions live in files the annotation ledger keeps unchanged, so they are\n     wrapped here once they exist: a click that turns the marks on opens the desk too; the next click turns the marks\n     off, as it always did. A desk row, or a link with ?marks=accum|bottom|dist, asks for the marks without the desk. */\n  var jhMarkDesk = { accum: 1, bottom: 1, dist: 1 }, jhMarkQuiet = false;\n  function jhMarkOn(which) { return which === \"dist\" ? !!window.__jhDistOn : !!(window.__jhCampLayer && window.__jhCampLayer[which]); }\n  function jhWrapMarks() {\n    var camp = window.jhCampToggle, dist = window.jhDistToggle;\n    if (typeof camp === \"function\" && !camp.__jhDesk) {\n      window.jhCampToggle = function (which) {\n        var r = camp.apply(this, arguments);\n        if (!jhMarkQuiet && jhMarkDesk[which] && jhMarkOn(which) && window.jhOpenWorkspace) window.jhOpenWorkspace(which);\n        return r;\n      };\n      window.jhCampToggle.__jhDesk = true;\n    }\n    if (typeof dist === \"function\" && !dist.__jhDesk) {\n      window.jhDistToggle = function () {\n        var r = dist.apply(this, arguments);\n        if (!jhMarkQuiet && jhMarkOn(\"dist\") && window.jhOpenWorkspace) window.jhOpenWorkspace(\"dist\");\n        return r;\n      };\n      window.jhDistToggle.__jhDesk = true;\n    }\n  }\n  window.jhEnsureMarks = function (which) {\n    jhWrapMarks();\n    if (!jhMarkDesk[which] || jhMarkOn(which)) return;\n    jhMarkQuiet = true;\n    try {\n      if (which === \"dist\") { if (window.jhDistToggle) window.jhDistToggle(); }\n      else if (window.jhCampToggle) window.jhCampToggle(which);\n    } finally { jhMarkQuiet = false; }\n  };\n  function jhBootMarks() {\n    jhWrapMarks();\n    try {\n      var asked = new URLSearchParams(location.search).get(\"marks\");\n      if (asked) asked.split(\",\").forEach(function (w) { window.jhEnsureMarks(w); });\n    } catch (e) {}\n  }\n  if (document.readyState === \"loading\") document.addEventListener(\"DOMContentLoaded\", jhBootMarks); else jhBootMarks();\n\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js mark-desk meta');
 raw=raw.replace(LINE,'');
 assert.equal(raw.split(BLOCK).length,2,'jh-chart-tvrail.js mark-desk wrapper');
 raw=raw.replace(BLOCK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
// 2026-11-19 (b): the rail's cache-bust on chart.html carries the mark-desk wiring, so a browser holding the old rail fetches the new one.
function peelMarkDesksHtml(raw,file){
 const AFTER='bb070c3949ec601148624c257e8afc3e29a81a6776061bf0001783b7e1bbff38';
 const BEFORE='7422d4985604ff15f771b05b44bf20239328b03720cb88516028e720a005d8b6';
 const FROM='&cds=20261015&marks=20261119&capit=20261105&ldr=20261105"></script>';
 const TO='&cds=20261015&capit=20261105&ldr=20261105"></script>';
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(FROM).length,2,'chart.html mark-desk rail cache');
 raw=raw.replace(FROM,TO);
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-19: peel the Volatility desk (button + click after Leaders, rail meta) before every older peel.
function peelVolDeskEngine(raw,file){
 const AFTER='500cb50af75a6d5d7b5f95b98345b973f2e34a54c778ca362d713f9ffd4a21ec';
 const BEFORE='bf37672d6bdd75d04ae60faa1b38e546c9df7831535644cfdbdc8e1b0d6d7989';
 const BTN="      \"<button class='wsico wsdesk' id=btn-svol title='Volatility · most and least volatile stocks, price spread'><span class=g>σ</span><span class=l>Volatility</span></button>\"+\n";
 const CLICK="    var bsvol=document.getElementById(\"btn-svol\"); if(bsvol) bsvol.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"volatility\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js Volatility desk button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js Volatility desk click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelVolDeskRail(raw,file){
 const AFTER='60dc58a49a678431cbf3b7559aab662943b3ba62a4ba6c9311f13b4e90ebfe8d';
 const BEFORE='09303dcb5f1e693d0efdade211b2e579c8d3b85a0b5157dd33048a7083277ed9';
 const LINE="      volatility: [\"Volatility · most and least volatile stocks, price spread\", \"/stock-volatility.html\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js Volatility desk meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
// 2026-11-20: the chart's open tabs re-read their last price and day change on a timer (Khalid: "there are a lot of tabs that
// open automatically but they don't update automatically"). One contiguous block after the live-tick timer; nothing else moved.
function peelTabQuotes(raw,file){
 const AFTER='3e155083ed083a0fe3e4c6cbf9973bc0ce71f3310b564a955c254ed568087272';
 const BEFORE='500cb50af75a6d5d7b5f95b98345b973f2e34a54c778ca362d713f9ffd4a21ec';
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 const BLOCK=fs.readFileSync(path.join(R,'tests/fixtures/chart-macro-line/engine-tab-quotes.block.txt'),'utf8');
 assert.equal(raw.split(BLOCK).length,2,'jh-chart-engine.js tab quote refresh block');
 assert.ok(raw.indexOf("  liveT=setInterval(tickLive, 15000);\n"+BLOCK)>=0,'jh-chart-engine.js tab quote refresh sits after the live-tick timer');
 raw=raw.replace(BLOCK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
// 2026-11-23: indicator controls. Every study of the chart closes, hides and shows (Volume has a real eye, VWAP and the candle
// pattern labels honour theirs, an indicator on the price chart has one); indicator windows share the room with the price chart,
// follow its zoom bar for bar and are not rebuilt under a held button; the retired studio store follows the saved layout. With the
// cache-bust on chart.html that makes a browser holding the old engine fetch this one. Peeled before every older peel.
function peelIndicatorControls(raw,file){
 const plans={
  'jh-chart-engine.js':{after:'5708b52846fa67ad33f6b51621a4919efb1dd56cbd618048fde1231aae9eaeff',before:'dcefd93abba4c5523277b7342d8b29a22b59d789904c671f8ace098c07674913',edits:'engine.edits.json'},
  'chart.html':{after:'07772f8ce5990a0a84ddb60af1cd0ba3ae089a48e4bb7bb692ef6048e2fcc8c5',before:'46a52f2ac304b333056d4b0a7b0ece2c5b91dbbab093e2864d896dfff450bbf2',edits:'html.edits.json'}
 },plan=plans[file];
 if(!plan||hash(raw)!==plan.after)return raw;
 const edits=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-indicator-controls',plan.edits),'utf8'));
 for(const e of [...edits].reverse()){assert.equal(raw.split(e.after).length,2,file+' indicator controls: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),plan.before,file);
 return raw;
}
// 2026-11-24: the Risk Map (button + click after Heat on the chart's bar, its rail entry, and the two cache-busts on chart.html so a
// browser holding the old engine or rail fetches the new one) is peeled before every older peel.
function peelRiskMapEngine(raw,file){
 const AFTER='b0d05901fb3d5da6ca799d18fc9dcfb7eda187d5e7bf9caa6cdea9b100135ee5';
 const BEFORE='5708b52846fa67ad33f6b51621a4919efb1dd56cbd618048fde1231aae9eaeff';
 const BTN="      \"<button class='wsico wsdesk' id=btn-rmap title='Risk Map · what is booming and what is getting destroyed, across every asset class'><span class=g>🗺</span><span class=l>Risk Map</span></button>\"+\n";
 const CLICK="    var brm=document.getElementById(\"btn-rmap\"); if(brm) brm.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"riskmap\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js Risk Map button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js Risk Map click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelRiskMapRail(raw,file){
 const AFTER='75dbbbc868c849e03e4aa48158acd97371af51156b62ea1d648ce80540d793c6';
 const BEFORE='2f47a463a82cc92badecd64fbc4e2957a26867ef17d90d244b5fc1fc7a38679d';
 const LINE="      riskmap: [\"Risk Map · booming vs getting destroyed, every asset class\", \"/regime-map.html?v=20261124a\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js Risk Map meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelRiskMapHtml(raw,file){
 const AFTER='96f17815e4e76284763617ea0572bef73fa019e4198b5c3aa0959b528835f62f';
 const BEFORE='07772f8ce5990a0a84ddb60af1cd0ba3ae089a48e4bb7bb692ef6048e2fcc8c5';
 const PAIRS=[["&repo=20261121&rmap=20261124&sov=20261122&capit=20261105&ldr=20261105\"></script>", "&repo=20261121&sov=20261122&capit=20261105&ldr=20261105\"></script>"], ["&repo=20261121&rmap=20261124&sov=20261122&ind=20261123c&ldr=20261105\"></script>", "&repo=20261121&sov=20261122&ind=20261123c&ldr=20261105\"></script>"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html Risk Map cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-25: the Credit Before Equity button (button + click right after Bonds on the chart's bar, its rail entry, and the two
// cache-busts on chart.html so a browser holding the old engine or rail fetches the new one) is peeled before every older peel.
function peelCreditBoardEngine(raw,file){
 const AFTER='094ff82407fd6b3a28ec423ad2ab71532224029df6ab0a5cc72bbedb2a82f486';
 const BEFORE='b0d05901fb3d5da6ca799d18fc9dcfb7eda187d5e7bf9caa6cdea9b100135ee5';
 const BTN="      \"<button class='wsico wsdesk' id=btn-cbe title='Credit Before Equity · company bond spreads, CDS, stress and the fall risk they carry'><span class=g>Cr</span><span class=l>Credit</span></button>\"+\n";
 const CLICK="    var bcbe=document.getElementById(\"btn-cbe\"); if(bcbe) bcbe.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"credit\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js Credit Before Equity button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js Credit Before Equity click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelCreditBoardRail(raw,file){
 const AFTER='05f865f3572218e7cd8ff2c35641296e3406807b3815cbc9a900b99840987f10';
 const BEFORE='75dbbbc868c849e03e4aa48158acd97371af51156b62ea1d648ce80540d793c6';
 const LINE="      credit: [\"Credit Before Equity · company bond spreads, CDS, stress, fall risk\", \"/credit-before-equity.html\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js Credit Before Equity meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelCreditBoardHtml(raw,file){
 const AFTER='fbf73726719c926e12f1026ef0e1196e437920a97cd85084d91489b0729db752';
 const BEFORE='96f17815e4e76284763617ea0572bef73fa019e4198b5c3aa0959b528835f62f';
 const PAIRS=[["&heat=20261014b&cds=20261015&cbe=20261125&marks=20261119&repo=20261121", "&heat=20261014b&cds=20261015&marks=20261119&repo=20261121"], ["&auc=20261014&cds=20261015&cbe=20261125&us10y=20261021c", "&auc=20261014&cds=20261015&us10y=20261021c"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html Credit Before Equity cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-26: the Money flow button (Khalid: "add a button on charts.html for it call it flow"): button + click right after Flows on
// the chart's bar, its rail entry, and the two cache-busts on chart.html. Peeled before every older peel.
function peelMoneyFlowEngine(raw,file){
 const AFTER='58158760d2bb516d844c1d7a319189679f26e74c83791a24c7aae2923815fd08';
 const BEFORE='094ff82407fd6b3a28ec423ad2ab71532224029df6ab0a5cc72bbedb2a82f486';
 const BTN="      \"<button class='wsico wsdesk' id=btn-mflow title='Money flow · where money is flowing in and out: every ETF by asset class, sector, country and fund'><span class=g>⇅</span><span class=l>Flow</span></button>\"+\n";
 const CLICK="    var bmfl=document.getElementById(\"btn-mflow\"); if(bmfl) bmfl.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"mflow\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js Money flow button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js Money flow click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelMoneyFlowRail(raw,file){
 const AFTER='02103d374ce423ed255be4327cc9b28d090d7fb00b52ef220548ff1569a773a7';
 const BEFORE='05f865f3572218e7cd8ff2c35641296e3406807b3815cbc9a900b99840987f10';
 const LINE="      mflow: [\"Money flow · where money is flowing in and out\", \"/global-flow-desk.html\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js Money flow meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelMoneyFlowHtml(raw,file){
 const AFTER='6fff5f592f849ef38d8392b4ad6bb7eeb72cba205fb1ffee4946b7fbb8a2dc7f';
 const BEFORE='fbf73726719c926e12f1026ef0e1196e437920a97cd85084d91489b0729db752';
 const PAIRS=[["&heat=20261014b&cds=20261015&cbe=20261125&mflow=20261126&marks=20261119", "&heat=20261014b&cds=20261015&cbe=20261125&marks=20261119"], ["&auc=20261014&cds=20261015&cbe=20261125&mflow=20261126&us10y=20261021c", "&auc=20261014&cds=20261015&cbe=20261125&us10y=20261021c"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html Money flow cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-26: twelve desk buttons Khalid chose from the scan (Research, Insiders, Options, Value, Corp bonds, Plumbing,
// Liquidity, Canaries, Breadth, Reversal, Calendar, Crypto), their side-list entries, and the Research symbol hand-off.
function peelChartTabsEngine(raw,file){
 const AFTER='0068ba17184184c1c766325589a26bf1ac96d2a1526ecaec345c022a6722d89f';
 const BEFORE='58158760d2bb516d844c1d7a319189679f26e74c83791a24c7aae2923815fd08';
 const BTN="      \"<button class='wsico wsdesk' id=btn-rsch title='Research · company report for the symbol on the chart'><span class=g>Rs</span><span class=l>Research</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-ins title='Insiders · open-market insider buys, clusters, selling clusters'><span class=g>In</span><span class=l>Insiders</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-opta title='Options · dealer gamma per stock, squeeze setups, OPEX'><span class=g>Op</span><span class=l>Options</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-val title='Value · every S&P 500 name, cheap against expensive'><span class=g>Va</span><span class=l>Value</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-cbond title='Corp bonds · bond trades company by company, duration, maturity wall'><span class=g>CB</span><span class=l>Corp bonds</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-plumb title='Plumbing · five-layer funding stress'><span class=g>Pl</span><span class=l>Plumbing</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-liq title='Liquidity · Fed and Treasury net liquidity'><span class=g>Lq</span><span class=l>Liquidity</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-can title='Canaries · early-warning signals across mechanisms'><span class=g>Cn</span><span class=l>Canaries</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-brd title='Breadth · Zweig breadth thrust'><span class=g>Br</span><span class=l>Breadth</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-rev title='Reversal · tops and bottoms forming'><span class=g>Rv</span><span class=l>Reversal</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-cal title='Calendar · catalysts ahead: FOMC, auctions, OPEX, rebalances, earnings'><span class=g>Ca</span><span class=l>Calendar</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-cryp title='Crypto · Bitcoin cycle bands and on-chain ratios'><span class=g>₿</span><span class=l>Crypto</span></button>\"+\n";
 const CLICK="    var brsch=document.getElementById(\"btn-rsch\"); if(brsch) brsch.onclick=function(){ window.jhDeskSymbol=active; if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"research\"); };\n    var bins=document.getElementById(\"btn-ins\"); if(bins) bins.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"insiders\"); };\n    var bopta=document.getElementById(\"btn-opta\"); if(bopta) bopta.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"optx\"); };\n    var bval=document.getElementById(\"btn-val\"); if(bval) bval.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"value\"); };\n    var bcbond=document.getElementById(\"btn-cbond\"); if(bcbond) bcbond.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"corpbonds\"); };\n    var bplumb=document.getElementById(\"btn-plumb\"); if(bplumb) bplumb.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"plumbing\"); };\n    var bliq=document.getElementById(\"btn-liq\"); if(bliq) bliq.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"liquidity\"); };\n    var bcan=document.getElementById(\"btn-can\"); if(bcan) bcan.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"canaries\"); };\n    var bbrd=document.getElementById(\"btn-brd\"); if(bbrd) bbrd.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"breadth\"); };\n    var brev=document.getElementById(\"btn-rev\"); if(brev) brev.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"reversal\"); };\n    var bcal=document.getElementById(\"btn-cal\"); if(bcal) bcal.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"calendar\"); };\n    var bcryp=document.getElementById(\"btn-cryp\"); if(bcryp) bcryp.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"crypto\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js twelve desk buttons');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js twelve desk clicks');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelChartTabsRail(raw,file){
 const AFTER='2294dfc5394c09e8d22721e1ef2a837290d387b4f61f358ca10ba6565d15a819';
 const BEFORE='02103d374ce423ed255be4327cc9b28d090d7fb00b52ef220548ff1569a773a7';
 const RAIL="      research: [\"Research · company report for the symbol on the chart\", \"/why.html\"],\n      insiders: [\"Insiders · open-market insider buys, clusters, selling clusters\", \"/insiders.html\"],\n      optx: [\"Options · dealer gamma per stock, squeeze setups, OPEX\", \"/options-analytics.html\"],\n      value: [\"Value · every S&P 500 name, cheap against expensive\", \"/valuations.html\"],\n      corpbonds: [\"Corp bonds · bond trades company by company, duration, maturity wall\", \"/corpbonds.html\"],\n      plumbing: [\"Plumbing · five-layer funding stress\", \"/plumbing.html\"],\n      liquidity: [\"Liquidity · Fed and Treasury net liquidity\", \"/liquidity.html\"],\n      canaries: [\"Canaries · early-warning signals across mechanisms\", \"/canaries.html\"],\n      breadth: [\"Breadth · Zweig breadth thrust\", \"/breadth-thrust.html\"],\n      reversal: [\"Reversal · tops and bottoms forming\", \"/trend-reversal.html\"],\n      calendar: [\"Calendar · catalysts ahead: FOMC, auctions, OPEX, rebalances, earnings\", \"/catalyst-calendar.html\"],\n      crypto: [\"Crypto · Bitcoin cycle bands and on-chain ratios\", \"/btc-cycle.html\"],\n";
 const SYM="    if (kind === \"research\" && /^[A-Z][A-Z.\\-]{0,6}$/.test(String(window.jhDeskSymbol || \"\"))) { href += \"?ticker=\" + encodeURIComponent(window.jhDeskSymbol); title += \" · \" + window.jhDeskSymbol; }\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(RAIL).length,2,'jh-chart-tvrail.js twelve workspace entries');
 assert.equal(raw.split(SYM).length,2,'jh-chart-tvrail.js Research symbol');
 raw=raw.replace(RAIL,'').replace(SYM,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelChartTabsHtml(raw,file){
 const AFTER='83c4969a6a0033f5dc7b21ede797e71704f2ddcd317e073c4636d650f10d28ab';
 const BEFORE='6fff5f592f849ef38d8392b4ad6bb7eeb72cba205fb1ffee4946b7fbb8a2dc7f';
 const PAIRS=[["&cbe=20261125&mflow=20261126&tabs=20261126&marks=20261119", "&cbe=20261125&mflow=20261126&marks=20261119"], ["&cbe=20261125&mflow=20261126&tabs=20261126&us10y=20261021c", "&cbe=20261125&mflow=20261126&us10y=20261021c"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html desk tabs cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-30: the Institutional money button (Khalid, 2026-11-29: "etf flows and holding and institutional money and actions buying and
// selling is extremely important to me and i want to implement it to the fullest"): one button + click right before 13F on the chart's
// bar (13F and Leaders stay neighbours), its workspace entry (institutional-money.html) before 13F's, and one cache-bust beside the
// world desks' in each of chart.html's two script addresses. Peeled before every older peel: the world desks' peel takes this off first.
// 2026-12-07: two buttons for the two new banks' pages (Khalid: "also add a tab for each on chart.html"): Borrow cost right after Fails
// to deliver (the short side stands together: Fails to deliver | Borrow cost | Institutional money | 13F | Leaders) and Taiwan sales right
// after Global macro, the last of the world desks, before Auction; each with its click and its workspace entry (borrow-cost.html,
// taiwan-revenue.html), and one cache-bust beside Fails to deliver's in each of chart.html's two script addresses. The newest layer: the
// Fails to deliver peel takes it off first.
// 2026-12-11: the desktop app, round 2 (Khalid: "push the right axis to the edge", line and bars that "dont change smoothly" in % change and
// change, "add anything that would detect early trend reversal", and the volume "should preload on chart"): the right gap sized in bars,
// change-mode price labels, every chart type drawn in the change modes with the volume pane under them, the early reversal radar and
// its score pane, three window hooks for the desktop app; chart.html loads jh-chart-reversal.js and re-fetches the engine (&dsk) and the
// watchlist. The exact replacements live in tests/fixtures/chart-desktop-round2/pairs.json. The newest layer: the bank tabs peel takes it off first.
// 2026-12-11 smart money footprints (Khalid: "add whatever necessary to smart money foot prints"): a Smart money button after
// Institutional money with its click, its workspace entry (smart-money-footprints.html) and an &smfp cache-bust in each of chart.html's
// two script addresses. The exact replacements live in tests/fixtures/chart-smart-money/pairs.json. The newest layer: taken off first,
// before desktop round 2 (engine, chart.html) and before the bank tabs (the rail).
// 2026-12-11 WSTS world chip sales (Khalid: "Go ahead and implement the wsts"): a World chips button after Taiwan sales with its click,
// its workspace entry (wsts-chip-sales.html) and a &wsts cache-bust in each of chart.html's two script addresses. The exact replacements
// live in tests/fixtures/chart-wsts/pairs.json. The newest layer: taken off first, before smart money footprints.
// 2026-12-11 Korea chip sales charts (Khalid: "... korea chip sales should have charts too just like world chip sales"): a Korea chips
// button after World chips with its click, its workspace entry (korea-trade.html) and a &kor cache-bust in each of chart.html's two
// script addresses. The exact replacements live in tests/fixtures/chart-korea/pairs.json. The newest layer: taken off first, before WSTS.
const koreaLayer=require('../fixtures/chart-korea/pairs.json');
// 2026-12-11: compare symbols follow the change views (Khalid: percent and yearly percent change on every chart). The newest layer:
// tests/fixtures/chart-compare-change/pairs.json, peeled before Korea.
// 2026-12-12 strong vs weak industries (Khalid: "build an engine for Strong ve weak industries ..."): an Industries button after Korea
// chips with its click, its workspace entry (industry-cycle.html) and an &indc cache-bust in chart.html's two script addresses. The newest
// layer: tests/fixtures/chart-industry-cycle/pairs.json, peeled before the compare change.
// 2026-12-12 unemployment worldwide (Khalid: "I want you to create an unemployment engine that tracks unemployment worldwide ..."): an
// Unemployment button after Industries with its click, its workspace entry (unemployment.html) and an &unemp cache-bust in chart.html's two
// script addresses. The newest layer: tests/fixtures/chart-unemployment/pairs.json, peeled before the industry cycle.
// 2026-12-12 manufacturing (Khalid: "manufacturing and capacity utilization and industrial output should have their own engine ..."): a
// Manufacturing button after Unemployment with its click, its workspace entry (manufacturing.html) and an &mfg cache-bust in chart.html's
// two script addresses. Peeled before the unemployment layer, after the trend reversal layer.
// 2026-12-13 trend reversal tools (TD Sequential, Change of character, Williams VIX Fix, a TREND REVERSAL group in the Indicators menu,
// &rvx in chart.html's engine address). The newest layer: tests/fixtures/chart-reversal-tools/pairs.json, peeled before the manufacturing layer.
// 2026-12-13 Bloomberg studies (TD Combo, TDST, TD REI, MAO, VHF, Choppiness, Std Deviation, a BLOOMBERG STUDIES menu group, &bbg).
// The newest layer: tests/fixtures/chart-bloomberg-studies/pairs.json, peeled before the trend reversal layer.
// 2026-12-13 full-height candles (Khalid: "the candles should occupy the whole chart"): the price scale stops keeping the bottom fifth
// for volume, the volume bars are made before the price series so they draw behind the candles, and &fh in chart.html's engine address.
// The newest layer: tests/fixtures/chart-full-height/pairs.json, peeled before the Bloomberg studies layer.
const fullHeightLayer=require('../fixtures/chart-full-height/pairs.json');
const reversalViewsLayer=require('../fixtures/chart-reversal-views/pairs.json');
const darkThemeLayer=require('../fixtures/chart-dark-theme/pairs.json');
// The newest layer: tests/fixtures/chart-signal-layers/pairs.json (engine signals on the chart), peeled before the RS rollover layer.
// The newest layer: tests/fixtures/chart-patterns-v3/pairs.json (clear chart patterns, outlines drawn), peeled before the signal layers.
// The newest layer: tests/fixtures/chart-fluo-candles/pairs.json (chart-pro's fluorescent candles and wicks), peeled before chart patterns.
// The newest layer: tests/fixtures/chart-turns/pairs.json (Top / Bottom / Trend reversal buttons and tested studies), peeled before fluorescent candles.
// The newest layer: tests/fixtures/chart-rs-line/pairs.json (RS Line, market top warning, id rsl), peeled before Top / Bottom / Reversal.
// The newest layer: tests/fixtures/chart-pro-tools/pairs.json (pro chart tools: frvp, regtrend, xrng, anrt), peeled before the short Top / Bottom / Reversal menus.
// The newest layer: tests/fixtures/chart-tf-favs/pairs.json (favourite time frames starred in the Interval menu; currency pairs), peeled before the pro chart tools.
// The newest layer: tests/fixtures/chart-pro-tools-2/pairs.json (range tools clicked past the last bar end there), peeled before the favourite time frames.
const proTools2Layer=require('../fixtures/chart-pro-tools-2/pairs.json');
const coinIntradayLayer=require('../fixtures/chart-coin-intraday/pairs.json');
// The newest layer: tests/fixtures/chart-no-navigator/pairs.json (navigator strip under the time axis removed), peeled before coin intraday.
const noNavigatorLayer=require('../fixtures/chart-no-navigator/pairs.json');
// The newest layer: tests/fixtures/chart-smooth-live/pairs.json (a live tick moves the last bars in place; New York dates kept per hour), peeled before the navigator removal.
const smoothLiveLayer=require('../fixtures/chart-smooth-live/pairs.json');
// The newest layer: tests/fixtures/chart-toolbars/pairs.json (tool bars at the bottom and left, a main/second chart menu, the search
// everything look: chart.html script tags only), peeled before the smooth live layer.
const chartToolbarsLayer=require('../fixtures/chart-toolbars/pairs.json');
// The newest layer: tests/fixtures/chart-fred-units/pairs.json (FRED Units + Modify frequency beside the ticker: fu_* change modes
// labelled, drawn as a line, axis not in % for levels/changes; chart.html loads jh-fred-units.js + jh-fred-ui.js), peeled before the tool bars.
const fredUnitsLayer=require('../fixtures/chart-fred-units/pairs.json');
// The newest layer: tests/fixtures/chart-top-band/pairs.json (the moving market band across the top of the chart: chart.html
// loads jh-chart-topband.js after jh-chart-tape.js), peeled first inside peelVolumeAxis.
// The newest layer: tests/fixtures/chart-main-tools/pairs.json (Khalid, Dec 17 01:23 UTC: every second-chart tool on the main chart;
// engine Dot / Smile sticker / Date and price range + jhGetTool, chart.html loads jh-chart-railkit.js, &rk=20261217), peeled first inside peelRsLabelsOff.
// The newest layer: tests/fixtures/chart-draw-pro/pairs.json (Khalid, Dec 17 18:02-18:04 UTC: drawing tools like TradingView, bright
// on the dark chart, easy to place, Bloomberg's missing tools; engine hooks jhDrawPaint/jhDrawOverlay/jhDrawHit/jhDrawCore, chart.html
// loads jh-chart-drawpro.js, &dpro=20261217), peeled first inside peelMainTools.
// The newest layer: tests/fixtures/chart-tab-live/pairs.json (Khalid, Dec 17 18:04 UTC: chart tabs show live price and day change;
// the tab refresh no longer stops when auto refresh is off, chart.html &tq=20261217), peeled first inside peelDrawPro (named peelTabLive: peelTabQuotes is the Nov 20 layer).
// Newest layer: tests/fixtures/chart-draw-undo/pairs.json (Dec 17: undo / redo cover drawing moves, drags and style edits;
// chart.html &dund=20261217, drawpro ?v=20261217b), peeled first inside peelTabLive.
// Newest layer: tests/fixtures/chart-range-years/pairs.json (Khalid, Dec 17 21:27 UTC: 10Y, 20Y, 30Y between 5Y and All;
// the status line under the chart hidden, bar count on the All button; chart.html &rgy=20261217), peeled first inside peelDrawUndo.
// Newest layer: tests/fixtures/chart-six-ind/pairs.json (Khalid, Dec 18 03:15 UTC: six indicators Run, Volatility, Choppiness,
// Spread, Price vs effort, Trend; OSC entries + pane branch + CORE SIX menu in the engine, jh-chart-six.js tag + &six key in chart.html).
// Newest layer: tests/fixtures/chart-beta-lead/pairs.json (Khalid, Dec 18 04:37 UTC: beta vs leaders indicator; OSC entry xbeta,
// k:"blead" pane branch and menu row in the engine, jh-chart-betalead.js tag + &blead key in chart.html).
// Newest layer: tests/fixtures/chart-yoy-turn/pairs.json (Khalid, Dec 18 21:46 UTC: YoY-style measures that forecast moves;
// OSC entry xyoy, k:"yoyf" pane branch and menu row in the engine, jh-chart-yoyturn.js tag + &yoyf key in chart.html).
// Newest layer: tests/fixtures/chart-quant/pairs.json (Khalid, Dec 19 02:23 UTC: "Test and add all 8" hedge fund tools; OSC
// entries + k:"quant" pane branch, kalm overlay and QUANT menu block in the engine, jh-chart-quant.js tag + &qnt key in chart.html).
const quantLayer=require('../fixtures/chart-quant/pairs.json');
const quant2Layer=require('../fixtures/chart-quant2/pairs.json');
const quant3Layer=require('../fixtures/chart-quant3/pairs.json');
// Newest layer: tests/fixtures/chart-quant4/pairs.json (Khalid, Dec 19 12:57 UTC: "Add more proven hedge funds and institutional
// investors tools that my system dont have"; OSC entries xcal xvts xskew xrai xval xliq + QUANT menu rows), peeled first inside peelQuant3.
const quant4Layer=require('../fixtures/chart-quant4/pairs.json');
// Newest layer: tests/fixtures/chart-quant5/pairs.json (Khalid, Dec 19 14:02 UTC: "Build all six"; OSC entry xscore, the combined
// score, + its QUANT menu row), peeled first inside peelQuant4.
const quant5Layer=require('../fixtures/chart-quant5/pairs.json');
// Newest layer: tests/fixtures/chart-pane-room/pairs.json (Khalid, Dec 19 14:37-14:40 UTC: "Trebd breaks cusum dont work",
// then CVaR, Hurst, GARCH, VolT, Mom; jhToggleIndicator makes room for a new window and scrolls it into view), peeled first inside peelQuant5.
const paneRoomLayer=require('../fixtures/chart-pane-room/pairs.json');
// Newest layer: tests/fixtures/chart-ccc/pairs.json (Khalid, Dec 19 14:37 UTC: "In the credit spread trebd instead of baa use
// below CCC"; the xcred QUANT menu row names the CCC & lower spread), peeled first inside peelPaneRoom.
const cccLayer=require('../fixtures/chart-ccc/pairs.json');
// Newest layer: tests/fixtures/chart-pane-focus/pairs.json (ops 11203: a window opened from an icon stays in view through the
// redraws of panes that read their own file), peeled first inside peelCcc.
const paneFocusLayer=require('../fixtures/chart-pane-focus/pairs.json');
// Newest layer: tests/fixtures/chart-momyoy/pairs.json (Khalid, Dec 19 15:25 UTC: 12-1 momentum's change on a year as its own
// icon; OSC entry xmomy + QUANT menu row), peeled first inside peelPaneFocus.
const momYoYLayer=require('../fixtures/chart-momyoy/pairs.json');
// Newest layer: tests/fixtures/chart-volyoy/pairs.json (Khalid, Dec 19 16:19 UTC: volume's change on a year as its own icon;
// OSC entry xvoly + QUANT menu row), peeled first inside peelEarnGrowth.
const volYoYLayer=require('../fixtures/chart-volyoy/pairs.json');
// Newest layer: tests/fixtures/chart-regime/pairs.json (Khalid, Dec 19 17:48 UTC: "consolidate all my engines ... one single
// decision for ex: risk on , risk off, inflation, deflation etc"; OSC entry xrgm + QUANT menu row), peeled first inside peelVolYoY.
const regimeLayer=require('../fixtures/chart-regime/pairs.json');
// Newest layer: tests/fixtures/chart-spry/pairs.json (Khalid, Dec 20 14:21 UTC: price spread with a % change from a year ago view as
// its own Quant icon; OSC entry xspry + QUANT menu row), peeled first inside peelRegimeVerdict.
const spreadYoYLayer=require('../fixtures/chart-spry/pairs.json');
// Newest layer: tests/fixtures/chart-rsl-wait/pairs.json (Dec 21: the RS Line pane gives each market read 20 s and tries again
// instead of waiting for good), peeled first inside peelSpreadYoY.
const rslWaitLayer=require('../fixtures/chart-rsl-wait/pairs.json');
// Newest layer: tests/fixtures/chart-trend-box/pairs.json (Khalid, Dec 22 03:22 UTC: Trend's range boxes, stretches and history strip on
// the price chart's pattern layer), peeled first inside peelRslWait.
const trendBoxLayer=require('../fixtures/chart-trend-box/pairs.json');
// Newest layer: tests/fixtures/chart-keeps/pairs.json (Khalid, Dec 22 04:44 UTC "Also check my entire system for bugs": what is pressed on the
// chart stays, TSI draws, short axis tags), peeled first inside peelTrendBox.
// Newest layer: tests/fixtures/chart-breadth/pairs.json (Khalid, Dec 28 14:18 UTC: S&P 500 breadth panes since 1998, k brd), peeled first inside peelInvert.
const breadthLayer=require('../fixtures/chart-breadth/pairs.json');
// Newest layer: tests/fixtures/chart-khalid-ind/pairs.json (Khalid, Dec 28 15:38 UTC: indicators from his brain notes, k khal), peeled first inside peelBreadth.
// Newest layer: tests/fixtures/chart-spx-box/pairs.json (Khalid, Dec 30 15:23 UTC: the S&P 500 drop box, k spxb), peeled first inside peelYtdAll.
// Newest layer: tests/fixtures/chart-labels/pairs.json (Khalid, Jan 1 2027 17:21 UTC: names never cover the newest bars; chart.html), peeled first inside peelSpxBox.
const labelsLayer=require('../fixtures/chart-labels/pairs.json');
function peelLabels(raw,file){
 const row=labelsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' labels edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
// Newest layer of the engine: tests/fixtures/chart-turnx/pairs.json (Khalid, Jan 2 2027: percent-change and trend reversal tools), peeled first inside peelClipScale.
const turnxLayer=require('../fixtures/chart-turnx/pairs.json');
function peelTurnX(raw,file){
 const row=turnxLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' turnx edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
// Engine layer: tests/fixtures/chart-clip-scale/pairs.json (Khalid, Jan 1 2027: "Why doesn't coppock work on btc and eth"), peeled first inside peelIndReview.
const clipScaleLayer=require('../fixtures/chart-clip-scale/pairs.json');
function peelClipScale(raw,file){
 raw=peelTurnX(raw,file);
 const row=clipScaleLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' clip scale edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
// Engine layer: tests/fixtures/chart-ind-review/pairs.json (Khalid, Jan 1 2027 17:00 UTC: every indicator reviewed), peeled first inside peelSpxBox.
const indReviewLayer=require('../fixtures/chart-ind-review/pairs.json');
function peelIndReview(raw,file){
 raw=peelClipScale(raw,file);
 const row=indReviewLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' indicator review edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const spxBoxLayer=require('../fixtures/chart-spx-box/pairs.json');
function peelSpxBox(raw,file){
 raw=peelLabels(raw,file);
 raw=peelIndReview(raw,file);
 const row=spxBoxLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' S&P 500 box edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const ytdAllLayer=require('../fixtures/chart-ytd-all/pairs.json');
function peelYtdAll(raw,file){
 raw=peelSpxBox(raw,file);
 const row=ytdAllLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' ytd every year edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const khalidIndLayer=require('../fixtures/chart-khalid-ind/pairs.json');
function peelKhalidInd(raw,file){
 raw=peelYtdAll(raw,file);
 const row=khalidIndLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' khalid indicators edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelBreadth(raw,file){
 raw=peelKhalidInd(raw,file);
 const row=breadthLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' breadth panes edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const invertLayer=require('../fixtures/chart-invert/pairs.json');
function peelInvert(raw,file){
 raw=peelBreadth(raw,file);
 const row=invertLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' invert edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const zlinesLayer=require('../fixtures/chart-zlines/pairs.json');
function peelZLines(raw,file){
 raw=peelInvert(raw,file);
 const row=zlinesLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' Z lines edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const revxLayer=require('../fixtures/chart-revx/pairs.json');
function peelRevx(raw,file){
 raw=peelZLines(raw,file);
 const row=revxLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' trend reversal tools edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const keepsLayer=require('../fixtures/chart-keeps/pairs.json');
function peelKeeps(raw,file){
 raw=peelRevx(raw,file);
 const row=keepsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' keeps layer edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelTrendBox(raw,file){
 raw=peelKeeps(raw,file);
 const row=trendBoxLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' Trend box layer edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelRslWait(raw,file){
 raw=peelTrendBox(raw,file);
 const row=rslWaitLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' RS Line wait edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelSpreadYoY(raw,file){
 raw=peelRslWait(raw,file);
 const row=spreadYoYLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' price spread pane edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelRegimeVerdict(raw,file){
 raw=peelSpreadYoY(raw,file);
 const row=regimeLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' regime verdict pane edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelVolYoY(raw,file){
 raw=peelRegimeVerdict(raw,file);
 const row=volYoYLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' volume change on a year edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
// Newest layer: tests/fixtures/chart-earngrowth/pairs.json (Khalid, Dec 19 15:37 UTC: "Add an icon under go that tracks different
// companies sp500 earnings growth or flat or dump", then "Also add Dxy as indicator"; OSC entries xeps + xdxy and their QUANT menu
// rows), peeled first inside peelMomYoY.
const earnGrowthLayer=require('../fixtures/chart-earngrowth/pairs.json');
function peelEarnGrowth(raw,file){
 raw=peelVolYoY(raw,file);
 const row=earnGrowthLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' earnings growth panes edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelMomYoY(raw,file){
 raw=peelEarnGrowth(raw,file);
 const row=momYoYLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' momentum change on a year edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelPaneFocus(raw,file){
 raw=peelMomYoY(raw,file);
 const row=paneFocusLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' pane focus edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelCcc(raw,file){
 raw=peelPaneFocus(raw,file);
 const row=cccLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' CCC credit row edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelPaneRoom(raw,file){
 raw=peelCcc(raw,file);
 const row=paneRoomLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' pane room edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelQuant5(raw,file){
 raw=peelPaneRoom(raw,file);
 const row=quant5Layer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' combined score pane edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelQuant4(raw,file){
 raw=peelQuant5(raw,file);
 const row=quant4Layer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' quant timing tools edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelQuant3(raw,file){
 raw=peelQuant4(raw,file);
 const row=quant3Layer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' picking models pane edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelQuant2(raw,file){
 raw=peelQuant3(raw,file);
 const row=quant2Layer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' quant tools second batch edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelQuant(raw,file){
 raw=peelQuant2(raw,file);
 const row=quantLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' quant tools edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const yoyTurnLayer=require('../fixtures/chart-yoy-turn/pairs.json');
function peelYoYTurn(raw,file){
 raw=peelQuant(raw,file);
 const row=yoyTurnLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' YoY turn forecast edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const betaLeadLayer=require('../fixtures/chart-beta-lead/pairs.json');
function peelBetaLead(raw,file){
 raw=peelYoYTurn(raw,file);
 const row=betaLeadLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' beta vs leaders edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const sixIndLayer=require('../fixtures/chart-six-ind/pairs.json');
function peelSixInd(raw,file){
 raw=peelBetaLead(raw,file);
 const row=sixIndLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' six indicators edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const rangeYearsLayer=require('../fixtures/chart-range-years/pairs.json');
function peelRangeYears(raw,file){
 raw=peelSixInd(raw,file);
 const row=rangeYearsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' range years edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const drawUndoLayer=require('../fixtures/chart-draw-undo/pairs.json');
function peelDrawUndo(raw,file){
 raw=peelRangeYears(raw,file);
 const row=drawUndoLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' drawing undo edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const tabLiveLayer=require('../fixtures/chart-tab-live/pairs.json');
function peelTabLive(raw,file){
 raw=peelDrawUndo(raw,file);
 const row=tabLiveLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' tab quotes edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const drawProLayer=require('../fixtures/chart-draw-pro/pairs.json');
function peelDrawPro(raw,file){
 raw=peelTabLive(raw,file);
 const row=drawProLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' drawing tools edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const mainToolsLayer=require('../fixtures/chart-main-tools/pairs.json');
function peelMainTools(raw,file){
 raw=peelDrawPro(raw,file);
 const row=mainToolsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' main chart tools edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
// Next layer down: tests/fixtures/chart-rs-labels-off/pairs.json (Khalid, Dec 16 21:18 UTC: no "RS Line top" / "RS rolling" words
// on the RS Line indicator; marks and readout keep their colours; chart.html &rsl=20261216b), peeled first inside peelTopBand.
const rsLabelsOffLayer=require('../fixtures/chart-rs-labels-off/pairs.json');
function peelRsLabelsOff(raw,file){
 raw=peelMainTools(raw,file);
 const row=rsLabelsOffLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' RS Line words edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const topBandLayer=require('../fixtures/chart-top-band/pairs.json');
function peelTopBand(raw,file){
 raw=peelRsLabelsOff(raw,file);
 const row=topBandLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' top band edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
// The layer under it: tests/fixtures/chart-volume-axis/pairs.json (values of a million or more on the price axis read 158.81M, so
// volume labels stop widening the axis and the price labels sit flush right; chart.html &vax), peeled before FRED units.
const volumeAxisLayer=require('../fixtures/chart-volume-axis/pairs.json');
function peelVolumeAxis(raw,file){
 raw=peelTopBand(raw,file);
 const row=volumeAxisLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' volume axis edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelFredUnits(raw,file){
 raw=peelVolumeAxis(raw,file);
 const row=fredUnitsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' FRED units edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelChartToolbars(raw,file){
 raw=peelFredUnits(raw,file);
 const row=chartToolbarsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' chart tool bars edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelSmoothLive(raw,file){
 raw=peelChartToolbars(raw,file);
 const row=smoothLiveLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' smooth live edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelNoNavigator(raw,file){
 raw=peelSmoothLive(raw,file);
 const row=noNavigatorLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' navigator removal edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelCoinIntraday(raw,file){
 raw=peelNoNavigator(raw,file);
 const row=coinIntradayLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' coin intraday edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelProTools2(raw,file){
 raw=peelCoinIntraday(raw,file);
 const row=proTools2Layer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' pro tools second pass edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const tfFavsLayer=require('../fixtures/chart-tf-favs/pairs.json');
function peelTfFavs(raw,file){
 raw=peelProTools2(raw,file);
 const row=tfFavsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' favourite time frames edit');raw=raw.replace(from,()=>to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const proToolsLayer=require('../fixtures/chart-pro-tools/pairs.json');
function peelProTools(raw,file){
 raw=peelTfFavs(raw,file);
 const row=proToolsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' pro tools edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
// tests/fixtures/chart-turns-menu/pairs.json (Top / Bottom / Reversal menus kept short), peeled before RS Line.
const turnsMenuLayer=require('../fixtures/chart-turns-menu/pairs.json');
function peelTurnsMenu(raw,file){
 raw=peelProTools(raw,file);
 const row=turnsMenuLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' turns menu edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const rsLineLayer=require('../fixtures/chart-rs-line/pairs.json');
function peelRsLine(raw,file){
 raw=peelTurnsMenu(raw,file);
 const row=rsLineLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' RS Line edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const turnsLayer=require('../fixtures/chart-turns/pairs.json');
function peelTurns(raw,file){
 raw=peelRsLine(raw,file);
 const row=turnsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' top / bottom / reversal edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const fluoCandlesLayer=require('../fixtures/chart-fluo-candles/pairs.json');
function peelFluoCandles(raw,file){
 raw=peelTurns(raw,file);
 const row=fluoCandlesLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' fluorescent candles edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const chartPatternsLayer=require('../fixtures/chart-patterns-v3/pairs.json');
function peelChartPatterns(raw,file){
 raw=peelFluoCandles(raw,file);
 const row=chartPatternsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' chart patterns edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const signalLayersLayer=require('../fixtures/chart-signal-layers/pairs.json');
function peelSignalLayers(raw,file){
 raw=peelChartPatterns(raw,file);
 const row=signalLayersLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' signal layers edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const rsRolloverLayer=require('../fixtures/chart-rs-rollover/pairs.json');
function peelRsRollover(raw,file){
 raw=peelSignalLayers(raw,file);
 const row=rsRolloverLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' rs rollover edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const crosshairSyncLayer=require('../fixtures/chart-crosshair-sync/pairs.json');
function peelCrosshairSync(raw,file){
 raw=peelRsRollover(raw,file);
 const row=crosshairSyncLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' crosshair sync edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const panelsLayer=require('../fixtures/chart-panels/pairs.json');
function peelPanels(raw,file){
 raw=peelCrosshairSync(raw,file);
 const row=panelsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' panels edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const formulaLayer=require('../fixtures/chart-formula/pairs.json');
function peelFormula(raw,file){
 raw=peelPanels(raw,file);
 const row=formulaLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' formula edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelDarkTheme(raw,file){
 raw=peelFormula(raw,file);
 const row=darkThemeLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' dark theme edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelReversalViews(raw,file){
 raw=peelDarkTheme(raw,file);
 const row=reversalViewsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' reversal views edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelFullHeight(raw,file){
 raw=peelReversalViews(raw,file);
 const row=fullHeightLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' full height edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const bloombergStudiesLayer=require('../fixtures/chart-bloomberg-studies/pairs.json');
function peelBloombergStudies(raw,file){
 raw=peelFullHeight(raw,file);
 const row=bloombergStudiesLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' Bloomberg studies edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const reversalToolsLayer=require('../fixtures/chart-reversal-tools/pairs.json');
function peelReversalTools(raw,file){
 raw=peelBloombergStudies(raw,file);
 const row=reversalToolsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' reversal tools edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const manufacturingLayer=require('../fixtures/chart-manufacturing/pairs.json');
function peelManufacturing(raw,file){
 raw=peelReversalTools(raw,file);
 const row=manufacturingLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' manufacturing edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const unemploymentLayer=require('../fixtures/chart-unemployment/pairs.json');
function peelUnemployment(raw,file){
 raw=peelManufacturing(raw,file);
 const row=unemploymentLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' unemployment edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const industryCycleLayer=require('../fixtures/chart-industry-cycle/pairs.json');
function peelIndustryCycle(raw,file){
 raw=peelUnemployment(raw,file);
 const row=industryCycleLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' industry cycle edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const compareChange=require('../fixtures/chart-compare-change/pairs.json');
function peelCompareChange(raw,file){
 raw=peelIndustryCycle(raw,file);
 const row=compareChange[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' compare change edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelKorea(raw,file){
 raw=peelCompareChange(raw,file);
 const row=koreaLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' korea edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const wstsLayer=require('../fixtures/chart-wsts/pairs.json');
function peelWsts(raw,file){
 raw=peelKorea(raw,file);
 const row=wstsLayer[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' wsts edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const smartMoney=require('../fixtures/chart-smart-money/pairs.json');
function peelSmartMoney(raw,file){
 raw=peelWsts(raw,file);
 const row=smartMoney[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' smart money edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
const deskRound2=require('../fixtures/chart-desktop-round2/pairs.json');
function peelDesk(raw,file){
 raw=peelSmartMoney(raw,file);
 const row=deskRound2[file];
 if(!row||hash(raw)!==row.after)return raw;
 for(const [from,to] of row.pairs){assert.equal(raw.split(from).length,2,file+' desktop round 2 edit');raw=raw.replace(from,to);}
 assert.equal(hash(raw),row.before,file);
 return raw;
}
function peelDeskEngine(raw,file){return file==='jh-chart-engine.js'?peelDesk(raw,file):raw;}
function peelDeskHtml(raw,file){return file==='chart.html'?peelDesk(raw,file):raw;}
function peelBankTabsEngine(raw,file){
 raw=peelDeskEngine(raw,file);
 const AFTER="e1dbfb39b52e95c9fce37ff9121093a305920a26d6632bbe204daab5b4a7c2e9";
 const BEFORE="261ed998e2e9589e0a01d22f97a2974161bd0f7d4f27d8cbd348614ea4cfd09c";
 const LINES=["      \"<button class='wsico wsdesk' id=btn-brw title='Borrow cost · what a short costs today: an indicative borrow fee and the shares on offer for about 19,000 US tickers, the dearest names and the fees on the move'><span class=g>Brw</span><span class=l>Borrow cost</span></button>\"+\n",
  "    var bbrw=document.getElementById(\"btn-brw\"); if(bbrw) bbrw.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"borrow\"); };\n",
  "      \"<button class='wsico wsdesk' id=btn-twn title='Taiwan monthly sales · every Taiwan-listed company, month by month: the chip and server hardware chain, weeks before US earnings'><span class=g>TW</span><span class=l>Taiwan sales</span></button>\"+\n",
  "    var btwn=document.getElementById(\"btn-twn\"); if(btwn) btwn.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"taiwansales\"); };\n"];
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 for(const line of LINES){assert.equal(raw.split(line).length,2,'jh-chart-engine.js bank tabs line');raw=raw.replace(line,'');}
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelBankTabsRail(raw,file){
 raw=peelSmartMoney(raw,file);
 const AFTER="9ea9944ceedf8e48419eeed003758fdbc40feed459149c4cbcd9e74bf9018d8b";
 const BEFORE="b592ba9a92d47efa8b7fe980e73d04c098b3217fa98444898e1175878a52f811";
 const LINES=["      borrow: [\"Borrow cost · an indicative borrow fee and the shares on offer, the dearest names and the fees on the move\", \"/borrow-cost.html\"],\n",
  "      taiwansales: [\"Taiwan monthly sales · the chip and server hardware chain, month by month\", \"/taiwan-revenue.html\"],\n"];
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 for(const line of LINES){assert.equal(raw.split(line).length,2,'jh-chart-tvrail.js bank tabs entry');raw=raw.replace(line,'');}
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelBankTabsHtml(raw,file){
 raw=peelDeskHtml(raw,file);
 const AFTER="1470494ff6410a4fe93c82b0c3cb5609c082ead0006d7731be71c166368ebb8d";
 const BEFORE="aa80b878840313229187ab6c99c7ba17f3b443a90e63eabd9b204e8af0e1c2b2";
 const PAIRS=[["&im=20261130&ftd=20261203&bnk=20261207&marks=20261119", "&im=20261130&ftd=20261203&marks=20261119"], ["&im=20261130&ftd=20261203&bnk=20261207&us10y=20261021c", "&im=20261130&ftd=20261203&us10y=20261021c"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html bank tabs cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-12-03: the Fails to deliver button (Khalid: "the fails to deliver should have its own engine and its own tab easily accessible on
// chart.html"): one button + click right before Institutional money on the chart's bar (ICE BofA | Fails to deliver | Institutional money |
// 13F | Leaders - 13F and Leaders stay neighbours), its workspace entry before that desk's (fails-to-deliver.html), and one cache-bust
// beside Institutional money's in each of chart.html's two script addresses. The newest layer: the Institutional money peel takes it off first.
function peelFtdEngine(raw,file){
 raw=peelBankTabsEngine(raw,file);
 const AFTER="261ed998e2e9589e0a01d22f97a2974161bd0f7d4f27d8cbd348614ea4cfd09c";
 const BEFORE="55a4c2d07a88570f056ec0d9e28de33909a3da01ca017ff95e19d866b650f7f1";
 const BTN="      \"<button class='wsico wsdesk' id=btn-ftd title='Fails to deliver · shares that failed to be delivered, for every security and settlement date, from the SEC file; opens on the chart symbol'><span class=g>FTD</span><span class=l>Fails to deliver</span></button>\"+\n";
 const CLICK="    var bftd=document.getElementById(\"btn-ftd\"); if(bftd) bftd.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"ftd\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js fails to deliver button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js fails to deliver click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelFtdRail(raw,file){
 raw=peelBankTabsRail(raw,file);
 const AFTER="b592ba9a92d47efa8b7fe980e73d04c098b3217fa98444898e1175878a52f811";
 const BEFORE="01629644db6f450c71bd32ba8a0f84dd4e7389d1362778cb31af3fa38bff8490";
 const LINE="      ftd: [\"Fails to deliver · the SEC balance of failed deliveries, every security and settlement date\", \"/fails-to-deliver.html\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js fails to deliver entry');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelFtdHtml(raw,file){
 raw=peelBankTabsHtml(raw,file);
 const AFTER="aa80b878840313229187ab6c99c7ba17f3b443a90e63eabd9b204e8af0e1c2b2";
 const BEFORE="c4e766e69396c943e49f04807f61ddc935dbda5644adfdfcc77fe4f1e9ab665c";
 const PAIRS=[["&wd=20261129&im=20261130&ftd=20261203&marks=20261119", "&wd=20261129&im=20261130&marks=20261119"], ["&wd=20261129&im=20261130&ftd=20261203&us10y=20261021c", "&wd=20261129&im=20261130&us10y=20261021c"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html fails to deliver cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
function peelInstMoneyEngine(raw,file){
 raw=peelFtdEngine(raw,file);
 const AFTER="55a4c2d07a88570f056ec0d9e28de33909a3da01ca017ff95e19d866b650f7f1";
 const BEFORE="810bf9a535add1a4009c0ff5d1014bc9462420fef88aceab852be57befecf3f7";
 const BTN="      \"<button class='wsico wsdesk' id=btn-instm title='Institutional money · every 13F manager, every fund’s flows and holdings, and the funds that hold each stock'><span class=g>I$</span><span class=l>Institutional money</span></button>\"+\n";
 const CLICK="    var binstm=document.getElementById(\"btn-instm\"); if(binstm) binstm.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"instmoney\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js institutional money button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js institutional money click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelInstMoneyRail(raw,file){
 raw=peelFtdRail(raw,file);
 const AFTER="01629644db6f450c71bd32ba8a0f84dd4e7389d1362778cb31af3fa38bff8490";
 const BEFORE="58925a8ea188dac7b16a7796fd3650caf29b14a65f56194540fef2f01bc23496";
 const LINE="      instmoney: [\"Institutional money · every 13F manager, ETF flows and holdings\", \"/institutional-money.html\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js institutional money entry');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelInstMoneyHtml(raw,file){
 raw=peelFtdHtml(raw,file);
 const AFTER="c4e766e69396c943e49f04807f61ddc935dbda5644adfdfcc77fe4f1e9ab665c";
 const BEFORE="6465eb86ac9a878ca1d73a8be79d70fc961c1c452d24f1f8bb0c392f17bb438f";
 const PAIRS=[["&wd=20261129&im=20261130&marks=20261119", "&wd=20261129&marks=20261119"], ["&wd=20261129&im=20261130&us10y=20261021c", "&wd=20261129&us10y=20261021c"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html institutional money cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-29, evening: ten buttons for the desks that carry the world map (Khalid, after the map went on them: "now add an icon for
// every single of these engines on chart.html"): Global cycle, Global recession, Capital inflows, Port cargo, Physical trade, Data,
// Geo risk, BIS cross-border, Eurodollar, Global macro - ten buttons + clicks right after Global markets, their ten workspace entries
// after its entry, and one cache-bust beside Global markets' in each of chart.html's two script addresses. Money flow and Dollar had
// their buttons already and are as they were. Peeled before every older peel: the Global markets peel takes this layer off first.
function peelWorldDesksEngine(raw,file){
 raw=peelInstMoneyEngine(raw,file);
 const AFTER="810bf9a535add1a4009c0ff5d1014bc9462420fef88aceab852be57befecf3f7";
 const BEFORE="50aa8bda39cd06d185e86f7c15505ff9526f189ac417ece504374fc636119db7";
 const BTNS="      \"<button class='wsico wsdesk' id=btn-gcyc title='Global business cycle · where each economy stands in its cycle, on a world map'><span class=g>Cyc</span><span class=l>Global cycle</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-grec title='Global recession · the recession research desk, country by country on a world map'><span class=g>Rec</span><span class=l>Global recession</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-tic title='Capital inflows · foreign buying and selling of US securities by country, from the Treasury (TIC), on a world map'><span class=g>TIC</span><span class=l>Capital inflows</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-port title='Port cargo · cargo by country and every port as a dot, on a world map'><span class=g>⚓</span><span class=l>Port cargo</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-ptrd title='Physical trade · the chokepoints (Suez, Panama, Hormuz) and vessel calls, on a world map'><span class=g>🚢</span><span class=l>Physical trade</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-data title='Data · any World Bank or IMF indicator on a world map, over the catalog of every provider'><span class=g>WB</span><span class=l>Data</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-geo title='Geopolitical risk · the news research desk: headlines naming each country, on a world map'><span class=g>Geo</span><span class=l>Geo risk</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-bis title='BIS cross-border · international banks’ claims on each country, on a world map'><span class=g>BIS</span><span class=l>Cross-border</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-euro title='Eurodollar · offshore dollar funding research, with banks’ cross-border claims on a world map'><span class=g>€$</span><span class=l>Eurodollar</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-gmac title='Global macro · each country’s composite, regime, unemployment, PMI and industrial production, on a world map'><span class=g>Mac</span><span class=l>Global macro</span></button>\"+\n";
 const CLICKS="    var bgcyc=document.getElementById(\"btn-gcyc\"); if(bgcyc) bgcyc.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"gcycle\"); };\n    var bgrec=document.getElementById(\"btn-grec\"); if(bgrec) bgrec.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"grecession\"); };\n    var btic=document.getElementById(\"btn-tic\"); if(btic) btic.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"capinflows\"); };\n    var bport=document.getElementById(\"btn-port\"); if(bport) bport.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"portcargo\"); };\n    var bptrd=document.getElementById(\"btn-ptrd\"); if(bptrd) bptrd.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"physicaltrade\"); };\n    var bdata=document.getElementById(\"btn-data\"); if(bdata) bdata.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"worlddata\"); };\n    var bgeo=document.getElementById(\"btn-geo\"); if(bgeo) bgeo.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"georisk\"); };\n    var bbis=document.getElementById(\"btn-bis\"); if(bbis) bbis.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"bisxb\"); };\n    var beuro=document.getElementById(\"btn-euro\"); if(beuro) beuro.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"eurodollar\"); };\n    var bgmac=document.getElementById(\"btn-gmac\"); if(bgmac) bgmac.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"globalmacro\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTNS).length,2,'jh-chart-engine.js world desk buttons');
 assert.equal(raw.split(CLICKS).length,2,'jh-chart-engine.js world desk clicks');
 raw=raw.replace(BTNS,'').replace(CLICKS,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelWorldDesksRail(raw,file){
 raw=peelInstMoneyRail(raw,file);
 const AFTER="58925a8ea188dac7b16a7796fd3650caf29b14a65f56194540fef2f01bc23496";
 const BEFORE="f0ee7dc9c6a3d63576e51ebf1cbb389a5058969492529dab0dba3f2a997bbba8";
 const LINES="      gcycle: [\"Global business cycle · where each economy stands in its cycle, on a world map\", \"/global-cycle.html\"],\n      grecession: [\"Global recession · the recession research desk, country by country\", \"/global-recession.html\"],\n      capinflows: [\"Capital inflows · foreign buying and selling of US securities by country (TIC)\", \"/capital-inflows.html\"],\n      portcargo: [\"Port cargo · cargo by country, every port and chokepoint\", \"/port-cargo.html\"],\n      physicaltrade: [\"Physical trade · chokepoints, vessel calls and the evidence behind them\", \"/physical-trade.html\"],\n      worlddata: [\"Data · World Bank and IMF indicators on a world map, every provider\", \"/data.html\"],\n      georisk: [\"Geopolitical risk · the news research desk, headlines by country\", \"/geo-risk.html\"],\n      bisxb: [\"BIS cross-border · international banks’ claims on each country\", \"/bis-crossborder.html\"],\n      eurodollar: [\"Eurodollar · offshore dollar funding research\", \"/eurodollar.html\"],\n      globalmacro: [\"Global macro · composite, regime, unemployment, PMI and industrial production by country\", \"/global-macro.html\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINES).length,2,'jh-chart-tvrail.js world desk entries');
 raw=raw.replace(LINES,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelWorldDesksHtml(raw,file){
 raw=peelInstMoneyHtml(raw,file);
 const AFTER="6465eb86ac9a878ca1d73a8be79d70fc961c1c452d24f1f8bb0c392f17bb438f";
 const BEFORE="6a77456073fd3855a768b2228d434bd4484106d1217c5cd5401ed9fe1635f722";
 const PAIRS=[["&eva=20261128&cot=20261128b&gm=20261129&wd=20261129&marks=20261119", "&eva=20261128&cot=20261128b&gm=20261129&marks=20261119"], ["&eva=20261128&cot=20261128b&gm=20261129&wd=20261129&us10y=20261021c", "&eva=20261128&cot=20261128b&gm=20261129&us10y=20261021c"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html world desks cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-29: the Global markets button (Khalid, 2026-11-28: "build an engine that track different global stock market performances and their
// bonds ... a global map visual ... call it global markets"): one button + click right after COT on the chart's bar, its workspace entry
// (global-markets.html), and one cache-bust beside COT's in each of chart.html's two script addresses. Peeled before every older peel.
function peelGlobalMarketsEngine(raw,file){
 raw=peelWorldDesksEngine(raw,file);
 const AFTER="50aa8bda39cd06d185e86f7c15505ff9526f189ac417ece504374fc636119db7";
 const BEFORE="8244790a9f1d08634e6ff2793899fa0d22b9cf0bf20910dfde8e6dcec7ae07a2";
 const BTN="      \"<button class='wsico wsdesk' id=btn-gm title='Global markets · every stock market with its bonds, sovereign CDS and CISS on a world map; what is booming, what is dumping and why'><span class=g>🌍</span><span class=l>Global markets</span></button>\"+\n";
 const CLICK="    var bgm=document.getElementById(\"btn-gm\"); if(bgm) bgm.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"globalmkts\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js Global markets button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js Global markets click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelGlobalMarketsRail(raw,file){
 raw=peelWorldDesksRail(raw,file);
 const AFTER="f0ee7dc9c6a3d63576e51ebf1cbb389a5058969492529dab0dba3f2a997bbba8";
 const BEFORE="7fed577d9a5c552a3f80b21296a820d43dbdac3aad0e5b09de3768e980de3959";
 const LINE="      globalmkts: [\"Global markets · stocks, bonds, sovereign CDS and CISS by country\", \"/global-markets.html\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js Global markets meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelGlobalMarketsHtml(raw,file){
 raw=peelWorldDesksHtml(raw,file);
 const AFTER="6a77456073fd3855a768b2228d434bd4484106d1217c5cd5401ed9fe1635f722";
 const BEFORE="0ac4431f41e4c989cf5a1781f1fd00d80ed9221e700007a4ec0a09536f951bba";
 const PAIRS=[["&eva=20261128&cot=20261128b&gm=20261129&marks=20261119", "&eva=20261128&cot=20261128b&marks=20261119"], ["&eva=20261128&cot=20261128b&gm=20261129&us10y=20261021c", "&eva=20261128&cot=20261128b&us10y=20261021c"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html Global markets cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-28, later the same day: the button's name (Khalid: "do you have an icon in chart.html for cot? if not add it and name it COT").
// It was there, labelled "COT extremes"; the label and the first word of its tooltip become COT - same button, same place, same click -
// and its cache-bust on chart.html's two script addresses moves on so the bar is re-fetched. Peeled before every older peel: the COT
// button peel takes this layer off first.
function peelCotNameEngine(raw,file){
 raw=peelGlobalMarketsEngine(raw,file);
 const AFTER="8244790a9f1d08634e6ff2793899fa0d22b9cf0bf20910dfde8e6dcec7ae07a2";
 const BEFORE="924e652a8c1e7c112b58b823f7c6a9a24b4f1ad110f27bf1f99f04611310fdb0";
 const NOW="id=btn-cot title='COT \u00b7 Commitments of Traders: who is positioned how in every futures market, against their own history'><span class=g>COT</span><span class=l>COT</span></button>";
 const WAS="id=btn-cot title='COT extremes \u00b7 who is positioned how in every futures market, against their own history'><span class=g>COT</span><span class=l>COT extremes</span></button>";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(NOW).length,2,'jh-chart-engine.js COT button name');
 raw=raw.replace(NOW,WAS);
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelCotNameHtml(raw,file){
 raw=peelGlobalMarketsHtml(raw,file);
 const AFTER="0ac4431f41e4c989cf5a1781f1fd00d80ed9221e700007a4ec0a09536f951bba";
 const BEFORE="fcec528ec50b475cb8038e1c1758255db8b2e1f04122d581b8495f8e1bf428e8";
 const PAIRS=[["&eva=20261128&cot=20261128b&marks=20261119", "&eva=20261128&cot=20261128&marks=20261119"], ["&eva=20261128&cot=20261128b&us10y=20261021c", "&eva=20261128&cot=20261128&us10y=20261021c"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html COT name cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-28: the COT extremes button (Khalid, of the chart reaching the COT desk only through its workspace list: "do you best judgement"):
// one button + click right after Risk Map on the chart's bar - the workspace entry `cot` was already there and is untouched - and one
// cache-bust beside EVA's in each of chart.html's two script addresses. Peeled before every older peel: each EVA peel takes this
// layer off first, so every place that already peels down from EVA or Held by funds keeps working unchanged.
function peelCotButtonEngine(raw,file){
 raw=peelCotNameEngine(raw,file);
 const AFTER="924e652a8c1e7c112b58b823f7c6a9a24b4f1ad110f27bf1f99f04611310fdb0";
 const BEFORE="d4637315294a8eee36401cd06b07b0927f824847e1a58c927bb49246accb08b5";
 const BTN="      \"<button class='wsico wsdesk' id=btn-cot title='COT extremes · who is positioned how in every futures market, against their own history'><span class=g>COT</span><span class=l>COT extremes</span></button>\"+\n";
 const CLICK="    var bcot=document.getElementById(\"btn-cot\"); if(bcot) bcot.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"cot\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js COT extremes button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js COT extremes click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelCotButtonHtml(raw,file){
 raw=peelCotNameHtml(raw,file);
 const AFTER="fcec528ec50b475cb8038e1c1758255db8b2e1f04122d581b8495f8e1bf428e8";
 const BEFORE="777715e187b253e9df556f4296d9513827f817626a844cc374a94cba6c8a454c";
 const PAIRS=[["&hbf=20261127&eva=20261128&cot=20261128&marks=20261119", "&hbf=20261127&eva=20261128&marks=20261119"], ["&hbf=20261127&eva=20261128&cot=20261128&us10y=20261021c", "&hbf=20261127&eva=20261128&us10y=20261021c"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html COT cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-28: the EVA and Cost of capital buttons (Khalid: "yes add an eva button on the chart"): two buttons + clicks right after
// Value on the chart's bar, their two workspace entries (eva.html and cost-of-capital.html), and one cache-bust beside Held by funds' in each of
// chart.html's two script addresses (older gates need &ldr to stay last). Peeled before every older peel: each Held by funds peel takes this layer off first, so every
// place that already peels down from Held by funds keeps working unchanged.
function peelEvaButtonsEngine(raw,file){
 raw=peelCotButtonEngine(raw,file);
 const AFTER="d4637315294a8eee36401cd06b07b0927f824847e1a58c927bb49246accb08b5";
 const BEFORE="cf9f5e3f7729da15bf61f29a7a9a0cb42f4c64470cfbde46cc900251362367d1";
 const BTN="      \"<button class='wsico wsdesk' id=btn-eva title='EVA · which companies earn more than their capital costs them'><span class=g>Ev</span><span class=l>EVA</span></button>\"+\n      \"<button class='wsico wsdesk' id=btn-coc title='Cost of capital · the equity risk premium, country premiums, and cost of capital by industry'><span class=g>CoC</span><span class=l>Cost of capital</span></button>\"+\n";
 const CLICK="    var beva=document.getElementById(\"btn-eva\"); if(beva) beva.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"eva\"); };\n    var bcoc=document.getElementById(\"btn-coc\"); if(bcoc) bcoc.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"costofcapital\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js EVA and Cost of capital buttons');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js EVA and Cost of capital clicks');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelEvaButtonsRail(raw,file){
 raw=peelGlobalMarketsRail(raw,file);
 const AFTER="7fed577d9a5c552a3f80b21296a820d43dbdac3aad0e5b09de3768e980de3959";
 const BEFORE="b53f905a672e1d53690d010220cfa44440b1deb773598e34c7aa37acaaa73dab";
 const LINE="      eva: [\"EVA · which companies earn more than their capital costs them\", \"/eva.html\"],\n      costofcapital: [\"Cost of capital · equity risk premium, country premiums, industry cost of capital\", \"/cost-of-capital.html\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js EVA and Cost of capital meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelEvaButtonsHtml(raw,file){
 raw=peelCotButtonHtml(raw,file);
 const AFTER="777715e187b253e9df556f4296d9513827f817626a844cc374a94cba6c8a454c";
 const BEFORE="5c35692e4e7233716156922f51356dc62f90642a356af7f3f4ba508fe9686397";
 const PAIRS=[["&tabs=20261126&hbf=20261127&eva=20261128&marks=20261119", "&tabs=20261126&hbf=20261127&marks=20261119"], ["&tabs=20261126&hbf=20261127&eva=20261128&us10y=20261021c", "&tabs=20261126&hbf=20261127&us10y=20261021c"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html EVA cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-11-27: the Held by funds button (Khalid: "Held by funds to have its own button on the chart bar that opens straight to that
// section"): button + click right after Credit on the chart's bar, its workspace entry (Credit Before Equity opened on its section
// s-funds), and the two cache-busts on chart.html. Peeled before every older peel.
function peelHeldByFundsEngine(raw,file){
 raw=peelEvaButtonsEngine(raw,file);
 raw=peelSearchLibraryCatalog(raw,file); // 2026-12-14, a different file (jh-chart-catalog.js): order between the two does not matter
 const AFTER='cf9f5e3f7729da15bf61f29a7a9a0cb42f4c64470cfbde46cc900251362367d1';
 const BEFORE='0068ba17184184c1c766325589a26bf1ac96d2a1526ecaec345c022a6722d89f';
 const BTN="      \"<button class='wsico wsdesk' id=btn-hbf title='Held by funds · who holds each bond, how far apart funds mark it, and the swaps funds hold'><span class=g>Hf</span><span class=l>Held by funds</span></button>\"+\n";
 const CLICK="    var bhbf=document.getElementById(\"btn-hbf\"); if(bhbf) bhbf.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace(\"heldby\"); };\n";
 if(file!=='jh-chart-engine.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(BTN).length,2,'jh-chart-engine.js Held by funds button');
 assert.equal(raw.split(CLICK).length,2,'jh-chart-engine.js Held by funds click');
 raw=raw.replace(BTN,'').replace(CLICK,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-engine.js');
 return raw;
}
function peelHeldByFundsRail(raw,file){
 raw=peelEvaButtonsRail(raw,file);
 const AFTER='b53f905a672e1d53690d010220cfa44440b1deb773598e34c7aa37acaaa73dab';
 const BEFORE='2294dfc5394c09e8d22721e1ef2a837290d387b4f61f358ca10ba6565d15a819';
 const LINE="      heldby: [\"Held by funds · who holds each bond, fund marks, fund swaps\", \"/credit-before-equity.html#s-funds\"],\n";
 if(file!=='jh-chart-tvrail.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split(LINE).length,2,'jh-chart-tvrail.js Held by funds meta');
 raw=raw.replace(LINE,'');
 assert.equal(hash(raw),BEFORE,'jh-chart-tvrail.js');
 return raw;
}
function peelHeldByFundsHtml(raw,file){
 raw=peelEvaButtonsHtml(raw,file);
 const AFTER='5c35692e4e7233716156922f51356dc62f90642a356af7f3f4ba508fe9686397';
 const BEFORE='83c4969a6a0033f5dc7b21ede797e71704f2ddcd317e073c4636d650f10d28ab';
 const PAIRS=[["&mflow=20261126&tabs=20261126&hbf=20261127&marks=20261119", "&mflow=20261126&tabs=20261126&marks=20261119"], ["&mflow=20261126&tabs=20261126&hbf=20261127&us10y=20261021c", "&mflow=20261126&tabs=20261126&us10y=20261021c"]];
 if(file!=='chart.html'||hash(raw)!==AFTER)return raw;
 for(const [from,to] of PAIRS){assert.equal(raw.split(from).length,2,'chart.html Held by funds cache-bust');raw=raw.replace(from,to);}
 assert.equal(hash(raw),BEFORE,'chart.html');
 return raw;
}
// 2026-12-12: peel the data library routes from justhodl-symdir (eia:<id> EIA series, lib:<provider>/<id> files-only providers: imports, provider names, /search branches, cache times, one RESOLVERS.update line) before every older peel.
// 2026-12-13: peel the FMP lane from justhodl-symdir (r_tvsym asks fmp_lane, quote refreshes FMP ids daily, mode fmp-warm) first.
// 2026-12-15: peel the series-cache top-up from justhodl-symdir (r_tvsym extends a stale data/series-cache/ copy from the lanes) first.
// 2026-12-16: peel the titles stamp from justhodl-symdir (mode=titles stamps fred-titles.json when nothing is left to title) first.
// 2026-12-18: peel the standard names from justhodl-symdir (std-names.json table: bare US10Y/DXY/SPX primary, failing-id fallback, std rows first in /search) first.
// 2026-12-18 (fix found by the YoY turn forecast push, the first Pages run after it): peel symdir 1.10.3's tenor fix (TVC:XX03Y no longer
// falls back to the 3-month interbank rate; tests/fixtures/symdir-tenor-fix, the same pairs tests/symdir_tenor_fix_preservation.py uses) first.
// 2026-12-25: peel symdir's slow guard (a lookup ends after 60 s; its test joins the engine's list) first.
function peelSymdirSlowGuard(raw,file){
 const t=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/symdir-slow-guard/transition.json'),'utf8')).changes[file];
 if(!t||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,file+' slow guard: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2026-12-25: peel symdir 1.10.6's stopped series (a FRED copy that has ended opens from its publisher) first.
function peelSymdirStoppedFred(raw,file){
 raw=peelSymdirSlowGuard(raw,file);
 const t=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/symdir-stopped-fred/transition.json'),'utf8')).changes[file];
 if(!t||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,file+' stopped series: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2026-12-25: peel symdir 1.10.5's direct readings (a FRED chart adds its publisher's newer readings) first.
function peelSymdirDirectFred(raw,file){
 raw=peelSymdirStoppedFred(raw,file);
 const t=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/symdir-direct-fred/transition.json'),'utf8')).changes[file];
 if(!t||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,file+' direct readings: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2026-12-23: peel symdir 1.10.4's library rows (r_tvsym reads a row wired to lib:... from the library before its saved answer) first.
function peelSymdirLibraryRows(raw,file){
 raw=peelSymdirDirectFred(raw,file);
 const t=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/symdir-library-rows/transition.json'),'utf8')).changes[file];
 if(!t||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,file+' library rows: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelSymdirTenorFix(raw,file){
 raw=peelSymdirLibraryRows(raw,file);
 const t=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/symdir-tenor-fix/transition.json'),'utf8')).changes[file];
 if(!t||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,file+' tenor fix: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelSymdirStdNames(raw,file){
 raw=peelSymdirTenorFix(raw,file);
 const t=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/symdir-std-names/transition.json'),'utf8')).changes[file];
 if(!t||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,file+' std names: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelSymdirTitlesStamp(raw,file){
 raw=peelSymdirStdNames(raw,file);
 const t=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/symdir-titles-stamp/transition.json'),'utf8')).changes[file];
 if(!t||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,file+' titles stamp: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelSymdirCacheTopup(raw,file){
 raw=peelSymdirTitlesStamp(raw,file);
 const t=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/symdir-cache-topup/transition.json'),'utf8')).changes[file];
 if(!t||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,file+' cache top-up: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelSymdirFmpLane(raw,file){
 raw=peelSymdirCacheTopup(raw,file);
 const t=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/symdir-fmp-lane/transition.json'),'utf8')).changes[file];
 if(!t||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,file+' fmp lane: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelSeriesLibrary(raw,file){
 raw=peelSymdirFmpLane(raw,file);
 const plan=JSON.parse(fs.readFileSync(path.join(R,'tests/fixtures/chart-macro-line/symdir-series-library.edits.json'),'utf8'))[file];
 if(!plan||hash(raw)!==plan.after_sha256)return raw;
 for(const e of [...plan.edits].reverse()){assert.equal(raw.split(e.after).length,2,file+' series library: '+e.after.slice(0,50));raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),plan.before_sha256,file);
 return raw;
}
// 2026-12-14: peel the search library's catalog line (Khalid: "search every single data in my system and pull it in a chart
// very easily"): lib:<provider>/<id> series from the data library are warehouse series, so jh-chart-catalog.js lists "lib" among
// SERIES_PROV and the chart sends them to /series like every other provider. Peeled before every older peel.
function peelSearchLibraryCatalog(raw,file){
 const AFTER='0a235e5d4439d1c7706d424bba8d7563d3c9f461b2bbb424d7c8cc22cb1e46a7';
 const BEFORE='e94bfb86fe1e7737cde9636d89f35d73e75861691718993cd3a9fec559bb3aaa';
 if(file!=='jh-chart-catalog.js'||hash(raw)!==AFTER)return raw;
 assert.equal(raw.split('"sec-bulk":1, lib:1 };').length,2,'jh-chart-catalog.js lib provider');
 raw=raw.replace('"sec-bulk":1, lib:1 };','"sec-bulk":1 };');
 assert.equal(hash(raw),BEFORE,'jh-chart-catalog.js');
 return raw;
}
// Symdir free lanes (2026-12-15): run_tests.py appends test_free_lanes_* modules to its two lists; peel them back to the reviewed file.
const SYMDIR_RUN_TESTS='aws/lambdas/justhodl-symdir/tests/run_tests.py',SYMDIR_RUN_TESTS_BEFORE='dd2b82218faad389ee12fb27cb342db8c8600ccdc5ea16e61ef5528517659af1';
function peelSymdirFreeLanes(raw,file){if(file!==SYMDIR_RUN_TESTS||hash(raw)===SYMDIR_RUN_TESTS_BEFORE)return raw;
 const back=raw.replace(/(test_directory_resident)((?:,test_(?:free_lanes_[a-z0-9_]+|std_names))+)/g,'$1');
 return hash(back)===SYMDIR_RUN_TESTS_BEFORE?back:raw;
}
function normalize(raw,file){raw=peelHeldByFundsEngine(raw,file);raw=peelHeldByFundsRail(raw,file);raw=peelHeldByFundsHtml(raw,file);raw=peelChartTabsEngine(raw,file);raw=peelChartTabsRail(raw,file);raw=peelChartTabsHtml(raw,file);raw=peelMoneyFlowEngine(raw,file);raw=peelMoneyFlowRail(raw,file);raw=peelMoneyFlowHtml(raw,file);raw=peelCreditBoardEngine(raw,file);raw=peelCreditBoardRail(raw,file);raw=peelCreditBoardHtml(raw,file);raw=peelRiskMapEngine(raw,file);raw=peelRiskMapRail(raw,file);raw=peelRiskMapHtml(raw,file);raw=peelIndicatorControls(raw,file);raw=peelSovDeskEngine(raw,file);raw=peelSovDeskRail(raw,file);raw=peelSovDeskHtml(raw,file);raw=peelRepoDeskEngine(raw,file);raw=peelRepoDeskRail(raw,file);raw=peelRepoDeskHtml(raw,file);raw=peelCryptoRoutes(raw,file);raw=peelTabQuotes(raw,file);raw=peelVolDeskEngine(raw,file);raw=peelVolDeskRail(raw,file);raw=peelSeriesLibrary(raw,file);raw=peelIndexRoutes(raw,file);raw=peelSpxCashWatch(raw,file);raw=peelSpxCashIdentityTest(raw,file);raw=peelMarkDesksHtml(raw,file);raw=peelMarkDesksRail(raw,file);raw=peelFredDesksEngine(raw,file);raw=peelFredDesksRail(raw,file);raw=peelCandleClarity(raw,file);raw=peelScreenFit(raw,file);raw=peelFlowsEngine(raw,file);raw=peelFlowsRail(raw,file);raw=peelFormingBar(raw,file);raw=peelCapitHtml(raw,file);raw=peelCapitRail(raw,file);raw=peelLeadersHtml(raw,file);raw=peelLeadersEngine(raw,file);raw=peelLeadersRail(raw,file);raw=peelWarehouseFirst(raw,file);raw=peelTriggerCap(raw,file);raw=peelUs10yRouteHtml(raw,file);raw=peelUs10yRouteEngine(raw,file);raw=peelUs10yRouteWatch(raw,file);raw=peelUs10yRouteIdentityTest(raw,file);raw=peelUs10yRouteObsTest(raw,file);raw=peelUs10yHtml(raw,file);raw=peelUs10yEngine(raw,file);raw=peelAutohideHtml(raw,file);raw=peelFmpAppend(raw,file);raw=peelPolygonAppend(raw,file);raw=peelCdsHtml(raw,file);raw=peelCdsEngine(raw,file);raw=peelCdsRail(raw,file);raw=peelHeatHtml(raw,file);raw=peelHeatRail(raw,file);raw=peelAucEngine(raw,file);raw=peelAucHtml(raw,file);raw=peelAucRail(raw,file);raw=peelKind(raw,file);raw=peelKindHtml(raw,file);raw=peelCorr(raw,file);raw=peelSos(raw,file);raw=peelEvr(raw,file);raw=peelSymdirFreeLanes(raw,file);const row=transition.changes[file];if(!row)return normalizeLegacyTest(raw,file);const digest=hash(raw);
 if(digest===row.before_sha256||digest!==row.after_sha256)return raw;
 for(const e of [...row.replacements].reverse()){assert.equal(raw.split(e.after).length,2,file+': '+e.after.slice(0,60));raw=raw.replace(e.after,e.before);}
 assert.equal(hash(raw),row.before_sha256,file);assert.equal(raw,fs.readFileSync(path.join(R,row.before_path),'utf8'));return raw;
}
// The approved behaviour change (points → line/candles) rewrote three scalar tests; earlier gates see their exact prior bytes.
const adaptations=require('../fixtures/chart-macro-line/test-adaptations.json');
function normalizeLegacyTest(raw,file){const row=adaptations[file];if(!row||hash(raw)!==row.after_sha256)return raw;
 const old=fs.readFileSync(path.join(R,row.before_path),'utf8');assert.equal(hash(old),row.before_sha256,file);return old;}
module.exports={normalize,peelTurnX,peelClipScale,peelLabels,peelIndReview,peelSpxBox,peelYtdAll,peelKhalidInd,peelBreadth,peelInvert,peelZLines,peelRevx,peelKeeps,peelTrendBox,peelRslWait,peelSpreadYoY,peelRegimeVerdict,peelVolYoY,peelEarnGrowth,peelMomYoY,peelPaneFocus,peelCcc,peelPaneRoom,peelQuant5,peelQuant4,peelQuant3,peelQuant2,peelQuant,peelYoYTurn,peelBetaLead,peelSixInd,peelRangeYears,peelDrawUndo,peelTabLive,peelDrawPro,peelMainTools,peelRsLabelsOff,peelTopBand,peelVolumeAxis,peelFredUnits,peelChartToolbars,peelSmoothLive,peelNoNavigator,peelSymdirFreeLanes,peelCoinIntraday,peelProTools2,peelTfFavs,peelProTools,peelTurnsMenu,peelRsLine,peelTurns,peelFluoCandles,peelChartPatterns,peelSignalLayers,peelSearchLibraryCatalog,peelSeriesLibrary,peelRsRollover,peelCrosshairSync,peelPanels,peelFormula,peelDarkTheme,peelReversalViews,peelFullHeight,peelBloombergStudies,peelReversalTools,peelManufacturing,peelUnemployment,peelIndustryCycle,peelCompareChange,peelKorea,peelWsts,peelSmartMoney,normalizeLegacyTest,transition,adaptations,peelDeskEngine,peelDeskHtml,peelBankTabsEngine,peelBankTabsRail,peelBankTabsHtml,peelFtdEngine,peelFtdRail,peelFtdHtml,peelInstMoneyEngine,peelInstMoneyRail,peelInstMoneyHtml,peelWorldDesksEngine,peelWorldDesksRail,peelWorldDesksHtml,peelGlobalMarketsEngine,peelGlobalMarketsRail,peelGlobalMarketsHtml,peelCotNameEngine,peelCotNameHtml,peelCotButtonEngine,peelCotButtonHtml,peelEvaButtonsEngine,peelEvaButtonsRail,peelEvaButtonsHtml,peelHeldByFundsEngine,peelHeldByFundsRail,peelHeldByFundsHtml,peelChartTabsEngine,peelChartTabsRail,peelChartTabsHtml,peelEvr,peelScreenFit,peelCandleClarity,peelRepoDeskEngine,peelRepoDeskRail,peelRepoDeskHtml,peelSovDeskEngine,peelSovDeskRail,peelSovDeskHtml,peelIndicatorControls,peelRiskMapEngine,peelRiskMapRail,peelRiskMapHtml,peelCreditBoardEngine,peelCreditBoardRail,peelCreditBoardHtml,peelMoneyFlowEngine,peelMoneyFlowRail,peelMoneyFlowHtml};
