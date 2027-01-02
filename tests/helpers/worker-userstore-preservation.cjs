// 2026-10-06 layer: maps the current data-proxy worker back to the byte-exact state the worker-oecd-path layer certifies.
// 2026-10-14: peel the heatmap 1y Yahoo range so nowarehouse no longer forces max history.
const fs=require('node:fs'),path=require('node:path'),assert=require('node:assert/strict'),crypto=require('node:crypto');
const R=path.join(__dirname,'../..'),manifest=require('../fixtures/worker-userstore/transition.json'),hash=x=>crypto.createHash('sha256').update(x).digest('hex');
function peelHeatRange(raw,file){
 const AFTER='4c4c7c9bb4ebec4bea6a733c722bda35991e8ea1ac3500d9a35d1dcbd41b4c99';
 const BEFORE='128f5848c65c334aaddc03b668de0f0a025a7b14fb69e6a00ac555a42dae1015';
 if(file!=='cloudflare/workers/justhodl-data-proxy/src/index.js'||hash(raw)!==AFTER)return raw;
 const from='        const yUrl = range === "max"\n';
 const to='        const yUrl = range === "max" || forceYahoo\n';
 assert.equal(raw.split(from).length,2,'yf range');
 raw=raw.replace(from,to);
 assert.equal(hash(raw),BEFORE,file);
 return raw;
}
// 2026-10-20 (ops 6551): peel the revalidated-edge-copy change (hunks and hashes live in fixtures/worker-edge-revalidate).
function peelEdgeRevalidate(raw,file){
 const t=require('../fixtures/worker-edge-revalidate/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'edge revalidate hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2026-10-23 (ops 6628): peel the crawler gate (hunks and hashes live in fixtures/worker-crawler-gate).
function peelCrawlerGate(raw,file){
 const t=require('../fixtures/worker-crawler-gate/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'crawler gate hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2026-11-21: peel the same-coin rule and the forming bar of the banked crypto tape (hunks and hashes live in fixtures/worker-crypto-tape).
function peelCryptoTape(raw,file){
 const t=require('../fixtures/worker-crypto-tape/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'crypto tape hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2026-12-02: peel the stand-in for Massive on /stream, /quotes, /ohlc and /poly (hunks and hashes live in fixtures/worker-massive-standin).
function peelMassiveStandin(raw,file){
 const t=require('../fixtures/worker-massive-standin/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'massive stand-in hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2026-12-16: peel the older FMP intraday bars named on /ohlc (hunk and hashes live in fixtures/worker-deep-intraday). The newest layer:
// taken off first, inside peelStaleTail.
// 2026-12-16: peel a coin's older FMP intraday rows (hunks and hashes in fixtures/worker-coin-history); the newest layer,
// taken off first, inside peelDeepIntraday.
// 2026-12-17: peel a coin's days before Yahoo, read from data/crypto-deep (hunks and hashes in fixtures/worker-crypto-deep); the newest
// layer, taken off first, inside peelCoinHistory.
// 2026-12-22: peel the changed tickers on /yf-ohlc (hunks and hashes in fixtures/worker-ticker-changes); the newest layer, taken off
// first, inside peelCryptoDeep.
// 2026-12-23: peel the sign-in door's check (hunks and hashes in fixtures/worker-sign-in-door), taken off inside peelTickerChanges.
// 2026-12-24: peel the owner's Sharadar route (hunks and hashes in fixtures/worker-sharadar-desk); the newest layer, taken off
// first, inside peelSignInDoor.
// 2026-12-25: peel the sign-in for the owner's allowed computer (hunks and hashes in fixtures/worker-owner-session); the newest
// layer, taken off first, inside peelSharadarDesk.
// 2026-12-25: peel the saved copies served while the symbol engine is switched off (hunks and hashes in fixtures/worker-saved-copies); the newest
// layer, taken off first, inside peelOwnerSession.
// 2026-12-25: peel the second service secret accepted while the pass is being changed (hunk and hashes in fixtures/worker-second-secret); the
// newest layer, taken off first, inside peelSavedCopies.
// 2027-01-01: peel the news flow that asks Yahoo's feed only (hunks and hashes in fixtures/worker-news-flow); the newest layer, taken off
// first, inside peelYahooStandIn.
function peelNewsFlow(raw,file){
 const t=require('../fixtures/worker-news-flow/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'news flow hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2027-01-01: peel Yahoo standing in for FMP's headlines (hunks and hashes in fixtures/worker-yahoo-stand-in); the newest layer, taken off
// first, inside peelShortRange.
function peelYahooStandIn(raw,file){
 raw=peelNewsFlow(raw,file);
 const t=require('../fixtures/worker-yahoo-stand-in/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'yahoo stand-in hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2026-12-31: peel the short ranges of futures (hunks and hashes in fixtures/worker-short-range); the newest layer, taken off
// first, inside peelAiPractice.
function peelShortRange(raw,file){
 raw=peelYahooStandIn(raw,file);
 const t=require('../fixtures/worker-short-range/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'short range hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2026-12-27: peel the desk of the coding AI's practice (hunks and hashes in fixtures/worker-ai-practice), taken off
// first, inside peelBrainVideos.
function peelAiPractice(raw,file){
 raw=peelShortRange(raw,file);
 const t=require('../fixtures/worker-ai-practice/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'ai practice hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2026-12-27: peel the written-out videos of the brain (hunks and hashes in fixtures/worker-brain-videos); the newest layer, taken off
// first, inside peelEmptyPreflight.
function peelBrainVideos(raw,file){
 raw=peelAiPractice(raw,file);
 const t=require('../fixtures/worker-brain-videos/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'brain videos hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2026-12-26: peel the preflight that is always answered empty (hunk and hashes in fixtures/worker-empty-preflight); the newest layer, taken off
// first, inside peelSecondSecret.
function peelEmptyPreflight(raw,file){
 raw=peelBrainVideos(raw,file);
 const t=require('../fixtures/worker-empty-preflight/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'empty preflight hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelSecondSecret(raw,file){
 raw=peelEmptyPreflight(raw,file);
 const t=require('../fixtures/worker-second-secret/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'second secret hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelSavedCopies(raw,file){
 raw=peelSecondSecret(raw,file);
 const t=require('../fixtures/worker-saved-copies/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'saved copies hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelOwnerSession(raw,file){
 raw=peelSavedCopies(raw,file);
 const t=require('../fixtures/worker-owner-session/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'owner session hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelSharadarDesk(raw,file){
 raw=peelOwnerSession(raw,file);
 const t=require('../fixtures/worker-sharadar-desk/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'sharadar desk hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelSignInDoor(raw,file){
 raw=peelSharadarDesk(raw,file);
 const t=require('../fixtures/worker-sign-in-door/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'sign-in door hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelTickerChanges(raw,file){
 raw=peelSignInDoor(raw,file);
 const t=require('../fixtures/worker-ticker-changes/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'ticker changes hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelCryptoDeep(raw,file){
 raw=peelTickerChanges(raw,file);
 const t=require('../fixtures/worker-crypto-deep/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'crypto deep hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelCoinHistory(raw,file){
 raw=peelCryptoDeep(raw,file);
 const t=require('../fixtures/worker-coin-history/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'coin history hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function peelDeepIntraday(raw,file){
 raw=peelCoinHistory(raw,file);
 const t=require('../fixtures/worker-deep-intraday/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'deep intraday hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
// 2026-12-15: peel the stale-bank tail on daily /yf-ohlc (hunks and hashes live in fixtures/worker-stale-tail).
function peelStaleTail(raw,file){
 raw=peelDeepIntraday(raw,file);
 const t=require('../fixtures/worker-stale-tail/transition.json');
 if(file!==t.path||hash(raw)!==t.after_sha256)return raw;
 for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,'stale tail hunk');raw=raw.replace(e.after,()=>e.before);}
 assert.equal(hash(raw),t.before_sha256,file);
 return raw;
}
function normalize(raw,file){raw=peelStaleTail(raw,file);raw=peelMassiveStandin(raw,file);raw=peelCryptoTape(raw,file);raw=peelCrawlerGate(raw,file);raw=peelEdgeRevalidate(raw,file);raw=peelHeatRange(raw,file);const t=manifest.entries[file];if(!t)return raw;assert.equal(hash(raw),t.after_sha256,file);for(const e of [...t.replacements].reverse()){assert.equal(raw.split(e.after).length,2,file);raw=raw.replace(e.after,e.before);}assert.equal(hash(raw),t.before_sha256,file);assert.equal(raw,fs.readFileSync(path.join(R,t.before_path),'utf8'),file);return raw;}
module.exports={peelNewsFlow,peelYahooStandIn,peelShortRange,peelAiPractice,peelBrainVideos,peelEmptyPreflight,peelSecondSecret,peelSavedCopies,normalize,manifest,peelDeepIntraday,peelCoinHistory,peelCryptoDeep,peelTickerChanges,peelSignInDoor,peelSharadarDesk,peelOwnerSession};
