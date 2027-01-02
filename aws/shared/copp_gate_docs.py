"""copp_gate_docs -- no document of this system says "buy" about a stock or a fund while Copp says no (copp_gate.py has the rule).

    import copp_gate_docs; copp_gate_docs.install()      # one line in every engine that suggests buying

From then on, whenever this process writes a document listed in DOCS, every name in its buy lists is held against the switch:
  open    the row goes out as the engine wrote it, with  copp: {"open": true}
  closed  its buy word becomes WATCH, a trade ticket says "watch only", and the row carries  copp: {"open": false, "by": [what closed it]}
          the engine's own word stays beside it in copp.was, for the graders: before(doc) gives the document as the engine's method wrote it,
          so every test record goes on unbroken. Engines with the line above also read listed documents that way: one engine's
          score never changes because another one's list is closed
The document itself gets  copp: {open, why, week, closed, of}. Scores, ranks and everything that isn't a buy word stay as they are.
Facts are not suggestions and are left alone: what insiders, funds and Congress bought, analysts' ratings, patterns on the tape.
A new engine that suggests stocks or funds: add its document to DOCS and the line above to its lambda_function.py; the deploy test
tests/deployment/test_copp_gate.py lists what is missing, and justhodl-copp-gate reads the live documents every day for what slipped through."""
import fnmatch
import gzip
import io
import json
import re

import copp_gate

BUY = re.compile(r"^\s*(?:(?:strong|lean|leaning|conviction|speculative)[ _]+)?(?:buy|long|accumulate|overweight|ready|actionable|enter|go long|buy now)\s*$", re.I)
OUTSIDE = re.compile(r"crypto|coin|token|currenc|forex|\bfx\b|future|commodity_fut", re.I)
TICKER = re.compile(r"^\$?[A-Z][A-Z0-9]{0,5}([.\-][A-Z]{1,3})?$")
SHORT = re.compile(r"^\s*(?:(?:strong|lean|leaning)[ _]+)?(?:short|sell|down|bearish|avoid|reduce|exit|trim)\b", re.I)          # a bet on a fall is no buy
PAIR = re.compile(r"\bLONG ([A-Z.\-]{1,6})(\s*/\s*)SHORT ([A-Z.\-]{1,6})")
TICKETS = ("trade_ticket", "recommended_trade", "trade_plan")
SAY = ("strategy", "instrument", "instruments", "bias", "action", "side", "entry", "entry_timing", "note", "rationale")
YES = ("actionable",)                                     # fields that say it with true
MARKET_ETF = {"spy": "SPY", "qqq": "QQQ", "efa": "EFA", "eem": "EEM", "bonds": "TLT", "gold": "GLD", "oil": "USO", "copper": "CPER"}
ONLY = "Watch only, no buy now. "
AUTO = ("verdict", "action", "side", "direction", "recommendation", "call", "stance", "rating", "tier", "bias")
NO_TRADE = re.compile(r"^\s*(no\b|none|hold\b|wait|stand|nothing|monitor|watch)", re.I)
# "auto" in place of the lists: every trade ticket and every buy word in the document that names a stock or fund
# document: engine | lists of names it suggests (a.b[] ; * = every key) | fields that hold its word | more
DOCS = {k: tuple(x.strip() for x in v.split("|")) for k, v in {
    "data/best-trades.json": "best-trades | picks[] lists.*[] | side",
    "data/market-ai.json": "scripts/market_ai | stocks.groups.*.up[] funds.groups.*.up[] funds.up[] | -",
    "data/decision-desk.json": "decision-desk | | -",
    "data/khalid.json": "held/khalid | selected[] | -",       # held by the daily refresh: its own files belong to its own work
    "data/best-setups.json": "best-setups | top_setups[] triple_threats[] buildout_threats[] structural_chokepoints[] meta_confluence_book[] resilient_setups[] structural_at_trough[] | verdict | text:why move:by_verdict.STRONG~BUY>by_verdict.WATCH move:by_verdict.BUY>by_verdict.WATCH",
    "data/buy-check/screener.json": "buy-check | rows[] | lean",
    "data/combined-score.json": "combined-score | board[] stocks.top[] | read",
    "data/combined-score/stocks.json": "combined-score | rows[] | read",
    "data/secretary-latest.json": "financial-secretary | recommendations[] top_buys[] | action",
    "data/katlin.json": "katlin | picks[] top_picks[] panels.*[] | tier",
    "data/bottom.json": "bottom | board[] top_picks[] by_desk.*[] | actionable",
    "data/sizing.json": "sizing-engine | recommendations[] | direction",
    "data/finviz-signals.json": "finviz-signals | top_picks[] | direction",
    "data/investor-styles.json": "investor-styles | styles.*.orders[] board[] | do",
    "data/patent-velocity.json": "patent-velocity | top_picks[] | direction",
    "data/post-earnings-mean-rev.json": "post-earnings-mean-rev | top_setups[] all_setups[] | direction",
    "data/buyback-yield-ranking.json": "buyback-yield-ranking | trade_tickets[] top_20_ranked[] | side",
    "data/skew-tail-hedging.json": "skew-tail-hedging | trade_tickets[] | side",
    "data/asset-compass.json": "asset-compass | assets[] boards.asymmetry_ranking[] | status asym.status | text:read.net",
    "data/asset-picker.json": "asset-picker | ideas[] stocks.picks[] stocks.top[] rotation.picks_now[] | -",
    "data/asset-picker/ideas.json": "asset-picker | ideas[] stocks[] | -",
    "data/pick-models.json": "pick-models | stocks[] top_def[] | -",
    "data/fortress.json": "fortress | top_picks[] board[] | -",
    "data/opportunities.json": "opportunity-engine | top_opportunities[] | -",
    "data/opportunity-finder.json": "opportunity-finder | rows[] | - | t:s",
    "data/boom-radar.json": "boom-radar | boom_candidates[] top_picks[] high_conviction[] | -",
    "data/boom-signs.json": "scripts/boom_signs | stocks.best[] | -",
    "data/chokepoint.json": "chokepoint | top_picks[] highest_conviction_book[] confirmed_chokepoint_book[] cheap_chokepoint_book[] | -",
    "data/cyclical-bagger.json": "cyclical-bagger | top_picks[] full_20x_book[] | -",
    "data/52wk-quality-breakout.json": "52wk-quality-breakout | picks[] | -",
    "data/ai-infra-stack.json": "ai-infra-stack | summary.top_picks[] summary.top_small_cap_picks[] | -",
    "data/ai-rerating-radar.json": "ai-rerating-radar | summary.top_setups[] summary.top_small_mid_setups[] summary.contagion_candidates[] | -",
    "data/cef-discount.json": "cef-discount | picks[] | -",
    "data/reit-nav-discount.json": "reit-nav-discount | picks[] | -",
    "data/resilience.json": "resilience | top_picks[] about_to_boom[] | -",
    "data/sector-emergence.json": "sector-emergence | top_picks[] | -",
    "data/predictability.json": "predictability | sweet_spot_picks[] | -",
    "data/earnings.json": "earnings | growth_calls.picks[] | -",
    "data/earnings-cascade.json": "earnings-cascade | titans[] strong_cascades[] emerging_cascades[] all_evaluated_with_cascade[] | - | ticket:trade_note",
    "data/dislocations.json": "dislocation-detector | buy_the_laggard[] cheap_and_inflecting[] top_dislocations[] | -",
    "data/deep-value-overlap.json": "deep-value-overlap | prime_setups[] elite_setups[] | -",
    "data/deep-value.json": "deep-value-screener | summary.top_25_overall[] summary.tier_a[] summary.contrarian_top[] | -",
    "data/nobrainers.json": "asymmetric-hunter | summary.top_25_overall[] summary.top_15_tier2[] summary.top_10_tier3[] summary.mu_grade_top_15[] | -",
    "data/pre-pump-signals.json": "pre-pump-detector | summary.top_25_overall[] | -",
    "data/pead-signals.json": "pead-detector | summary.top_30_overall[] summary.best_smallcap[] | -",
    "data/quality-on-sale.json": "quality-on-sale | near_qualified_4_of_5[] qualified_5_of_5[] book_screen.candidates[] | -",
    "data/spinoff-desk.json": "spinoff-desk | top_setups[] fresh_spinoffs[] | -",
    "data/theme-rotation.json": "theme-rotation | summary.top_picks[] | -",
    "data/theme-second-wave.json": "theme-second-wave | summary.top_picks[] | -",
    "data/theme-tiers.json": "theme-tier-classifier | summary.top_asymmetric_leaderboard[] | -",
    "data/rotation-chains.json": "rotation-chain | top_next_up[] | -",
    "data/starmine.json": "starmine | top_25_conviction[] | -",
    "data/magic-formula.json": "magic-formula | top_30[] | -",
    "data/pairs-arb.json": "pairs-arb | pairs[] | - | pair:trade t:long_leg.symbol",
    "data/floor-audit.json": "floor-audit | tickers.* | recommendation.action why_block.action | key move:actions.BUY>actions.WATCH move:actions.ACCUMULATE>actions.WATCH",
    "data/trend-engine.json": "trend-engine | positions[] strongest_long | direction",
    "data/fast-filings.json": "fast-filings | picks[] | -",
    "data/ma-reversion.json": "ma-reversion | stock_setups[] | -",
    "data/insider-buys-enriched.json": "insider-buys-enriched | top_setups[] | -",
    "data/market-map.json": "market-map | cheap_candidates[] | -",
    "data/stock-valuations.json": "stock-valuations | underlooked_top[] | -",
    "data/regime-board.json": "regime-board | tables.sectors[] tables.industries[] tables.etfs[] tables.stocks[] tables.assets[] | - | t:s",
    "data/smart-beta.json": "smart-beta | top_25_diversified[] market.top_25[] | -",
    "data/beta-laggards.json": "beta-laggard | top_candidates[] groups[].laggards[] | -",
    "data/bagger-engine.json": "bagger-engine | top_100[] | -",
    "data/upside-radar.json": "upside-radar | scans.*[] | -",
    "data/upside-theses.json": "upside-thesis | theses.* | -",
    "data/buzz-velocity.json": "buzz-velocity | stealth_picks[] | -",
    "data/conviction.json": "conviction-engine | single_names[] | -",
    "data/alpha-council.json": "alpha-council | consensus_calls[] council[].top_call | -",
    "data/whats-hot.json": "whats-hot | hot.stocks[] hot.etfs[] | -",
    "data/theme-heat.json": "theme-heat | top_stocks[] top_etfs[] | -",
    "data/stock-buying.json": "stock-buying | top[] | -",
    "data/stock-xray.json": "stock-xray | cards.* | setup | key",
    "data/crypto-etf-arb.json": "crypto-etf-arb | etfs[] discount_setups[] recommended_trade | -",
    "data/master-ranker.json": "master-ranker | top_tickers[] top_macro[] | - | pair:trade pair:action_hint",
    "data/bottleneck-boom.json": "bottleneck-boom | ranks[] | -",
    "data/best-ideas.json": "best-ideas | stack[] titans[] high_conviction[] | -",
    "data/convergence-radar.json": "convergence-radar | tickers[] | -",
    "data/earnings-whisper.json": "earnings-whisper | tier_s[] tier_a[] top[] top_setups[] | -",
    "data/sequence-alpha.json": "sequence-alpha-detector | top_high_conviction[] step_1_fresh_watchlist[] | -",
    "data/quantum-desk.json": "quantum-desk | money_map[] | -",
    "data/readthrough.json": "readthrough | beneficiaries[] by_beneficiary[] top_picks[] | -",
    "data/rotation-dashboard.json": "rotation-dashboard | overweight[] | -",
    "data/allocator.json": "allocator | asset_scores[] | call | move:overweights>overweights_watch",
    "data/early-movers.json": "early-movers | top_early_movers[] | -",
    "data/smart-money-13f.json": "smart-money-13f | confluence_cheap_and_backed[] | -",
    "data/regime-conditional-router.json": "regime-conditional-router | auto | - | move:primary_sleeve.long>primary_sleeve.long_watch move:secondary_sleeve.long>secondary_sleeve.long_watch",
    "data/fed-pivot-factor-trades.json": "fed-pivot-factor-router | auto | - | move:current_recipe.long>current_recipe.long_watch",
    "data/boom-stage.json": "boom-stage | auto | -",
    "data/pairs-scanner.json": "pairs-scanner | auto | -",
    "data/activist-13d.json": "activist-13d | auto | -",
    "data/attention-confluence.json": "attention-confluence | auto | -",
    "data/failed-pattern-reversal.json": "failed-pattern-reversal | auto | -",
    "data/gap-fill-confirm.json": "gap-fill-confirm | auto | -",
    "data/sympathetic-momentum.json": "sympathetic-momentum | auto | -",
    "data/multi-tf-convergence.json": "multi-tf-convergence | auto | -",
    "data/insider-buyback-confluence.json": "insider-buyback-confluence | auto | -",
    "data/stealth-accumulation.json": "stealth-accumulation | auto | -",
    "data/rating-change-cluster.json": "rating-change-cluster | auto | -",
    "data/13f-price-divergence.json": "13f-price-divergence | auto | -",
    "data/buyback-scanner.json": "buyback-scanner | auto | -",
    "data/spac-floor-warrant.json": "spac-floor-warrant | auto | -",
    "data/russell-recon-frontrun.json": "russell-recon-frontrun | auto | -",
    "data/catalyst-skew-premove.json": "catalyst-skew-premove | auto | -",
    "data/squeeze-pretrigger.json": "squeeze-pretrigger | auto | -",
    "data/breadth-thrust.json": "breadth-thrust | auto | -",
    "data/breadth-divergence.json": "breadth-divergence | auto | -",
    "data/credit-equity-divergence.json": "credit-equity-divergence | auto | -",
    "data/cta-trend-exhaust.json": "cta-trend-exhaust | auto | -",
    "data/dxy-equity-divergence.json": "dxy-equity-divergence | auto | -",
    "data/ndx-spx-spread.json": "ndx-spx-spread | auto | -",
    "data/put-call-extreme.json": "put-call-extreme | auto | -",
    "data/vix-backwardation-trigger.json": "vix-backwardation-trigger | auto | -",
    "data/vix9d-vix-inversion.json": "vix9d-vix-inversion | auto | -",
    "data/vvix-vov-regime.json": "vvix-vov-regime | auto | -",
    "data/vol-target-unwind.json": "vol-target-unwind | auto | -",
    "data/debate.json": "debate-engine | auto | -",
    "data/canary-warroom.json": "canary-warroom | auto | -",
    "data/supply-chain-graph.json": "supply-chain-graph | top_picks[] | -",
    "data/analyst-actions.json": "analyst-actions | top_picks[] | -",
    "data/industry-rotation.json": "industry-rotation | leaders[] | - | t:etf",
    "data/event-desk.json": "event-desk | spinoffs.top[] index_candidates[] | -",
    "data/spx-beaters.json": "spx-beaters | buckets.*[] | -",
    "data/earnings-confluence.json": "earnings-confluence | confluence_book[] multi_dimension_bullish[] | -",
    "data/attention-signals.json": "attention-signals | top_attention[] | -",
    "data/options-confluence.json": "options-confluence | by_posture.BULLISH_FLOW[] by_posture.BULLISH_LEAN[] by_posture.SQUEEZE_FUEL[] multi_engine_confluence[] | -",
    "data/options-analytics.json": "options-analytics | top_picks[] | -",
    "data/trade-tickets.json": "trade-tickets | auto | -",
    "data/opex-calendar.json": "opex-calendar | auto | -",
    "data/rv-iv-scanner.json": "rv-iv-scanner | auto | -",
    "data/pump-mechanics.json": "pump-mechanics | auto | -",
    "data/lockup-expiration.json": "lockup-expiration | auto | -",
    "data/correlation-break-trades.json": "correlation-break-trade-router | auto | - | move:primary_recipe.long>primary_recipe.long_watch move:secondary_recipe.long>secondary_recipe.long_watch",
    "data/strategist.json": "strategist | most_backed_names[] | -",
    "data/equity-confluence.json": "equity-confluence | confluence_book[] | -",
}.items()}


# ---------------------------------------------------------------- finding the rows -----------------------------------------
def _walk(x, parts, key=None):
    """-> (row, the key it stands under) for a path such as styles.*.orders[]"""
    if not parts:
        if isinstance(x, dict):
            yield x, key
        return
    p, rest = parts[0], parts[1:]
    if p == "[]":
        if isinstance(x, list):
            for v in x:
                yield from _walk(v, rest, key)
    elif p == "*":
        if isinstance(x, dict):
            for k, v in x.items():
                yield from _walk(v, rest, k)
    elif isinstance(x, dict) and p in x:
        yield from _walk(x[p], rest, key)


def _parts(path):
    return [p for p in path.replace("[]", ".[]").split(".") if p]


def _auto(x, depth=0):
    if depth > 9:
        return
    if isinstance(x, dict):
        if any(isinstance(x.get(f), dict) for f in TICKETS + ("trade",)) or any(isinstance(x.get(f), str) and (BUY.match(x[f]) or PAIR.search(x[f])) for f in AUTO + ("trade",)):
            yield x, None
        for k, v in x.items():
            if k != "copp" and k not in TICKETS:
                yield from _auto(v, depth + 1)
    elif isinstance(x, list):
        for v in x:
            yield from _auto(v, depth + 1)


def _named(row):
    """the stock or fund a trade ticket is about, when the row itself names none"""
    for f in TICKETS + ("trade",):
        t = row.get(f)
        if isinstance(t, str):
            m = PAIR.search(t)
            if m:
                return m.group(1)
        todo = [t] if isinstance(t, dict) else []
        while todo:
            d = todo.pop(0)
            v = ticker(d)
            if v:
                return v
            for k in ("instrument", "instruments"):
                w = str(d.get(k) or "")
                if w and not NO_TRADE.match(w):
                    m = re.search(r"\b[A-Z]{2,5}\b", w)
                    if m:
                        return m.group(0)
            todo += [q for q in d.values() if isinstance(q, dict)]
    return None


def rows(doc, spec):
    if spec[1] == "auto":
        yield from list(_auto(doc))
        return
    seen = set()
    for path in spec[1].split():
        for r, k in _walk(doc, _parts(path)):
            if id(r) not in seen:
                seen.add(id(r))
                yield r, k


def _hold(row, field):
    """(dict, key) of a field written as a.b"""
    *up, last = field.split(".")
    for p in up:
        row = row.get(p)
        if not isinstance(row, dict):
            return None, None
    return (row, last) if last in row else (None, None)


def ticker(row, key=None, field=None):
    if field:
        d, last = _hold(row, field)
        v = d[last] if d else None
        return "SPY" if v in ("^GSPC", "SPX") else v if isinstance(v, str) and TICKER.match(v) else None
    for k in copp_gate.TICKER_KEYS[:5] + ("asset", "long_leg", "id"):
        v = row.get(k)
        if isinstance(v, str) and TICKER.match(v):
            return v
    return key if isinstance(key, str) and TICKER.match(key) else None


def kind(row, t):
    """coins, currencies and futures are left alone, whatever fund shares their ticker"""
    for k in ("asset_class", "class", "type", "kind", "desk", "c"):
        v = row.get(k)
        if isinstance(v, str) and OUTSIDE.search(v) and not re.search(r"etf|fund|stock|equit", v, re.I):
            return "outside"
    return "cash" if t in ("CASH", "BILLS") else None


def soft(v):
    """the watch word in the case the engine writes in"""
    return "WATCH" if v.isupper() else "Watch" if v[:1].isupper() else "watch"


# ---------------------------------------------------------------- closing --------------------------------------------------
def _ticket(t, at, was):
    """a trade ticket of a closed name: its words say so, its size is nothing"""
    if any(isinstance(t.get(k), str) and NO_TRADE.match(t[k]) for k in ("instrument", "strategy")):
        return
    for k, v in list(t.items()):
        if isinstance(v, dict):
            _ticket(v, at + "." + k, was)
        elif k in SAY and isinstance(v, str) and v and not v.startswith(ONLY):
            was[at + "." + k], t[k] = v, soft(v) if BUY.match(v) else ONLY + v
        elif k in ("position_size_pct", "size_pct_portfolio", "size_pct") and isinstance(v, (int, float)) and v:
            was[at + "." + k], t[k] = v, 0


def _put(doc, path, new, was):
    d, last = _hold(doc, path)
    if d is not None and d[last] != new:
        was[path], d[last] = d[last], new


def _best_trades(doc, g, was):
    if not g.market()["open"]:
        _put(doc, "market.action", "wait", was)
        for d in (doc.get("recent_days") or [])[-1:]:
            if d.get("action") == "buy":
                d["action"], d["copp"] = "wait", {"open": False, "was": {"action": "buy"}}


def _screener(doc, g, was):
    _put(doc, "head.lean.lean_buy", sum(1 for r in doc.get("rows") or [] if r.get("lean") == "lean buy"), was)
    if (doc.get("head") or {}).get("buy_now"):
        _put(doc, "head.buy_now", sum(1 for r in doc["rows"] if r.get("fits") and (r.get("copp") or {}).get("open")), was)


def _setups(doc, g, was):
    v = doc.get("by_verdict") or {}
    for f, k in (("strong_buy", "STRONG BUY"), ("buy", "BUY"), ("watch", "WATCH")):
        if k in v:
            _put(doc, "stats." + f, (doc.get("stats") or {}).get("watch", 0) + len(was.get("by_verdict.STRONG BUY", [])) + len(was.get("by_verdict.BUY", []))
                 - len(v.get("STRONG BUY", [])) - len(v.get("BUY", [])) if f == "watch" else len(v[k]), was)


def _decision(doc, g, was):
    """Final decisions: a market it favors whose fund is closed goes to `favor_watch`, and its sentence says so"""
    c = doc.get("conclusion") or {}
    shut = [x for x in c.get("favor") or [] if x.get("id") in MARKET_ETF and not g.open(MARKET_ETF[x["id"]])]
    if not shut:
        return
    keep = [x for x in c["favor"] if x not in shut]
    names = lambda l: ", ".join(x.get("short") or x.get("name") or "" for x in l)      # noqa: E731
    text = str(c.get("text") or "")
    new = text.replace("Favor %s." % names(c["favor"]), ("Favor %s. " % names(keep) if keep else "") + "%s scored best, but Copp keeps it a watch, not a buy." % names(shut))
    _put(doc, "conclusion.favor", keep, was)
    _put(doc, "conclusion.text", new, was)
    c["favor_watch"] = [{**x, "copp": {"open": False, "by": g.of(MARKET_ETF[x["id"]])["by"], "fund": MARKET_ETF[x["id"]]}} for x in shut]
    ids = {x["id"] for x in shut}
    for r in [*(doc.get("topics") or []), *(c.get("trusted") or []), *(c.get("reward_risk") or [])]:
        if isinstance(r, dict) and r.get("id") in ids and str(r.get("label")).lower().startswith("favor"):
            r["copp"] = {"open": False, "was": {"label": r["label"]}}
            r["label"] = "Scores best, on watch"


def _bottom(doc, g, was):
    c = doc.get("counts")
    if isinstance(c, dict) and isinstance(c.get("actionable"), int):
        left = sum(1 for r in doc.get("board") or [] if isinstance(r, dict) and r.get("actionable") is True)
        if left != c["actionable"]:
            was["counts.actionable"], c["actionable"] = c["actionable"], left


def _khalid(doc, g, was):
    """the Khalid engine's shortlist: a stock or fund that cleared its own gates but not Copp goes back to tracking, and its headline says so"""
    shut, todo = set(), [doc]
    while todo:
        x = todo.pop()
        if isinstance(x, list):
            todo += x
            continue
        if not isinstance(x, dict):
            continue
        todo += [v for k, v in x.items() if k != "copp" and isinstance(v, (dict, list))]
        if x.get("action") != "READY_TO_SNIPE" or not isinstance(x.get("asset_class"), str):
            continue
        t, cls = ticker(x), x["asset_class"].upper()
        v = g.of(t, kind(x, t)) if t else None
        if not v or v["open"] or not (cls in ("STOCK", "ETF") or g.rows.get(t)):
            continue
        shut.add(t)
        c = x["copp"] = {"open": False, "by": v["by"], "was": {}}
        for f, w in (("action", "TRACKING"), ("discovery_stage", "HIGH_CONVICTION"), ("entry_trigger.state", "WAIT")):
            d, last = _hold(x, f)
            if d is not None and d[last] in ("READY_TO_SNIPE", "ENTRY_READY", "TRIGGERED"):
                c["was"][f], d[last] = d[last], w
    if not shut:
        return
    sel = doc.get("selected") or []
    left = [r for r in sel if (r.get("copp") or {}).get("open") is not False]
    _put(doc, "building_bases", [r for r in sel if r not in left] + (doc.get("building_bases") or []), was)
    _put(doc, "selected", left, was)
    _put(doc, "decision.selected_count", len(left), was)
    if not left:
        say = "%d setup%s cleared Khalid's own gates and stay%s on watch, no buys now" % (len(shut), "" if len(shut) == 1 else "s", "s" if len(shut) == 1 else "")
        _put(doc, "stance", "WAIT_FOR_CONFIRMATION" if doc.get("stance") == "SELECTIVE_BUY" else doc.get("stance"), was)
        _put(doc, "decision.headline", say, was)
        _put(doc, "decision.plain_english", "Copp keeps every stock and fund here a watch, not a buy. " + g.market()["why"], was)
        if (doc.get("signal") or {}).get("state") == "green":
            _put(doc, "signal.state", "amber", was)
            _put(doc, "signal.why", say, was)
    n = {}
    for r in doc.get("opportunity_radar") or []:
        if r.get("action") == "READY_TO_SNIPE":
            n[r.get("asset_class")] = n.get(r.get("asset_class"), 0) + 1
    for lst in (doc.get("asset_views"), (doc.get("panels") or {}).get("assets")):
        for a in lst or []:
            k = {"Stocks": "STOCK", "ETFs / Sectors": "ETF"}.get(a.get("asset_class"))
            if k and a.get("ready") and a["ready"] != n.get(k, 0):
                a["copp"] = {"open": False, "was": {"ready": a["ready"], **({"stance": a["stance"]} if k == "STOCK" and not n.get(k) else {})}}
                a["ready"] = n.get(k, 0)
                if k == "STOCK" and not a["ready"]:
                    a["stance"] = "TRACKING"
    for a in (doc.get("panels") or {}).get("overview") or []:
        if a.get("ready") and a["ready"] != len(left):
            a["copp"] = {"open": False, "was": {"ready": a["ready"], "stance": a.get("stance")}}
            a["ready"], a["stance"] = len(left), doc.get("stance")


FIX = {"data/khalid.json": _khalid, "data/bottom.json": _bottom, "data/best-trades.json": _best_trades, "data/buy-check/screener.json": _screener, "data/best-setups.json": _setups, "data/decision-desk.json": _decision}


def _falls(r, fields):
    for f in (*fields, "direction", "side"):
        d, last = _hold(r, f)
        if d is not None and isinstance(d[last], str) and SHORT.match(d[last]):
            return True
    return False


def close(key, doc, gate=None):
    """the document as it may be published, changed in place. A document that isn't listed comes back untouched."""
    spec = DOCS.get(key)
    if spec is None or not isinstance(doc, dict):
        return doc
    g = gate or copp_gate.load()
    fields = list(AUTO) if spec[1] == "auto" else [f for f in spec[2].split() if f != "-"]
    more = [m.split(":", 1) for m in (spec[3].split() if len(spec) > 3 else []) if ":" in m]
    bykey, tf = len(spec) > 3 and "key" in spec[3].split(), dict(more).get("t")
    more = [m for m in more if m[0] not in ("t", "move")]
    if spec[1] == "auto":
        more += [["pair", "trade"]]
    moves = [m.split(":", 1)[1].replace("~", " ").split(">") for m in (spec[3].split() if len(spec) > 3 else []) if m.startswith("move:")]
    n = shut = 0
    for r, k in rows(doc, spec):
        t = ticker(r, k if bykey else None, tf) or (_named(r) if spec[1] == "auto" else None)
        if t is None or "copp" in r or _falls(r, fields):
            continue
        v = g.of(t, kind(r, t))
        if v["k"] in ("outside", "cash"):
            continue
        n += 1
        c = r["copp"] = {"open": v["open"]}
        if v["open"]:
            continue
        shut += 1
        c["by"] = v["by"]
        was = {}
        for f in fields:
            d, last = _hold(r, f)
            if d is None:
                continue
            if isinstance(d[last], str) and BUY.match(d[last]):
                was[f], d[last] = d[last], soft(d[last])
            elif d[last] is True and f in YES:
                was[f], d[last] = True, False
        for how, f in more:
            d, last = _hold(r, f)
            if d is None or not isinstance(d[last], str):
                continue
            if how == "text":
                new = re.sub(r"screens as an? [^,;]*? because", "is on watch, not a buy:", d[last])
                new = re.sub(r"\b(strong buy|buy)\b(?= (?:because|setup|now|here)\b)", "watch", new)
                new = re.sub(r"\bACTIONABLE\b", "on watch", new)
            elif how == "pair":
                new = PAIR.sub(r"WATCH \1\2\3", d[last])
            else:
                new = d[last] if d[last].startswith(ONLY) else ONLY + d[last]
            if new != d[last]:
                was[f], d[last] = d[last], new
        for f in TICKETS + (("trade",) if spec[1] == "auto" else ()):
            if isinstance(r.get(f), dict):
                _ticket(r[f], f, was)
        if was:
            c["was"] = was
    was = {}
    for src, dst in moves:                                   # lists of bare tickers: the closed ones go to the watch list
        d, last = _hold(doc, src)
        if d is None or not isinstance(d[last], list):
            continue
        out = [t for t in d[last] if isinstance(t, str) and not g.open(t)]
        if out:
            if _hold(doc, dst)[0] is None:
                d[dst.split(".")[-1]], was[dst] = [], None
            e, l2 = _hold(doc, dst)
            if e is not None:
                was.setdefault(dst, list(e[l2]))
                e[l2] = e[l2] + [t for t in out if t not in e[l2]]
            was[src], d[last] = d[last], [t for t in d[last] if t not in out]
    if key in FIX:
        FIX[key](doc, g, was)
    m = g.market()
    doc["copp"] = {"open": m["open"], "why": m["why"], "week": g.head.get("week"), "closed": shut, "of": n, **({"was": was} if was else {})}
    return doc


def before(doc):
    """the document as the engine's own method wrote it: for graders, whose record must not stop because the switch is closed"""
    def back(x):
        if isinstance(x, list):
            for v in x:
                back(v)
        elif isinstance(x, dict):
            c = x.get("copp")
            for f, v in ((c or {}).get("was") or {}).items() if isinstance(c, dict) else ():
                d, last = _hold(x, f)
                if d is not None and v is None:
                    del d[last]
                elif d is not None:
                    d[last] = v
            for k, v in x.items():
                if k != "copp":
                    back(v)
    back(doc)
    if isinstance(doc, dict) and isinstance(doc.get("conclusion"), dict):
        doc["conclusion"].pop("favor_watch", None)
    return doc


def slipped(key, doc, gate):
    """what a published document still suggests although its name is closed: [(ticker, field, word)]. Empty = the rule holds."""
    out, spec = [], DOCS.get(key)
    fields = list(AUTO) if spec and spec[1] == "auto" else [f for f in (spec[2].split() if spec else []) if f != "-"]
    tf = next((m[2:] for m in (spec[3].split() if spec and len(spec) > 3 else []) if m.startswith("t:")), None)
    for r, k in rows(doc, spec) if spec else ():
        t = ticker(r, k, tf) or (_named(r) if spec[1] == "auto" else None)
        if t is None or _falls(r, fields):
            continue
        v = gate.of(t, kind(r, t))
        if v["open"]:
            continue
        c = r.get("copp") or {}
        if c.get("open") is not False:
            out.append((t, "list", "no mark"))
        for f in fields:
            d, last = _hold(r, f)
            if d is not None and (d[last] is True and f in YES or isinstance(d[last], str) and BUY.match(d[last])):
                out.append((t, f, str(d[last])))
    return out


def refresh(s3, gate, bucket=copp_gate.BUCKET, write=True, keys=None, workers=4):
    """every listed live document held against today's switch: a list written before the switch turned is put right the same morning, and what
    still says buy is reported. Only documents whose answer changed are written, and never over a version written in between (If-Match)."""
    from concurrent.futures import ThreadPoolExecutor

    def answer(d):
        return json.dumps({k: v for k, v in d.items() if k != "copp"}, sort_keys=True, default=str), {k: v for k, v in (d.get("copp") or {}).items() if k != "week"}

    def one(key):
        try:
            got = s3.get_object(Bucket=bucket, Key=key)
            b = got["Body"].read()
            packed = b[:2] == b"\x1f\x8b"
            raw = gzip.decompress(b) if packed else b
            doc = json.loads(raw)
            if not isinstance(doc, dict):
                return key, "not a list of names", []
            old = answer(doc)
            close(key, _bare(before(doc)), gate)
            left = slipped(key, doc, gate)
            if answer(doc) == old:
                return key, "as it was", left
            if write:
                new = json.dumps(doc, separators=(",", ":"), default=str).encode()
                keep = {k: got[k] for k in ("ContentType", "CacheControl", "ContentEncoding", "Metadata") if got.get(k)}
                s3.put_object(Bucket=bucket, Key=key, Body=gzip.compress(new, 6) if packed else new, IfMatch=got["ETag"], **keep)
            return key, "put right", left
        except Exception as exc:  # noqa: BLE001
            code = getattr(exc, "response", {}).get("Error", {}).get("Code") or type(exc).__name__
            return key, {"NoSuchKey": "no such document", "PreconditionFailed": "written in between"}.get(code, "not read (%s)" % code), []
    with ThreadPoolExecutor(workers) as ex:
        return list(ex.map(one, keys or list(DOCS)))


def _bare(x):
    """the document without the switch's own marks"""
    if isinstance(x, list):
        for v in x:
            _bare(v)
    elif isinstance(x, dict):
        c = x.get("copp")
        if isinstance(c, dict) and "open" in c:
            del x["copp"]
        for v in x.values():
            _bare(v)
    return x


# ---------------------------------------------------------------- the door -------------------------------------------------
_on = {"done": False}


def body(key, raw, gate=None):
    """the bytes of a listed document, closed where Copp says so; same packing as it came. Never raises: a document that can't be read goes
    out as it is, and the daily look at the live documents names it."""
    try:
        if hasattr(raw, "read"):
            return raw
        b = raw.encode() if isinstance(raw, str) else bytes(raw)
        packed = b[:2] == b"\x1f\x8b"
        doc = json.loads(gzip.decompress(b) if packed else b)
        if not isinstance(doc, dict) or "copp" in doc and not isinstance(doc.get("copp"), dict):
            return raw
        close(key, doc, gate)
        new = json.dumps(doc, separators=(",", ":"), default=str).encode()
        print("[copp-gate] %s: %d of %d names closed" % (key, doc["copp"]["closed"], doc["copp"]["of"]))
        return gzip.compress(new, 6) if packed else new
    except Exception as exc:  # noqa: BLE001
        print("[copp-gate] %s left as written (%s)" % (key, type(exc).__name__))
        return raw


def _as_written(got):
    """a listed document read by an engine with install(): the engine's own words, as before the switch"""
    from botocore.response import StreamingBody
    b = new = got["Body"].read()
    try:
        raw = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        if b'"was":' in raw:
            new = json.dumps(before(json.loads(raw)), separators=(",", ":")).encode()
            new = gzip.compress(new, 1) if b[:2] == b"\x1f\x8b" else new
    except Exception as exc:  # noqa: BLE001
        print("[copp-gate] read as stored (%s)" % type(exc).__name__)
    got["Body"], got["ContentLength"] = StreamingBody(io.BytesIO(new), len(new)), len(new)


def install():
    """every put_object of this process to a listed document goes through close(); nothing else is touched"""
    if _on["done"]:
        return
    try:
        from botocore.client import BaseClient
    except ImportError:                                      # a test without boto3
        return
    plain = BaseClient._make_api_call

    def call(self, operation, params):
        mine = operation in ("PutObject", "GetObject") and params.get("Key") in DOCS
        if mine and operation == "PutObject" and params.get("Body") is not None and "ContentMD5" not in params:
            params = {**params, "Body": body(params["Key"], params["Body"])}
        got = plain(self, operation, params)
        if mine and operation == "GetObject" and "Range" not in params:
            _as_written(got)
        return got
    BaseClient._make_api_call = call
    _on["done"] = True
