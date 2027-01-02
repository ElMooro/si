"""copp_gate_docs -- no document of this system says "buy" about a stock or a fund while Copp says no (copp_gate.py has the rule).

    import copp_gate_docs; copp_gate_docs.install()      # one line in every engine that suggests buying

From then on, whenever this process writes a document listed in DOCS, every name in its buy lists is held against the switch:
  open    the row goes out as the engine wrote it, with  copp: {"open": true}
  closed  its buy word becomes WATCH, a trade ticket says "watch only", and the row carries  copp: {"open": false, "by": [what closed it]}
          the engine's own word stays beside it in copp.was, for the graders: before(doc) gives the document as the engine's method wrote it,
          so every test record goes on unbroken
The document itself gets  copp: {open, why, week, closed, of}. Scores, ranks and everything that isn't a buy word stay as they are.
Facts are not suggestions and are left alone: what insiders, funds and Congress bought, analysts' ratings, patterns on the tape.
A new engine that suggests stocks or funds: add its document to DOCS and the line above to its lambda_function.py; the deploy test
tests/deployment/test_copp_gate.py lists what is missing, and justhodl-copp-gate reads the live documents every day for what slipped through."""
import fnmatch
import gzip
import json
import re

import copp_gate

BUY = re.compile(r"^\s*(?:(?:strong|lean|leaning|conviction|speculative)[ _]+)?(?:buy|long|accumulate|overweight|ready|actionable|enter|go long|buy now)\s*$", re.I)
OUTSIDE = re.compile(r"crypto|coin|token|currenc|forex|\bfx\b|future|commodity_fut", re.I)
TICKER = re.compile(r"^\$?[A-Z][A-Z0-9]{0,5}([.\-][A-Z]{1,3})?$")
PAIR = re.compile(r"\bLONG ([A-Z.\-]{1,6})(\s*/\s*)SHORT ([A-Z.\-]{1,6})")
TICKETS = ("trade_ticket", "recommended_trade", "trade_plan")
SAY = ("strategy", "instrument", "action", "side", "entry", "entry_timing", "note", "rationale")
ONLY = "Watch only, no buy now. "
# document: engine | lists of names it suggests (a.b[] ; * = every key) | fields that hold its word | more
DOCS = {k: tuple(x.strip() for x in v.split("|")) for k, v in {
    "data/best-trades.json": "best-trades | picks[] lists.*[] | side",
    "data/best-setups.json": "best-setups | top_setups[] triple_threats[] buildout_threats[] structural_chokepoints[] meta_confluence_book[] resilient_setups[] structural_at_trough[] | verdict | text:why",
    "data/buy-check.json": "buy-check | assets[] stocks[] top[] | lean verdict",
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
    "data/opportunity-finder.json": "opportunity-finder | rows[] | -",
    "data/boom-radar.json": "boom-radar | boom_candidates[] top_picks[] high_conviction[] | -",
    "data/boom-signs.json": "- | stocks.best[] | -",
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
    "data/precatalyst-vol-expansion.json": "precatalyst-vol-expansion | picks[] | -",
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
    "data/pairs-arb.json": "pairs-arb | pairs[] | - | pair:trade",
    "data/floor-audit.json": "floor-audit | tickers.* | recommendation.action why_block.action | text:recommendation.plain key",
    "data/trend-engine.json": "trend-engine | positions[] strongest_long | direction",
    "data/fast-filings.json": "fast-filings | picks[] | -",
    "data/ma-reversion.json": "ma-reversion | stock_setups[] | -",
    "data/insider-buys-enriched.json": "insider-buys-enriched | top_setups[] | -",
    "data/market-map.json": "market-map | cheap_candidates[] | -",
    "data/stock-valuations.json": "stock-valuations | underlooked_top[] | -",
    "data/regime-board.json": "regime-board | tables.sectors[] tables.industries[] tables.etfs[] tables.stocks[] tables.assets[] | -",
    "data/smart-beta.json": "smart-beta | top_25_diversified[] market.top_25[] | -",
    "data/beta-laggards.json": "beta-laggard | top_candidates[] groups[].laggards[] | -",
    "data/bagger-engine.json": "bagger-engine | top_100[] | -",
    "data/upside-radar.json": "upside-radar | scans.*[] | -",
    "data/upside-theses.json": "upside-thesis | theses[] | -",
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
    "data/strategist.json": "strategist | most_backed_names[] | -",
    "data/equity-confluence.json": "equity-confluence | confluence_book[] | -",
    "data/sell-signals.json": "- | | -",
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


def rows(doc, spec):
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


def ticker(row, key=None):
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
def _ticket(t):
    for k, v in list(t.items()):
        if isinstance(v, dict):
            _ticket(v)
        elif k in SAY and isinstance(v, str) and v and not v.startswith(ONLY):
            t[k] = soft(v) if BUY.match(v) else ONLY + v
        elif k in ("position_size_pct", "size_pct_portfolio", "size_pct") and isinstance(v, (int, float)):
            t[k] = 0
    return t


def close(key, doc, gate=None):
    """the document as it may be published, changed in place. A document that isn't listed comes back untouched."""
    spec = DOCS.get(key)
    if spec is None or not isinstance(doc, dict):
        return doc
    g = gate or copp_gate.load()
    fields = [f for f in spec[2].split() if f != "-"]
    more = [m.split(":", 1) for m in (spec[3].split() if len(spec) > 3 else []) if ":" in m]
    bykey = len(spec) > 3 and "key" in spec[3].split()
    n = shut = 0
    for r, k in rows(doc, spec):
        t = ticker(r, k if bykey else None)
        if t is None or "copp" in r:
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
            elif d[last] is True:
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
        for f in TICKETS:
            if isinstance(r.get(f), dict):
                was[f] = json.loads(json.dumps(r[f]))
                _ticket(r[f])
        if was:
            c["was"] = was
    m = g.market()
    doc["copp"] = {"open": m["open"], "why": m["why"], "week": g.head.get("week"), "closed": shut, "of": n}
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
                if d is not None:
                    d[last] = v
            for k, v in x.items():
                if k != "copp":
                    back(v)
    back(doc)
    return doc


def slipped(key, doc, gate):
    """what a published document still suggests although its name is closed: [(ticker, field, word)]. Empty = the rule holds."""
    out, spec = [], DOCS.get(key)
    fields = [f for f in (spec[2].split() if spec else []) if f != "-"]
    for r, k in rows(doc, spec) if spec else ():
        t = ticker(r, k)
        if t is None:
            continue
        v = gate.of(t, kind(r, t))
        if v["open"]:
            continue
        c = r.get("copp") or {}
        if c.get("open") is not False:
            out.append((t, "list", "no mark"))
        for f in fields:
            d, last = _hold(r, f)
            if d is not None and (d[last] is True or isinstance(d[last], str) and BUY.match(d[last])):
                out.append((t, f, str(d[last])))
    return out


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
        if operation == "PutObject" and params.get("Key") in DOCS and params.get("Body") is not None and "ContentMD5" not in params:
            params = {**params, "Body": body(params["Key"], params["Body"])}
        return plain(self, operation, params)
    BaseClient._make_api_call = call
    _on["done"] = True
