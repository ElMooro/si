"""
justhodl-readthrough v1.0.0 — CATALYST READ-THROUGH & DIFFUSION ENGINE ("Opportunities")
════════════════════════════════════════════════════════════════════════════════════════
THE GAP THIS CLOSES
  When SMCI printed >$60B of new orders after the close, the alpha was never SMCI —
  it was the names that MUST receive that spend and had not repriced yet by the open.
  The fleet had no engine for that:
    • bottleneck-boom      = quarterly fundamentals (backlog/shipments z + revenue accel).
                             Slow lens. Cannot see an 8pm order print.
    • supply-chain-graph   = 30-DAY lead-lag on a curated edge map. Right graph,
                             wrong clock, and no catalyst object.
    • catalyst-classifier  = names the catalyst ON the mover. Does not PROPAGATE it.
  This engine is the propagation layer: EVENT → GRAPH → DIFFUSION → WHAT HASN'T MOVED.

THE DISCIPLINE (why this is not a sympathy-chase list)
  Every beneficiary is tiered by MECHANISM, not by vibe:
    T1_DIRECT_SUPPLIER      sells into the order      → revenue read-through   (NVDA)
    T2_TIER2_INPUT          supplies the supplier     → BOM read-through       (MU, MKSI)
    T3_INFRASTRUCTURE       enables the buildout      → facility read-through  (VRT, ETN)
    T4_THEMATIC_SYMPATHY    same theme, unconfirmed   → multiple re-rate only  (NOK, ANET)
    T5_COMPETITOR_VALIDATION competitor, TAM proof    → multiple only, no rev  (DELL, HPE)
  A T4/T5 name can NEVER be labelled a supplier. The engine says so in the row.

THE MATH (event clock, beta-stripped, materiality-weighted)
  expected_move = catalyst_move × tier_weight × edge_confidence × materiality
  realized_ex_beta = move_since_catalyst − beta × SPY_move_since_catalyst
  residual = expected − realized_ex_beta      → the un-priced gap, in points
  capture  = realized_ex_beta / expected      → <0.33 UNPRICED · >1.5 OVERSHOT (chase guard)
  materiality = f(order_value_usd × tier_capture_share / beneficiary_revenue)
    — a $60B order is transformative for a $9B-revenue name and noise for a $4T one.
      Nobody prices that difference at the open. That is the edge.

GUARDS
  earnings ≤3d (the Nokia-reports-Thursday trap) · 5d run >15% (already chased) ·
  immaterial read-through (<1% of revenue) · illiquid (<$3M/day) · unconfirmed edge.

DATA — 100% real, zero synthetic. Degrades loudly, never fabricates.
  Polygon full-market snapshot (premarket/last) + grouped-daily (whole-market history)
  FMP /stable news + earnings-calendar + profile (shortlist only)
  S3 siblings: supply-chain-graph (named edges) · polygon-related-graph (market-inferred)
              8k-filings (SEC confirmation) · universe (mcap/sector/industry) · industry-boom

OUTPUT   data/readthrough.json      (top_picks → signal-harvester → truth ledger)
SCHEDULE 21:20 UTC (after-hours catch) · 11:20 UTC (premarket) · 13:20 UTC (pre-open) M-F
PAGE     readthrough.html
Research/education only — not investment advice.
"""
try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # the day Massive refuses, the warehouse answers in its place (aws/shared/polygon_bankfirst + massive_standin)
    from polygon_bankfirst import install as _polygon_bankfirst_install
    _polygon_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json
import math
import os
import re
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import boto3

VERSION = "1.2.3"
REGION = "us-east-1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = "data/readthrough.json"
STATE_KEY = "data/readthrough-state.json"
S3 = boto3.client("s3", region_name=REGION)

POLY = os.environ.get("POLYGON_KEY") or os.environ.get("POLYGON_API_KEY", "")
FMP = os.environ.get("FMP_KEY") or os.environ.get("FMP_API_KEY", "")
TG_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN") or os.environ.get("TELEGRAM_TOKEN", "")
TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "")

UA = {"User-Agent": "Mozilla/5.0 (JustHodl readthrough)"}

# ── Tuning (all overridable by the invoke event) ────────────────────────────────
GAP_MIN_PCT = 6.0          # a catalyst must move its own name at least this much
MIN_PRICE = 2.0            # no sub-$2 tape
MIN_DOLLAR_VOL = 3_000_000  # $3M/day floor for a tradeable beneficiary
EXTREME_MOVE_PCT = 45.0    # above this, require corroboration (8-K or a $ figure)
MAX_CATALYSTS = 12         # deepest-moving, most material events only
MAX_BENEF_PER_EVENT = 22
SHORTLIST_CAP = 140        # per-ticker FMP enrichment budget

# ── Mechanism tiers ─────────────────────────────────────────────────────────────
# tier_weight  = how much of the catalyst's own move should rationally transmit
# capture_share = fraction of the ORDER VALUE that plausibly lands as this tier's revenue
TIERS = {
    "T1_DIRECT_SUPPLIER":       {"w": 1.00, "capture": 0.55, "label": "Direct supplier — sells into the order"},
    "T2_TIER2_INPUT":           {"w": 0.65, "capture": 0.15, "label": "Tier-2 input — supplies the supplier"},
    "T3_INFRASTRUCTURE":        {"w": 0.50, "capture": 0.08, "label": "Infrastructure — enables the buildout"},
    "T4_THEMATIC_SYMPATHY":     {"w": 0.35, "capture": 0.02, "label": "Thematic sympathy — unconfirmed supplier"},
    "T5_COMPETITOR_VALIDATION": {"w": 0.20, "capture": 0.00, "label": "Competitor — TAM validated, no revenue"},
}
TIER_ORDER = list(TIERS.keys())

# Per-event tier caps (ops 3701). Without these an industry with 60 members
# floods the board with identical-score peers — 22 rows of T5 software names
# for a datacenter capex story, all scoring exactly the same. The cap is
# tightest where the mechanism is weakest.
TIER_CAPS = {"T1_DIRECT_SUPPLIER": 12, "T2_TIER2_INPUT": 8,
             "T3_INFRASTRUCTURE": 8, "T4_THEMATIC_SYMPATHY": 6,
             "T5_COMPETITOR_VALIDATION": 5}

THEME_INFRA = {
    "Servers/EMS": ("Power/Cooling/Grid", "Networking/Optical"),
    "Neocloud/AI-DC": ("Power/Cooling/Grid", "Networking/Optical"),
    "Hyperscaler": ("Power/Cooling/Grid", "Networking/Optical"),
    "AI Compute": ("Power/Cooling/Grid", "Networking/Optical"),
    "Foundry": ("Semicap", "Memory/Packaging"),
    "Memory/Packaging": ("Semicap",),
    "Auto/EV/Materials": ("Automation/Power-semi",),
    "Aero/Defense": ("Machinery/Rail",),
}

# ── FLOW CONSERVATION (ops 3707) ────────────────────────────────────────────
# Until now materiality applied the FULL tier capture share to EVERY named
# supplier, so a $60B order with 12 T1 names was counted twelve times. Dollars
# can only be spent once. The tier's capture share is now SPLIT across the named
# suppliers in proportion to their place in the bill of materials.
BOM_CLASS_WEIGHT = (
    ("gpu", 6.0), ("accelerator", 6.0),
    ("dram", 2.0), ("hbm", 2.0), ("memory", 2.0),
    ("cpu", 1.0), ("server", 1.0), ("ai servers", 1.0),
    ("networking", 0.9), ("switching", 0.9),
    ("storage", 0.8), ("hdd", 0.8), ("ssd", 0.8),
    ("optical", 0.7), ("interconnect", 0.7), ("aec", 0.7), ("connectivity", 0.7),
    ("cooling", 0.6), ("power", 0.6), ("enclosure", 0.6), ("switchgear", 0.6),
    ("grid", 0.5), ("construction", 0.5), ("epc", 0.5),
    ("connector", 0.3), ("substrate", 0.3),
    ("equipment", 0.35), ("materials", 0.35), ("test", 0.3), ("metrology", 0.3),
    ("eda", 0.15), ("design tools", 0.15), (" ip", 0.15), ("software", 0.15),
)


def bom_weight(why):
    w = (why or "").lower()
    for kw, val in BOM_CLASS_WEIGHT:
        if kw in w:
            return val
    return 0.5


def assign_capture(rows, cat):
    """Split each tier's capture share across its named suppliers by BOM weight.
    A supplier explicitly named in the release gets double weight — that is the
    one piece of vendor-mix evidence the market actually gets."""
    text = f"{cat.get('headline') or ''}".lower()
    by_tier = {}
    for row in rows:
        by_tier.setdefault(row["tier"], []).append(row)
    for tier, rs in by_tier.items():
        base = TIERS[tier]["capture"]
        ws = []
        for row in rs:
            w = bom_weight(row.get("why"))
            named = row["ticker"].lower() in text
            if named:
                w *= 2.0
                row["named_in_release"] = True
            ws.append(w)
        tot = sum(ws) or 1.0
        for row, w in zip(rs, ws):
            row["bom_weight"] = w
            row["capture_share"] = round(base * w / tot, 5)
            row["n_at_tier"] = len(rs)


# Not every tier-2 input captures the same share of an order. EDA seats and test
# equipment do not scale with server units the way memory and optics do.
REL_CAPTURE_MOD = (
    ("eda", 0.15), ("design tools", 0.15), (" ip", 0.20), ("software", 0.20),
    ("test", 0.40), ("metrology", 0.40), ("inspection", 0.40),
    ("equipment", 0.50), ("subsystems", 0.50), ("materials", 0.50),
    ("litho", 0.55), ("etch", 0.55), ("deposition", 0.55),
)

EDGE_CONF = {"curated_mutual": 1.00, "curated_one_way": 0.85,
             "curated_none": 0.70, "polygon_related": 0.60, "industry_peer": 0.45}

# ── Catalyst taxonomy. propagate = how strongly this event type implies SPEND ───
CATALYST_TYPES = [
    ("BACKLOG_ORDERS", 1.00, ("backlog", "new orders", "order book", "bookings",
                              "record orders", "orders worth", "order intake", "orders totaling",
                              "orders topped", "orders exceeded", "orders reached",
                              "backlog of", "record backlog", "order backlog",
                              "books $", "booked $", "preliminary business update")),
    ("MEGA_CONTRACT", 0.95, ("awarded", "wins contract", "contract worth", "purchase order",
                             "agreement to supply", "supply agreement", "multi-year deal",
                             "signs deal", "selects", "partnership with")),
    ("CAPACITY_EXPANSION", 0.85, ("expand capacity", "new fab", "gigawatt", "capex",
                                  "capital expenditure", "build out", "data center build",
                                  "breaks ground", "new plant", "megawatt")),
    ("GUIDANCE_RAISE", 0.70, ("raises guidance", "raised guidance", "boosts outlook",
                              "lifts outlook", "raises forecast", "raises outlook",
                              "above consensus guidance", "sees revenue above")),
    ("EARNINGS_BEAT", 0.50, ("beats", "tops estimates", "earnings beat", "revenue beat",
                             "results beat", "smashes")),
    ("PRODUCT_LAUNCH", 0.40, ("launches", "unveils", "introduces", "announces new")),
    ("MA", 0.30, ("to acquire", "acquisition of", "merger", "takeover", "agrees to buy")),
    ("REGULATORY", 0.25, ("fda", "approval", "clearance", "authorization")),
]
# Capital-structure / mechanical events. These move a tape hard and mean NOTHING
# for a supply chain — a second-step conversion, a raise, a split. Hard-excluded
# before classification so they can never become a propagating catalyst.
STRUCTURAL_EXCLUDE = (
    "second step conversion", "second-step conversion", "stock offering",
    "public offering", "secondary offering", "rights offering", "at-the-market",
    "shelf registration", "reverse split", "reverse stock split", "forward split",
    "stock split", "share consolidation", "conversion and", "direct offering",
    "registered direct", "warrant exercise", "convertible notes offering",
    "special dividend", "spin-off completion", "dividend declaration",
)

# A deal that falls apart is the opposite of a takeover: nothing is being bought, so nothing reaches a supply chain.
DEAL_OFF_RE = re.compile(r"\b(unwind\w*|unwound|terminat\w+ (?:of )?(?:the |its |their )?(?:\w+ ){0,3}(?:merger|acquisition|deal|agreement)|"
                         r"(?:merger|acquisition|deal|takeover)(?: \w+){0,3} (?:terminated|collapses?|collapsed|falls? through|fell through|"
                         r"called off|scrapped|abandoned|cancell?ed)|calls? off|walks? away from)\b", re.I)

MONEY_RE = re.compile(
    r"\$\s?([\d][\d,]*\.?\d*)\s*(trillion|billion|bn\b|b\b|million|mm\b|m\b)", re.I)
MONEY_MULT = {"trillion": 1e12, "billion": 1e9, "bn": 1e9, "b": 1e9,
              "million": 1e6, "mm": 1e6, "m": 1e6}


# ═══════════════════════════ HTTP / S3 plumbing ═════════════════════════════════
def http(url, timeout=25, retries=2):
    last = None
    for i in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(0.6 * (i + 1))
    raise RuntimeError(f"http failed {url[:80]}: {last}")


def jget(url, timeout=25, retries=2):
    return json.loads(http(url, timeout, retries))


def s3_json(key):
    """Read a sibling engine's published output. None (never fake) on failure."""
    try:
        return json.loads(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception as e:  # noqa: BLE001
        print(f"[s3] MISS {key}: {str(e)[:90]}")
        return None


def num(v):
    try:
        f = float(v)
        return f if f == f and abs(f) != float("inf") else None
    except Exception:  # noqa: BLE001
        return None


def pick(d, *keys):
    for k in keys:
        if isinstance(d, dict) and d.get(k) not in (None, "", 0):
            v = num(d.get(k))
            if v is not None:
                return v
    return None


# ═══════════════════════════ Market tape (whole market, few calls) ══════════════
def snapshot():
    """One call → every US ticker's last price incl. extended hours + prev close."""
    if not POLY:
        return {}, "no POLYGON_KEY"
    try:
        d = jget("https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers"
                 f"?apiKey={POLY}", timeout=50)
    except Exception as e:  # noqa: BLE001
        return {}, f"snapshot failed: {str(e)[:80]}"
    out = {}
    for t in d.get("tickers", []) or []:
        sym = t.get("ticker")
        if not sym:
            continue
        day, prev, mn = t.get("day") or {}, t.get("prevDay") or {}, t.get("min") or {}
        lt = t.get("lastTrade") or {}
        pc = num(prev.get("c"))
        # EXTENDED-HOURS AWARE (ops 3705). min.c is the most recent minute bar in
        # ANY session — premarket, regular, after-hours. day.c freezes at the 4pm
        # close, so preferring it blinds the engine to after-hours order prints,
        # which is the single case this engine exists to catch.
        last = num(lt.get("p")) or num(mn.get("c")) or num(day.get("c")) or pc
        if not pc or not last or pc <= 0:
            continue
        reg = num(day.get("c"))
        poly_chg = num(t.get("todaysChangePerc"))   # Polygon's own extended-aware calc
        chg = poly_chg if poly_chg is not None else (last / pc - 1.0) * 100.0
        reg_chg = ((reg / pc - 1.0) * 100.0) if reg else None
        out[sym] = {
            "last": last, "prev_close": pc, "chg_pct": chg,
            "regular_close": reg, "chg_regular_pct": reg_chg,
            "chg_extended_pct": (chg - reg_chg) if reg_chg is not None else None,
            "dollar_vol": (num(prev.get("v")) or 0) * pc,
            "session_vol": num(day.get("v")) or 0,
        }
    return out, None


def grouped_day(ds):
    try:
        d = jget("https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/"
                 f"{ds}?adjusted=true&apiKey={POLY}", timeout=40)
        return ds, {r["T"]: r["c"] for r in (d.get("results") or []) if r.get("c")}
    except Exception:  # noqa: BLE001
        return ds, {}


def market_history(days_back=9):
    """Whole-market daily closes for the last ~9 calendar days in <=9 calls."""
    cal = [(date.today() - timedelta(days=i)).isoformat() for i in range(1, days_back + 1)]
    hist = {}
    with ThreadPoolExecutor(max_workers=9) as ex:
        for ds, mp in ex.map(grouped_day, cal):
            if mp:
                hist[ds] = mp
    return dict(sorted(hist.items()))  # oldest → newest


def close_on_or_before(hist, sym, iso_day):
    """Last real close at or before iso_day — the pre-catalyst anchor."""
    best = None
    for ds in hist:
        if ds <= iso_day and sym in hist[ds]:
            best = hist[ds][sym]
    return best


# ═══════════════════════════ Catalyst detection ═════════════════════════════════
def fmp_news(sym):
    if not FMP:
        return []
    q = urllib.parse.quote(sym)
    for path in (f"news/stock?symbols={q}&limit=12",
                 f"news/press-releases?symbols={q}&limit=8"):
        try:
            d = jget(f"https://financialmodelingprep.com/stable/{path}&apikey={FMP}", timeout=18)
            if isinstance(d, list) and d:
                return d
        except Exception:  # noqa: BLE001
            continue
    return []


def classify(text):
    t = (text or "").lower()
    if DEAL_OFF_RE.search(t):
        return "UNCLASSIFIED", 0.30
    for name, prop, keys in CATALYST_TYPES:
        if any(k in t for k in keys):
            return name, prop
    return "UNCLASSIFIED", 0.30


def extract_order_value(text):
    """Largest $ figure in the headline/body → the size of the spend."""
    best = None
    for amt, unit in MONEY_RE.findall(text or ""):
        try:
            v = float(amt.replace(",", "")) * MONEY_MULT[unit.lower().strip()]
        except Exception:  # noqa: BLE001
            continue
        if best is None or v > best:
            best = v
    return best


def anchor_day(published, fallback):
    """Pre-catalyst anchor session. FMP stamps ET: >=16:00 means the release
    landed after the close, so that day's close is still 'before' the news."""
    try:
        d = (published or "")[:10]
        hh = int((published or "")[11:13])
        if not d:
            return fallback
        if hh >= 16:
            return d
        return (date.fromisoformat(d) - timedelta(days=1)).isoformat()
    except Exception:  # noqa: BLE001
        return (published or "")[:10] or fallback


def hours_since(iso):
    try:
        s = (iso or "").replace("Z", "+00:00").replace(" ", "T")
        dt = datetime.fromisoformat(s[:25])
        if not dt.tzinfo:
            dt = dt.replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - dt).total_seconds() / 3600.0
    except Exception:  # noqa: BLE001
        return None


def find_catalysts(tape, univ_meta, filings_by_ticker):
    """Gappers with a NAMEABLE, SPEND-IMPLYING catalyst in the last 48h."""
    cands = []
    for sym, q in tape.items():
        if len(sym) > 5 or not sym.isalpha():
            continue
        if q["prev_close"] < MIN_PRICE or q["dollar_vol"] < MIN_DOLLAR_VOL:
            continue
        # POSITIVE ONLY: a surge is a claim on the chain. A collapse is
        # contagion — a different engine's job, not a beneficiary board.
        if q["chg_pct"] < GAP_MIN_PCT:
            continue
        cands.append((q["chg_pct"] * math.log1p(q["dollar_vol"]), sym, q))
    cands.sort(reverse=True)
    by_liq = sorted(cands, key=lambda x: -x[2]["dollar_vol"])[:25]
    seen, merged = set(), []
    for it in cands[:40] + by_liq:
        if it[1] not in seen:
            seen.add(it[1])
            merged.append(it)
    cands = merged

    def enrich(item):
        _, sym, q = item
        news = fmp_news(sym)
        best = None
        for n in news:
            title = n.get("title") or n.get("text") or ""
            body = (n.get("text") or "")[:600]
            pub = n.get("publishedDate") or n.get("date") or ""
            age = hours_since(pub)
            if age is None or age > 48:
                continue
            blob = f"{title} {body}".lower()
            if any(x in blob for x in STRUCTURAL_EXCLUDE):
                continue  # capital-structure event — never propagates
            ctype, prop = classify(f"{title} {body}")
            if ctype == "UNCLASSIFIED":
                continue
            val = extract_order_value(f"{title} {body}")
            rank = (prop, val or 0)
            if best is None or rank > best["rank"]:
                best = {"rank": rank, "type": ctype, "propagation": prop,
                        "order_value_usd": val, "headline": title[:240],
                        "published": pub, "age_h": round(age, 1),
                        "source": n.get("site") or n.get("publisher") or "fmp"}
        if best is None:
            return None
        # Extreme-move corroboration gate: a >45% move needs either an SEC 8-K on
        # the tape or an explicit dollar figure in the release. Otherwise it is
        # unverified and does not get to move 22 other tickers.
        f8k = filings_by_ticker.get(sym)
        if q["chg_pct"] >= EXTREME_MOVE_PCT and not (f8k or best.get("order_value_usd")):
            print(f"[skip] {sym} {q['chg_pct']:.1f}% — extreme move, no 8-K and no $ figure")
            return None
        best.update({
            "ticker": sym, "move_pct": round(q["chg_pct"], 2),
            "move_regular_pct": (round(q["chg_regular_pct"], 2)
                                 if q.get("chg_regular_pct") is not None else None),
            "move_extended_pct": (round(q["chg_extended_pct"], 2)
                                  if q.get("chg_extended_pct") is not None else None),
            "price": q["last"], "prev_close": q["prev_close"],
            "dollar_vol": int(q["dollar_vol"]),
            "market_cap": (univ_meta.get(sym) or {}).get("mcap"),
            "sector": (univ_meta.get(sym) or {}).get("sector"),
            "industry": (univ_meta.get(sym) or {}).get("industry"),
            "sec_8k_confirm": bool(f8k), "sec_8k": f8k,
        })
        best.pop("rank", None)
        return best

    out = []
    with ThreadPoolExecutor(max_workers=10) as ex:
        for r in ex.map(enrich, cands):
            if r:
                out.append(r)
    out.sort(key=lambda x: (x["propagation"], x.get("order_value_usd") or 0,
                            x["move_pct"]), reverse=True)
    return out[:MAX_CATALYSTS]


# ═══════════════════════════ Beneficiary graph ══════════════════════════════════
def build_graph(scg, related, univ_meta):
    """suppliers_of / customers_of / peers / theme — from REAL published siblings."""
    suppliers_of, customers_of, conf = {}, {}, {}
    theme = {}
    for e in ((scg or {}).get("edges") or []):
        s, c = e.get("supplier"), e.get("customer")
        if not s or not c:
            continue
        src = e.get("source") or "curated"
        cf = ("polygon_related" if src == "polygon"
              else f"curated_{e.get('confirm') or 'none'}")
        suppliers_of.setdefault(c, []).append((s, e.get("relationship") or "", cf))
        customers_of.setdefault(s, []).append((c, e.get("relationship") or "", cf))
        conf[(s, c)] = cf
    for n in ((scg or {}).get("nodes") or []):
        if n.get("ticker"):
            theme[n["ticker"]] = n.get("theme")

    peers = {}
    rel = (related or {}).get("related") or (related or {}).get("graph") or {}
    if isinstance(rel, dict):
        for k, v in rel.items():
            if isinstance(v, list):
                peers[k] = [x for x in v if isinstance(x, str)][:12]

    by_industry = {}
    for sym, m in univ_meta.items():
        ind = (m or {}).get("industry")
        if ind:
            by_industry.setdefault(ind, []).append(sym)
    return suppliers_of, customers_of, conf, theme, peers, by_industry


def beneficiaries_for(cat, g, tape, univ_meta):
    """Tiered candidate set for ONE catalyst. Dedupe keeps the STRONGEST tier."""
    suppliers_of, customers_of, _conf, theme, peers, by_industry = g
    sym = cat["ticker"]
    found = {}

    def add(t, tier, why, econf, named):
        if t == sym or t not in tape:
            return
        q = tape[t]
        if q["prev_close"] < MIN_PRICE or q["dollar_vol"] < MIN_DOLLAR_VOL:
            return
        cur = found.get(t)
        if cur and TIER_ORDER.index(cur["tier"]) <= TIER_ORDER.index(tier):
            return
        found[t] = {"ticker": t, "tier": tier, "why": why,
                    "edge_confidence": EDGE_CONF.get(econf, 0.5),
                    "edge_source": econf, "named_edge": named}

    # T1 — its own NAMED suppliers (they sell into the order). A Polygon-inferred
    # edge is co-movement, not a vendor relationship, so it can never enter a
    # revenue tier — it is demoted to sympathy and labelled as such.
    for s, rel, cf in suppliers_of.get(sym, []):
        if cf == "polygon_related":
            add(s, "T4_THEMATIC_SYMPATHY",
                "market-inferred co-movement link — NOT a named supplier", cf, False)
        else:
            add(s, "T1_DIRECT_SUPPLIER", f"named supplier to {sym} ({rel or 'supply'})", cf, True)
    # T2 — suppliers of those suppliers (BOM tier). Curated edges only, both hops:
    # an inferred link at either hop makes the chain a guess, not a bill of materials.
    for s, _rel, cf in suppliers_of.get(sym, []):
        if cf == "polygon_related":
            continue
        for s2, rel2, cf2 in suppliers_of.get(s, []):
            if cf2 == "polygon_related":
                continue
            add(s2, "T2_TIER2_INPUT", f"supplies {s}, a named supplier to {sym} ({rel2 or 'input'})",
                cf2, True)
    # T3 — the enabling layer the buildout needs. That is an ADJACENT theme
    # (power, cooling, optical), not the catalyst's own theme: an AI-server
    # order does not read through to other server assemblers, it reads through
    # to the people who power and connect the racks.
    th = theme.get(sym)
    if th:
        infra = THEME_INFRA.get(th, (th,))
        for t, mtheme in theme.items():
            if mtheme in infra and t != sym and t not in found:
                add(t, "T3_INFRASTRUCTURE",
                    f"{mtheme} — the layer a {th} buildout has to buy", "curated_none", True)
    # T4 — market-inferred related names (co-movement / co-mention, NOT suppliers)
    for t in peers.get(sym, []):
        add(t, "T4_THEMATIC_SYMPATHY",
            "market-inferred peer (Polygon related-companies) — no confirmed supply link",
            "polygon_related", False)
    # T5 — same-industry competitors: TAM validated, no revenue transfer
    ind = (univ_meta.get(sym) or {}).get("industry")
    if ind:
        for t in by_industry.get(ind, [])[:60]:
            add(t, "T5_COMPETITOR_VALIDATION",
                f"same industry ({ind}) — demand validated, not supplied", "industry_peer", False)

    rows = list(found.values())
    cat_mc = cat.get("market_cap") or 0

    def _rank(r):
        t = r["ticker"]
        if r["tier"] in ("T4_THEMATIC_SYMPATHY", "T5_COMPETITOR_VALIDATION"):
            # No revenue transfer in these tiers, so liquidity is the wrong sort —
            # it just surfaces the biggest names in the industry. A comparable is
            # useful when it is comparable IN SIZE: a $4T mega-cap does not re-rate
            # on a mid-cap's capex print. Closest-in-size first.
            mc = (univ_meta.get(t) or {}).get("mcap")
            if mc and cat_mc:
                return abs(math.log(mc / cat_mc))
            return 99.0
        return -tape[t]["dollar_vol"]   # revenue tiers: most tradeable first

    out_rows = []
    for tier in TIER_ORDER:
        tier_rows = sorted([r for r in rows if r["tier"] == tier], key=_rank)
        out_rows.extend(tier_rows[:TIER_CAPS.get(tier, 99)])
    return out_rows[:MAX_BENEF_PER_EVENT]


# ═══════════════════════════ Shortlist enrichment ═══════════════════════════════
def fmp_profile(sym):
    if not FMP:
        return sym, {}
    try:
        d = jget("https://financialmodelingprep.com/stable/profile"
                 f"?symbol={urllib.parse.quote(sym)}&apikey={FMP}", timeout=15)
        r = d[0] if isinstance(d, list) and d else {}
        return sym, {"mcap": pick(r, "marketCap", "mktCap"), "beta": pick(r, "beta"),
                     "sector": r.get("sector"), "industry": r.get("industry"),
                     "company": r.get("companyName")}
    except Exception:  # noqa: BLE001
        return sym, {}


def fmp_revenue(sym):
    if not FMP:
        return sym, None
    for path in (f"key-metrics-ttm?symbol={urllib.parse.quote(sym)}",
                 f"income-statement?symbol={urllib.parse.quote(sym)}&limit=1"):
        try:
            d = jget(f"https://financialmodelingprep.com/stable/{path}&apikey={FMP}", timeout=15)
            r = d[0] if isinstance(d, list) and d else {}
            v = pick(r, "revenue", "revenueTTM", "revenuePerShareTTM")
            if v and v > 1e6:
                return sym, v
        except Exception:  # noqa: BLE001
            continue
    return sym, None


def fmp_days_to_earnings(sym):
    if not FMP:
        return sym, None
    try:
        # by company: earnings-calendar ignores `symbol` and lists every company, so each name seemed to report today
        d = jget("https://financialmodelingprep.com/stable/earnings"
                 f"?symbol={urllib.parse.quote(sym)}&apikey={FMP}", timeout=15)
        today = date.today()
        best = None
        for r in (d if isinstance(d, list) else []):
            if str(r.get("symbol") or "").upper() != sym.upper():
                continue
            ds = (r.get("date") or "")[:10]
            try:
                dd = (date.fromisoformat(ds) - today).days
            except Exception:  # noqa: BLE001
                continue
            if 0 <= dd <= 60 and (best is None or dd < best):
                best = dd
        return sym, best
    except Exception:  # noqa: BLE001
        return sym, None


# ═══════════════════════════ Diffusion scoring ══════════════════════════════════
def materiality(order_value, tier, revenue, why="", capture_share=None):
    """How much could this order actually MOVE this company's P&L?
    capture_share is the FLOW-CONSERVED slice of the order this name can win —
    the tier share divided among that tier's named suppliers by BOM weight."""
    if not order_value or not revenue or revenue <= 0:
        return 0.50, "unknown — order size or revenue unavailable", None
    cap = capture_share if capture_share is not None else TIERS[tier]["capture"]
    implied = order_value * cap
    share = implied / revenue
    m = min(1.0, 0.20 + 0.80 * min(1.0, share / 0.50))
    return (round(m, 3),
            f"~${implied/1e9:.1f}B of the order plausibly lands here = "
            f"{share * 100:.1f}% of TTM revenue",
            implied)


def score_row(row, cat, tape, hist, meta, spy_move, cat_day):
    t = row["ticker"]
    q = tape[t]
    tier = row["tier"]
    tw = TIERS[tier]["w"]
    anchor = close_on_or_before(hist, t, cat_day)
    move = ((q["last"] / anchor - 1.0) * 100.0) if anchor else q["chg_pct"]
    beta = (meta.get(t) or {}).get("beta") or 1.0
    realized = move - beta * spy_move

    mat, mat_note, implied_usd = materiality(
        cat.get("order_value_usd"), tier, (meta.get(t) or {}).get("revenue"),
        row.get("why"), row.get("capture_share"))
    expected = cat["move_pct"] * tw * row["edge_confidence"] * mat * cat["propagation"]
    residual = expected - realized
    capture = (realized / expected) if expected and abs(expected) > 0.01 else None

    if capture is None:
        status = "NO_SIGNAL"
    elif capture < 0.33 and residual >= 1.5:
        status = "UNPRICED"
    elif capture < 0.90:
        status = "PARTIAL"
    elif capture <= 1.50:
        status = "PRICED"
    else:
        status = "OVERSHOT"

    # 5-day run — have they already chased it?
    closes = [hist[d][t] for d in hist if t in hist[d]]
    run5 = ((q["last"] / closes[0] - 1.0) * 100.0) if len(closes) >= 4 else None

    flags = []
    if not row["named_edge"]:
        flags.append("UNCONFIRMED_EDGE — sympathy/validation only, not a proven supplier")
    d2e = (meta.get(t) or {}).get("days_to_earnings")
    if d2e is not None and d2e <= 3:
        flags.append(f"EVENT_RISK — reports in {d2e}d; the print, not the read-through, sets the next move")
    if run5 is not None and run5 > 15:
        flags.append(f"ALREADY_RAN — +{run5:.1f}% over 5 sessions")
    if mat < 0.30:
        flags.append("IMMATERIAL_READ_THROUGH — order is small vs this company's revenue")
    if q["dollar_vol"] < MIN_DOLLAR_VOL * 2:
        flags.append("THIN_LIQUIDITY")
    if status == "OVERSHOT":
        flags.append("CHASE_GUARD — already moved more than the mechanism justifies")

    base = 100.0 * (0.40 * tw
                    + 0.25 * max(0.0, min(1.0, 1.0 - (capture if capture is not None else 1.0)))
                    + 0.20 * mat
                    + 0.15 * row["edge_confidence"])
    for f in flags:
        head = f.split(" ")[0]
        base *= {"EVENT_RISK": 0.85, "ALREADY_RAN": 0.85, "IMMATERIAL_READ_THROUGH": 0.80,
                 "THIN_LIQUIDITY": 0.70, "CHASE_GUARD": 0.45, "UNCONFIRMED_EDGE": 0.90}.get(head, 1.0)
    if status in ("PRICED", "OVERSHOT", "NO_SIGNAL"):
        base *= 0.5

    row.update({
        "company": (meta.get(t) or {}).get("company"),
        "tier_label": TIERS[tier]["label"],
        "price": round(q["last"], 2),
        "move_since_catalyst_pct": round(move, 2),
        "beta": round(beta, 2),
        "realized_ex_beta_pct": round(realized, 2),
        "expected_move_pct": round(expected, 2),
        "residual_pct": round(residual, 2),
        "capture_ratio": (round(capture, 2) if capture is not None else None),
        "status": status,
        "materiality": mat, "materiality_note": mat_note,
        "capture_share": row.get("capture_share"),
        "bom_weight": row.get("bom_weight"),
        "n_at_tier": row.get("n_at_tier"),
        "implied_order_usd": (round(implied_usd) if implied_usd else None),
        "named_in_release": bool(row.get("named_in_release")),
        "run_5d_pct": (round(run5, 1) if run5 is not None else None),
        "days_to_earnings": d2e,
        "dollar_vol": int(q["dollar_vol"]),
        "market_cap": (meta.get(t) or {}).get("mcap"),
        "revenue_ttm": (meta.get(t) or {}).get("revenue"),
        "flags": flags,
        "catch_up_score": round(max(0.0, min(100.0, base)), 1),
        "catalyst_ticker": cat["ticker"],
        "catalyst_type": cat["type"],
        "anchor_close": anchor,
    })
    return row


SNAP_KEY = "readthrough/consensus-snapshots.json"

# Analysts do not revise within hours of a print. Below this many days after
# the catalyst, "consensus has not moved" is trivially true and carries no
# information — the board says so instead of dressing it up as an edge.
CONSENSUS_LAG_DAYS = 3


def load_analyst_actions():
    """Dated sell-side actions per ticker. Day-one observable, unlike revisions."""
    aa = s3_json("data/analyst-actions.json") or {}
    per, covered = {}, set()
    for key, w in (("upgrades", 1), ("pt_raises", 1), ("guidance_raises", 1),
                   ("downgrades", -1), ("pt_cuts", -1), ("guidance_cuts", -1)):
        for row in (aa.get(key) or []):
            t = row.get("ticker") or row.get("symbol")
            if not t:
                continue
            covered.add(t)
            d = str(row.get("date") or row.get("publishedDate")
                    or row.get("published_date") or row.get("newsPublishedDate") or "")[:10]
            per.setdefault(t, []).append({
                "kind": key, "w": w, "date": d,
                "analyst": row.get("analyst") or row.get("gradingCompany")
                or row.get("newsPublisher"),
                "pt_pct": num(row.get("pt_pct")),
            })
    for row in (aa.get("most_bullish") or []):
        if row.get("ticker"):
            covered.add(row["ticker"])
    return per, covered, aa.get("generated_at")


def consensus_snapshot(shortlist, meta):
    """Self-building ledger of FY+1 revenue consensus, so revision deltas accrue
    for names that are nowhere near an earnings date."""
    prev = s3_json(SNAP_KEY) or {}
    today = date.today().isoformat()
    cur, deltas = {}, {}

    def one(sym):
        if not FMP:
            return sym, None
        try:
            d = jget("https://financialmodelingprep.com/stable/analyst-estimates"
                     f"?symbol={urllib.parse.quote(sym)}&period=annual&limit=3"
                     f"&apikey={FMP}", timeout=15)
            rows = [x for x in (d or []) if isinstance(x, dict)]
            if not rows:
                return sym, None
            yr = str(date.today().year + 1)
            pick_row = next((x for x in rows if str(x.get("date", ""))[:4] == yr), rows[0])
            return sym, pick(pick_row, "revenueAvg", "estimatedRevenueAvg", "revenue")
        except Exception:  # noqa: BLE001
            return sym, None

    with ThreadPoolExecutor(max_workers=12) as ex:
        for sym, v in ex.map(one, shortlist):
            if v:
                cur[sym] = v
                old = (prev.get(sym) or {}).get("rev")
                if old and old > 0:
                    deltas[sym] = {
                        "consensus_rev_delta_pct": round((v / old - 1.0) * 100.0, 2),
                        "consensus_baseline_date": (prev.get(sym) or {}).get("asof"),
                    }

    merged = dict(prev)
    for sym, v in cur.items():
        merged[sym] = {"rev": v, "asof": today}
    try:
        S3.put_object(Bucket=BUCKET, Key=SNAP_KEY,
                      Body=json.dumps(merged, default=str).encode(),
                      ContentType="application/json")
    except Exception as e:  # noqa: BLE001
        print(f"[snap] write failed: {str(e)[:90]}")
    print(f"[snap] consensus ledger {len(prev)} -> {len(merged)}, deltas={len(deltas)}")
    return deltas


def consensus_view(t, cat_day, fund, actions, covered, deltas):
    """Has the sell side reacted, and can we even see whether it has?"""
    acts = actions.get(t) or []
    since = [a for a in acts if a["date"] and a["date"] >= cat_day]
    net = sum(a["w"] for a in since)
    fund["analyst_actions_since_catalyst"] = len(since)
    fund["analyst_net_since_catalyst"] = net
    fund["analyst_actions"] = since[:4]
    dl = deltas.get(t) or {}
    fund.update(dl)

    moved = (fund.get("estimates_revised_since_catalyst") is True
             or net > 0
             or (dl.get("consensus_rev_delta_pct") or 0) > 0.5)
    dissent = (net < 0 or (dl.get("consensus_rev_delta_pct") or 0) < -0.5
               or fund.get("est_direction") == "DOWN")

    # Observability must be SPECIFIC to this name. Merely appearing somewhere in
    # the latest sell-side news feed means someone acted on it, not that we are
    # tracking it. Require a revision record, our own consensus delta, or a
    # dated action on this ticker.
    observed = (fund.get("est_direction") is not None or bool(dl) or bool(acts))
    fund["consensus_moved"] = bool(moved)
    fund["consensus_dissenting"] = bool(dissent)
    fund["consensus_observed"] = bool(observed)
    fund["sellside_feed_covers"] = t in covered

    try:
        fund["days_since_catalyst"] = (date.today() - date.fromisoformat(cat_day)).days
    except Exception:  # noqa: BLE001
        fund["days_since_catalyst"] = None
    return fund


def load_fundamentals():
    """Join the three fundamental sidecars this platform already publishes.
    A missing sidecar degrades the row to price-only. It never fabricates one."""
    bl = s3_json("data/backlog.json") or {}
    fo = s3_json("data/forward-orders.json") or {}
    er = s3_json("data/estimate-revisions.json") or {}
    backlog = bl.get("by_ticker") or {}

    fwd = {}
    for k in ("by_ticker", "results", "rankings", "top_picks", "all", "scored",
              "all_results", "top_25_by_score"):
        v = fo.get(k)
        if isinstance(v, dict):
            fwd.update(v)
        elif isinstance(v, list):
            for row in v:
                if isinstance(row, dict) and row.get("ticker"):
                    fwd.setdefault(row["ticker"], row)

    est = {}
    for k in ("upward_revisions", "downward_revisions", "signals", "strength_rows", "all"):
        for row in (er.get(k) or []):
            if isinstance(row, dict) and row.get("ticker"):
                est.setdefault(row["ticker"], row)

    missing = [n for n, v in (("backlog", backlog), ("forward-orders", fwd),
                              ("estimate-revisions", est)) if not v]
    return backlog, fwd, est, missing


def fundamental_row(t, implied_usd, cat_day, backlog, fwd, est, rev_ttm=None):
    """Is the claim already ON THE BOOKS, and has consensus caught up?

    The thesis in one line: a customer's newly announced backlog is a purchase
    order the supplier has not reported yet. If the supplier's last RPO filing
    PREDATES the catalyst, the implied dollars are provably not in that number.
    They land next print, and consensus has not modelled them.
    """
    b = backlog.get(t) or {}
    f = fwd.get(t) or {}
    e = est.get(t) or {}
    rpo = num(b.get("rpo")) or num(f.get("rpo_latest_usd"))
    asof = b.get("rpo_asof") or b.get("deferred_asof")
    out = {
        "rpo_usd": rpo,
        "rpo_asof": asof,
        "rpo_filed": b.get("rpo_filed") or b.get("deferred_filed"),
        "rpo_yoy": b.get("rpo_yoy"),
        "demand_accelerating": b.get("demand_accelerating"),
        "deferred_rev_usd": num(b.get("deferred_rev")),
        "fwd_orders_score": num(f.get("total_score")) or num(f.get("score")),
        "est_direction": e.get("direction"),
        "est_rev_pct": num(e.get("eps_rev_pct")),
        "est_rev_recent_pct": num(e.get("eps_rev_recent_pct")),
        "est_strength": num(e.get("estimate_strength")),
        "est_baseline_date": e.get("baseline_date"),
    }
    # Is the RPO denominator actually representative of this company's demand?
    # RPO is a SaaS/cloud/defense disclosure. A hardware name that files a token
    # RPO produces a huge, meaningless ratio. Require the disclosure to be both
    # MATERIAL (>=15% of TTM revenue) and CURRENT (filed within ~200 days).
    stale = None
    if asof:
        try:
            stale = (date.today() - date.fromisoformat(str(asof)[:10])).days
            out["rpo_stale_days"] = stale
        except Exception:  # noqa: BLE001
            pass
    material = (rpo is not None and rev_ttm and rev_ttm > 0 and rpo >= 0.15 * rev_ttm)
    current = (stale is not None and stale <= 200)
    out["rpo_representative"] = bool(material and current)
    if rpo is not None and not out["rpo_representative"]:
        out["rpo_unrepresentative"] = (
            ("token disclosure vs revenue" if not material else "")
            + ("; " if (not material and not current) else "")
            + (f"last filing {stale}d stale" if not current else ""))

    if implied_usd and rpo and rpo > 0 and out["rpo_representative"]:
        out["unbooked_vs_rpo"] = round(implied_usd / rpo, 3)
    elif implied_usd and out["deferred_rev_usd"] and current:
        out["unbooked_vs_deferred"] = round(implied_usd / out["deferred_rev_usd"], 3)

    if asof and cat_day and current:
        out["claim_predates_filing"] = bool(str(asof)[:10] < cat_day)

    bd = e.get("baseline_date")
    revised_up = (out["est_direction"] == "UP" and (out["est_rev_recent_pct"] or 0) > 0)
    if bd:
        out["estimates_revised_since_catalyst"] = bool(revised_up and str(bd)[:10] >= cat_day)
    else:
        out["estimates_revised_since_catalyst"] = (True if revised_up else None)
    return out


def pricing_quadrant(price_status, fund):
    """Price is a day trade. Estimates are a quarter trade. The names worth
    holding are the ones where NEITHER has moved yet."""
    price_open = price_status in ("UNPRICED", "PARTIAL")
    est_known = bool(fund.get("consensus_observed"))
    est_moved = bool(fund.get("consensus_moved"))
    has_backlog = bool(fund.get("rpo_representative"))

    # UNKNOWN IS NOT UNMOVED. TWICE_UNPRICED asserts that consensus has not
    # modelled the order — that requires actually observing consensus. Coverage
    # now comes from three places: estimate revisions, dated sell-side actions,
    # or a prior consensus snapshot to diff against.
    if not est_known:
        if price_open and has_backlog:
            return ("UNBOOKED_NO_CONSENSUS",
                    "order is not in the last filing, but no revision data to confirm "
                    "whether analysts have moved")
        return "PRICE_ONLY", "no revision coverage for this name, price signal only"
    if fund.get("consensus_dissenting"):
        return ("CONSENSUS_DISSENTING",
                "the sell side has moved the OTHER way since this catalyst - "
                "the read-through says buy and the analysts disagree")
    if price_open and not est_moved:
        age = fund.get("days_since_catalyst")
        if age is not None and age < CONSENSUS_LAG_DAYS:
            return ("CONSENSUS_NOT_DUE_YET",
                    f"only {age}d since the catalyst - analysts have not had time to "
                    "revise, so silence here carries no information yet")
        return "TWICE_UNPRICED", "the tape has not paid for it and consensus has not modelled it"
    if price_open and est_moved:
        return "ESTIMATES_LEADING", "analysts moved first, the tape is the laggard here"
    if not price_open and not est_moved:
        return "PRICE_LEADING", "price moved with no estimate change, momentum without fundamentals"
    return "FULLY_PRICED", "price and consensus have both absorbed it"


def plain_english(r, cat):
    ov = cat.get("order_value_usd")
    size = f"${ov / 1e9:.0f}B " if ov and ov >= 1e9 else ""
    lead = {
        "T1_DIRECT_SUPPLIER": f"{r['ticker']} sells into that {size}order",
        "T2_TIER2_INPUT": f"{r['ticker']} supplies the parts that go into it",
        "T3_INFRASTRUCTURE": f"{r['ticker']} sells the power/cooling/interconnect the buildout needs",
        "T4_THEMATIC_SYMPATHY": f"{r['ticker']} is a same-theme name with no confirmed supply link",
        "T5_COMPETITOR_VALIDATION": f"{r['ticker']} competes with {cat['ticker']} — the print validates demand, it does not send revenue",
    }[r["tier"]]
    if r["status"] == "UNPRICED":
        tail = (f"mechanism says ~{r['expected_move_pct']:+.1f}%, tape has delivered "
                f"{r['realized_ex_beta_pct']:+.1f}% ex-beta — {r['residual_pct']:+.1f}pts unclaimed")
    elif r["status"] == "PARTIAL":
        tail = f"about {int((r['capture_ratio'] or 0) * 100)}% of the read-through is in the price"
    elif r["status"] == "OVERSHOT":
        tail = "already moved more than the mechanism justifies — this is the chase, not the edge"
    else:
        tail = "the read-through is in the price"
    return f"{lead}; {tail}."


# ═══════════════════════════ Telegram ═══════════════════════════════════════════
def telegram(text):
    if not (TG_TOKEN and TG_CHAT):
        return False
    try:
        body = urllib.parse.urlencode({"chat_id": TG_CHAT, "text": text,
                                       "parse_mode": "HTML",
                                       "disable_web_page_preview": "true"}).encode()
        req = urllib.request.Request(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                                     data=body, headers=UA)
        urllib.request.urlopen(req, timeout=12).read()
        return True
    except Exception as e:  # noqa: BLE001
        print(f"[tg] {str(e)[:90]}")
        return False


# ═══════════════════════════ Handler ════════════════════════════════════════════
def lambda_handler(event=None, context=None):
    t0 = time.time()
    ev = event or {}
    global GAP_MIN_PCT
    GAP_MIN_PCT = float(ev.get("gap_min_pct", GAP_MIN_PCT))
    degraded = []

    tape, err = snapshot()
    if err:
        degraded.append(err)
    if not tape:
        payload = {"engine": "justhodl-readthrough", "version": VERSION, "ok": False,
                   "generated_at": datetime.now(timezone.utc).isoformat(),
                   "status": "DEGRADED", "degraded": degraded or ["no market tape"],
                   "events": [], "beneficiaries": [], "unpriced": [], "top_picks": []}
        S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(payload).encode(),
                      ContentType="application/json", CacheControl="max-age=60")
        return {"statusCode": 500, "body": json.dumps({"ok": False, "degraded": degraded})}

    hist = market_history()
    if len(hist) < 3:
        degraded.append(f"thin grouped-daily history ({len(hist)} sessions)")

    # Siblings — real published state, never invented
    scg = s3_json("data/supply-chain-graph.json")
    related = s3_json("data/polygon-related-graph.json")
    universe = s3_json("data/universe.json")
    f8k = s3_json("data/8k-filings.json")
    boom = s3_json("data/industry-boom.json")
    for nm, v in (("supply-chain-graph", scg), ("polygon-related-graph", related),
                  ("universe", universe), ("8k-filings", f8k)):
        if not v:
            degraded.append(f"sibling missing: {nm}")

    univ_meta = {}
    for row in ((universe or {}).get("stocks") or (universe or {}).get("symbols") or []):
        if isinstance(row, dict) and row.get("symbol") or row.get("ticker"):
            s = row.get("symbol") or row.get("ticker")
            univ_meta[s] = {"mcap": pick(row, "marketCap", "mcap", "market_cap"),
                            "sector": row.get("sector"), "industry": row.get("industry"),
                            "company": row.get("companyName") or row.get("name")}

    filings_by_ticker = {}
    for f in ((f8k or {}).get("filings") or []):
        if f.get("ticker"):
            filings_by_ticker.setdefault(f["ticker"], {
                "items": f.get("items"), "filed_at": f.get("filed_at"),
                "url": f.get("primary_url")})

    cats = find_catalysts(tape, univ_meta, filings_by_ticker)
    if not cats:
        payload = {"engine": "justhodl-readthrough", "version": VERSION, "ok": True,
                   "generated_at": datetime.now(timezone.utc).isoformat(),
                   "status": "QUIET", "degraded": degraded,
                   "note": (f"No name gapped >={GAP_MIN_PCT}% on a spend-implying catalyst "
                            "in the last 48h. Quiet tape is a real answer."),
                   "events": [], "beneficiaries": [], "unpriced": [], "top_picks": [],
                   "elapsed_s": round(time.time() - t0, 1)}
        S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(payload).encode(),
                      ContentType="application/json", CacheControl="max-age=120")
        print("[readthrough] QUIET — no qualifying catalysts")
        return {"statusCode": 200, "body": json.dumps({"ok": True, "events": 0})}

    g = build_graph(scg, related, univ_meta)

    # candidate sets per event
    per_event = {c["ticker"]: beneficiaries_for(c, g, tape, univ_meta) for c in cats}
    shortlist = sorted({r["ticker"] for rows in per_event.values() for r in rows}
                       | {c["ticker"] for c in cats})[:SHORTLIST_CAP]

    meta = {s: dict(univ_meta.get(s) or {}) for s in shortlist}
    with ThreadPoolExecutor(max_workers=12) as ex:
        for s, p in ex.map(fmp_profile, [s for s in shortlist if not meta.get(s, {}).get("mcap")]):
            meta.setdefault(s, {}).update({k: v for k, v in p.items() if v is not None})
        for s, rev in ex.map(fmp_revenue, shortlist):
            if rev:
                meta.setdefault(s, {})["revenue"] = rev
        for s, d2e in ex.map(fmp_days_to_earnings, shortlist):
            meta.setdefault(s, {})["days_to_earnings"] = d2e

    backlog_by, fwd_by, est_by, fund_missing = load_fundamentals()
    actions_by, act_covered, act_asof = load_analyst_actions()
    if not actions_by:
        fund_missing.append("analyst-actions")
    consensus_deltas = consensus_snapshot(shortlist, meta)
    for _m in fund_missing:
        degraded.append("fundamental sidecar missing: " + _m)

    spy_now = tape.get("SPY", {}).get("last")
    all_rows, events = [], []
    for cat in cats:
        cat_day = anchor_day(cat.get("published"),
                             (date.today() - timedelta(days=1)).isoformat())
        spy_anchor = close_on_or_before(hist, "SPY", cat_day)
        spy_move = ((spy_now / spy_anchor - 1.0) * 100.0) if (spy_now and spy_anchor) else 0.0
        cat["spy_move_since_pct"] = round(spy_move, 2)
        cat["anchor_day"] = cat_day

        rows = []
        assign_capture(per_event[cat["ticker"]], cat)   # flow conservation
        for r in per_event[cat["ticker"]]:
            try:
                sr = score_row(r, cat, tape, hist, meta, spy_move, cat_day)
                fund = fundamental_row(sr["ticker"], sr.get("implied_order_usd"),
                                       cat_day, backlog_by, fwd_by, est_by,
                                       (meta.get(sr["ticker"]) or {}).get("revenue"))
                fund = consensus_view(sr["ticker"], cat_day, fund, actions_by,
                                      act_covered, consensus_deltas)
                sr["fundamentals"] = fund
                q, qnote = pricing_quadrant(sr["status"], fund)
                sr["pricing_quadrant"] = q
                sr["quadrant_note"] = qnote
                if q == "TWICE_UNPRICED":
                    sr["catch_up_score"] = round(min(100.0, sr["catch_up_score"] * 1.15), 1)
                elif q == "UNBOOKED_NO_CONSENSUS":
                    sr["catch_up_score"] = round(min(100.0, sr["catch_up_score"] * 1.05), 1)
                elif q == "CONSENSUS_DISSENTING":
                    sr["catch_up_score"] = round(sr["catch_up_score"] * 0.55, 1)
                    sr["flags"].append(
                        "CONSENSUS_DISSENT - sell side moved down on this name since "
                        "the catalyst; the mechanism and the analysts disagree")
                elif q == "FULLY_PRICED":
                    sr["catch_up_score"] = round(sr["catch_up_score"] * 0.6, 1)
                if fund.get("claim_predates_filing"):
                    sr["flags"].append(
                        "UNBOOKED - last RPO filing is as of "
                        + str(fund.get("rpo_asof"))
                        + ", before this catalyst, so the implied order is not in that number")
                sr["thesis"] = plain_english(sr, cat)
                rows.append(sr)
            except Exception as e:  # noqa: BLE001
                print(f"[score] {r.get('ticker')}: {str(e)[:110]}")
        rows.sort(key=lambda x: -x["catch_up_score"])
        cat["n_beneficiaries"] = len(rows)
        cat["n_unpriced"] = sum(1 for x in rows if x["status"] == "UNPRICED")
        cat["order_value_str"] = (f"${cat['order_value_usd'] / 1e9:.1f}B"
                                  if cat.get("order_value_usd") else None)
        events.append(cat)
        all_rows.extend(rows)

    all_rows.sort(key=lambda x: -x["catch_up_score"])
    unpriced = [r for r in all_rows if r["status"] == "UNPRICED"]
    overshot = [r for r in all_rows if r["status"] == "OVERSHOT"][:12]

    top_picks = [{"ticker": r["ticker"], "score": r["catch_up_score"], "tier": r["tier"],
                  "status": r["status"], "catalyst": r["catalyst_ticker"],
                  "quadrant": r.get("pricing_quadrant"),
                  "implied_order_usd": r.get("implied_order_usd"),
                  "unbooked_vs_rpo": (r.get("fundamentals") or {}).get("unbooked_vs_rpo"),
                  "residual_pct": r["residual_pct"], "note": r["thesis"][:220]}
                 for r in unpriced
                 if r["tier"] in ("T1_DIRECT_SUPPLIER", "T2_TIER2_INPUT", "T3_INFRASTRUCTURE")
                 and r["catch_up_score"] >= 55
                 and r.get("pricing_quadrant") != "CONSENSUS_DISSENTING"][:15]

    ind_boom = {}
    for row in ((boom or {}).get("industries") or (boom or {}).get("league") or []):
        if isinstance(row, dict) and row.get("industry"):
            ind_boom[row["industry"]] = row.get("boom_score")

    payload = {
        "engine": "justhodl-readthrough", "version": VERSION, "ok": True,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "status": "DEGRADED" if degraded else "OK",
        "degraded": degraded,
        "thesis": ("A spend-implying catalyst on one name is a cash-flow claim on its chain. "
                   "This engine tiers every beneficiary by MECHANISM (supplier vs sympathy vs "
                   "competitor), sizes the claim against each company's own revenue, strips "
                   "market beta, and ranks what the tape has NOT yet paid for."),
        "params": {"gap_min_pct": GAP_MIN_PCT, "min_price": MIN_PRICE,
                   "min_dollar_vol": MIN_DOLLAR_VOL, "history_sessions": len(hist)},
        "n_events": len(events), "n_beneficiaries": len(all_rows), "n_companies": len({r["ticker"] for r in all_rows}), "n_unpriced": len(unpriced),
        "events": events,
        "unpriced": unpriced[:60],
        "beneficiaries": all_rows[:200],
        "chase_guard": overshot,
        "twice_unpriced": [x for x in all_rows
                           if x.get("pricing_quadrant") == "TWICE_UNPRICED"][:40],
        "by_beneficiary": sorted(
            [{"ticker": t,
              "implied_order_usd_total": round(sum(x.get("implied_order_usd") or 0
                                                   for x in all_rows if x["ticker"] == t)),
              "catalysts": sorted({x["catalyst_ticker"] for x in all_rows if x["ticker"] == t}),
              "best_tier": min((x["tier"] for x in all_rows if x["ticker"] == t),
                               key=lambda z: TIER_ORDER.index(z)),
              "max_score": max(x["catch_up_score"] for x in all_rows if x["ticker"] == t),
              "quadrant": next((x.get("pricing_quadrant") for x in all_rows
                                if x["ticker"] == t), None)}
             for t in {x["ticker"] for x in all_rows}],
            key=lambda z: -z["implied_order_usd_total"])[:40],
        "consensus_coverage": {
            "analyst_actions_asof": act_asof,
            "names_with_sellside_coverage": len(act_covered),
            "names_with_consensus_delta": len(consensus_deltas),
            "rows_consensus_observed": sum(
                1 for x in all_rows
                if (x.get("fundamentals") or {}).get("consensus_observed")),
        },
        "quadrant_counts": {q: sum(1 for x in all_rows
                                   if x.get("pricing_quadrant") == q)
                            for q in ("TWICE_UNPRICED", "CONSENSUS_NOT_DUE_YET",
                                      "CONSENSUS_DISSENTING", "UNBOOKED_NO_CONSENSUS",
                                      "ESTIMATES_LEADING", "PRICE_LEADING",
                                      "FULLY_PRICED", "PRICE_ONLY")},
        "top_picks": top_picks,
        "tier_caps": TIER_CAPS,
        "tiers": {k: {"weight": v["w"], "capture_share": v["capture"], "label": v["label"]}
                  for k, v in TIERS.items()},
        "industry_boom_context": ind_boom,
        "data_source": ("Polygon snapshot + grouped-daily · FMP news/earnings/profile · "
                        "S3 siblings: supply-chain-graph, polygon-related-graph, 8k-filings, "
                        "universe, industry-boom"),
        "caveats": [
            "Polygon-inferred edges are demoted to T4 and can never enter a revenue tier. "
            "T4/T5 rows are NOT supplier claims. Sympathy and competitor-validation moves are "
            "multiple re-rates and mean-revert far more often than revenue read-throughs.",
            "order_value_usd is parsed from the headline/body. Announced orders are not "
            "recognised revenue — they can be delayed, re-cut or cancelled.",
            "Flow conservation: a tier's capture share is SPLIT across its named suppliers by BOM weight, so the same dollar is never counted twice. Implied order values are RANKED estimates, not dollar forecasts - vendor mix is undisclosed.",
            "MEASURE-BEFORE-TRUST: top_picks → signal-harvester (eng:justhodl-readthrough) → "
            "outcome-checker. This engine earns its scorecard slot like every other.",
        ],
        "elapsed_s": round(time.time() - t0, 1),
    }

    S3.put_object(Bucket=BUCKET, Key=OUT_KEY,
                  Body=json.dumps(payload, default=str).encode(),
                  ContentType="application/json", CacheControl="max-age=120")

    # ── Telegram: only NEW, high-conviction, revenue-mechanism un-priced names ──
    state = s3_json(STATE_KEY) or {"sent": {}}
    now_iso = datetime.now(timezone.utc).isoformat()
    fresh = []
    for r in top_picks:
        key = f"{r['catalyst']}:{r['ticker']}"
        prev = state["sent"].get(key)
        if prev and (hours_since(prev) or 999) < 36:
            continue
        if r["score"] >= 70:
            state["sent"][key] = now_iso
            fresh.append(r)
    if fresh:
        head = fresh[0]
        ev0 = next((e for e in events if e["ticker"] == head["catalyst"]), {})
        lines = [f"<b>🔗 READ-THROUGH — un-priced beneficiaries</b>",
                 f"Catalyst: <b>{ev0.get('ticker')}</b> {ev0.get('move_pct'):+.1f}% · "
                 f"{ev0.get('type')}" + (f" · {ev0.get('order_value_str')}" if ev0.get("order_value_str") else ""),
                 f"<i>{(ev0.get('headline') or '')[:150]}</i>", ""]
        for r in fresh[:6]:
            lines.append(f"<b>{r['ticker']}</b> {r['tier'].split('_', 1)[1].replace('_', ' ').title()} "
                         f"· gap {r['residual_pct']:+.1f}pts · score {r['score']}")
        lines.append("")
        lines.append("justhodl.ai/readthrough.html")
        telegram("\n".join(lines))
        state["sent"] = {k: v for k, v in state["sent"].items()
                         if (hours_since(v) or 0) < 240}
        S3.put_object(Bucket=BUCKET, Key=STATE_KEY, Body=json.dumps(state).encode(),
                      ContentType="application/json")

    print(f"[readthrough] events={len(events)} benef={len(all_rows)} "
          f"unpriced={len(unpriced)} picks={len(top_picks)} tg={len(fresh)} "
          f"in {payload['elapsed_s']}s degraded={degraded}")
    return {"statusCode": 200, "body": json.dumps({
        "ok": True, "events": [(e["ticker"], e["type"], e["move_pct"], e.get("order_value_str"))
                               for e in events],
        "unpriced_top": [(r["ticker"], r["tier"], r["residual_pct"], r["catch_up_score"])
                         for r in unpriced[:10]],
        "degraded": degraded})}
