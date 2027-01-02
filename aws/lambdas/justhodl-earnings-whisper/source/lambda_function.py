"""
justhodl-earnings-whisper — Pre-earnings surprise probability scorer.

WHY THIS EXISTS
───────────────
Platform has earnings-tracker (calendar + post-earnings PEAD) and pead-detector
(post-earnings drift), but NO Lambda combines pre-announcement signals to predict
which names are MOST LIKELY to beat earnings in the next 14-30 days.

Academic basis: Bartov et al. (1992) and many follow-ups document 4-8% alpha
over 21 days for names with the right combination of: positive analyst revisions,
unusual call activity, no insider selling, positive material disclosures.

ALGORITHM (per upcoming-earnings ticker)
─────────────────────────────────────────
For each name on earnings-tracker.upcoming_14d:

  Component 1: EPS REVISION VELOCITY (max 25 pts)
    From eps-revision-velocity.json — score / TIER mapping:
      TIER_S_HIGHEST     → 25
      TIER_A_HIGH        → 18
      TIER_B_MODERATE    → 10
      TIER_C / not found → 0

  Component 2: OPTIONS FLOW BULLISHNESS (max 20 pts)
    From options-flow.json — score / tier:
      TIER_A_BULLISH_FLOW (score>=80) → 20
      TIER_B_BULLISH (score>=60)      → 12
      TIER_C / no data                → 0
    Bonus: +5 if 'CPR_SURGING' or 'CALL_VOL_3X' in flags

  Component 3: INSIDER POSITIONING (max 20 pts)
    From insider-trades.json:
      Recent CEO/CFO buy (P code) within 90d → 20
      Any insider buy within 90d            → 12
      No insider selling within 30d         → 5
      Insider selling within 30d            → -5

  Component 4: 8-K MATERIAL POSITIVE (max 15 pts)
    From 8k-filings.json — recent positive items per ticker:
      Item 2.02 (results) within 7d → 8
      Item 7.01 (Reg FD) within 7d  → 6
      Material acquisition / contract → 10
    Cap at 15.

  Component 5: REVENUE ACCELERATION (max 10 pts)
    From revenue-acceleration.json:
      TIER_S_INFLECTION  → 10
      TIER_A_ACCELERATING → 7
      TIER_B_BUILDING    → 4

  Component 6: SMART MONEY (max 10 pts)
    From smart-money-clusters.json:
      score >= 80     → 10
      score 60-80     → 7
      legend buyers   → +3 bonus (capped)

  TOTAL: 0-100 Surprise Probability Score

OUTPUT
──────
  s3://justhodl-dashboard-live/data/earnings-whisper.json
  {
    as_of, n_upcoming,
    by_tier: {S: n, A: n, B: n, C: n},
    top_setups: [
      { ticker, name, earnings_date, time, days_to_earnings,
        whisper_score, tier (S/A/B/C),
        components: { eps_velocity, options_flow, insider, eight_k,
                      revenue_accel, smart_money },
        flags: [],
        rationale: "..."
      }, ...
    ]
  }

TIERS
─────
  TIER_S: score >= 70 — high conviction, likely beat + drift
  TIER_A: 50-70       — bullish bias, increased probability
  TIER_B: 30-50       — mild positive lean
  TIER_C: < 30        — neutral / flagged components

SCHEDULE
────────
  cron(15 8 * * ? *) — daily at 08:15 UTC (3:15 AM ET)
  Runs after earnings-tracker (which updates at various points)
  and after most overnight news/SEC processing.

ZERO DETERIORATION
  ✓ Pure consumer of existing 7 S3 feeds + earnings-tracker calendar
  ✓ No Lambda touched
  ✓ No FMP / external API calls — entirely S3-based

v1.1.0 (2026-10-26): the inputs grew (ops 6674: eps-revision-velocity.json 55 MB, options-flow-scanner.json
19 MB, 8k-filings.json 5.5 MB, revenue-acceleration.json 4 MB) and the 256 MB function thrashed to its 60 s
timeout at "Loading data…" (3/3 runs, 24 h).  Each input is now loaded, reduced to the fields the scorers
read, and released before the next one is fetched; the function has a config.json (1536 MB / 180 s) so the
deploy lane applies the budget.  Scoring and the output schema are unchanged.
"""
import json
import os
import time
from datetime import datetime, timezone

import boto3

try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
VERSION = "1.1.1"
REGION = "us-east-1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
S3_KEY_OUT = os.environ.get("S3_KEY_OUT", "data/earnings-whisper.json")

S3 = boto3.client("s3", region_name=REGION)
INPUT_BYTES = {}


def fetch_json(key, default=None):
    try:
        obj = S3.get_object(Bucket=BUCKET, Key=key)
        raw = obj["Body"].read()
        INPUT_BYTES[key] = len(raw)
        doc = json.loads(raw)
        del raw
        return doc
    except Exception as e:
        print(f"[whisper] fetch_json({key}) failed: {e}")
        INPUT_BYTES[key] = None
        return default


def load_index(key, builder):
    """Fetch one input, keep only what its scorer reads, release the document before the next fetch."""
    doc = fetch_json(key)
    idx = builder(doc)
    del doc
    return idx


def _slim(rec, fields):
    return {k: rec.get(k) for k in fields if k in rec}


# ─────────────────────────────────────────────────────────────────────────────
# COMPONENT SCORERS (each returns 0-max points)
# ─────────────────────────────────────────────────────────────────────────────
def score_eps_velocity(ticker, eps_idx):
    """Component 1: EPS Revision Velocity (max 25 pts)."""
    rec = eps_idx.get(ticker)
    if not rec:
        return 0, "no eps revision data"
    flag = (rec.get("flag") or "").upper()
    score = rec.get("score") or 0
    if "TIER_S" in flag or score >= 90:
        return 25, f"TIER_S EPS revision velocity (raw={score:.0f})"
    if "TIER_A" in flag or score >= 70:
        return 18, f"TIER_A EPS revision velocity (raw={score:.0f})"
    if "TIER_B" in flag or score >= 50:
        return 10, f"TIER_B EPS revision velocity (raw={score:.0f})"
    return max(0, int(score / 10)), f"weak eps revision (raw={score:.0f})"


def score_options_flow(ticker, options_idx):
    """Component 2: Options Flow Bullishness (max 20 pts)."""
    rec = options_idx.get(ticker)
    if not rec:
        return 0, "no options flow data"
    score = rec.get("score") or 0
    tier = rec.get("tier") or ""
    flags = rec.get("flags") or []

    base = 0
    if "BULLISH" in tier and "TIER_A" in tier:
        base = 20
    elif "BULLISH" in tier:
        base = 12
    elif score >= 80:
        base = 18
    elif score >= 60:
        base = 10

    # Bonus for surge flags
    bonus = 0
    if "CPR_SURGING" in flags:
        bonus += 3
    if "CALL_VOL_3X" in flags:
        bonus += 2
    if "ABS_CPR_3X" in flags:
        bonus += 2
    total = min(20, base + bonus)
    if total > 0:
        return total, f"options flow {tier} (raw={score:.0f}) {flags[:3]}"
    return 0, "weak options flow"


def score_insider(ticker, transactions_by_ticker, days_to_earnings):
    """Component 3: Insider positioning (max 20 pts).

    Looks at insider transactions within the last 90 days.
    Recent buys are bullish; recent sells are bearish.
    """
    txns = transactions_by_ticker.get(ticker, [])
    if not txns:
        return 5, "no recent insider activity (neutral)"

    # Look at last 90 days (90d back from today)
    today = datetime.now(timezone.utc).date()
    points = 0
    notes = []
    has_buy = False
    has_sell = False
    has_ceo_cfo_buy = False

    for t in txns:
        try:
            tx_date = datetime.fromisoformat((t.get("txn_date") or "").replace("Z", "+00:00")).date()
        except Exception:
            continue
        days_ago = (today - tx_date).days
        if days_ago > 90 or days_ago < 0:
            continue

        side = (t.get("side") or "").upper()
        code = (t.get("code") or "").upper()
        role = (t.get("role") or "").upper()

        if code == "P" or side == "BUY":
            has_buy = True
            if "CEO" in role or "CFO" in role or "CHIEF" in role:
                has_ceo_cfo_buy = True
        elif code == "S" or side == "SELL":
            has_sell = True

    if has_ceo_cfo_buy:
        points = 20
        notes.append("CEO/CFO buying recently")
    elif has_buy and not has_sell:
        points = 14
        notes.append("insider buying, no selling")
    elif has_buy:
        points = 8
        notes.append("mixed insider activity (buying + selling)")
    elif has_sell:
        points = -5
        notes.append("only insider selling — bearish")
    else:
        points = 5
        notes.append("no recent insider activity")

    return max(0, points), "; ".join(notes)


def score_eight_k(ticker, filings_by_ticker, days_to_earnings):
    """Component 4: 8-K material positive (max 15 pts)."""
    fl = filings_by_ticker.get(ticker, [])
    if not fl:
        return 0, "no recent 8-K"
    today = datetime.now(timezone.utc).date()
    points = 0
    notes = []
    for f in fl:
        try:
            f_date = datetime.fromisoformat((f.get("filed_at") or "").replace("Z", "+00:00")).date()
        except Exception:
            continue
        days_ago = (today - f_date).days
        if days_ago > 14 or days_ago < 0:
            continue
        items = f.get("items") or []
        for item in items:
            item_str = str(item).strip()
            if "2.02" in item_str:
                points += 8
                notes.append("results filed (2.02)")
            elif "7.01" in item_str:
                points += 6
                notes.append("Reg FD disclosure (7.01)")
            elif item_str in ("1.01", "2.01", "8.01"):
                points += 5
                notes.append(f"material event ({item_str})")
    return min(15, points), "; ".join(notes) if notes else "no relevant 8-K items"


def score_revenue_accel(ticker, rev_idx):
    """Component 5: Revenue acceleration (max 10 pts)."""
    rec = rev_idx.get(ticker)
    if not rec:
        return 0, ""
    tier = (rec.get("tier") or "").upper()
    if "TIER_S" in tier or "INFLECTION" in tier:
        return 10, f"revenue inflection ({tier})"
    if "TIER_A" in tier or "ACCELERATING" in tier:
        return 7, f"revenue accelerating ({tier})"
    if "TIER_B" in tier or "BUILDING" in tier:
        return 4, f"revenue building ({tier})"
    return 0, ""


def score_smart_money(ticker, smart_idx):
    """Component 6: Smart money 13F (max 10 pts)."""
    rec = smart_idx.get(ticker)
    if not rec:
        return 0, ""
    score = rec.get("score") or 0
    legends = rec.get("legend_buyers") or []
    base = 10 if score >= 80 else (7 if score >= 60 else 0)
    bonus = 3 if legends else 0
    total = min(10, base + bonus)
    notes = []
    if score:
        notes.append(f"smart money score={score:.0f}")
    if legends:
        notes.append(f"legends: {', '.join(legends[:2])}")
    return total, "; ".join(notes)


# ─────────────────────────────────────────────────────────────────────────────
# INDEX BUILDERS
# ─────────────────────────────────────────────────────────────────────────────
# Each index keeps only the fields its scorer reads (score_* above), so a 55 MB input does not stay resident.
EPS_FIELDS = ("flag", "score")
OPTIONS_FIELDS = ("score", "tier", "flags")
TXN_FIELDS = ("txn_date", "side", "code", "role")
FILING_FIELDS = ("filed_at", "items")
REVENUE_FIELDS = ("tier",)
SMART_FIELDS = ("score", "legend_buyers")


def build_eps_idx(eps_data):
    if not eps_data:
        return {}
    out = {}
    for r in (eps_data.get("all_qualifying") or []):
        sym = r.get("symbol") if isinstance(r, dict) else None
        if sym:
            out[sym] = _slim(r, EPS_FIELDS)
    return out


def build_options_idx(opt_data):
    if not opt_data:
        return {}
    out = {}
    for r in (opt_data.get("all_qualifying") or []):
        sym = r.get("symbol") if isinstance(r, dict) else None
        if sym:
            out[sym] = _slim(r, OPTIONS_FIELDS)
    return out


def build_transactions_idx(insider_data):
    if not insider_data:
        return {}
    out = {}
    # insider-trades 3.x keeps the sales in a list of their own; without them a name whose insiders only sold read as neutral
    for t in (insider_data.get("transactions") or []) + (insider_data.get("sell_transactions") or []):
        sym = t.get("ticker") if isinstance(t, dict) else None
        if sym and sym != "N/A":
            out.setdefault(sym, []).append(_slim(t, TXN_FIELDS))
    return out


def build_filings_idx(filings_data):
    if not filings_data:
        return {}
    out = {}
    for sym, rows in (filings_data.get("by_ticker") or {}).items():     # data/8k-by-ticker.json
        out[sym] = [_slim(f, FILING_FIELDS) for f in rows if isinstance(f, dict)]
    for f in (filings_data.get("filings") or []):
        sym = f.get("ticker") if isinstance(f, dict) else None
        if sym and sym != "N/A":
            out.setdefault(sym, []).append(_slim(f, FILING_FIELDS))
    return out


def build_revenue_idx(rev_data):
    if not rev_data:
        return {}
    out = {}
    for r in (rev_data.get("all_qualifying") or rev_data.get("top_setups") or []):
        sym = (r.get("symbol") or r.get("ticker")) if isinstance(r, dict) else None
        if sym:
            out[sym] = _slim(r, REVENUE_FIELDS)
    return out


def build_smart_idx(smart_data):
    if not smart_data:
        return {}
    out = {}
    for r in (smart_data.get("clusters") or []):
        sym = r.get("ticker") if isinstance(r, dict) else None
        if sym:
            out[sym] = _slim(r, SMART_FIELDS)
    return out


# ─────────────────────────────────────────────────────────────────────────────
# MAIN HANDLER
# ─────────────────────────────────────────────────────────────────────────────
COMPONENT_POINTS = {"eps_velocity": 25, "options_flow": 20, "insider_transactions": 20, "eight_k_filings": 15,
                    "revenue_acceleration": 10, "smart_money": 10}
CALENDAR_KEY = "data/estimate-revisions.json"   # calendar_rows: the whole FMP earnings calendar for the declared universe, daily


def calendar_upcoming(doc, today, days=14):
    """Companies reporting in the window, in the tracker's shape. The tracker's own calendar ended with its paid feed."""
    out, seen = [], set()
    for r in (doc or {}).get("calendar_rows") or []:
        try:
            left = (datetime.fromisoformat(str(r.get("date"))[:10]).date() - today).days
        except (AttributeError, ValueError):
            continue
        t = r.get("ticker")
        if t and t not in seen and 0 <= left <= days:
            seen.add(t)
            out.append({"ticker": t, "name": r.get("company"), "earnings_date": str(r["date"])[:10], "time": r.get("time"),
                        "eps_consensus": r.get("estimated_eps"), "market_cap": r.get("market_cap")})
    return out


def tier_for_score(score):
    if score >= 70: return "S"
    if score >= 50: return "A"
    if score >= 30: return "B"
    return "C"


def lambda_handler(event, context):
    started = time.time()

    # Load the 7 inputs one at a time: fetch -> reduce to the scored fields -> release (v1.1.0)
    print(f"[whisper] v{VERSION} Loading data…")
    INPUT_BYTES.clear()
    earnings_tracker = fetch_json("data/earnings-tracker.json") or {}
    eps_idx     = load_index("data/eps-revision-velocity.json", build_eps_idx)
    options_idx = load_index("data/options-flow-scanner.json", build_options_idx)
    txn_idx     = load_index("data/insider-trades.json", build_transactions_idx)
    # the 8-K file names companies by SEC number only; the enriched one is keyed by ticker
    filings_idx = (load_index("data/8k-by-ticker.json", build_filings_idx)
                   or load_index("data/8k-filings.json", build_filings_idx))
    rev_idx     = load_index("data/revenue-acceleration.json", build_revenue_idx)
    smart_idx   = load_index("data/smart-money-clusters.json", build_smart_idx)
    print(f"[whisper] inputs loaded in {time.time() - started:.1f}s: " + ", ".join(
        f"{k.split('/')[-1]}={v / 1e6:.1f}MB" if v else f"{k.split('/')[-1]}=missing" for k, v in INPUT_BYTES.items()))

    feed_health = {
        "eps_velocity": bool(eps_idx),
        "options_flow": bool(options_idx),
        "insider_transactions": bool(txn_idx),
        "eight_k_filings": bool(filings_idx),
        "revenue_acceleration": bool(rev_idx),
        "smart_money": bool(smart_idx),
    }
    print(f"[whisper] Feed health: {feed_health}")

    measurable = sum(p for k, p in COMPONENT_POINTS.items() if feed_health[k])
    can_read = measurable >= 50        # with most inputs missing a low score says nothing about the company

    # Score each upcoming earnings name
    today = datetime.now(timezone.utc).date()
    upcoming, calendar_source = earnings_tracker.get("upcoming_14d") or [], "earnings-tracker"
    if not upcoming:
        upcoming, calendar_source = calendar_upcoming(fetch_json(CALENDAR_KEY), today), "estimate-revisions calendar_rows"
    setups = []
    for u in upcoming:
        ticker = u.get("ticker")
        if not ticker:
            continue
        try:
            ed = datetime.fromisoformat((u.get("earnings_date") or "").replace("Z","+00:00")).date()
            days_to = (ed - today).days
        except Exception:
            days_to = None

        # Score each component
        c1, n1 = score_eps_velocity(ticker, eps_idx)
        c2, n2 = score_options_flow(ticker, options_idx)
        c3, n3 = score_insider(ticker, txn_idx, days_to)
        c4, n4 = score_eight_k(ticker, filings_idx, days_to)
        c5, n5 = score_revenue_accel(ticker, rev_idx)
        c6, n6 = score_smart_money(ticker, smart_idx)

        total = c1 + c2 + c3 + c4 + c5 + c6
        tier = tier_for_score(total) if can_read else "NO_READING"

        # Aggregate flags for quick scanning
        flags = []
        if c1 >= 18: flags.append("EPS_REVISION_STRONG")
        if c2 >= 15: flags.append("UNUSUAL_CALL_FLOW")
        if c3 >= 15: flags.append("INSIDER_BUYING")
        if c4 >= 10: flags.append("MATERIAL_8K")
        if c5 >= 7:  flags.append("REVENUE_ACCEL")
        if c6 >= 7:  flags.append("SMART_MONEY_IN")
        if c3 < 0:   flags.append("INSIDER_SELLING")

        rationale_parts = [p for p in [n1, n2, n3, n4, n5, n6] if p]

        setups.append({
            "ticker": ticker,
            "name": u.get("name"),
            "earnings_date": u.get("earnings_date"),
            "time": u.get("time"),
            "days_to_earnings": days_to,
            "eps_consensus": u.get("eps_consensus"),
            "n_estimates": u.get("n_estimates"),
            "market_cap": u.get("market_cap"),
            "whisper_score": total,
            "tier": tier,
            "components": {
                "eps_velocity":  c1,
                "options_flow":  c2,
                "insider":       c3,
                "eight_k":       c4,
                "revenue_accel": c5,
                "smart_money":   c6,
            },
            "flags": flags,
            "rationale": ("" if can_read else "No reading: only %d of 100 points can be measured today. " % measurable)
                         + "; ".join(rationale_parts)[:300],
        })

    # Sort by whisper_score descending
    setups.sort(key=lambda s: s["whisper_score"], reverse=True)

    # Without a reading a name is listed apart: the readers of top_setups / all_setups take every row there as a setup
    unread = sorted((s for s in setups if s["tier"] == "NO_READING"), key=lambda s: (s["days_to_earnings"], -(s["market_cap"] or 0)))
    setups = [s for s in setups if s["tier"] != "NO_READING"]

    # Tier counts
    tier_counts = {"S": 0, "A": 0, "B": 0, "C": 0, "NO_READING": len(unread)}
    for s in setups:
        tier_counts[s["tier"]] += 1

    payload = {
        "schema_version": "1.0",
        "method": "earnings_whisper_v1",
        "as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "n_upcoming": len(setups) + len(unread),
        "tier_counts": tier_counts,
        "feed_health": feed_health,
        "points_measurable": measurable,
        "calendar_source": calendar_source,
        "no_reading": unread,         # reporting soon, but too few inputs to score: not a setup for any reader
        "top_setups": setups[:30],   # top 30
        "all_setups": setups,         # full list for completeness
        "duration_s": round(time.time() - started, 2),
        "engine_version": VERSION,
        "input_bytes": dict(INPUT_BYTES),
    }

    body_bytes = json.dumps(payload, indent=2, default=str).encode("utf-8")
    S3.put_object(
        Bucket=BUCKET, Key=S3_KEY_OUT, Body=body_bytes,
        ContentType="application/json", CacheControl="max-age=300",
    )

    print(f"[whisper] DONE in {payload['duration_s']}s · "
          f"{len(setups)} names · S={tier_counts['S']}, "
          f"A={tier_counts['A']}, B={tier_counts['B']}")

    return {
        "statusCode": 200,
        "body": json.dumps({
            "ok": True,
            "n_upcoming": payload["n_upcoming"],
            "tier_counts": tier_counts,
            "duration_s": payload["duration_s"],
        }),
    }
