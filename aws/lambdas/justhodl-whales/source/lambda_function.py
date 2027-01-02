#!/usr/bin/env python3
"""justhodl-whales -- what the big managers bought and sold in each stock last quarter, in dollars (data/whales.json).

v2.0 (2026-12-24, "Fold the weak pages in"): the positions come from data/institutions/followed.json and
/followed/stocks.json, where justhodl-institutions lays the followed managers out from the SEC's own 13F filings. A
restated filing replaces the first, puts and calls are not shares, a share split and a new listing are not purchases,
and a dollar is shares x the median price filers report, so Berkshire's or Morgan Stanley's figure here is the one on
the Institutional money desk. Until then this engine paged through a provider's extract (Citadel at $894B and Morgan
Stanley at $3.9T on 2026-12-21), counted a new listing as buying, and summed a manager's net flow over its eight
largest moves only.

Same document, same fields: justhodl-katlin, -accumulation-radar, -industry-rotation and -phase-detector read it
unchanged. Banks hold mostly for clients and stay out of the conviction figures. No provider is asked and nothing is
started. When the institutions documents cannot be read, the last file stands. Weekly.
"""
import json
import os
import time
from datetime import datetime, timezone

import boto3

S3 = boto3.client("s3")
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = "data/whales.json"
FOLLOWED_KEY = "data/institutions/followed.json"
FOLLOWED_STOCKS_KEY = "data/institutions/followed/stocks.json"

# ── Whale roster: conviction managers (provenance: justhodl-smart-money-
# holdings CONCENTRATED_FUNDS, CIKs validated against holder-performance-
# summary; DROPPED lines = FMP-stale filers, kept as documentation) ──
WHALES = [
    ("0001067983", "Berkshire Hathaway"),
    ("0002026053", "Pershing Square Capital"),
    ("0000921669", "Icahn Capital Management"),
    ("0001517137", "Starboard Value"),
    ("0001300714", "Anchorage Capital"),
    ("0001112520", "Akre Capital Management"),
    ("0001273087", "Millennium Management"),
    ("0001418814", "ValueAct Capital"),
    ("0001061165", "Lone Pine Capital"),
    ("0001167483", "Tiger Global Management"),
    ("0001061768", "Baupost Group"),
    ("0001040273", "Third Point"),
    ("0001135730", "Coatue Management"),
    ("0001103804", "Viking Global Investors"),
    ("0001697748", "ARK Investment Management"),
    ("0001020066", "Sands Capital Management"),
    ("0001536411", "Duquesne Family Office"),
    ("0000732905", "Tweedy, Browne"),
    ("0001313893", "Maple Capital"),
    ("0001036325", "Davis Selected Advisers"),
    ("0001029160", "Soros Fund Management"),
    ("0001350694", "Bridgewater Associates"),
    ("0001037389", "Renaissance Technologies"),
    ("0001179392", "Two Sigma Investments"),
    ("0001009207", "D.E. Shaw"),
    ("0000923093", "Tudor Investment"),
    ("0001423053", "Citadel Advisors"),
    ("0001167557", "AQR Capital Management"),
    ("0001665241", "Schonfeld Strategic"),
    # DROPPED (FMP-stale, per smart-money-holdings Stage 16.6):
    # Davidson Kempner 0001047644 (2015), Discovery 0001321655 (2023),
    # Greenlight 0001079114 (2023Q4), Elliott 0001048445 (2019Q4)
]
BANKS = [  # custodial=True tier -- flows shown separately, honesty note
    ("0000895421", "Morgan Stanley"),
    ("0000886982", "Goldman Sachs Group"),
    ("0000019617", "JPMorgan Chase"),
    ("0000070858", "Bank of America"),
]
MIN_FLOW_USD = 2_000_000     # ignore dust deltas
ACTIONS = {"new": "NEW", "closed": "EXIT", "added": "ADD", "cut": "TRIM"}       # any other status is not a trade


def quarter_word(iso):
    return "%sQ%d" % (iso[:4], int(iso[5:7]) // 3)


def funds_of(followed, table):
    """([one entry a manager of the roster, with its moves], [names with no report for the quarter])."""
    assert table["columns"] == ["manager", "shares", "value_usd", "pct_of_book", "change_sh", "change_usd", "status"], table["columns"]
    row = {m["cik"]: m for m in followed["managers"]}
    roster = [(int(c), c, n, False) for c, n in WHALES] + [(int(c), c, n, True) for c, n in BANKS]
    moves = {k: [] for k, _c, _n, _b in roster if k in row}
    for sym, s in table["stocks"].items():
        for h in s["h"]:
            if h[0] in moves and h[6] in ACTIONS and h[5] is not None and abs(h[5]) >= MIN_FLOW_USD:
                moves[h[0]].append({"symbol": sym, "flow_usd": h[5], "action": ACTIONS[h[6]], "shares_now": h[1], "value_now": h[2]})
    funds, failed = [], []
    for k, cik, name, bank in roster:
        m = row.get(k)
        if not m:
            failed.append(name)
            continue
        funds.append({"cik": cik, "name": name, "custodial": bank, "ok": True, "quarter": quarter_word(followed["period"]), "prior_quarter": quarter_word(followed["prior"]),
                      "n_positions": m["n"], "total_value_usd": m["value"], "net_flow_usd": m["net"] if m["comparable"] else None, "n_moves": len(moves[k]),
                      "moves": sorted(moves[k], key=lambda x: -abs(x["flow_usd"]))})
    return funds, failed


def lambda_handler(event=None, context=None):
    started = time.time()
    followed = json.loads(S3.get_object(Bucket=BUCKET, Key=FOLLOWED_KEY)["Body"].read())
    table = json.loads(S3.get_object(Bucket=BUCKET, Key=FOLLOWED_STOCKS_KEY)["Body"].read())
    if followed.get("period") != table.get("period"):
        raise RuntimeError("the two institutions documents are of different quarters; the last file stands")
    funds, failed = funds_of(followed, table)
    if len(funds) < 20:
        raise RuntimeError("only %d of the managers were read; the last file stands" % len(funds))

    stocks = {}
    for f in funds:
        for m in f["moves"]:
            s = stocks.setdefault(m["symbol"], {
                "net_flow_usd": 0, "conviction_flow_usd": 0,
                "buyers": [], "sellers": [], "new_by": [], "exit_by": [],
                "whale_value_usd": 0, "n_holders": 0})
            s["net_flow_usd"] += m["flow_usd"]
            if not f["custodial"]:
                s["conviction_flow_usd"] += m["flow_usd"]
            tag = f["name"] + (" (bank)" if f["custodial"] else "")
            if m["flow_usd"] > 0:
                s["buyers"].append(tag)
            else:
                s["sellers"].append(tag)
            if m["action"] == "NEW":
                s["new_by"].append(tag)
            if m["action"] == "EXIT":
                s["exit_by"].append(tag)
    here = {int(f["cik"]) for f in funds}
    for sym, s in stocks.items():                       # everyone of the roster that holds it, not only those that traded it
        held = [h[2] for h in table["stocks"][sym]["h"] if h[0] in here and h[2]]
        s["whale_value_usd"], s["n_holders"] = sum(held), len(held)
    for s in stocks.values():
        s["net_flow_usd"] = round(s["net_flow_usd"])
        s["conviction_flow_usd"] = round(s["conviction_flow_usd"])

    def board(keyfn, filt, n=20):
        rows = [{"symbol": sym, **{k: v[k] for k in (
            "net_flow_usd", "conviction_flow_usd", "n_holders")},
            "buyers": v["buyers"][:6], "sellers": v["sellers"][:6],
            "new_by": v["new_by"][:6], "exit_by": v["exit_by"][:6]}
            for sym, v in stocks.items() if filt(v)]
        rows.sort(key=keyfn)
        return rows[:n]

    boards = {
        "whale_inflow_leaders": board(
            lambda r: -r["conviction_flow_usd"],
            lambda v: v["conviction_flow_usd"] > 0),
        "whale_outflow_leaders": board(
            lambda r: r["conviction_flow_usd"],
            lambda v: v["conviction_flow_usd"] < 0),
        "fresh_accumulation": board(
            lambda r: -r["conviction_flow_usd"],
            lambda v: v["new_by"] and v["conviction_flow_usd"] > 0),
        "full_distribution": board(
            lambda r: r["conviction_flow_usd"],
            lambda v: v["exit_by"] and v["conviction_flow_usd"] < 0)}

    whale_cards = [{k: f[k] for k in ("name", "cik", "custodial",
                                      "quarter", "n_positions",
                                      "total_value_usd", "net_flow_usd", "n_moves")}
                   | {"top_moves": f["moves"][:8]} for f in funds]
    whale_cards.sort(key=lambda w: -w["total_value_usd"])


    # ── v1.2 (Khalid 2026-07-10): sector rollup + whale breadth +
    # per-whale net stance + dark-pool/Wyckoff cross-join chips ──
    def _feed(key):
        try:
            return json.loads(S3.get_object(
                Bucket=BUCKET, Key=key)["Body"].read())
        except Exception:
            return None

    sec_map = {sym: v["sec"] for sym, v in table["stocks"].items() if v.get("sec") and not v.get("etf")}
    sector_agg = {}
    for sym, v in stocks.items():
        f = v.get("conviction_flow_usd") or 0
        sec = sec_map.get(sym.upper())
        if not sec:
            continue
        a = sector_agg.setdefault(sec, {"sector": sec, "inflow_usd": 0,
                                        "outflow_usd": 0, "net_usd": 0,
                                        "top_in": [], "top_out": []})
        if f > 0:
            a["inflow_usd"] += f
            a["top_in"].append((sym, f))
        elif f < 0:
            a["outflow_usd"] += f
            a["top_out"].append((sym, f))
        a["net_usd"] += f
    sector_flows = []
    for a in sector_agg.values():
        a["top_in"] = [s for s, _ in sorted(a["top_in"],
                                            key=lambda x: -x[1])[:3]]
        a["top_out"] = [s for s, _ in sorted(a["top_out"],
                                             key=lambda x: x[1])[:3]]
        for k in ("inflow_usd", "outflow_usd", "net_usd"):
            a[k] = round(a[k])
        sector_flows.append(a)
    sector_flows.sort(key=lambda a: -abs(a["net_usd"]))

    breadth = []
    for sym, v in stocks.items():
        nb, ns = len(v.get("buyers") or []), len(v.get("sellers") or [])
        f = v.get("conviction_flow_usd") or 0
        if nb + ns >= 5 and abs(f) >= 50_000_000:
            breadth.append({"symbol": sym, "n_buying": nb,
                            "n_selling": ns, "breadth": nb - ns,
                            "conviction_flow_usd": f,
                            "sector": sec_map.get(sym.upper())})
    breadth_buying = sorted(breadth, key=lambda r: (-r["breadth"],
                            -r["conviction_flow_usd"]))[:15]
    breadth_selling = sorted(breadth, key=lambda r: (r["breadth"],
                             r["conviction_flow_usd"]))[:15]

    dpm = {r.get("ticker", "").upper(): r.get("state")
           for r in ((__import__("offexchange_context").decision_view(_feed("data/dark-pool.json")) or {}).get("board")
                     or []) if r.get("ticker")}
    phm = {s.upper(): {"phase": v.get("phase"), "begin": v.get("begin")}
           for s, v in ((_feed("data/phase-detector.json") or {}
                         ).get("tickers") or {}).items()}
    radar = _feed("data/accumulation-radar.json") or {}
    rfm = {}
    for grp in ("tops", "bottoms", "accumulating", "distributing"):
        for cl in ("stocks", "etfs", "countries"):
            for r in ((radar.get(grp) or {}).get(cl) or []):
                t = (r.get("ticker") or "").upper()
                if t:
                    rfm.setdefault(t, r.get("flag") or r.get("phase"))
    for sym, v in stocks.items():
        u = sym.upper()
        if u in dpm:
            v["dark_pool"] = dpm[u]
        if u in phm:
            v["wyckoff"] = phm[u]
        if u in rfm:
            v["radar"] = rfm[u]
        if u in sec_map:
            v["sector"] = sec_map[u]
    cross = {"dark_pool": len(dpm), "wyckoff": len(phm),
             "radar": len(rfm), "sectors": len(sec_map)}
    print("[whales v2.0] sector_flows=%d breadth=%d cross=%s"
          % (len(sector_flows), len(breadth), cross))

    out = {"engine": "justhodl-whales", "schema": "2.0",
           "generated_at": datetime.now(timezone.utc).isoformat(),
           "quarter": quarter_word(followed["period"]),
           "source": {"documents": [FOLLOWED_KEY, FOLLOWED_STOCKS_KEY], "institutions_version": followed.get("version"), "institutions_generated_at": followed["generated_at"]},
           "n_whales_ok": len(funds), "n_failed": len(failed),
           "failed": failed, "n_stocks_moved": len(stocks),
           "boards": boards, "whales": whale_cards,
           # justhodl-katlin reads these two at the top of the document and found nothing there until v2.0
           "fresh_accumulation": boards["fresh_accumulation"], "whale_inflow_leaders": boards["whale_inflow_leaders"],
           "sector_flows": sector_flows[:14],
           "breadth_buying": breadth_buying,
           "breadth_selling": breadth_selling,
           "cross_coverage": cross,
           "stocks": {sym: v for sym, v in sorted(
               stocks.items(),
               key=lambda kv: -abs(kv[1]["conviction_flow_usd"]))[:1500]},
           "method": ("Read from the SEC 13F filings through justhodl-institutions: a move is a change in shares x the median "
                      "price filers report. A new listing, a split and an option line are not buying. Conviction flow excludes "
                      "the banks. Moves under $%dM are ignored in the lists by stock; a manager's net flow counts every move."
                      % (MIN_FLOW_USD // 1_000_000)),
           "honesty": ("13F: 45-day lag, long-only US-listed equity, "
                       "quarterly resolution. Bank 13Fs (Morgan Stanley "
                       "et al) mix client custody and market-making -- "
                       "flagged (bank), excluded from conviction "
                       "boards."),
           "duration_s": round(time.time() - started, 1)}
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY,
                  Body=json.dumps(out).encode(),
                  ContentType="application/json",
                  CacheControl="max-age=1800")
    print("[whales] %s: %d whales ok, %d stocks moved, %.0fs"
          % (out["quarter"], len(funds), len(stocks),
             out["duration_s"]))
    return {"ok": True, "quarter": out["quarter"],
            "n_whales_ok": len(funds), "n_stocks": len(stocks)}


if __name__ == "__main__":
    print(json.dumps(lambda_handler())[:400])
