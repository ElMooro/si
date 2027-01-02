"""The reading of the borrow bank that is published: how dear the market is to borrow, and the boards of names at its edges.

The bank (justhodl-borrow-bank) keeps one broker's indicative borrow fee and shares on offer for about 19,000 US
tickers, unpublished. This module cuts what a desk shows from it: the market's counts, how the names spread over fee
bands, and four boards (the dearest, the fee rising, the fee falling, the fewest shares on offer among the dear).
The whole table is NOT published: a board is an excerpt. Arithmetic only: no score, no advice.
"""
VERSION = "1.0.0"
BANDS = [("under 1%", None, 1.0), ("1 to 5%", 1.0, 5.0), ("5 to 10%", 5.0, 10.0), ("10 to 25%", 10.0, 25.0), ("25 to 50%", 25.0, 50.0), ("50 to 100%", 50.0, 100.0), ("over 100%", 100.0, None)]
COLUMNS = ["ticker", "name", "class", "fee", "rebate", "available", "capped", "fee_1d", "fee_5d", "available_5d_pct", "days"]
DEAREST, MOVERS, SCARCE = 300, 150, 150
SCARCE_FEE = 10.0                       # "scarce" is read among names that cost at least this much a year
MOVER_FLOOR = 1.0                       # a fee under 1% moving by a hair is not a mover
HISTORY_DAYS = 400
CLASSES = {"CS": "stock", "ETF": "fund", "ETN": "note", "ETV": "fund", "ETS": "fund", "FUND": "fund", "ADRC": "ADR", "ADRP": "ADR", "ADRR": "ADR", "ADRW": "ADR", "PFD": "preferred",
           "WARRANT": "warrant", "RIGHT": "right", "UNIT": "unit", "SP": "structured", "OS": "stock", "GDR": "GDR", "NYRS": "NY shares", "BOND": "bond"}
BOARDS = [("dearest", "Dearest to borrow", "the highest fee a year"), ("rising", "Fee rising", "the largest rise in the fee"),
          ("falling", "Fee falling", "the largest fall in the fee"), ("scarce", "Fewest shares on offer", "among names costing %g%% a year or more" % SCARCE_FEE)]


def bands(rows):
    out = []
    for label, lo, hi in BANDS:
        out.append({"label": label, "from": lo, "to": hi, "tickers": sum(1 for v in rows.values() if v[0] is not None and (lo is None or v[0] >= lo) and (hi is None or v[0] < hi))})
    return out


def _row(ticker, v, names):
    name, kind = names.get(ticker) or (None, None)
    return [ticker, name, kind] + list(v[:8])


def boards(rows, names):
    """({board: rows}, the basis the two fee-change boards were read on: 5 sessions, 1 session or None)."""
    fee = [(t, v) for t, v in rows.items() if v[0] is not None]
    basis, col = (5, 5) if any(v[5] is not None for _, v in fee) else ((1, 4) if any(v[4] is not None for _, v in fee) else (None, None))
    moved = [(t, v) for t, v in fee if col is not None and v[col] is not None and (v[0] >= MOVER_FLOOR or v[0] - v[col] >= MOVER_FLOOR)]
    made = {
        "dearest": sorted(fee, key=lambda tv: (-tv[1][0], tv[0]))[:DEAREST],
        "rising": sorted((tv for tv in moved if tv[1][col] > 0), key=lambda tv: (-tv[1][col], tv[0]))[:MOVERS],
        "falling": sorted((tv for tv in moved if tv[1][col] < 0), key=lambda tv: (tv[1][col], tv[0]))[:MOVERS],
        "scarce": sorted((tv for tv in fee if tv[1][0] >= SCARCE_FEE and tv[1][2] is not None and not tv[1][3]), key=lambda tv: (tv[1][2], -tv[1][0], tv[0]))[:SCARCE],
    }
    return {k: [_row(t, v, names) for t, v in rows_] for k, rows_ in made.items()}, basis


def names_of(listing):
    out = {}
    for r in (listing or {}).get("results") or []:
        t = r.get("ticker")
        if isinstance(t, str):
            out[t] = (r["name"] if isinstance(r.get("name"), str) else None, CLASSES.get(str(r.get("type") or "").upper(), (str(r.get("type")).lower() if r.get("type") else None)))
    return out


def history(previous, day, us):
    rows = [h for h in (previous or []) if isinstance(h, dict) and h.get("day") and h["day"] != day]
    rows.append({"day": day, "tickers": us.get("tickers"), "fee_median": us.get("fee_median"), "over_10": us.get("fee_over_10"), "over_50": us.get("fee_over_50"),
                 "over_100": us.get("fee_over_100"), "capped": us.get("capped"), "under_10k_shares": us.get("under_10k_shares")})
    return sorted(rows, key=lambda h: h["day"])[-HISTORY_DAYS:]


def build(latest, listing, previous, stamp):
    rows = latest.get("rows") or {}
    us = latest.get("us") or {}
    if len(rows) < 1000:
        raise ValueError("the bank's table holds %d tickers: too few to read" % len(rows))
    names = names_of(listing)
    made, basis = boards(rows, names)
    hist = history((previous or {}).get("history"), latest["day"], us)
    shown = sorted({r[0] for b in made.values() for r in b})
    return {
        "schema": "borrow-desk.v1", "engine": "justhodl-borrow-desk", "version": VERSION, "generated_at": stamp, "ok": True,
        "day": latest["day"], "asked_at": latest.get("asked_at"), "file_time_new_york": us.get("file_time_new_york"), "stale": bool(us.get("stale")),
        "sessions_held": latest.get("sessions_held"), "history_from": hist[0]["day"],
        "source": {"name": "Interactive Brokers, public file of shortable stocks", "what": "one broker's indicative borrow fee (percent a year) and the shares it has on offer to borrow",
                   "not": "a market-wide price, an executed rate, or a count of shares sold short"},
        "market": {"tickers": us.get("tickers"), "with_fee": us.get("with_fee"), "fee_median": us.get("fee_median"), "fee_p90": us.get("fee_p90"), "fee_p99": us.get("fee_p99"),
                   "over_10": us.get("fee_over_10"), "over_50": us.get("fee_over_50"), "over_100": us.get("fee_over_100"), "capped": us.get("capped"),
                   "under_10k_shares": us.get("under_10k_shares"), "named": sum(1 for t in rows if (names.get(t) or (None,))[0])},
        "bands": bands(rows), "history": hist, "columns": COLUMNS,
        "boards": [{"key": k, "title": title, "by": by, "rows": made[k]} for k, title, by in BOARDS],
        "change_basis_sessions": basis, "shown": {"tickers": len(shown), "of": len(rows)},
        "rules": {"dearest": DEAREST, "movers": MOVERS, "scarce": SCARCE, "scarce_fee": SCARCE_FEE, "mover_floor": MOVER_FLOOR, "capped_above": 10000000},
    }
