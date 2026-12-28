"""Pure parts of justhodl-market-stats-bank: which TradingView ids come from which free daily statistic, and the rows."""
from __future__ import annotations

import re

VERSION = "1.0.1"   # 1.0.1: the Bitfinex key with the fewest days is back-filled first (the shorts never got a turn)
CBOE_FIRST = "2019-10-07"          # Cboe's daily statistics files start around here; earlier days are asked once
# TradingView id -> (Cboe ratio name pattern, invert, TradingView's own name)
CBOE_IDS = {
    "INDEX:CPCS": (r"^EQUITY PUT/CALL RATIO$", False, "Equity Put/Call Ratio"),
    "USI:PCCE": (r"^EQUITY PUT/CALL RATIO$", False, "Put/Call Ratio (equities) - Cboe"),
    "INDEX:PCPS": (r"^EQUITY PUT/CALL RATIO$", True, "Equity Call/Put Ratio"),
    "INDEX:PCP": (r"^TOTAL PUT/CALL RATIO$", True, "Total Call/Put Ratio"),
    "INDEX:PCSX": (r"^SPX \+ SPXW( \+ SPXO)? PUT/CALL RATIO$", False, "Put/Call Ratio $SPX"),
    "INDEX:PCVI": (r"^CBOE VOLATILITY INDEX \(VIX\) PUT/CALL RATIO$", False, "Put/Call Ratio $VIX"),
}
# TradingView id -> (Bitfinex stats key, TradingView's own name)
BFX_IDS = {"BITFINEX:BTCUSDLONGS": ("pos.size:1m:tBTCUSD:long", "BTCUSD Longs"),
           "BITFINEX:BTCUSDSHORTS": ("pos.size:1m:tBTCUSD:short", "BTCUSD Shorts")}


def ratios(doc):
    """{ratio name: value} from one Cboe daily statistics answer."""
    out = {}
    for r in (doc or {}).get("ratios") or []:
        try:
            out[str(r["name"]).strip().upper()] = float(r["value"])
        except (KeyError, TypeError, ValueError):
            continue
    return out


def cboe_rows(days, tv_id):
    """[(date, value)] for one TradingView id from the banked days {date: {ratio name: value}}."""
    pat, inv, _ = CBOE_IDS[tv_id]
    rx = re.compile(pat)
    out = []
    for d in sorted(days):
        r = days.get(d) or {}
        v = next((x for k, x in r.items() if rx.match(k)), None)
        if v is None:
            continue
        if inv:
            if v <= 0:
                continue
            v = round(1.0 / v, 4)
        out.append((d, v))
    return out


def file_doc(tv_id, name, unit, source, reason, rows, as_of):
    return {"tv_symbol": tv_id, "name": name, "unit": unit, "as_of": as_of, "engine": VERSION, "source": source,
            "reason": reason, "ohlc": [[d, v, v, v, v, 0] for d, v in rows]}
