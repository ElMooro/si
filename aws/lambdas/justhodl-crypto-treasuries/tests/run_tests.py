"""Offline tests for justhodl-crypto-treasuries: a synthetic CoinGecko answer, no network, no AWS."""
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import lambda_function as L  # noqa: E402

BTC = {"total_holdings": 900.0, "total_value_usd": 45000000.0, "market_cap_dominance": 6.1, "companies": [
    {"name": "Strategy", "symbol": "MSTR.US", "country": "US", "total_holdings": 800.0, "total_entry_value_usd": 60000000.0,
     "total_current_value_usd": 40000000.0, "percentage_of_total_supply": 4.0},
    {"name": "Metaplanet", "symbol": "3350.T", "country": "JP", "total_holdings": 60.0, "total_entry_value_usd": 0.0,
     "total_current_value_usd": 3000000.0, "percentage_of_total_supply": 0.2},
    {"name": "BitMine Immersion", "symbol": "BMNR.US", "country": "US", "total_holdings": 40.0, "total_entry_value_usd": 0.0,
     "total_current_value_usd": 2000000.0},
    {"name": "Gone", "symbol": "KULR.US", "country": "US", "total_holdings": 0.0, "total_entry_value_usd": 5.0,
     "total_current_value_usd": 0.0}]}
ETH = {"total_holdings": 1000.0, "total_value_usd": 3000000.0, "companies": [
    {"name": "BitMine Immersion", "symbol": "BMNR.US", "country": "US", "total_holdings": 1000.0,
     "total_entry_value_usd": 3500000.0, "total_current_value_usd": 3000000.0}]}


def main():
    fails = 0

    def ok(c, m):
        nonlocal fails
        print(("PASS " if c else "FAIL ") + m)
        fails += 0 if c else 1

    now = datetime(2026, 12, 14, 18, 0, tzinfo=timezone.utc)
    d = L.build({"bitcoin": BTC, "ethereum": ETH}, now)
    ok(L.ticker_of("MSTR.US") == "MSTR" and L.ticker_of("3350.T") == "3350.T" and L.ticker_of("spcx") == "SPCX", "ticker_of")
    ok(d["order"][0] == "MSTR", "largest first")
    ok("KULR" not in d["companies"], "zero holdings left out")
    m = d["companies"]["MSTR"]
    ok(m["holdings"] == {"BTC": 800.0} and m["value_usd"] == 40000000 and m["cost_usd"] == 60000000, "MSTR row")
    ok(abs(m["gain_pct"] + 33.33) < 0.01, "gain vs cost")
    b = d["companies"]["BMNR"]
    ok(b["holdings"] == {"BTC": 40.0, "ETH": 1000.0} and b["value_usd"] == 5000000, "coins add up per ticker")
    ok(b["cost_usd"] is None, "unknown cost when any coin cost is missing")
    ok(d["coins"]["BTC"]["price_usd"] == 50000.0 and d["coins"]["ETH"]["price_usd"] == 3000.0, "implied coin price")
    ok(d["failed"] == ["solana"], "missing coin named")
    h = L.add_history(None, d)
    h = L.add_history(h, d)
    ok(len(h["rows"]) == 1 and h["rows"][0]["h"]["MSTR"] == {"BTC": 800.0}, "history one row per day")
    print("FAILURES:", fails)
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
