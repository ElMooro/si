"""Offline tests for justhodl-stock-signals: synthetic engine files, no network, no AWS."""
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import lambda_function as L  # noqa: E402
import ss_core as C  # noqa: E402

T0 = datetime(2026, 12, 15, 15, 30, tzinfo=timezone.utc)
MOD = datetime(2026, 12, 15, 14, 0, tzinfo=timezone.utc)

DOCS = {
    "opportunities": {"generated_at": "2026-12-15T14:04:00+00:00", "all": [
        {"ticker": "AAA", "company": "Alpha", "sector": "Tech", "verdict": "STRONG OPPORTUNITY", "price": 50, "fair_value_low": 60,
         "fair_value_mid": 70, "fair_value_high": 80, "undervalued_pct": 40, "confidence": "high", "opportunity_score": 82,
         "valuation_methods": {"DCF": 60, "Analyst": 80, "Bad": None}, "vs_industry": [{"metric": "P/E", "value": 10, "sector_median": 20, "good": True}]},
        {"ticker": "BBB", "company": "Beta", "verdict": "EXPENSIVE", "price": 100, "fair_value_low": 50, "fair_value_mid": 60, "fair_value_high": 70},
        {"ticker": "bad ticker!", "verdict": "OPPORTUNITY"},
        {"ticker": "CCC", "company": "Gamma", "verdict": "FAIR VALUE", "price": 10, "fair_value_low": 12, "fair_value_mid": 9, "fair_value_high": 11}]},
    "analyst_consensus": {"generated_at": "2026-12-15T11:45:00+00:00", "all_tickers": {
        "AAA": {"price": 50, "target_median": 65, "rec_consensus": "Buy", "components": {"upside_pct": 30, "total_analysts": 20, "net_buy_pct": 60},
                "recent_grade_events": [{"firm": "Firm", "new": "BUY", "prev": "HOLD", "direction": "UP", "date": "2026-12-10T11:00:00Z"}]},
        "BBB": {"price": 100, "target_median": 90, "upside_pct": -10, "rec": "Hold"},
        "DDD": {"price": 5}}},
    "political_intel": {"generated_at": "2026-12-15T11:00:00+00:00", "by_ticker": {
        "AAA": {"asset": "Alpha Inc", "n_buys": 2, "n_sells": 0, "n_buyers": 1, "committee_relevant": True, "latest_tx_date": "2026-11-20",
                "buy_members": [{"member": "Jane Doe", "party": "D", "state": "CA", "chamber": "house", "amount": "$1,001 - $15,000", "tx_date": "2026-11-20", "committee_match": True}]},
        "EEE": {"n_buys": 0, "n_sells": 3}}},
    "insider_clusters": {"generated_at": "2026-12-15T13:50:00+00:00", "clusters": [
        {"ticker": "AAA", "company": "Alpha", "n_insiders": 3, "n_transactions": 4, "total_value": 2500000, "first_buy": "2026-12-01", "last_buy": "2026-12-05",
         "has_ceo": True, "insiders": [{"name": "Boss", "role": "CEO", "total_value": 2000000}]}],
        "all_ticker_buys": [{"ticker": "AAA", "n_insiders": 3, "total_value": 2500000},
                            {"ticker": "FFF", "company": "Foxtrot", "n_insiders": 1, "n_transactions": 1, "total_value": 50000, "first_buy": "2026-12-02", "last_buy": "2026-12-02"}]},
    "dislocations": {"generated_at": "2026-12-15T14:30:00+00:00", "top_dislocations": [{"ticker": "AAA", "dislocation_score": 90, "cohort": "Chips", "dislocated_vs": ["XYZ"]}],
                     "cheap_and_inflecting": [{"ticker": "AAA"}], "buy_the_laggard": []},
    "deep_value_overlap": {"generated_at": "2026-12-14T17:00:00+00:00", "board": [{"ticker": "AAA", "value_lenses": ["a", "b"], "catalysts": ["buyback"]},
                                                                                 {"ticker": "GGG", "value_lenses": ["a"], "distress_flag": True}],
                           "prime_setups": [{"ticker": "AAA"}]},
    "best_setups": {"generated_at": "2026-12-14T23:42:00+00:00", "top_setups": [
        {"ticker": "AAA", "verdict": "TRIPLE THREAT", "conviction": 90, "why": "template text", "thesis": "AI WORDS MUST NOT APPEAR",
         "signals": [{"key": "COMPOUNDER"}], "entry": 49, "stop": 44, "tp3": 70, "rr": 4.2}]},
    "predictions": {"snapshot_date": "2026-12-14", "predictions": [{"ticker": "AAA", "alerts": ["CONVERGENCE_MED"], "features": {"convergence_score": 3}},
                                                                    {"ticker": "HHH", "alerts": []}]},
    "catalyst_calendar": {"as_of": "2026-12-15T12:00:00+00:00", "events": [
        {"date": "2026-12-18", "type": "EARNINGS", "title": "Alpha earnings", "ticker": "AAA"},
        {"date": "2026-12-20", "type": "GOV_CONTRACT", "title": "Contract award", "ticker": "AAA", "impact": "high"},
        {"date": "2026-12-01", "type": "IPO", "title": "past", "ticker": "AAA"},
        {"date": "2026-12-16", "type": "FOMC", "title": "Fed"}]},
    "earnings": {"generated_at": "2026-12-15T12:30:00+00:00", "upcoming": [{"t": "AAA", "date": "2026-12-18", "time": "AMC", "eps_e": 1.234},
                                                                         {"t": "III", "date": "2026-12-19"}]},
    "stock_order": {"leaders": ["BBB"], "caps_musd": {"AAA": 5000, "BBB": 1000, "FFF": 90000}},
    "sp500": {"index": {"members": {"AAA": {}, "BBB": {}}}},
    "theme_cascade": {"generated_at": "2026-12-14T18:35:00+00:00", "status": "research_only", "alert_tier": [], "watch_tier": []},
    "capital_flow": {"generated_at": "2026-12-15T16:30:00+00:00", "by_ticker": {"AAA": {}}},
    "backlog": {"generated_at": "2026-11-01T11:00:00+00:00", "accelerating": [{"ticker": "AAA"}]},
}


def main():
    fails = 0

    def ok(c, m):
        nonlocal fails
        print(("PASS " if c else "FAIL ") + m)
        fails += 0 if c else 1

    docs = {k: (v, MOD) for k, v in DOCS.items()}
    cards, idx = L.build(docs, T0)
    a = cards["AAA"]
    keys = [s["key"] for s in a["signals"]]
    ok(keys == ["setup", "valuation", "analysts", "insiders", "congress", "dislocation", "deep_value", "alerts"], "AAA signals in fixed order: %s" % keys)
    ok(a["count"] == {"bull": 8, "bear": 0, "info": 0}, "AAA all bullish %s" % a["count"])
    ok(a["sp500"] and not a["leader"] and a["cap_musd"] == 5000, "AAA flags")
    ok("AI WORDS" not in str(a), "best-setups AI thesis left out")
    kinds = sorted(l["kind"] for l in a["lines"])
    ok(kinds == sorted(["fv_low", "fv_mid", "fv_high", "analyst", "entry", "stop", "target"]), "price lines %s" % kinds)
    ok([m["kind"] for m in a["marks"]] == ["congress_buy", "insider_buy", "insider_buy"], "dated marks in date order")
    ok([u["type"] for u in a["upcoming"]] == ["EARNINGS", "GOV_CONTRACT"], "upcoming: earnings once, past events dropped")
    ok(a["upcoming"][0]["title"] == "Earnings after the close" and a["upcoming"][0]["eps_est"] == 1.23, "earnings row text")
    an = [s for s in a["signals"] if s["key"] == "analysts"][0]
    ok(an["tone"] == 1 and an["detail"]["upside_pct"] == 30 and an["detail"]["n_analysts"] == 20, "analyst reading from components")
    ok(an["detail"]["grades"][0]["date"] == "2026-12-10", "grade dates trimmed")
    ok([s for s in a["signals"] if s["key"] == "valuation"][0]["detail"]["methods"] == {"DCF": 60, "Analyst": 80}, "null method dropped")
    ok(all(s.get("src_as_of") for s in a["signals"]), "every signal carries its engine's time")
    b = cards["BBB"]
    ok(b["count"]["bear"] == 2 and b["leader"], "BBB expensive + analysts below price = 2 bearish")
    ok("CCC" in cards and not any(l["kind"].startswith("fv") for l in cards["CCC"]["lines"]), "band out of order gives no lines")
    ok("DDD" not in cards, "no target, no card")
    ok(cards["EEE"]["signals"][0]["tone"] == -1, "Congress selling leans bearish")
    ok(cards["FFF"]["signals"][0]["tone"] == 0 and "cluster" in str(cards["FFF"]["signals"][0]["detail"]), "single insider buy is information only")
    ok(cards["GGG"]["signals"][0]["tone"] == -1, "distress flag leans bearish")
    ok("HHH" not in cards, "no alerts, no card")
    ok("III" in cards and cards["III"]["signals"] == [] and cards["III"]["upcoming"], "earnings alone still makes a card")
    ok(not any(C.norm(t) is None for t in cards), "only clean tickers")
    lists = idx["lists"]
    ok(lists["undervalued"]["tickers"] == ["AAA"] and lists["expensive"]["tickers"] == ["BBB"], "valuation lists")
    ok(lists["insider_clusters"]["tickers"] == ["AAA"], "clusters list holds clusters only")
    order = list(idx["tickers"])
    ok(order[:2] == ["BBB", "AAA"] and order.index("FFF") < order.index("EEE"), "S&P 500 first, leaders first, then market value: %s" % order)
    s = idx["sources"]
    ok(s["opportunities"]["status"] == "ok" and s["opportunities"]["n"] == 3, "source health ok")
    ok(s["theme_cascade"]["status"] == "empty" and s["theme_cascade"]["feed_status"] == "research_only", "empty feed named")
    ok(s["capital_flow"]["status"] == "ok", "non-empty watched feed ok")
    ok(s["backlog"]["status"] == "stale", "old watched feed stale")
    ok(s["polygon_options_flow"]["status"] == "missing", "absent feed missing")
    ok("theme_cascade" in idx["not_counted"] and "opportunities" not in idx["not_counted"], "not counted list")
    ok(C.money(2500000) == "$2.5M" and C.money(None) == "", "money")
    ok(L.sp500_set({"members": ["AAA", {"ticker": "BBB"}]}) == {"AAA", "BBB"}, "sp500 list form")
    empty_cards, _ = L.build({}, T0)
    ok(empty_cards == {}, "no input, no cards")
    print("FAILURES:", fails)
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
