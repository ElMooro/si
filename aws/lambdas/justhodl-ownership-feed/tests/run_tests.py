"""Tests for justhodl-ownership-feed: stake filings held against the filer's filing before, insiders beside them. No network."""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import of_build as B          # noqa: E402

META = {"ACME": {"name": "Acme Corp", "price": 20.0, "cap": 200e6, "sector": "Industrials"}, "BOLT": {"name": "Bolt Inc", "price": 5.0, "cap": 50e6, "sector": "Technology"},
        "TSMX": {"name": "Taiwan Chips ADR", "price": 350.0, "cap": 1.8e12, "sector": "Technology"}}
CIKS = {1001: "ACME", 1002: "BOLT", 1003: "TSMX"}


def stake(acc, form, filed, issuer_cik, filer, pct, shares, filer_cik="", amendment=None, below_5=False, purpose=None, ftype="IA", event=None, group=False, issuer=None):
    return {"accession": acc, "form": "SCHEDULE " + form, "filed": filed, "issuer_cik": str(issuer_cik), "issuer": issuer or "ISSUER %s" % issuer_cik, "class": "Common Stock", "event": event or filed,
            "amendment": amendment, "filer": filer, "filer_cik": filer_cik, "filer_type": ftype, "persons": 1, "shares": shares, "pct": pct, "group": group, "below_5": below_5,
            "funds": "WC", "purpose": purpose, "names": [filer]}


def trade(acc, ticker, insider, side, shares, price, filed, role="Director", code=None):
    return {"accession": acc, "cik": "1", "code": code or ("P" if side == "buy" else "S"), "company": ticker + " company", "filed_at": filed + "T16:30:00", "insider": insider, "price": price,
            "role": role, "sector": None, "shares": shares, "side": side, "ticker": ticker, "txn_date": filed, "value": shares * price}


STAKES = [
    stake("A-1", "13D", "2026-10-01", 1001, "Raider Capital LP", 6.2, 620000, filer_cik="0000000777", purpose="We believe the shares are undervalued."),
    stake("A-2", "13D/A", "2026-10-20", 1001, "Raider Capital LP", 8.9, 890000, filer_cik="777", amendment=1),
    stake("A-3", "13D/A", "2026-11-10", 1001, "RAIDER CAPITAL L.P.", 7.5, 750000, filer_cik="777", amendment=2),
    stake("A-3", "13D/A", "2026-11-10", 1001, "RAIDER CAPITAL L.P.", 7.5, 750000, filer_cik="777", amendment=2),            # the index lists a filing twice
    stake("B-1", "13G", "2026-11-12", 1001, "Index Giant Inc", 11.0, 1100000, ftype="IA,HC"),
    stake("B-2", "13G/A", "2026-11-20", 1002, "Index Giant Inc", 4.1, 410000, amendment=6, below_5=True),
    stake("C-1", "13G/A", "2026-11-21", 1002, "Quiet Fund", 9.0, 900000, amendment=3),                                         # the filing before it is not on file
    stake("D-1", "13G", "2026-11-22", 4444, "Quiet Fund", 5.5, 100000),                                                         # a company with no ticker
    stake("E-1", "13G/A", "2026-11-23", 5555, "Big Manager Inc", 71.3, 1000000, amendment=2, issuer="Big Manager International Example ETF"),   # a manager's own funds holding its fund
]
TRADES = [trade("F-1", "ACME", "Ann Lee", "buy", 10000, 20.0, "2026-11-18", role="CEO"), trade("F-2", "ACME", "Bo Chan", "buy", 5000, 20.0, "2026-11-19"),
          trade("F-3", "ACME", "Cy Diaz", "buy", 1000, 21.0, "2026-11-20"), trade("F-3", "ACME", "Cy Diaz", "buy", 1000, 21.0, "2026-11-20"),
          trade("F-4", "BOLT", "Di Evans", "sell", 40000, 5.0, "2026-11-20"), trade("F-7", "BOLT", "Evans Family GP LLC", "sell", 40000, 5.0, "2026-11-20", role="10% Owner"), {"accession": "F-5", "ticker": "BOLT", "insider": "Ed Fox", "side": "", "code": "P", "shares": 100, "price": 5,
                                                                              "filed_at": "2026-11-21", "txn_date": "2026-11-21", "value": None},
          trade("F-0", "ACME", "Old Timer", "sell", 9, 9.0, "2026-08-01"), {"accession": "F-6", "ticker": "", "insider": "No Ticker", "side": "buy", "filed_at": "2026-11-21"}]


def test_a_filing_is_held_against_the_same_filers_filing_before_it():
    s = B.stakes(STAKES, CIKS, META)
    assert [r["accession"] for r in s] == ["A-1", "A-2", "A-3", "B-1", "B-2", "C-1", "D-1", "E-1"]               # a filing listed twice is one filing
    by = {r["accession"]: r for r in s}
    assert by["A-1"]["what"] == "new activist stake" and by["A-1"]["t"] == "ACME" and by["A-1"]["usd"] == 620000 * 20 and by["A-1"]["chg_pt"] is None and by["A-1"]["form"] == "13D"
    assert by["A-2"]["what"] == "raised" and by["A-2"]["chg_pt"] == 2.7 and by["A-2"]["pct_prev"] == 6.2 and by["A-2"]["chg_shares"] == 270000 and by["A-2"]["chg_usd"] == 5400000
    assert by["A-3"]["what"] == "cut" and by["A-3"]["chg_pt"] == -1.4 and by["A-3"]["chg_usd"] == -140000 * 20       # the same filer by its SEC number, however it writes its name
    assert by["B-1"]["what"] == "new passive stake" and by["B-1"]["filer_type"] == "investment adviser" and by["B-1"]["company"] == "Acme Corp"
    assert by["B-2"]["what"] == "below 5%" and by["B-2"]["t"] == "BOLT" and by["B-2"]["chg_pt"] is None
    assert by["C-1"]["what"] == "amended" and by["D-1"]["t"] is None and by["D-1"]["usd"] is None and by["D-1"]["company"] == "ISSUER 4444"
    assert by["E-1"]["fund"] and not by["A-1"]["fund"] and not by["D-1"]["fund"]                                    # a stake in a fund is told apart
    adr = B.stakes([stake("T-1", "13G", "2026-11-12", 1003, "Index Giant Inc", 5.1, 1.32e9)], CIKS, META)[0]
    assert adr["usd"] == round(0.051 * 1.8e12) and adr["usd"] < 1.32e9 * 350 / 4                                    # its share of the company, not ordinary shares at the receipt's price
    assert [r["accession"] for r in B.stakes(STAKES, CIKS, META, since="2026-11-01")] == ["A-3", "B-1", "B-2", "C-1", "D-1", "E-1"]
    assert B.stakes(STAKES, CIKS, META, since="2026-11-01")[0]["what"] == "cut"                                    # the earlier filing is still what it is held against


def test_insiders_are_buys_and_sells_once_each():
    i = B.insiders(TRADES, META, since="2026-10-16")
    assert [(r["t"], r["insider"], r["side"]) for r in i] == [("ACME", "Ann Lee", "buy"), ("ACME", "Bo Chan", "buy"), ("ACME", "Cy Diaz", "buy"), ("BOLT", "Di Evans and 1 more", "sell"), ("BOLT", "Ed Fox", "buy")]
    assert i[0]["usd"] == 200000 and i[0]["role"] == "CEO" and i[0]["sector"] == "Industrials" and i[4]["usd"] == 500 and i[4]["side"] == "buy"      # a side read from the code; dollars from shares and price
    assert i[3]["insider"] == "Di Evans and 1 more" and i[3]["filers"] == 2 and i[0]["filers"] == 1                 # the same shares filed by a holder and its general partner: one trade


def test_a_stock_carries_its_holders_its_filings_and_its_insiders():
    s = B.stakes(STAKES, CIKS, META)
    t = B.per_ticker(s, B.insiders(TRADES, META, since="2026-10-16"))
    assert sorted(t) == ["ACME", "BOLT"]
    a = t["ACME"]["summary"]
    assert a["stake_filings"] == 4 and a["activist"] == 3 and a["new_stakes"] == 2 and a["raised"] == 1 and a["cut"] == 1 and a["buyers"] == 3 and a["sellers"] == 0
    assert a["bought"] == 200000 + 100000 + 21000 and a["net"] == a["bought"] and a["newest"] == "2026-11-20" and a["sector"] == "Industrials"
    assert [(h["filer"], h["pct"]) for h in t["ACME"]["holders"]] == [("Index Giant Inc", 11.0), ("RAIDER CAPITAL L.P.", 7.5)] and a["held_pct"] == 18.5 and a["holders"] == 2
    b = t["BOLT"]["summary"]
    assert b["cut"] == 1 and b["holders"] == 1 and b["sold"] == 200000 and b["bought"] == 500 and b["net"] == -199500      # the holder below five percent is no longer listed


def test_filings_a_day_and_the_counts():
    s, i = B.stakes(STAKES, CIKS, META), B.insiders(TRADES, META, since="2026-10-16")
    days = {d["day"]: d for d in B.by_day(s, i, "2026-11-01")}
    assert sorted(days)[0] == "2026-11-10" and days["2026-11-10"]["d13a"] == 1 and days["2026-11-12"]["g13"] == 1 and days["2026-11-20"] == {
        "day": "2026-11-20", "d13": 0, "d13a": 0, "g13": 0, "g13a": 1, "buys": 1, "sells": 1, "bought": 21000, "sold": 200000}
    c = B.counts(s, i, "2026-11-01")
    assert c["stake_filings"] == 6 and c["by_form"] == {"13D/A": 1, "13G": 2, "13G/A": 3} and c["named"] == 4 and c["insider_buys"] == 4 and c["insider_sold"] == 200000
    assert c["by_what"] == {"cut": 1, "new passive stake": 2, "below 5%": 1, "amended": 2} and c["on_funds"] == 1 and c["by_what_companies"]["amended"] == 1


def test_the_boards():
    s, i = B.stakes(STAKES, CIKS, META), B.insiders(TRADES, META, since="2026-10-16")
    b = B.boards(s, i, B.per_ticker([r for r in s if r["filed"] >= "2026-10-16"], i), "2026-10-16")
    assert [r["accession"] for r in b["raised"]] == ["A-2"] and [r["accession"] for r in b["cut"]] == ["A-3"] and [r["accession"] for r in b["below_5"]] == ["B-2"]
    assert [r["accession"] for r in b["new_passive"]] == ["B-1"] and b["new_activist"] == [] and [r["insider"] for r in b["insider_buys"]][:2] == ["Ann Lee", "Bo Chan"]
    assert [c["t"] for c in b["clusters"]] == ["ACME"] and [c["t"] for c in b["both"]] == ["ACME"]              # three insiders buying; insiders buying where a stake was taken or raised
    assert [(x["name"], x["net"]) for x in b["sectors"]] == [("Industrials", 321000), ("Technology", -199500)]


def test_a_large_holder_adding_to_a_listed_fund_is_not_an_insider_buying_a_company():
    """Found in the second dry run: the largest 'insider buy' of the month was a 10% owner adding to an ETF series trust."""
    more = TRADES + [{"accession": "F-9", "ticker": "NFRX", "company": "2023 ETF Series Trust", "insider": "Harrison Real Assets", "role": "10% Owner", "side": "buy", "shares": 1000000, "price": 45.0,
                      "value": 45e6, "filed_at": "2026-11-09", "txn_date": "2026-11-09"}]
    s, i = B.stakes(STAKES, CIKS, META), B.insiders(more, META, since="2026-10-16")
    in_feed = [r for r in i if r["t"] == "NFRX"]
    assert len(in_feed) == 1 and in_feed[0]["fund"] is True and "fund" in B.INSIDER_COLS, "the trade stays in the whole feed, marked"
    assert all(r["fund"] is False for r in i if r["t"] in ("ACME", "BOLT"))
    b = B.boards(s, i, B.per_ticker([r for r in s if r["filed"] >= "2026-10-16"], i), "2026-10-16")
    assert "NFRX" not in [r["t"] for r in b["insider_buys"]] and [r["insider"] for r in b["insider_buys"]][:1] == ["Ann Lee"]
    assert "NFRX" not in [c["t"] for c in b["clusters"]] + [c["t"] for c in b["both"]]
    assert sum(x["bought"] for x in b["sectors"]) < 45e6, "and its dollars are not in a sector's insider buying"


def test_the_documents():
    import lambda_function as L
    docs, head = L.build(STAKES, ["2026-10", "2026-11"], {"generated_at": "2026-11-29T21:10:22+00:00", "transactions": TRADES}, (CIKS, META), "2026-11-30T00:00:00+00:00", "2026-11-30")
    assert set(docs) == {L.HEAD_KEY, L.FEED_KEY, L.STOCKS_KEY, "data/ownership-feed/t/ACME.json", "data/ownership-feed/t/BOLT.json"}
    assert head["as_of"] == {"stakes": "2026-11-23", "insiders": "2026-11-21"} and head["window"]["since"] == "2026-10-16" and head["stocks"] == 2
    feed = docs[L.FEED_KEY]
    first = dict(zip(feed["stake_columns"], feed["stakes"][0]))
    assert first["accession"] == "E-1" and first["cik"] == 5555 and first["fund"] is True and len(feed["stakes"]) == 7 and len(feed["insiders"]) == 5      # A-1 was filed before the window
    assert not [r for name in ("new_activist", "new_passive", "raised", "cut", "below_5", "largest_stakes") for r in head["boards"][name] if r["fund"]]
    acme = docs["data/ownership-feed/t/ACME.json"]
    assert len(acme["stakes"]) == 4 and acme["holders"][0][0] == "Index Giant Inc" and acme["summary"]["stake_filings"] == 3      # the page reaches further back than the sums
    rows = [dict(zip(docs[L.STOCKS_KEY]["columns"], r)) for r in docs[L.STOCKS_KEY]["rows"]]
    assert [r["t"] for r in rows] == ["BOLT", "ACME"] and rows[1]["buyers"] == 3
    blob = json.dumps(docs).lower()
    assert "cusip" not in blob and "isin" not in blob


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
