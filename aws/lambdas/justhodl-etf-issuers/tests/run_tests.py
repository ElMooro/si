"""Tests for justhodl-etf-issuers' readers, on files made up in the shapes the issuers publish (ops 7093, 7100). No network."""
import io
import json
import os
import sys
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import ei_parse as E          # noqa: E402

FAKE_ID, FAKE_SEDOL = "12345AB10", "B0YQ5W0"             # made-up identifiers: no reader may keep either


def workbook(rows, prefix=""):
    """A one-sheet workbook; prefix 'x:' is how some writers name the tags. Empty cells are left out, as a real one does."""
    p = prefix
    shared, body = [], []
    for i, row in enumerate(rows, 1):
        cells = []
        for j, v in enumerate(row):
            if v == "":
                continue
            ref = "%s%d" % (chr(65 + j), i)
            if isinstance(v, (int, float)):
                cells.append('<%sc r="%s"><%sv>%r</%sv></%sc>' % (p, ref, p, v, p, p))
            else:
                shared.append(str(v).replace("&", "&amp;"))
                cells.append('<%sc r="%s" t="s"><%sv>%d</%sv></%sc>' % (p, ref, p, len(shared) - 1, p, p))
        body.append('<%srow r="%d">%s</%srow>' % (p, i, "".join(cells), p))
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("xl/sharedStrings.xml", "<%ssst>%s</%ssst>" % (p, "".join("<%ssi><%st>%s</%st></%ssi>" % (p, p, s, p, p) for s in shared), p))
        zf.writestr("xl/worksheets/sheet1.xml", "<%sworksheet><%ssheetData>%s</%ssheetData></%sworksheet>" % (p, p, "".join(body), p, p))
    return buf.getvalue()


def test_numbers_dates_and_what_a_line_is():
    assert E.num("1,158,450,000.00") == 1158450000.0 and E.num("$744,644,000.00") == 744644000.0 and E.num("13.14%") == 13.14 and E.num("(1,200)") == -1200.0 and E.num("--") is None
    for text in ("2026-11-27", "20261127", "11/27/2026", "27-Nov-2026", "Nov 27, 2026", "As of 2026-11-27", "AS OF 11/27/2026", "2026-11-27T00:00:00-04:00"):
        assert E.iso(text) == "2026-11-27", text
    assert E.iso("soon") is None and E.ticker_of("AAPL") == "AAPL" and E.ticker_of("7779 JP") is None and E.ticker_of(FAKE_ID) is None and E.ticker_of("2TSLA 261218P00390010") is None
    c = E.classify
    assert c({"n": "APPLE INC", "t": "AAPL"}) == ("Equity", None) and c({"n": "TREASURY BILL 01/27 0.00000", "mat": "2027-01-07"}) == ("Fixed Income", "Treasury")
    assert c({"n": "United States Treasury Note/Bond 3.375% 09/15/2027"}) == ("Fixed Income", "Treasury") and c({"n": "Federal National Mortgage Assn.", "cpn": 2.0}, "bond") == ("Fixed Income", "Agency and mortgage")
    assert c({"n": "1261229 BC LTD SR SECURED 144A 04/32 10", "cpn": 10.0, "mat": "2032-04-15"}) == ("Fixed Income", "Other bonds")
    assert c({"n": "NASDAQ 100 Index SWAP BNP Paribas"}) == ("Swaps", None) and c({"n": "TSLA 12/18/2026 390.01 P"}) == ("Options", None) and c({"n": "S&P500 EMINI FUT Dec26"}) == ("Futures", None)
    for name in ("CASH", "OTHER PAYABLE & RECEIVABLES", "SSI US GOV MONEY MARKET CLASS", "Net Other Assets"):
        assert c({"n": name}) == ("Cash", None), name
    assert c({"n": "Vanguard Market Liquidity Fund"}, "cash") == ("Cash", None) and c({"n": "Something odd"}) == ("Other", None)


def test_state_street_a_stock_fund_and_a_bond_fund():
    stock = workbook([["Fund Name:", "State Street SPDR S&P 500 ETF Trust"], ["Ticker Symbol:", "SPY"], ["Holdings:", "As of 27-Nov-2026"], [],
                      ["Name", "Ticker", "Identifier", "SEDOL", "Weight", "Sector", "Shares Held", "Local Currency"],
                      ["APPLE INC", "AAPL", FAKE_ID, FAKE_SEDOL, 8.302797, "-", 180290453.0, "USD"], ["ASML HOLDING NV", "ASML", FAKE_ID, FAKE_SEDOL, 1.610212, "Information Technology", 496073.0, "EUR"],
                      ["US DOLLAR", "", "", "", 0.05, "-", 1000.0, "USD"], ["Past performance is not a reliable indicator of future performance."]])
    d = E.ssga_workbook(stock, "SPY", net_assets=700e9)
    assert d["as_of"] == "2026-11-27" and [r["n"] for r in d["rows"]] == ["APPLE INC", "ASML HOLDING NV", "US DOLLAR"]
    a, asml, cash = d["rows"]
    assert a == {"n": "APPLE INC", "t": "AAPL", "w": 8.302797, "q": 180290453.0, "mv": round(700e9 * 8.302797 / 100, 2), "ccy": "USD", "cls": "Equity"}, a      # worth its weight of the fund
    assert asml["loc"] == "EUR" and asml["sector"] == "Information Technology" and cash["cls"] == "Cash" and "t" not in cash         # a line in euros is placed abroad
    assert FAKE_ID not in json.dumps(d) and FAKE_SEDOL not in json.dumps(d)
    bond = workbook([["Fund Name:", "State Street SPDR Bloomberg High Yield Bond ETF"], ["Ticker Symbol:", "JNK"], ["Holdings:", "As of 27-Nov-2026"], [],
                     ["Name", "Identifier", "SEDOL", "Weight", "Coupon", "Par Value", "Market Value", "Local Currency", "Maturity"],
                     ["SSI US GOV MONEY MARKET CLASS", FAKE_ID, "", 0.817732, 3.9159755, 49609975.77, 49609975.77, "USD", "12/31/2050"],
                     ["1261229 BC LTD SR SECURED 144A 04/32 10", FAKE_ID, FAKE_SEDOL, 0.654313, 10.0, 38026000.0, 39695721.66, "USD", "04/15/2032"],
                     ["TREASURY BILL 01/27 0.00000", FAKE_ID, "", 9.9, 0.0, 5201286000.0, 5178803441.27, "USD", "01/07/2027"]], prefix="x:")
    d = E.ssga_workbook(bond, "JNK")
    assert [(r["cls"], r.get("sub")) for r in d["rows"]] == [("Cash", None), ("Fixed Income", "Other bonds"), ("Fixed Income", "Treasury")]
    assert d["rows"][1]["mat"] == "2032-04-15" and d["rows"][1]["cpn"] == 10.0 and d["rows"][1]["mv"] == 39695721.66 and d["rows"][1]["q"] == 38026000.0 and FAKE_ID not in json.dumps(d)
    for wrong in (lambda: E.ssga_workbook(stock, "IVV"), lambda: E.ssga_workbook(b"<html>not found</html>", "SPY")):
        try:
            wrong()
            raise AssertionError("another fund's workbook, or a page, was read")
        except E.NotHandled:
            pass


def test_global_x_ark_kraneshares():
    gx = ("Global X Robotics & Artificial Intelligence ETF\nFund Holdings Data as of 11/27/2026\n% of Net Assets,Ticker,Name,SEDOL,Market Price ($),Shares Held,Market Value ($)\n"
          "9.80,NVDA,NVIDIA CORP,{S},170.5,\"2,000,000.00\",\"341,000,000.00\"\n0.04,7779 JP,CYBERDYNE INC,{S},1.04,\"1,106,144.00\",\"1,150,753.01\"\n0.03,,CASH,,1.0,\"679,417.40\",\"679,417.40\"\n"
          "-2.93,,OTHER PAYABLE & RECEIVABLES,,1.0,\"-79,607,028.76\",\"-79,607,028.76\"\n").replace("{S}", FAKE_SEDOL)
    d = E.globalx_csv(gx, "BOTZ")
    assert d["as_of"] == "2026-11-27" and len(d["rows"]) == 4 and d["rows"][0] == {"n": "NVIDIA CORP", "t": "NVDA", "w": 9.8, "px": 170.5, "q": 2000000.0, "mv": 341000000.0, "cls": "Equity"}
    assert d["rows"][1]["loc"] == "JP" and "t" not in d["rows"][1] and d["rows"][2]["cls"] == "Cash" and d["rows"][3]["mv"] == -79607028.76 and FAKE_SEDOL not in json.dumps(d)
    ark = ("date,fund,company,ticker,cusip,shares,market value ($),weight (%%)\n11/30/2026,ARKK,TESLA INC,TSLA,%s,\"1,861,610\",\"$744,644,000.00\",13.14%%\n"
           "11/30/2026,ARKK,TEMPUS AI INC-CL A,TEM,%s,\"5,055,908\",\"$282,675,816.28\",4.99%%\n\"Investors should carefully consider the investment objectives\"\n" % (FAKE_ID, FAKE_ID))
    d = E.ark_csv(ark, "ARKK")
    assert d["as_of"] == "2026-11-30" and d["rows"] == [{"n": "TESLA INC", "t": "TSLA", "w": 13.14, "q": 1861610.0, "mv": 744644000.0, "cls": "Equity"},
                                                        {"n": "TEMPUS AI INC-CL A", "t": "TEM", "w": 4.99, "q": 5055908.0, "mv": 282675816.28, "cls": "Equity"}]
    kr = ('"KWEB Holdings","As of 2026-11-27","Holdings Are Subject To Change"\nRank,"Company Name","% of Net Assets",Ticker,Identifier,"Shares Held","Market Value($)"\n'
          '1,"PDD HOLDINGS INC",10.09,PDD,{I},"4,965,321","439,083,336"\n2,"TENCENT HOLDINGS LTD",9.41,700,{I},"9,113,775","409,796,229"\n').replace("{I}", FAKE_ID)
    d = E.kraneshares_csv(kr, "KWEB")
    assert d["as_of"] == "2026-11-27" and [(r["t"], r["w"], r["mv"]) for r in d["rows"]] == [("PDD", 10.09, 439083336.0), ("700", 9.41, 409796229.0)] and FAKE_ID not in json.dumps(d)
    for wrong in (lambda: E.ark_csv(ark, "ARKW"), lambda: E.kraneshares_csv(kr, "KBA"), lambda: E.globalx_csv("<html>", "BOTZ")):
        try:
            wrong()
            raise AssertionError("another fund's file was read")
        except E.NotHandled:
            pass


def test_proshares_and_the_tidal_files():
    ps = ("PORTFOLIO HOLDINGS INFORMATION,,,,\nAS OF 11/27/2026,,,,\n,,,,\nFund Ticker, Fund Name, Security Ticker, Security Sedol, Security Description, Coupon, Maturity Date, Shares/Contracts, Exposure Value (Notional + G/L), Market Value\n"
          "TQQQ,ProShares UltraPro QQQ,,,NASDAQ 100 Index SWAP BNP Paribas,,,281319,7518641308.41,\nTQQQ,ProShares UltraPro QQQ,NVDA,%s,NVIDIA CORP,,,5000000,,852500000.00\n"
          "TQQQ,ProShares UltraPro QQQ,,,UNITED STATES TREASURY BILL,0,01/07/2027,1000000000,,995000000.00\n" % FAKE_SEDOL)
    d = E.proshares_csv(ps, "TQQQ")
    assert d["as_of"] == "2026-11-27" and [(r["cls"], r.get("sub")) for r in d["rows"]] == [("Swaps", None), ("Equity", None), ("Fixed Income", "Treasury")]
    assert d["rows"][0]["exp"] == 7518641308.41 and "mv" not in d["rows"][0] and d["rows"][1]["t"] == "NVDA" and d["rows"][2]["mat"] == "2027-01-07" and FAKE_SEDOL not in json.dumps(d)
    tidal = ("Date,Account,StockTicker,CUSIP,SecurityName,Shares,Price,MarketValue,Weightings,NetAssets,SharesOutstanding,CreationUnits\n"
             "11/30/2026,TSLY,%s,%s,United States Treasury Note/Bond 3.375%% 09/15/2027,126308000,99.091221,125160139.42,20.82%%,601184803.43,28354965,1134.2\n"
             "11/30/2026,TSLY,2TSLA 261218P00390010,2TSLA 261218P00390010,TSLA 12/18/2026 390.01 P,-8038,15.1124,-12147347.12,-2.02%%,601184803.43,28354965,1134.2\n"
             "11/30/2026,AAPR,VOO,%s,Vanguard S&P 500 ETF,100,640.0,64000,0.10%%,65602020.00,2200000,88\n" % (FAKE_ID, FAKE_ID, FAKE_ID))
    all_ = E.tidal_csv(tidal)
    assert sorted(all_) == ["AAPR", "TSLY"] and all_["TSLY"]["as_of"] == "2026-11-30" and all_["TSLY"]["net_assets"] == 601184803.43 and all_["TSLY"]["shares"] == 28354965.0
    assert [(r["cls"], r.get("t")) for r in all_["TSLY"]["rows"]] == [("Fixed Income", None), ("Options", None)] and all_["TSLY"]["rows"][1]["mv"] == -12147347.12
    assert all_["AAPR"]["rows"][0]["t"] == "VOO" and list(E.tidal_csv(tidal, only="TSLY")) == ["TSLY"] and FAKE_ID not in json.dumps(all_)
    for wrong in (lambda: E.proshares_csv(ps, "SQQQ"), lambda: E.tidal_csv(tidal, only="NVDY"), lambda: E.tidal_csv("a,b\n1,2\n")):
        try:
            wrong()
            raise AssertionError("another fund's file was read")
        except E.NotHandled:
            pass


def test_first_trust_vanguard_vaneck():
    page = ("<html><table><tr><td>Printer Friendly Page</td></tr></table> Holdings of the Fund as of 11/27/2026 "
            "<table class='fundSilverGrid'><tr><th>Security Name</th><th>Identifier</th><th>CUSIP</th><th>Classification</th><th>Shares / Quantity</th><th>Market Value</th><th>Weighting</th></tr>"
            "<tr><td>Range Resources Corporation</td><td>RRC</td><td>%s</td><td>Oil: Crude Producers</td><td>1,337,137</td><td>$68,327,700.70</td><td>5.74%%</td></tr>"
            "<tr><td>U.S. Treasury Bond, 5.125%%, due 08/15/2046</td><td>&nbsp;</td><td>%s</td><td></td><td>151,118,000</td><td>$146,549,040.96</td><td>5.43%%</td></tr></table></html>" % (FAKE_ID, FAKE_ID))
    d = E.first_trust_page(page, "FXN")
    assert d["as_of"] == "2026-11-27" and d["rows"][0] == {"n": "Range Resources Corporation", "t": "RRC", "sector": "Oil: Crude Producers", "q": 1337137.0, "mv": 68327700.7, "w": 5.74, "cls": "Equity"}, d["rows"][0]
    assert d["rows"][1]["cls"] == "Fixed Income" and d["rows"][1]["sub"] == "Treasury" and d["rows"][1]["cpn"] == 5.125 and d["rows"][1]["mat"] == "2046-08-15" and FAKE_ID not in json.dumps(d)
    stock = json.dumps({"size": 503, "asOfDate": "2026-10-31T00:00:00-04:00", "fund": {"entity": [
        {"longName": "Apple Inc.", "sharesHeld": "387820542", "marketValue": 133654593389.46, "ticker": "AAPL", "percentWeight": "7.70", "cusip": FAKE_ID, "sedol": FAKE_SEDOL, "isin": "US" + FAKE_ID + "1"},
        {"longName": "Taiwan Semiconductor Manufacturing Co. Ltd.", "sharesHeld": "360834091", "marketValue": 25764408562.89, "ticker": "2330", "percentWeight": "4.00"}]}})
    as_of, rows, size = E.vanguard_json(stock, "stock")
    assert as_of == "2026-10-31" and size == 503 and rows[0] == {"n": "Apple Inc.", "t": "AAPL", "w": 7.7, "mv": 133654593389.46, "q": 387820542.0, "cls": "Equity"} and rows[1]["t"] == "2330"
    assert FAKE_ID not in json.dumps(rows) and FAKE_SEDOL not in json.dumps(rows)
    bond = json.dumps({"size": 2, "asOfDate": "2026-10-31T00:00:00-04:00", "fund": {"entity": [
        {"longName": "Federal National Mortgage Assn.", "sharesHeld": "0", "marketValue": 5309376278.53, "couponRate": "2.000", "maturityDate": "11/01/2027-12/01/2056", "faceAmount": "6637050857", "ticker": "", "percentWeight": "1.33"},
        {"longName": "United States Treasury Note/Bond", "sharesHeld": "0", "marketValue": 848746303.87, "couponRate": "3.500", "maturityDate": "01/31/2028", "faceAmount": "859252000", "ticker": "TNOTE", "percentWeight": "2.07"}]}})
    _d, rows, _n = E.vanguard_json(bond, "bond")
    assert [(r["cls"], r["sub"], r["mat"], r["q"], r.get("t")) for r in rows] == [("Fixed Income", "Agency and mortgage", "2056-12-01", 6637050857.0, None), ("Fixed Income", "Treasury", "2028-01-31", 859252000.0, None)]
    _d, rows, _n = E.vanguard_json(json.dumps({"size": 1, "asOfDate": "2026-10-31", "fund": {"entity": [{"longName": "Vanguard Market Liquidity Fund", "marketValue": 1054998105.54, "faceAmount": "1054998106", "percentWeight": "0.06"}]}}), "short-term-reserve")
    assert rows[0]["cls"] == "Cash" and rows[0]["q"] == 1054998106.0
    finder = '<a href="/us/en/investments/semiconductor-etf-smh/">SMH</a> <a href="/us/en/investments/angel-high-yield-bond-etf-angl/overview/">ANGL</a> <a href="/us/en/investments/vaneck-capital/private-growth-select-fund/">x</a>'
    assert E.vaneck_slugs(finder) == {"SMH": "semiconductor-etf-smh", "ANGL": "angel-high-yield-bond-etf-angl"}
    wb = workbook([["VanEck Semiconductor ETF (SMH)"], ["Daily Holdings (%)", "as of 11/27/2026"], [], ["Number", "Ticker", "Holding Name", "Identifier (FIGI)", "Shares", "Asset Class", "Market Value (US$)", "Notional Value", "% of Net Assets"],
                   [1, "NVDA", "Nvidia Corp", FAKE_ID, 31000000, "Stock", 5285500000.0, 5285500000.0, 19.5], [2, "TSM", "Taiwan Semiconductor Manufacturing Co L", FAKE_ID, 9000000, "Stock", 2700000000.0, 2700000000.0, 9.9]], prefix="x:")
    d = E.vaneck_workbook(wb, "SMH")
    assert d["as_of"] == "2026-11-27" and [(r["t"], r["w"], r["mv"], r["q"], r["cls"]) for r in d["rows"]] == [("NVDA", 19.5, 5285500000.0, 31000000.0, "Equity"), ("TSM", 9.9, 2700000000.0, 9000000.0, "Equity")]
    assert FAKE_ID not in json.dumps(d) and E.worth(d["rows"]) == (7985500000.0, 29.4)
    for wrong in (lambda: E.first_trust_page("<html>no table</html>", "FXN"), lambda: E.vanguard_json("<html>", "stock"), lambda: E.vaneck_workbook(b"PK not a zip", "SMH")):
        try:
            wrong()
            raise AssertionError("a page that is not the file was read")
        except E.NotHandled:
            pass


def test_a_stock_listed_abroad_a_bond_named_by_its_coupon_a_money_fund():
    """Found in the first dry run: a third of a world fund's lines were called Other (stocks listed abroad), a short
    bond fund's notes were called Other (the file has no coupon column: the name carries it), and a money market fund
    held as cash was called a stock."""
    rows = E.finish([
        {"n": "MEDIATEK INC", "t": "2454 TT", "w": 2.1, "mv": 5e6},
        {"n": "SUZHOU CENTEC COMMUNICATIO-A", "t": "688702 C1", "w": 1.0, "mv": 2e6},
        {"n": "CREDIT AGRICOLE SA/LONDON MTN 4 1/8 01/10/27", "w": 3.9, "mv": 6786505.0},
        {"n": "AMERICAN HONDA FINANCE CORP MTN 4.9 03/12/27", "w": 3.3, "mv": 5751526.0},
        {"n": "U.S. Treasury Bill, 0%, due 12/31/2026", "w": 34.1, "mv": 9.8e8},
        {"n": "STATE ST INST US GOV", "t": "GVMXX", "w": 5.8, "mv": 6940495.0},
        {"n": "SPY 12/31/2026 762.63 P", "w": 4.8, "mv": 1.6e8},
        {"n": "ANTHROPIC, PBC", "w": 4.6, "mv": 1.6e7},
        {"n": "MICROSOFT CORP", "t": "MSFT", "w": 4.1, "mv": 1.4e7},
    ])
    got = [(r["cls"], r.get("sub"), r.get("t"), r.get("loc")) for r in rows]
    assert got == [("Equity", None, None, "TT"), ("Equity", None, None, "C1"), ("Fixed Income", "Other bonds", None, None), ("Fixed Income", "Other bonds", None, None),
                   ("Fixed Income", "Treasury", None, None), ("Cash", None, "GVMXX", None), ("Options", None, None, None), ("Other", None, None, None), ("Equity", None, "MSFT", None)], got
    more = E.finish([{"n": "KOREAN WON", "w": 0.1, "mv": 1e4}, {"n": "EURO", "w": 0.1, "mv": 1e4}, {"n": "Other/Cash", "w": 0.2, "mv": 2e4}, {"n": "GOLDMAN FS TRSY OBLIG INST 468", "w": 1.0, "mv": 1e6},
                     {"n": "ACYN Autocall Derivative Citi", "w": 0.1, "mv": -1e5}, {"n": "2BABA US 12/18/26 C90.01 FLX", "w": 0.3, "mv": 3e4}, {"n": "SMITH & NEPHEW PLC", "t": "SN/ LN", "w": 1.2, "mv": 1e6},
                     {"n": "CHARTWELL RETIREMENT RESIDEN", "t": "CSH-U CN", "w": 1.1, "mv": 1e6}, {"n": "DOLLAR GENERAL CORP", "t": "DG", "w": 1.0, "mv": 1e6}, {"n": "OPENAI GROUP PBC SERIES C", "w": 2.0, "mv": 2e6}])
    assert [r["cls"] for r in more] == ["Cash", "Cash", "Cash", "Cash", "Swaps", "Options", "Equity", "Equity", "Equity", "Other"], [r["cls"] for r in more]
    assert [r.get("loc") for r in more][6:8] == ["LN", "CN"]
    by_sector = E.finish([{"n": "Rolls-Royce Holdings Plc", "sector": "Industrials", "w": 1.0, "mv": 1e6}, {"n": "Mystery Line", "sector": "Bond", "w": 1.0, "mv": 1e6}, {"n": "Mystery Two", "w": 1.0, "mv": 1e6}])
    assert [r["cls"] for r in by_sector] == ["Equity", "Other", "Other"], "a line with an industry sector and no ticker is a stock listed abroad"
    assert "key=lambda t: (-size.get(t, 0.0), t)" in open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source", "lambda_function.py"), encoding="utf-8").read(), "a family's largest fund is asked first"
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source", "lambda_function.py"), encoding="utf-8").read()
    assert "except E.NotHandled:" in src and '"a part of the fund only"' in src and "VANGUARD_WHOLE = 75.0" in src, "a kind that does not answer never leaves a part kept as the fund"
    assert "timedelta(days=wait_days, seconds=1)" in src, "a fund that was not read is asked again in the next run"
    try:
        E.vanguard_json(json.dumps({"message": "x", "name": "y", "response": {}, "status": 500}), "stock")
        raise AssertionError("an error document was read as holdings")
    except E.NotHandled as exc:
        assert "error" in str(exc)
    assert 're.sub(r"[^A-Z0-9.\\-]", "", str(t).upper())' in src, "a ticker from the ledger is read without the sign a catalogue prints after it"
    # a stock whose name ends in a date-like figure stays a stock: it has a ticker
    assert E.finish([{"n": "ACME 5 01/02/30", "t": "ACME", "w": 1.0, "mv": 1.0}])[0]["cls"] == "Equity"
    # ARK leaves a renamed fund's old file up: the engine asks every name and keeps the newest
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source", "lambda_function.py"), encoding="utf-8").read()
    assert 'got["as_of"] > best["as_of"]' in src and "ARK_NAMES.get(t" in src


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
