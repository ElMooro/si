"""Tests for justhodl-etf-bank's readers, on the issuers' real figures of 2026-11-27 (ops 7073 / 7074). Run: python run_tests.py"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import eb_parse as E  # noqa: E402


def test_numbers_and_dates():
    assert E.num("1,158,450,000.00") == 1158450000.0 and E.num("$716.71") == 716.71 and E.num({"d": "731.39", "r": 731.388835}) == 731.388835
    assert E.num("--") is None and E.num("") is None and E.num("abc") is None
    for text in (20261127, "2026-11-27", "11/27/2026", "11/27/2026 12:00:00 AM", "Nov 27, 2026", "Nov 27 2026", "27-Nov-2026", {"d": "Nov 27, 2026", "r": 20261127}):
        assert E.iso(text) == "2026-11-27", text
    assert E.iso("13/45/2026") is None and E.iso("soon") is None


def test_the_issuer_is_told_from_the_name():
    for name, issuer in (("iShares Core S&P 500 ETF", "iShares"), ("State Street SPDR S&P 500 ETF", "State Street"), ("Invesco QQQ Trust", "Invesco"),
                         ("ProShares UltraPro QQQ", "ProShares"), ("Direxion Daily Semiconductor Bull 3X ETF", "Direxion"), ("FT Vest U.S. Equity Buffer ETF", "First Trust"),
                         ("First Trust NASDAQ Cybersecurity ETF", "First Trust"), ("Global X Robotics & Artificial Intelligence ETF", "Global X"), ("Vanguard S&P 500 ETF", "Vanguard")):
        assert E.issuer_of(name) == issuer, name
    assert E.issuer_of("Some Unknown Fund") is None and E.issuer_of("") is None


def test_ishares_catalogue_gives_shares_as_net_assets_over_nav():
    doc = {str(i): {"localExchangeTicker": "X%d" % i, "fundName": "Fund %d" % i, "portfolioId": i, "navAmount": {"r": 10.0}, "navAmountAsOf": {"r": 20261127},
                    "totalNetAssets": {"r": 1000.0}, "totalNetAssetsFundAsOf": {"r": 20261127}} for i in range(60)}
    doc["239726"] = {"localExchangeTicker": "IVV", "fundName": "iShares Core S&P 500 ETF", "portfolioId": 239726, "productPageUrl": "/us/products/239726/ishares-core-s-p-500-etf",
                     "navAmount": {"d": "731.39", "r": 731.388835}, "navAmountAsOf": {"d": "Nov 27, 2026", "r": 20261127}, "totalNetAssets": {"r": 847277395824.07},
                     "totalNetAssetsFund": {"r": 847277395824.07}, "totalNetAssetsFundAsOf": {"r": 20261127}, "aladdinAssetClass": "Equity"}
    doc["1"]["totalNetAssetsFundAsOf"] = {"r": 20261125}                 # net assets of another day than the NAV: no shares are made of them
    doc["239726"]["productView"] = ["etf"]
    doc["282302"] = {"localExchangeTicker": "BSPIX", "fundName": "iShares S&P 500 Index Fund", "portfolioId": 282302, "navAmount": {"r": 800.0}, "navAmountAsOf": {"r": 20261127},
                     "totalNetAssetsFund": {"r": 58e9}, "totalNetAssetsFundAsOf": {"r": 20261127}, "productView": ["mutualFund"], "productType": "BLK_MUTUAL_FUND_DATA"}
    cat = E.ishares_screener(json.dumps(doc))
    assert cat["IVV"]["etf"] is True and cat["X2"]["etf"] is True and cat["BSPIX"]["etf"] is False       # a share class of a mutual fund is named, and named for what it is
    assert E.is_etf({"productType": "BLK_MUTUAL_FUND_DATA"}) is False and E.is_etf({"productView": "etf"}) is True
    r = cat["IVV"]["row"]
    assert r[0] == "2026-11-27" and abs(r[2] - 1158450000) < 1 and cat["IVV"]["pid"] == "239726"      # the issuer's own shares outstanding that day
    assert cat["X1"]["row"] is None and cat["X2"]["row"][2] == 100.0
    try:
        E.ishares_screener(json.dumps({"a": {}}))
    except E.NotHandled:
        return
    raise AssertionError("a catalogue of one fund was read")


def test_state_street_catalogue():
    rows = [{"domicile": "US", "fundName": "F%d" % i, "fundTicker": "S%d" % i, "nav": ["$10.00", 10.0], "aum": ["$5.00 M", 5.0], "asOfDate": ["Nov 25 2026", "2026-11-25"]} for i in range(25)]
    rows.append({"domicile": "US", "fundName": "State Street® SPDR® S&P 500® ETF Trust", "fundTicker": "SPY", "nav": ["$716.71", 716.71], "aum": ["$762,991.36 M", 762991.36],
                 "asOfDate": ["Nov 25 2026", "2026-11-25"]})
    rows.append({"domicile": "IE", "fundName": "UCITS", "fundTicker": "SPY5", "nav": ["$1", 1.0], "aum": ["$1 M", 1.0], "asOfDate": ["Nov 25 2026", "2026-11-25"]})
    rows.append({"domicile": "US", "fundName": "SPDR® Gold Shares", "fundTicker": "GLD®", "nav": ["$380.00", 380.0], "aum": ["$120,000.00 M", 120000.0], "asOfDate": ["Nov 25 2026", "2026-11-25"]})
    out = E.ssga_finder(json.dumps({"data": {"funds": {"etfs": {"datas": rows}}}}))
    assert "GLD" in out and not [t for t in out if "®" in t] and E.clean_ticker("GLDM®") == "GLDM" and E.clean_ticker("BRK.B") == "BRK.B"      # the sign after a ticker is the catalogue's, not the exchange's
    r = out["SPY"]["row"]
    assert r[0] == "2026-11-25" and abs(r[2] - 762991.36e6 / 716.71) < 1 and abs(r[2] / 1064582116 - 1) < 1e-4       # the issuer's own count that day: 1,064,582,116
    assert "SPY5" not in out and "®" not in out["SPY"]["name"]


def _workbook(rows):
    """A workbook as a spreadsheet program writes it: text in the shared strings, numbers in the cells."""
    import io
    import zipfile
    shared, body = [], ""
    for i, cells in enumerate(rows, 1):
        body += '<row r="%d">' % i
        for j, v in enumerate(cells):
            ref = "%s%d" % (chr(65 + j), i)
            if isinstance(v, str) and v:
                if v not in shared:
                    shared.append(v)
                body += '<c r="%s" t="s"><v>%d</v></c>' % (ref, shared.index(v))
            elif v != "":
                body += '<c r="%s"><v>%s</v></c>' % (ref, repr(v).replace("e+", "E"))
        body += "</row>"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("xl/sharedStrings.xml", "<sst>%s</sst>" % "".join("<si><t>%s</t></si>" % t.replace("&", "&amp;") for t in shared))
        zf.writestr("xl/worksheets/sheet1.xml", "<worksheet><sheetData>%s</sheetData></worksheet>" % body)
    return buf.getvalue()


def test_state_street_history_workbook():
    # State Street's own figures for SPY (ops 7113): 27-Nov-2026, NAV 728.140359, 1,066,682,116 shares, $776,694,298,662 of net assets
    rows = [["Fund Name:", "State Street® SPDR® S&P 500® ETF Trust"], ["Ticker Symbol:", "SPY"], [], ["Date", "NAV", "Shares Outstanding", "Total Net Assets"],
            ["27-Nov-2026", 728.140359, 1066682116.0, 776694298662.31], ["25-Nov-2026", 716.71, 1064582116.0, 762991360000.0], ["24-Nov-2026", 710.0, 1064082116.0, 755498302360.0],
            ["Before investing in a fund, consider its objectives, risks, charges and expenses.", "", "", ""]]
    named, hist = E.ssga_history(_workbook(rows), "SPY")
    assert named == "SPY" and [r[0] for r in hist] == ["2026-11-27", "2026-11-25", "2026-11-24"]                    # newest first; the notice under the table is not a day
    assert hist[0] == ["2026-11-27", 728.140359, 1066682116.0, 776694298662.31]                                     # the count as the fund gave it, not a quotient
    gold = [["Fund Name:", "SPDR® Gold Shares"], ["Ticker Symbol:", "GLD®"], ["Date", "NAV", "Shares Outstanding", "Total Net Assets"], ["27-Nov-2026", 332.980175, 360600000.0, 120072651176.79]]
    assert E.ssga_history(_workbook(gold), "GLD")[0] == "GLD"                                                       # the sign after the ticker is the catalogue's
    for bad, why in ((rows[:1] + [["Ticker Symbol:", "XLK"]] + rows[2:], "another fund"), (rows[:4] + [["27-Nov-2026", 728.140359, 1066682116.0, 5.0e9]], "not the net assets"),
                     (rows[:3] + [["Date", "Close"]], "no table"), (rows[:4], "no day")):
        try:
            E.ssga_history(_workbook(bad), "SPY")
            raise AssertionError("read a workbook it should refuse: " + why)
        except E.NotHandled as exc:
            assert why in str(exc), exc
    try:
        E.ssga_history(b"<html>not found</html>", "SPY")
        raise AssertionError("read a page as a workbook")
    except E.NotHandled:
        pass


def test_invesco_list_of_days():
    # Invesco's own figures for QQQ (ops 7114): net assets to the cent over a six-place NAV is the share count itself (701,650,000 on 2026-11-27)
    day = lambda d, nav, aum: {"effectiveDate": d, "netAssetValue": nav, "shareclassTotalNetAssets": aum, "totalNetAssets": aum, "marketValue": None}      # noqa: E731
    doc = [day("2026-11-24", 640.0, 448640000000.0), day("2026-11-25", 645.0, 452241750000.0), day("2026-11-26", 645.0, 452241750000.0),      # Thanksgiving: the day before, carried
           day("2026-11-27", 650.449204, 456387683690.16), day("2026-11-28", 650.449204, 456387683690.16), day("2026-11-29", 650.449204, 456387683690.16),
           {"effectiveDate": "2026-11-23", "netAssetValue": None, "shareclassTotalNetAssets": None}]
    known = ["2026-11-27", 650.449204, 701650000.0, 456387683690.16]
    hist = E.invesco_history(json.dumps(doc), known)
    assert [r[0] for r in hist] == ["2026-11-27", "2026-11-25", "2026-11-24"]                                        # no weekend, no carried holiday, no empty day
    assert hist[0][2] == 701650000.0 and hist[1][2] == 701150000.0 and hist[2][2] == 701000000.0
    for bad_known in (["2026-11-27", 218.23, 1.0, 1.0], ["2026-12-01", 650.449204, 1.0, 1.0]):                       # the list does not name its fund: it must hold the day we know
        try:
            E.invesco_history(json.dumps(doc), bad_known)
            raise AssertionError("took another fund's list")
        except E.NotHandled:
            pass
    for bad in ({"message": "no"}, []):
        try:
            E.invesco_history(json.dumps(bad))
            raise AssertionError("read %r" % (bad,))
        except E.NotHandled:
            pass
    led = {}
    E.merge(led, "QQQ", [known], exact=True)
    E.merge(led, "QQQ", [["2026-11-27", 650.449204, 701650001.0, 456387683690.16]] + hist[1:])                       # a quotient never replaces the day the fund's own document gave
    assert led["QQQ"]["rows"][0][2] == 701650000.0 and len(led["QQQ"]["rows"]) == 3 and led["QQQ"]["exact"] == ["2026-11-27"]


def test_invesco_documents_must_be_the_fund_asked_for():
    text = json.dumps({"effectiveDate": "2026-11-27", "cusip": "QQQ", "currency": "USD", "nav": 650.449204, "marketValue": 456387683690.16, "sharesOutstanding": 701650000})
    assert E.invesco_prices(text, "QQQ") == ["2026-11-27", 650.449204, 701650000.0, 456387683690.16]
    try:
        E.invesco_prices(text, "RSP")
    except E.NotHandled:
        pass
    else:
        raise AssertionError("another fund's document was read as RSP's")
    h = E.invesco_holdings(json.dumps({"cusip": "QQQ", "effectiveDate": "2026-11-26", "effectiveBusinessDate": "2026-11-25", "holdings": [
        {"ticker": "AAPL", "issuerName": "Apple Inc", "units": 114647031, "percentageOfTotalNetAssets": 9.18488, "securityTypeName": "Common Stock", "cusip": "037833100"}]}), "QQQ")
    assert h["as_of"] == "2026-11-25" and h["rows"] == [{"t": "AAPL", "n": "Apple Inc", "w": 9.18488, "q": 114647031.0, "type": "Common Stock"}]
    assert "cusip" not in json.dumps(h)


def test_proshares_head_newest_first_and_a_cut_line_is_dropped():
    head = ("Date,ProShares Name,Ticker,NAV,Prior NAV,NAV Change (%),NAV Change ($),Shares Outstanding (000),Assets Under Management\n"
            "11/27/2026,ProShares UltraPro QQQ,TQQQ,48.7521,45.2549,7.72778,3.4972,609650,29721717765\n"
            "11/25/2026,ProShares UltraPro QQQ,TQQQ,45.2549,46.1579,-1.95633,-0.903,612200,27705049780\n"
            "11/24/2026,ProShares UltraPro QQQ,TQQQ,46.1579,49.1029,-5.99761,-2.945,600200,2770")
    rows = E.proshares_nav(head, "TQQQ")
    assert rows == [["2026-11-27", 48.7521, 609650000.0, 29721717765.0], ["2026-11-25", 45.2549, 612200000.0, 27705049780.0]]
    assert E.proshares_nav(head, "SQQQ") == []
    try:
        E.proshares_nav("<html>404</html>", "TQQQ")
    except E.NotHandled:
        return
    raise AssertionError("a page was read as a NAV file")


def test_direxion_file():
    text = ('Direxion Daily Semiconductor Bull 3X ETF\nSOXL\nShares Outstanding:412200060\n\n\n'
            '"TradeDate","AccountTicker","StockTicker","SecurityDescription","Shares","Price","MarketValue","Cusip","HoldingsPercent"\n'
            '"11/27/2026 12:00:00 AM","SOXL","AMD","ADVANCED MICRO DEVICES","1945772.0000","406.0300","790041805.1600","007903107","5.9796479898"\n')
    d = E.direxion_csv(text, "SOXL")
    assert d["shares"] == 412200060.0 and d["as_of"] == "2026-11-27"
    assert d["rows"] == [{"t": "AMD", "n": "ADVANCED MICRO DEVICES", "q": 1945772.0, "px": 406.03, "mv": 790041805.16, "w": 5.9796479898}]
    try:
        E.direxion_csv(text, "SOXS")
    except E.NotHandled:
        return
    raise AssertionError("another fund's file was read")


WORKBOOK = """<?xml version="1.0"?><ss:Workbook xmlns:ss="urn:schemas-microsoft-com:office:spreadsheet">
<ss:Worksheet ss:Name="Holdings"><ss:Table>
<ss:Row><ss:Cell><ss:Data ss:Type="String">11/27/2026</ss:Data></ss:Cell></ss:Row>
<ss:Row><ss:Cell><ss:Data ss:Type="String">iShares Core S&amp;P 500 ETF</ss:Data></ss:Cell></ss:Row>
<ss:Row><ss:Cell><ss:Data ss:Type="String">Fund Holdings as of</ss:Data></ss:Cell><ss:Cell><ss:Data ss:Type="String">Nov 27, 2026</ss:Data></ss:Cell></ss:Row>
<ss:Row><ss:Cell><ss:Data ss:Type="String">Shares Outstanding</ss:Data></ss:Cell><ss:Cell><ss:Data ss:Type="String">1,158,450,000.00</ss:Data></ss:Cell></ss:Row>
<ss:Row></ss:Row>
<ss:Row><ss:Cell><ss:Data>Ticker</ss:Data></ss:Cell><ss:Cell><ss:Data>Name</ss:Data></ss:Cell><ss:Cell><ss:Data>Type</ss:Data></ss:Cell><ss:Cell><ss:Data>Sector</ss:Data></ss:Cell><ss:Cell><ss:Data>Asset Class</ss:Data></ss:Cell><ss:Cell><ss:Data>Market Value</ss:Data></ss:Cell><ss:Cell><ss:Data>Notional Value</ss:Data></ss:Cell><ss:Cell><ss:Data>Quantity</ss:Data></ss:Cell><ss:Cell><ss:Data>Price</ss:Data></ss:Cell><ss:Cell><ss:Data>Location</ss:Data></ss:Cell><ss:Cell><ss:Data>Exchange</ss:Data></ss:Cell><ss:Cell><ss:Data>Currency</ss:Data></ss:Cell><ss:Cell><ss:Data>FX Rate</ss:Data></ss:Cell><ss:Cell><ss:Data>Accrual Date</ss:Data></ss:Cell><ss:Cell><ss:Data>Notional Weight</ss:Data></ss:Cell><ss:Cell><ss:Data>Market Weight</ss:Data></ss:Cell><ss:Cell><ss:Data>CUSIP</ss:Data></ss:Cell></ss:Row>
<ss:Row><ss:Cell><ss:Data>AAPL</ss:Data></ss:Cell><ss:Cell><ss:Data>APPLE</ss:Data></ss:Cell><ss:Cell><ss:Data>EQUITY</ss:Data></ss:Cell><ss:Cell><ss:Data>Information Technology</ss:Data></ss:Cell><ss:Cell><ss:Data>Equity</ss:Data></ss:Cell><ss:Cell><ss:Data>70439442096.66</ss:Data></ss:Cell><ss:Cell><ss:Data>70439442096.66</ss:Data></ss:Cell><ss:Cell><ss:Data>196461879</ss:Data></ss:Cell><ss:Cell><ss:Data>358.54</ss:Data></ss:Cell><ss:Cell><ss:Data>United States</ss:Data></ss:Cell><ss:Cell><ss:Data>NASDAQ</ss:Data></ss:Cell><ss:Cell><ss:Data>USD</ss:Data></ss:Cell><ss:Cell><ss:Data>1</ss:Data></ss:Cell><ss:Cell><ss:Data>--</ss:Data></ss:Cell><ss:Cell><ss:Data>8.3</ss:Data></ss:Cell><ss:Cell><ss:Data>8.31</ss:Data></ss:Cell><ss:Cell><ss:Data>037833100</ss:Data></ss:Cell></ss:Row>
</ss:Table></ss:Worksheet>
<ss:Worksheet ss:Name="Historical"><ss:Table>
<ss:Row><ss:Cell><ss:Data>As Of</ss:Data></ss:Cell><ss:Cell><ss:Data>NAV per Share</ss:Data></ss:Cell><ss:Cell><ss:Data>Ex-Dividends</ss:Data></ss:Cell><ss:Cell><ss:Data>Shares Outstanding</ss:Data></ss:Cell></ss:Row>
<ss:Row><ss:Cell><ss:Data>Nov 27, 2026</ss:Data></ss:Cell><ss:Cell><ss:Data>731.388835</ss:Data></ss:Cell><ss:Cell><ss:Data>--</ss:Data></ss:Cell><ss:Cell><ss:Data>1158450000</ss:Data></ss:Cell></ss:Row>
<ss:Row><ss:Cell><ss:Data>Nov 25, 2026</ss:Data></ss:Cell><ss:Cell><ss:Data>719.874874</ss:Data></ss:Cell><ss:Cell><ss:Data>--</ss:Data></ss:Cell><ss:Cell><ss:Data>1157650000</ss:Data></ss:Cell></ss:Row>
</ss:Table></ss:Worksheet></ss:Workbook>"""


def test_ishares_workbook_holdings_and_history_without_identifiers():
    wb = E.ishares_workbook(WORKBOOK.encode())
    assert wb["as_of"] == "2026-11-27" and wb["shares"] == 1158450000.0
    assert wb["rows"] == [{"t": "AAPL", "n": "APPLE", "sector": "Information Technology", "cls": "Equity", "mv": 70439442096.66, "w": 8.31, "q": 196461879.0, "px": 358.54,
                           "loc": "United States", "exch": "NASDAQ", "ccy": "USD"}]                # where the line trades is kept: AIR in Paris is not AIR in New York
    assert wb["history"] == [["2026-11-27", 731.388835, 1158450000.0, round(731.388835 * 1158450000.0, 2)], ["2026-11-25", 719.874874, 1157650000.0, round(719.874874 * 1157650000.0, 2)]]
    assert "037833100" not in json.dumps(wb)                             # the CUSIP column is never read
    trust = WORKBOOK[:WORKBOOK.index('<ss:Worksheet ss:Name="Holdings"')] + WORKBOOK[WORKBOOK.index('<ss:Worksheet ss:Name="Historical"'):]
    wb = E.ishares_workbook(trust.encode())                              # a trust that holds metal: no holdings sheet, the same history of shares
    assert wb["rows"] == [] and wb["as_of"] is None and [h[0] for h in wb["history"]] == ["2026-11-27", "2026-11-25"]
    try:
        E.ishares_workbook(WORKBOOK[:WORKBOOK.index('<ss:Worksheet ss:Name="Holdings"')].encode() + b'<ss:Worksheet ss:Name="Disclaimers"><ss:Table></ss:Table></ss:Worksheet></ss:Workbook>')
    except E.NotHandled:
        pass
    else:
        raise AssertionError("a workbook with neither sheet was read")
    try:
        E.ishares_workbook(b"<!DOCTYPE html><html>blocked</html>")
    except E.NotHandled:
        return
    raise AssertionError("a page was read as a workbook")


def test_the_ledger_keeps_exact_days_and_counts_restatements():
    led = {}
    assert E.merge(led, "IVV", [["2026-11-27", 731.39, 1158450001.2, 8.47e11]], name="iShares Core S&P 500 ETF") == (1, 0)       # derived from the catalogue
    assert E.merge(led, "IVV", [["2026-11-27", 731.388835, 1158450000.0, 8.47e11], ["2026-11-25", 719.874874, 1157650000.0, 8.33e11]], exact=True) == (1, 0)
    assert led["IVV"]["rows"][0][2] == 1158450000.0 and led["IVV"]["exact"] == ["2026-11-25", "2026-11-27"]
    assert E.merge(led, "IVV", [["2026-11-27", 731.39, 1158450001.2, 8.47e11]]) == (0, 0) and led["IVV"]["rows"][0][2] == 1158450000.0     # a derived reading never replaces an exact one
    assert E.merge(led, "IVV", [["2026-11-25", 719.874874, 1157700000.0, 8.33e11]], exact=True) == (0, 1)                                 # the issuer restated a day
    assert [r[0] for r in led["IVV"]["rows"]] == ["2026-11-27", "2026-11-25"]
    fm = {}
    assert E.changed_only(fm, "VOO", ["2026-11-27", 670.0, 1.5e9, 1.0e12]) == 1
    assert E.changed_only(fm, "VOO", ["2026-11-28", 671.0, 1.5e9, 1.0e12]) == 0          # the same shares the next day: FMP has not refreshed
    assert E.changed_only(fm, "VOO", ["2026-11-29", 672.0, 1.51e9, 1.0e12]) == 1 and len(fm["VOO"]["rows"]) == 2
    assert E.clean_rows([{"t": "A", "cusip": "x", "ISIN": "y", "q": 1}]) == [{"t": "A", "q": 1}]


def test_the_exchange_is_among_the_fields_kept_and_the_set_is_numbered():
    assert ("exch", ("Exchange",)) in E.HOLDING_FIELDS and E.HOLDING_FIELDS_SET >= 2          # a bank that keeps more of a line asks every workbook again
    assert E.clean_rows([{"t": "AIR", "n": "AIRBUS GROUP", "exch": "Nyse Euronext - Euronext Paris", "loc": "France"}])[0]["exch"] == "Nyse Euronext - Euronext Paris"


def test_a_workbook_asked_for_and_not_read_waits_its_lap():
    assets = {"IVV": 8.5e11, "IEFA": 1.5e11, "IBIT": 4.4e10, "SMALL": 1e8, "NEW": None}
    assert E.workbook_order(assets, {}) == ["IVV", "IEFA", "IBIT", "SMALL", "NEW"]                       # never asked: the largest first
    asked = {"IVV": "2026-11-30T04:55:00Z", "IEFA": "2026-11-30T11:42:00Z"}                               # IVV was read at first light; IEFA refused this morning
    order = E.workbook_order(assets, asked)
    assert order[:3] == ["IBIT", "SMALL", "NEW"] and order[3:] == ["IVV", "IEFA"]                         # the refusal does not head the next run
    asked.update({"IBIT": "2026-12-01T11:42:00Z", "SMALL": "2026-12-01T11:42:01Z", "NEW": "2026-12-01T11:42:02Z"})
    assert E.workbook_order(assets, asked)[:2] == ["IVV", "IEFA"]                                         # and comes round again when the lap does


def test_kept_holdings_carry_no_identifier_in_any_place():
    rows = [{"t": "aapl", "n": "APPLE", "q": 1.0, "cusip": "x", "ISIN": "y"}, {"t": "172967424", "n": "172967424 TRS 032824 CITIGROUP INC SWAP", "q": 2.0}, {"t": "-", "n": "USD CASH"}, {"n": "BLK CSH FND TREASURY SL AGENCY"}]
    out = E.clean_rows(rows)
    assert out[0] == {"t": "AAPL", "n": "APPLE", "q": 1.0} and out[1] == {"t": None, "n": "TRS 032824 CITIGROUP INC SWAP", "q": 2.0}
    assert out[2] == {"t": None, "n": "USD CASH"} and out[3] == {"n": "BLK CSH FND TREASURY SL AGENCY"}
    assert E.num("NaN") is None and E.num(float("inf")) is None and E.num("1,158,450,000.00") == 1158450000.0


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
