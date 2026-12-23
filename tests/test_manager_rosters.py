"""The hand-kept manager rosters of justhodl-whales, justhodl-smart-money-tracker and justhodl-smart-money-holdings
name the firm that really files under each SEC filer number (2026-12-23: Tudor's row was Ameriprise, Lone Pine's was
Baupost, ARK's was RA Capital ...). FILERS is copied from data/institutions/managers.json, quarter 2026-09-30.

Run: python3 tests/test_manager_rosters.py [engine ...]
"""
import ast
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
ROSTERS = {"justhodl-whales": ("WHALES", "BANKS"), "justhodl-smart-money-tracker": ("WELL_KNOWN_FUNDS",), "justhodl-smart-money-holdings": ("CONCENTRATED_FUNDS",)}
FILERS = {
    19617: "JPMORGAN CHASE & CO",
    70858: "BANK OF AMERICA CORP /DE/",
    93751: "STATE STREET CORP",
    315066: "FMR LLC",
    732905: "Tweedy, Browne Co LLC",
    807249: "GAMCO INVESTORS, INC. ET AL",
    807985: "SOUTHEASTERN ASSET MANAGEMENT INC/TN/",
    883965: "WEITZ INVESTMENT MANAGEMENT, INC.",
    886982: "GOLDMAN SACHS GROUP INC",
    895421: "MORGAN STANLEY",
    898382: "COOPERMAN LEON G",
    902219: "WELLINGTON MANAGEMENT GROUP LLP",
    905567: "YACKTMAN ASSET MANAGEMENT LP",
    909661: "FARALLON CAPITAL MANAGEMENT, L.L.C.",
    921669: "ICAHN CARL C",
    923093: "TUDOR INVESTMENT CORP ET AL",
    934639: "MAVERICK CAPITAL LTD",
    936753: "ARIEL INVESTMENTS, LLC",
    949509: "OAKTREE CAPITAL MANAGEMENT LP",
    1000275: "ROYAL BANK OF CANADA",
    1009207: "D. E. Shaw & Co., Inc.",
    1020066: "SANDS CAPITAL MANAGEMENT, LLC",
    1029160: "SOROS FUND MANAGEMENT LLC",
    1036325: "Davis Selected Advisers",
    1037389: "RENAISSANCE TECHNOLOGIES LLC",
    1040273: "Third Point LLC",
    1056831: "FAIRHOLME CAPITAL MANAGEMENT LLC",
    1061165: "LONE PINE CAPITAL LLC",
    1061768: "BAUPOST GROUP LLC/MA",
    1067983: "Berkshire Hathaway Inc",
    1103804: "VIKING GLOBAL INVESTORS LP",
    1112520: "AKRE CAPITAL MANAGEMENT LLC",
    1135730: "COATUE MANAGEMENT LLC",
    1135778: "Miller Value Partners, LLC",
    1138995: "GLENVIEW CAPITAL MANAGEMENT, LLC",
    1167483: "TIGER GLOBAL MANAGEMENT LLC",
    1167557: "AQR CAPITAL MANAGEMENT LLC",
    1179392: "TWO SIGMA INVESTMENTS, LP",
    1273087: "MILLENNIUM MANAGEMENT LLC",
    1300714: "Anchorage Capital Group, L.L.C.",
    1313893: "Maple Capital Management, Inc.",
    1325447: "First Eagle Investment Management, LLC",
    1345471: "TRIAN FUND MANAGEMENT, L.P.",
    1350694: "Bridgewater Associates, LP",
    1353316: "Hound Partners, LLC",
    1374170: "NORGES BANK",
    1387322: "Whale Rock Capital Management LLC",
    1418814: "ValueAct Holdings, L.P.",
    1423053: "CITADEL ADVISORS LLC",
    1448574: "MOORE CAPITAL MANAGEMENT, LP",
    1489933: "DME Capital Management, LP",
    1510387: "Gotham Asset Management, LLC",
    1512857: "Brevan Howard Capital Management LP",
    1517137: "Starboard Value LP",
    1535630: "ELEMENT CAPITAL MANAGEMENT LLC",
    1536411: "Duquesne Family Office LLC",
    1549575: "Dalal Street, LLC",
    1562230: "Capital International Investors",
    1569049: "LIGHT STREET CAPITAL MANAGEMENT, LLC",
    1603466: "Point72 Asset Management, L.P.",
    1647251: "TCI FUND MANAGEMENT LTD",
    1656456: "APPALOOSA LP",
    1665241: "Schonfeld Strategic Advisors LLC",
    1697748: "ARK Investment Management LLC",
    1720792: "Ruane, Cunniff & Goldfarb L.P.",
    1747057: "D1 Capital Partners L.P.",
    1791786: "Elliott Investment Management L.P.",
    1897612: "T. Rowe Price Investment Management, Inc.",
    1993888: "Pictet Asset Management Holding SA",
    2012383: "BlackRock, Inc.",
    2026053: "PERSHING SQUARE INC.",
    2100119: "VANGUARD CAPITAL MANAGEMENT LLC",
    2100121: "VANGUARD PORTFOLIO MANAGEMENT LLC",
    2051323: "CAXTON ASSOCIATES LLP",
    2054122: "Longaeva Partners L.P.",
}
# no filing for that quarter under these numbers, so the bank cannot confirm them
UNCONFIRMED = {1478735: "Two Sigma Advisers", 1835549: "Engine No. 1"}
# the roster shows the person or the fund family instead of the filing name
SHOWN_AS = {1489933: "Greenlight", 898382: "Cooperman", 921669: "Icahn", 315066: "Fidelity", 807985: "Longleaf", 2054122: "Longaeva"}


def roster(engine):
    tree = ast.parse((ROOT / "aws/lambdas" / engine / "source/lambda_function.py").read_text(encoding="utf-8"))
    return [row for name in ROSTERS[engine] for n in tree.body if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == name for row in ast.literal_eval(n.value)]


def words(text):
    return [w for w in re.sub(r"[^a-z0-9 ]", "", text.lower().replace("/", " ").replace(".", "")).split() if len(w) > 2 or w == "de"]


def check(engine):
    rows = roster(engine)
    numbers = [int(c) for c, _ in rows]
    assert len(rows) > 20 and len(set(numbers)) == len(numbers), "one row per filer"
    for cik, name in rows:
        assert re.fullmatch(r"\d{10}", cik), cik
        real = SHOWN_AS.get(int(cik)) or FILERS.get(int(cik))
        assert real or int(cik) in UNCONFIRMED, "%s %s is not in the filers list" % (cik, name)
        if real:
            first = words(real)[0]
            assert first in words(name), "%s %s files as %s" % (cik, name, real)


def test_rosters():
    for engine in ROSTERS:
        check(engine)


if __name__ == "__main__":
    for engine in sys.argv[1:] or ROSTERS:
        check(engine)
        print("ok roster", engine)
