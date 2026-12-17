"""The hedge funds the crowding board follows. Pure data and one pure function.

A 13F report does not say what kind of manager filed it, so the board keeps its own list of well-known hedge funds,
each with a style. Names are matched against the managers that filed for the newest quarter (data/institutions.json's
manager table); the largest match of a pattern is taken, and a fixed CIK, where one is given, wins. A fund's CIK does
not change, so the same list reads every older quarter.

Styles:
  fundamental   stock pickers, long / short (the "Tiger cubs" and their peers): their top ten holdings are the
                crowded trades the board counts (the way sell-side "VIP" lists are built)
  activist      funds that buy a stake and push the company
  multi         multi-manager platforms (many teams, hedged books): counted in ownership, not in the top ten count
  quant         systematic funds: thousands of small positions, counted in ownership only
  macro         macro funds that also file stock positions

Market makers (Jane Street, Susquehanna, Virtu, Hudson River) are left out: what they file is inventory, not a view.
"""
import re

FUNDS = [
    # name pattern (upper case, regex), style, fixed CIK or None
    (r"TIGER GLOBAL MANAGEMENT", "fundamental", 1167483),
    (r"COATUE MANAGEMENT", "fundamental", 1135730),
    (r"VIKING GLOBAL INVESTORS", "fundamental", 1103804),
    (r"LONE PINE CAPITAL", "fundamental", 1061165),
    (r"MAVERICK CAPITAL", "fundamental", None),
    (r"D1 CAPITAL PARTNERS", "fundamental", None),
    (r"WHALE ROCK CAPITAL", "fundamental", None),
    (r"ALTIMETER CAPITAL", "fundamental", None),
    (r"DURABLE CAPITAL PARTNERS", "fundamental", None),
    (r"DRAGONEER INVESTMENT", "fundamental", None),
    (r"LAKEWOOD CAPITAL", "fundamental", None),
    (r"GLENVIEW CAPITAL", "fundamental", None),
    (r"THIRD POINT LLC", "fundamental", None),
    (r"GREENLIGHT CAPITAL", "fundamental", None),
    (r"APPALOOSA", "fundamental", None),
    (r"BAUPOST GROUP", "fundamental", None),
    (r"SOROBAN CAPITAL", "fundamental", None),
    (r"EMINENCE CAPITAL", "fundamental", None),
    (r"HOUND PARTNERS", "fundamental", None),
    (r"STEADFAST CAPITAL", "fundamental", None),
    (r"TYBOURNE CAPITAL", "fundamental", None),
    (r"DARSANA CAPITAL", "fundamental", None),
    (r"MATRIX CAPITAL MANAGEMENT", "fundamental", None),
    (r"FARALLON CAPITAL", "fundamental", None),
    (r"EGERTON CAPITAL", "fundamental", None),
    (r"LANSDOWNE PARTNERS", "fundamental", None),
    (r"CHILDREN.?S INVESTMENT FUND", "fundamental", None),
    (r"HOLOCENE ADVISORS", "fundamental", None),
    (r"WOODLINE PARTNERS", "fundamental", None),
    (r"SUVRETTA CAPITAL", "fundamental", None),
    (r"ATREIDES MANAGEMENT", "fundamental", None),
    (r"SRS INVESTMENT MANAGEMENT", "fundamental", None),
    (r"DUQUESNE FAMILY OFFICE", "fundamental", None),
    (r"SOROS FUND MANAGEMENT", "fundamental", None),
    (r"GREENOAKS", "fundamental", None),
    (r"SPRUCE HOUSE", "fundamental", None),
    (r"KORA MANAGEMENT", "fundamental", None),
    (r"CAT ROCK CAPITAL", "fundamental", None),
    (r"HHLR ADVISORS", "fundamental", None),
    (r"SYLEBRA CAPITAL", "fundamental", None),
    (r"VALINOR MANAGEMENT", "fundamental", None),
    (r"ALKEON CAPITAL", "fundamental", None),
    (r"JERICHO CAPITAL", "fundamental", None),
    (r"SHANNON RIVER", "fundamental", None),
    (r"TWO CREEKS CAPITAL", "fundamental", None),
    (r"LIGHT STREET CAPITAL", "fundamental", None),
    (r"PALESTRA CAPITAL", "fundamental", None),
    (r"ABRAMS CAPITAL MANAGEMENT", "fundamental", None),
    (r"DEERFIELD MANAGEMENT", "fundamental", None),
    (r"RA CAPITAL MANAGEMENT", "fundamental", None),
    (r"BAKER BROS\.? ADVISORS", "fundamental", None),
    (r"PERCEPTIVE ADVISORS", "fundamental", None),
    (r"SAMLYN CAPITAL", "fundamental", None),
    (r"PERSHING SQUARE", "activist", 2026053),
    (r"ELLIOTT INVESTMENT MANAGEMENT", "activist", 1791786),
    (r"STARBOARD VALUE", "activist", None),
    (r"TRIAN FUND MANAGEMENT", "activist", None),
    (r"VALUEACT", "activist", None),
    (r"ICAHN CARL", "activist", None),
    (r"JANA PARTNERS", "activist", None),
    (r"CORVEX MANAGEMENT", "activist", None),
    (r"SACHEM HEAD", "activist", None),
    (r"ENGAGED CAPITAL", "activist", None),
    (r"CITADEL ADVISORS", "multi", 1423053),
    (r"MILLENNIUM MANAGEMENT", "multi", 1273087),
    (r"POINT72 ASSET MANAGEMENT", "multi", 1603466),
    (r"BALYASNY ASSET MANAGEMENT", "multi", 1218710),
    (r"SCHONFELD STRATEGIC ADVISORS", "multi", 1665241),
    (r"EXODUSPOINT CAPITAL", "multi", None),
    (r"VERITION FUND MANAGEMENT", "multi", None),
    (r"HUDSON BAY CAPITAL", "multi", None),
    (r"WALLEYE", "multi", None),
    (r"MARSHALL WACE", "multi", 1318757),
    (r"JAIN GLOBAL", "multi", None),
    (r"EISLER CAPITAL", "multi", None),
    (r"RENAISSANCE TECHNOLOGIES", "quant", 1037389),
    (r"TWO SIGMA INVESTMENTS", "quant", 1179392),
    (r"D\. ?E\. SHAW & CO", "quant", 1009207),
    (r"AQR CAPITAL MANAGEMENT", "quant", 1167557),
    (r"QUBE RESEARCH", "quant", None),
    (r"SQUAREPOINT", "quant", None),
    (r"MAN GROUP", "quant", None),
    (r"BRIDGEWATER ASSOCIATES", "macro", 1350694),
    (r"TUDOR INVESTMENT", "macro", None),
    (r"MOORE CAPITAL MANAGEMENT", "macro", None),
    (r"BREVAN HOWARD", "macro", None),
]
EXCLUDED = {1595888: "Jane Street (market maker)", 1446194: "Susquehanna (market maker)"}
TOP10_STYLES = ("fundamental", "activist")      # whose top ten holdings make the crowded-trade count
MIN_BOOK = 200e6                                 # a name match smaller than this is not the fund


def resolve(managers):
    """managers: [(cik, name, value_usd)] -> ([{cik, name, style, pattern, value}], [pattern not found]).
    A fixed CIK wins; otherwise the largest filer whose name fits the pattern and holds at least MIN_BOOK."""
    by_cik = {int(c): (n, v) for c, n, v in managers}
    out, missing, used = [], [], set()
    for pattern, style, cik in FUNDS:
        if style is None:
            continue
        pick = None
        if cik and cik in by_cik:
            pick = (cik,) + by_cik[cik]
        else:
            rx = re.compile(pattern)
            hits = [(c, n, v) for c, (n, v) in by_cik.items() if rx.search(str(n).upper()) and (v or 0) >= MIN_BOOK and c not in EXCLUDED]
            if hits:
                pick = max(hits, key=lambda h: h[2] or 0)
            elif cik:
                pick = (cik, None, None)          # fixed CIK that did not file this quarter: still read in older quarters
        if not pick or pick[0] in used:
            missing.append(pattern)
            continue
        used.add(pick[0])
        out.append({"cik": int(pick[0]), "name": pick[1], "style": style, "pattern": pattern, "value": pick[2]})
    return out, missing
