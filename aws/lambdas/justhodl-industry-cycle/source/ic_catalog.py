"""ic_catalog - the industries the strong vs weak industries engine reads, and the public series behind each.

Every series is free and official: Census M3 (orders, backlog, shipments, inventories), the Federal Reserve's G.17
(output and capacity use), BLS payrolls and hours (CES, from BLS), BLS JOLTS (openings, layoffs), BLS PPI
(prices, through FRED) and Census international trade by NAICS (exports, imports). A series that a source stops
answering is reported as missing; nothing is filled in.
"""

VERSION = "1.0.1"

# Manufacturing industries (NAICS). m3 = Census M3 category; ip / cu = G.17 output and capacity use on FRED;
# emp / hrs = CES all employees and production-worker weekly hours, asked of BLS; ppi = producer prices on FRED;
# naics = Census trade code; jolts = BLS JOLTS industry for layoffs and openings; etf = a market proxy if one exists.
MANUFACTURING = [
    # key, name, m3, ip, cu, emp, hrs, ppi, naics, jolts, etf, durable
    ("food", "Food", "11S", "IPG311S", "CAPUTLG311S", "CES3231100001", "CES3231100007", "PCU311311", "311", "340000", "XLP", False),
    ("beverage", "Beverages and tobacco", "12S", "IPG312S", "CAPUTLG312S", "CES3231200001", "CES3231200007", "PCU312312", "312", "340000", None, False),
    ("textile_mills", "Textile mills", "13S", "IPG313S", "CAPUTLG313S", "CES3231300001", "CES3231300007", "PCU313313", "313", "340000", None, False),
    ("textile_products", "Textile products", "14S", "IPG314S", "CAPUTLG314S", "CES3231400001", "CES3231400007", "PCU314314", "314", "340000", None, False),
    ("apparel", "Apparel", "15S", "IPG315S", "CAPUTLG315S", "CES3231500001", "CES3231500007", "PCU315315", "315", "340000", None, False),
    ("leather", "Leather", "16S", "IPG316S", "CAPUTLG316S", "CES3231600001", "CES3231600007", "PCU316316", "316", "340000", None, False),
    ("wood", "Wood products", "21S", "IPG321S", "CAPUTLG321S", "CES3132100001", "CES3132100007", "PCU321321", "321", "320000", "WOOD", True),
    ("paper", "Paper", "22S", "IPG322S", "CAPUTLG322S", "CES3232200001", "CES3232200007", "PCU322322", "322", "340000", None, False),
    ("printing", "Printing", "23S", "IPG323S", "CAPUTLG323S", "CES3232300001", "CES3232300007", "PCU323323", "323", "340000", None, False),
    ("petroleum", "Petroleum and coal products", "24S", "IPG324S", "CAPUTLG324S", "CES3232400001", "CES3232400007", "PCU324324", "324", "340000", "CRAK", False),
    ("chemicals", "Chemicals", "25S", "IPG325S", "CAPUTLG325S", "CES3232500001", "CES3232500007", "PCU325325", "325", "340000", None, False),
    ("plastics", "Plastics and rubber", "26S", "IPG326S", "CAPUTLG326S", "CES3232600001", "CES3232600007", "PCU326326", "326", "340000", None, False),
    ("nonmetallic", "Nonmetallic minerals (cement, glass)", "27S", "IPG327S", "CAPUTLG327S", "CES3132700001", "CES3132700007", "PCU327327", "327", "320000", None, True),
    ("primary_metals", "Primary metals (steel, aluminum)", "31S", "IPG331S", "CAPUTLG331S", "CES3133100001", "CES3133100007", "PCU331331", "331", "320000", "SLX", True),
    ("fabricated_metals", "Fabricated metals", "32S", "IPG332S", "CAPUTLG332S", "CES3133200001", "CES3133200007", "PCU332332", "332", "320000", None, True),
    ("machinery", "Machinery", "33S", "IPG333S", "CAPUTLG333S", "CES3133300001", "CES3133300007", "PCU333333", "333", "320000", None, True),
    ("computers_electronics", "Computers and electronics", "34S", "IPG334S", "CAPUTLG334S", "CES3133400001", "CES3133400007", "PCU334334", "334", "320000", None, True),
    ("semiconductors", "Semiconductors", None, "IPG3344S", "CAPUTLG3344S", "CES3133440001", "CES3133440007", "PCU33443344", "3344", "320000", "SMH", True),
    ("electrical", "Electrical equipment", "35S", "IPG335S", "CAPUTLG335S", "CES3133500001", "CES3133500007", "PCU335335", "335", "320000", None, True),
    ("transportation_equipment", "Transportation equipment", "36S", "IPG336S", "CAPUTLG336S", "CES3133600001", "CES3133600007", "PCU336336", "336", "320000", None, True),
    ("motor_vehicles", "Motor vehicles and parts", None, "IPG3361T3S", "CAPUTLG3361T3S", "CES3133600101", "CES3133600107", "PCU33613361", "3361", "320000", "CARZ", True),
    ("aerospace", "Aerospace", None, "IPG3364T9S", "CAPUTLG3364T9S", "CES3133640001", "CES3133640007", "PCU33643364", "3364", "320000", "ITA", True),
    ("furniture", "Furniture", "37S", "IPG337S", "CAPUTLG337S", "CES3133700001", "CES3133700007", "PCU337337", "337", "320000", None, True),
    ("misc_manufacturing", "Miscellaneous (medical devices, toys)", "39S", "IPG339S", "CAPUTLG339S", "CES3133900001", "CES3133900007", "PCU339339", "339", "320000", None, True),
]

# Sub-industries with their own Census M3 orders. Each borrows its parent's output, jobs and prices when it has none.
M3_EXTRA = {
    "motor_vehicles": ["36A", "36B", "36C"],
    "aerospace": ["NAP", "DAP"],
}

# Total manufacturing, the bench every industry is measured against.
BENCH = ("all_manufacturing", "All manufacturing", "MTM", "IPMAN", "MCUMFN", "MANEMP", "AWHMAN", "PCUOMFGOMFG", "31-33", "300000")

# Industries outside manufacturing: no M3 orders, so output, capacity, jobs, hours, openings, layoffs and prices.
OTHER = [
    # key, name, ip, cu, emp, hrs, ppi, jolts, activity (FRED), etf
    ("oil_gas", "Oil and gas extraction", "IPG211S", "CAPUTLG211S", "CES1021100001", None, "PCU211211", "110099", None, "XOP"),
    ("mining", "Mining except oil and gas", "IPG212S", "CAPUTLG212S", "CES1021200001", None, "PCU212212", "110099", None, "XME"),
    ("oil_services", "Oil and gas drilling and services", "IPG213S", "CAPUTLG213S", "CES1021300001", None, "PCU213111213111", "110099", None, "OIH"),
    ("utilities", "Electric and gas utilities", "IPUTIL", "CAPUTLG2211A2S", "CES4422000001", None, None, "480099", None, "XLU"),
    ("construction", "Construction", None, None, "CES2000000001", "CES2000000007", None, "230000", "TTLCONS", "XHB"),
    ("trucking", "Trucking", None, None, "CES4348400001", "CES4348400007", "PCU484484", "480099", "TRUCKD11", "IYT"),
    ("wholesale", "Wholesale trade", None, None, "CES4142000001", "CES4142000007", None, "420000", None, None),
    ("retail", "Retail trade", None, None, "CES4200000001", "CES4200000007", None, "440000", "RSXFS", "XRT"),
    ("information", "Information and software", None, None, "CES5000000001", "CES5000000007", None, "510000", None, "IGV"),
    ("finance", "Finance and insurance", None, None, "CES5552000001", "CES5552000007", None, "520000", None, "XLF"),
    ("professional", "Professional and business services", None, None, "CES6054000001", "CES6054000007", None, "540099", None, None),
    ("temp_help", "Temporary help (early warning)", None, None, "CES6056132001", "CES6056132007", None, "540099", None, None),
    ("health", "Health care", None, None, "CES6562000001", "CES6562000007", None, "620000", None, "XLV"),
    ("leisure", "Leisure and hospitality", None, None, "CES7000000001", "CES7000000007", None, "700000", None, None),
]

# The manufacturing tide: two regional Fed surveys of new orders (diffusion indexes), shown above the tables.
TIDE = [("philly_new_orders", "Philadelphia Fed new orders", "NOCDFSA066MSFRBPHI"),
        ("empire_new_orders", "New York Fed (Empire) new orders", "NOCDSA156MSFRBNY")]

JOLTS_NAMES = {"000000": "Total nonfarm", "300000": "Manufacturing", "320000": "Durable goods manufacturing",
               "340000": "Nondurable goods manufacturing", "110099": "Mining and logging", "230000": "Construction",
               "420000": "Wholesale trade", "440000": "Retail trade", "480099": "Transportation, warehousing and utilities",
               "510000": "Information", "520000": "Finance and insurance", "540099": "Professional and business services",
               "620000": "Health care and social assistance", "700000": "Leisure and hospitality"}
JOLTS_ELEMENTS = {"JO": "openings", "LD": "layoffs", "HI": "hires", "QU": "quits"}


def jolts_id(industry, element, rate=True):
    """BLS JOLTS series id, seasonally adjusted, whole nation, all size classes."""
    return "JTS%s%s%s%s%s%s" % (industry, "00", "00000", "00", element, "R" if rate else "L")


def _uniq(seq):
    seen, out = set(), []
    for s in seq:
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


def _all_ids():
    out = []
    for row in MANUFACTURING:
        out += list(row[3:8])
    out += list(BENCH[3:8])
    for row in OTHER:
        out += [row[2], row[3], row[4], row[5], row[6], row[8]]
    out += [t[2] for t in TIDE]
    return _uniq(out)


def is_ces(sid):
    return bool(sid) and sid.startswith("CES") and len(sid) == 13


def fred_series():
    """Every FRED series the engine asks for, each once (payrolls and hours go to BLS)."""
    return [s for s in _all_ids() if not is_ces(s)]


def ces_series():
    """Every BLS CES series (payrolls and weekly hours), each once."""
    return [s for s in _all_ids() if is_ces(s)]


def jolts_series():
    inds = sorted(set([r[9] for r in MANUFACTURING] + [BENCH[9]] + [r[7] for r in OTHER] + ["000000"]))
    return [jolts_id(i, e) for i in inds for e in ("JO", "LD", "HI", "QU")]


def m3_categories():
    cats = [r[2] for r in MANUFACTURING if r[2]] + [BENCH[2]]
    for v in M3_EXTRA.values():
        cats += v
    return cats


def trade_codes():
    return sorted(set(r[8] for r in MANUFACTURING))
