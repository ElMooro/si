"""World indices monitor: the markets and the groups they are read in.

tier: DM (developed), EM (emerging), FM (frontier), as the site's global markets desk sorts them (Egypt and Russia
read with the frontier markets). Each market has one
main index (or a US-listed country fund where no index history is served). Hong Kong, South Korea and Japan are also
read as groups of their own indexes. A symbol the price source does not serve is left out and named in the document.
"""

# (iso2, name, tier, main symbol, [alternates tried in order when the main is not served])
MARKETS = [
    ("US", "United States", "DM", "^GSPC", []), ("CA", "Canada", "DM", "^GSPTSE", []),
    ("GB", "United Kingdom", "DM", "^FTSE", []), ("DE", "Germany", "DM", "^GDAXI", []), ("FR", "France", "DM", "^FCHI", []),
    ("IT", "Italy", "DM", "FTSEMIB.MI", []), ("ES", "Spain", "DM", "^IBEX", []), ("NL", "Netherlands", "DM", "^AEX", []),
    ("CH", "Switzerland", "DM", "^SSMI", []), ("SE", "Sweden", "DM", "^OMXS30", []), ("DK", "Denmark", "DM", "^OMXC20", ["EDEN"]),
    ("NO", "Norway", "DM", "^OSEAX", ["ENOR"]), ("FI", "Finland", "DM", "^OMXH25", ["EFNL"]), ("BE", "Belgium", "DM", "^BFX", []),
    ("AT", "Austria", "DM", "^ATX", []), ("IE", "Ireland", "DM", "^ISEQ", ["EIRL"]), ("PT", "Portugal", "DM", "PSI20.LS", ["^PSI20", "PGAL"]),
    ("IL", "Israel", "DM", "^TA125.TA", ["EIS"]), ("JP", "Japan", "DM", "^N225", []), ("HK", "Hong Kong", "DM", "^HSI", []),
    ("SG", "Singapore", "DM", "^STI", []), ("AU", "Australia", "DM", "^AXJO", []), ("NZ", "New Zealand", "DM", "^NZ50", []),
    ("CN", "China", "EM", "000001.SS", []), ("TW", "Taiwan", "EM", "^TWII", []), ("KR", "South Korea", "EM", "^KS11", []),
    ("IN", "India", "EM", "^NSEI", ["^BSESN"]), ("ID", "Indonesia", "EM", "^JKSE", []), ("MY", "Malaysia", "EM", "^KLSE", []),
    ("TH", "Thailand", "EM", "^SET.BK", ["THD"]), ("PH", "Philippines", "EM", "PSEI.PS", ["^PSEI", "EPHE"]), ("BR", "Brazil", "EM", "^BVSP", []),
    ("MX", "Mexico", "EM", "^MXX", []), ("CL", "Chile", "EM", "^IPSA", ["ECH"]), ("CO", "Colombia", "EM", "^COLCAP", ["COLO"]),
    ("PE", "Peru", "EM", "^SPBLPGPT", ["EPU"]), ("ZA", "South Africa", "EM", "^J203.JO", ["^JN0U.JO", "EZA"]), ("TR", "Turkey", "EM", "XU100.IS", []),
    ("PL", "Poland", "EM", "WIG20.WA", ["EPOL"]), ("GR", "Greece", "EM", "GREK", []), ("CZ", "Czechia", "EM", "^PX", []), ("HU", "Hungary", "EM", "^BUX", []),
    ("SA", "Saudi Arabia", "EM", "^TASI.SR", ["KSA"]), ("AE", "United Arab Emirates", "EM", "^DFMGI", ["UAE"]), ("QA", "Qatar", "EM", "^GNRI.QA", ["QAT"]),
    ("KW", "Kuwait", "EM", "^KWSE", ["KWT"]),
    ("VN", "Vietnam", "FM", "VNINDEX.VN", ["^VNINDEX", "VNM"]), ("AR", "Argentina", "FM", "^MERV", ["ARGT"]),
    ("EG", "Egypt", "FM", "^CASE30", ["EGPT"]), ("RU", "Russia", "FM", "IMOEX.ME", []), ("NG", "Nigeria", "FM", "^NGSEINDEX", ["NGE"]),
    ("KE", "Kenya", "FM", "^NSE20", []), ("PK", "Pakistan", "FM", "^KSE", ["^KSE100", "PAK"]), ("MA", "Morocco", "FM", "^MASI", []),
    ("RO", "Romania", "FM", "^BETI", []), ("KZ", "Kazakhstan", "FM", "^KZX", []), ("LK", "Sri Lanka", "FM", "^CSE", []),
    ("BD", "Bangladesh", "FM", "^DSEX", []), ("HR", "Croatia", "FM", "^CRBEX", []), ("SI", "Slovenia", "FM", "^SBITOP", []),
    ("EE", "Estonia", "FM", "^OMXTGI", []), ("LT", "Lithuania", "FM", "^OMXVGI", []), ("IS", "Iceland", "FM", "^OMXIPI", []),
    ("BH", "Bahrain", "FM", "^BHSEASI", []), ("OM", "Oman", "FM", "^MSM30", []), ("TN", "Tunisia", "FM", "^TUNINDEX", []),
    ("MU", "Mauritius", "FM", "^SEMDEX", []), ("JO", "Jordan", "FM", "^AMGNRLX", []), ("BG", "Bulgaria", "FM", "^SOFIX", []),
]

# the three single-market groups: their own indexes (main first); a symbol not served is left out
SINGLE = {
    "HK": [("^HSI", "Hang Seng"), ("^HSCE", "Hang Seng China Enterprises"), ("^HSTECH", "Hang Seng Tech"), ("FXI", "China large caps in Hong Kong (FXI, in dollars)"), ("EWH", "Hong Kong fund (EWH, in dollars)")],
    "KR": [("^KS11", "KOSPI"), ("^KQ11", "KOSDAQ"), ("KOSPI200.KS", "KOSPI 200"), ("EWY", "South Korea fund (EWY, in dollars)")],
    "JP": [("^N225", "Nikkei 225"), ("^N300", "Nikkei 300"), ("^TOPX", "TOPIX"), ("EWJ", "Japan fund (EWJ, in dollars)")],
}

# benchmark funds shown beside the groups (US-listed, in dollars)
BENCH = [("ACWI", "World (MSCI ACWI fund)"), ("EFA", "Developed ex-US (MSCI EAFE fund)"), ("EEM", "Emerging (MSCI EM fund)"), ("FM", "Frontier (MSCI Frontier fund)")]

GROUPS = [
    {"id": "developed", "name": "Developed markets", "short": "Developed"},
    {"id": "emerging", "name": "Emerging markets", "short": "Emerging"},
    {"id": "frontier", "name": "Frontier markets", "short": "Frontier"},
    {"id": "HK", "name": "Hong Kong", "short": "Hong Kong"},
    {"id": "KR", "name": "South Korea", "short": "South Korea"},
    {"id": "JP", "name": "Japan", "short": "Japan"},
]
TIER_GROUP = {"DM": "developed", "EM": "emerging", "FM": "frontier"}
CCY = {"US": "USD", "CA": "CAD", "GB": "GBP", "DE": "EUR", "FR": "EUR", "IT": "EUR", "ES": "EUR", "NL": "EUR", "CH": "CHF", "SE": "SEK", "DK": "DKK",
       "NO": "NOK", "FI": "EUR", "BE": "EUR", "AT": "EUR", "IE": "EUR", "PT": "EUR", "IL": "ILS", "JP": "JPY", "HK": "HKD", "SG": "SGD", "AU": "AUD",
       "NZ": "NZD", "CN": "CNY", "TW": "TWD", "KR": "KRW", "IN": "INR", "ID": "IDR", "MY": "MYR", "TH": "THB", "PH": "PHP", "BR": "BRL", "MX": "MXN",
       "CL": "CLP", "CO": "COP", "PE": "PEN", "ZA": "ZAR", "TR": "TRY", "PL": "PLN", "GR": "EUR", "CZ": "CZK", "HU": "HUF", "SA": "SAR", "AE": "AED",
       "QA": "QAR", "KW": "KWD", "EG": "EGP", "VN": "VND", "AR": "ARS", "NG": "NGN", "KE": "KES", "PK": "PKR", "MA": "MAD", "RO": "RON", "KZ": "KZT",
       "LK": "LKR", "BD": "BDT", "HR": "EUR", "SI": "EUR", "EE": "EUR", "LT": "EUR", "IS": "ISK", "BH": "BHD", "OM": "OMR", "TN": "TND", "MU": "MUR",
       "JO": "JOD", "BG": "BGN", "RU": "RUB"}
FUND_SYMS = {"EDEN", "ENOR", "EFNL", "EIRL", "EIS", "THD", "EPHE", "ECH", "COLO", "EPU", "EZA", "EPOL", "GREK", "KSA", "UAE", "QAT", "KWT", "VNM", "ARGT",
             "NGE", "PAK", "PGAL", "EGPT", "FXI", "EWH", "EWY", "EWJ", "ACWI", "EFA", "EEM", "FM"}
