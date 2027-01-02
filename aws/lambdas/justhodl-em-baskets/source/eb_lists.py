"""Who counts as an emerging and who as a frontier market, and since when.  Pure data, every date from the publisher named.

CURRENCIES follow MSCI's market classification, member by member on MSCI's own effective dates, so an old year holds the
countries that stood on the list THEN.  Emerging: MSCI Barra, "Emerging Markets: A 20-year Perspective" (2008), its table
of country changes 1988-2006, and MSCI's list of past reclassifications after that.  Frontier: MSCI's frontier index is
calculated from 30 November 2007 (19 countries, its press release of 27 November 2007).  No frontier list was published
before that, so those 19 are carried back to May 2002, the month MSCI's own back-history starts, and further back for the
same reason; every reading before December 2007 is marked as using a list nobody had yet.

DOLLAR BONDS: frontier = the countries of J.P. Morgan's NEXGEM index (its frontier sovereign index) as published on
30 September 2025 by Loomis Sayles, "Frontier Emerging Markets Debt", with those that stood on it in February 2025 and the
ones added that spring dated; emerging = every other sovereign the emerging-market bond fund holds.
"""

# (country, currency, [(from month, to month or None)])  - months are the first and the last month a member counts
EM = [
    ("ARG", "ARS", [("1988-01", "2009-05"), ("2019-06", "2021-11")]),
    ("BRA", "BRL", [("1988-01", None)]),
    ("CHL", "CLP", [("1988-01", None)]),
    ("CHN", "CNY", [("1996-09", None)]),
    ("COL", "COP", [("1994-02", None)]),
    ("CZE", "CZK", [("1996-09", None)]),
    ("EGY", "EGP", [("2001-06", None)]),
    ("GRC", "GRD", [("1988-01", "2000-12")]),
    ("HUN", "HUF", [("1996-09", None)]),
    ("IDN", "IDR", [("1989-09", None)]),
    ("IND", "INR", [("1994-02", None)]),
    ("ISR", "ILS", [("1995-03", "2010-05")]),
    ("JOR", "JOD", [("1988-01", "2008-11")]),
    ("KOR", "KRW", [("1992-01", None)]),
    ("KWT", "KWD", [("2020-12", None)]),
    ("LKA", "LKR", [("1994-02", "2001-11")]),
    ("MAR", "MAD", [("2001-06", "2013-11")]),
    ("MEX", "MXN", [("1988-01", None)]),
    ("MYS", "MYR", [("1988-01", "1998-11"), ("2000-06", None)]),
    ("PAK", "PKR", [("1994-02", "2008-12"), ("2017-06", "2021-11")]),
    ("PER", "PEN", [("1994-02", None)]),
    ("PHL", "PHP", [("1988-01", None)]),
    ("POL", "PLN", [("1995-03", None)]),
    ("PRT", "PTE", [("1988-01", "1997-11")]),
    ("QAT", "QAR", [("2014-06", None)]),
    ("RUS", "RUB", [("1997-12", "2022-02")]),
    ("SAU", "SAR", [("2019-06", None)]),
    ("THA", "THB", [("1988-01", None)]),
    ("TUR", "TRY", [("1989-09", None)]),
    ("TWN", "TWD", [("1996-09", None)]),
    ("ARE", "AED", [("2014-06", None)]),
    ("VEN", "VEF", [("1994-02", "2006-05")]),
    ("ZAF", "ZAR", [("1995-03", None)]),
]

FM = [
    ("ARG", "ARS", [("2009-06", "2019-05")]),
    ("BHR", "BHD", [("1994-12", None)]),
    ("BGD", "BDT", [("2010-06", None)]),
    ("BGR", "BGN", [("1994-12", "2016-08")]),
    ("HRV", "HRK", [("1994-12", "2022-12")]),
    ("EST", "EEK", [("1994-12", "2010-12")]),
    ("ISL", "ISK", [("2021-06", None)]),
    ("JOR", "JOD", [("2008-12", None)]),
    ("KAZ", "KZT", [("1994-12", None)]),
    ("KEN", "KES", [("1994-12", None)]),
    ("KWT", "KWD", [("1994-12", "2020-11")]),
    ("LBN", "LBP", [("1994-12", "2021-02")]),
    ("LKA", "LKR", [("2001-12", None)]),
    ("LTU", "LTL", [("2008-12", "2014-12")]),
    ("MAR", "MAD", [("2013-12", None)]),
    ("MUS", "MUR", [("1994-12", None)]),
    ("NGA", "NGN", [("1994-12", "2024-02")]),
    ("OMN", "OMR", [("1994-12", None)]),
    ("PAK", "PKR", [("2009-06", "2017-05"), ("2021-12", None)]),
    ("QAT", "QAR", [("1994-12", "2014-05")]),
    ("ROU", "RON", [("1994-12", None)]),
    ("SRB", "RSD", [("2008-12", None)]),
    ("SVN", "SIT", [("1994-12", "2006-12")]),
    ("TTO", "TTD", [("2009-06", "2011-05")]),
    ("TUN", "TND", [("1994-12", None)]),
    ("ARE", "AED", [("1994-12", "2014-05")]),
    ("UKR", "UAH", [("1994-12", "2015-08")]),
    ("VNM", "VND", [("1994-12", None)]),
    ("WAEMU", "XOF", [("2016-12", None)]),
]

# Held at one official rate to the dollar or the euro for as long as they stood on a list (a currency board or an official
# peg): they do not move, so they say nothing about how these currencies trade and only make a basket look calmer.  The
# headline baskets leave them out; the "with the pegged ones" line keeps every member.  A peg that did break while its
# country was a member (Argentina 2002, Thailand 1997, Malaysia 2005, China 2005, Egypt 2003 / 2016) is not on this list:
# it stays in the headline, break and all.
PEGGED = {
    "AED": "dollar", "SAR": "dollar", "QAR": "dollar", "OMR": "dollar", "BHD": "dollar", "JOD": "dollar", "LBP": "dollar",
    "XOF": "euro", "BGN": "euro (German mark before 1999)", "EEK": "euro (German mark before 1999)", "LTL": "euro (dollar before 2002)",
}

CCY_NAME = {
    "ARS": "Argentine peso", "BRL": "Brazilian real", "CLP": "Chilean peso", "CNY": "Chinese yuan", "COP": "Colombian peso",
    "CZK": "Czech koruna", "EGP": "Egyptian pound", "GRD": "Greek drachma", "HUF": "Hungarian forint", "IDR": "Indonesian rupiah",
    "INR": "Indian rupee", "ILS": "Israeli shekel", "JOD": "Jordanian dinar", "KRW": "Korean won", "KWD": "Kuwaiti dinar",
    "LKR": "Sri Lankan rupee", "MAD": "Moroccan dirham", "MXN": "Mexican peso", "MYR": "Malaysian ringgit", "PKR": "Pakistani rupee",
    "PEN": "Peruvian sol", "PHP": "Philippine peso", "PLN": "Polish zloty", "PTE": "Portuguese escudo", "QAR": "Qatari riyal",
    "RUB": "Russian rouble", "SAR": "Saudi riyal", "THB": "Thai baht", "TRY": "Turkish lira", "TWD": "Taiwan dollar",
    "AED": "UAE dirham", "VEF": "Venezuelan bolivar", "ZAR": "South African rand", "BHD": "Bahraini dinar", "BDT": "Bangladeshi taka",
    "BGN": "Bulgarian lev", "HRK": "Croatian kuna", "EEK": "Estonian kroon", "ISK": "Icelandic krona", "KZT": "Kazakh tenge",
    "KES": "Kenyan shilling", "LBP": "Lebanese pound", "LTL": "Lithuanian litas", "MUR": "Mauritian rupee", "NGN": "Nigerian naira",
    "OMR": "Omani rial", "RON": "Romanian leu", "RSD": "Serbian dinar", "SIT": "Slovenian tolar", "TTD": "Trinidad dollar",
    "TND": "Tunisian dinar", "UAH": "Ukrainian hryvnia", "VND": "Vietnamese dong", "XOF": "West African CFA franc",
}

# J.P. Morgan NEXGEM, countries on the index: on both published dates; added in spring 2025; taken out in spring 2025
NEX_BOTH = ("MDV CMR PNG RWA TJK SUR MOZ NAM ETH GEO IRQ ARM GAB BOL MNG HND ZMB SEN AZE CIV JAM UZB PRY PAK JOR GHA SLV KEN LKA GTM AGO NGA").split()
NEX_ADDED = "ARG EGY KAZ MAR UKR ECU VEN LBN BEN MNE".split()          # from May 2025
NEX_GONE = "BRB CRI".split()                                           # to April 2025
NEX_CHANGE = "2025-05"
NEX_LATER = {"KGZ": "2026-03"}      # on the list of 31 March 2026 (Aberdeen, "Frontier Market Bonds: the next chapter", May 2026)


def frontier_bond(iso, month):
    """is this sovereign on the frontier bond list in that month?  The February 2025 list is carried back to older years: no
    older list is published free, and the page says so."""
    if iso in NEX_BOTH:
        return True
    if iso in NEX_LATER:
        return month >= NEX_LATER[iso]
    return iso in NEX_ADDED if month >= NEX_CHANGE else iso in NEX_GONE

# The BIS lists an economy that has since taken the euro in euros all the way back, at the fixed rate; times that rate it is
# the national currency again.
EURO_RATE = {"GRD": 340.75, "PTE": 200.482, "SIT": 239.64, "HRK": 7.5345, "EEK": 15.6466, "LTL": 3.4528, "BGN": 1.95583}
AREA = {
    "ARG": "AR", "BRA": "BR", "CHL": "CL", "CHN": "CN", "COL": "CO", "CZE": "CZ", "EGY": "EG", "GRC": "GR", "HUN": "HU", "IDN": "ID", "IND": "IN", "ISR": "IL",
    "JOR": "JO", "KOR": "KR", "KWT": "KW", "LKA": "LK", "MAR": "MA", "MEX": "MX", "MYS": "MY", "PAK": "PK", "PER": "PE", "PHL": "PH", "POL": "PL", "PRT": "PT",
    "QAT": "QA", "RUS": "RU", "SAU": "SA", "THA": "TH", "TUR": "TR", "TWN": "TW", "ARE": "AE", "VEN": "VE", "ZAF": "ZA", "BHR": "BH", "BGD": "BD", "BGR": "BG",
    "HRV": "HR", "EST": "EE", "ISL": "IS", "KAZ": "KZ", "KEN": "KE", "LBN": "LB", "LTU": "LT", "MUS": "MU", "NGA": "NG", "OMN": "OM", "ROU": "RO", "SRB": "RS",
    "SVN": "SI", "TTO": "TT", "TUN": "TN", "UKR": "UA", "VNM": "VN", "WAEMU": "SN",
}
COUNTRY = {
    "ARG": "Argentina", "BRA": "Brazil", "CHL": "Chile", "CHN": "China", "COL": "Colombia", "CZE": "Czechia", "EGY": "Egypt", "GRC": "Greece", "HUN": "Hungary",
    "IDN": "Indonesia", "IND": "India", "ISR": "Israel", "JOR": "Jordan", "KOR": "South Korea", "KWT": "Kuwait", "LKA": "Sri Lanka", "MAR": "Morocco", "MEX": "Mexico",
    "MYS": "Malaysia", "PAK": "Pakistan", "PER": "Peru", "PHL": "Philippines", "POL": "Poland", "PRT": "Portugal", "QAT": "Qatar", "RUS": "Russia", "SAU": "Saudi Arabia",
    "THA": "Thailand", "TUR": "Turkey", "TWN": "Taiwan", "ARE": "United Arab Emirates", "VEN": "Venezuela", "ZAF": "South Africa", "BHR": "Bahrain", "BGD": "Bangladesh",
    "BGR": "Bulgaria", "HRV": "Croatia", "EST": "Estonia", "ISL": "Iceland", "KAZ": "Kazakhstan", "KEN": "Kenya", "LBN": "Lebanon", "LTU": "Lithuania", "MUS": "Mauritius",
    "NGA": "Nigeria", "OMN": "Oman", "ROU": "Romania", "SRB": "Serbia", "SVN": "Slovenia", "TTO": "Trinidad and Tobago", "TUN": "Tunisia", "UKR": "Ukraine", "VNM": "Vietnam",
    "WAEMU": "West African monetary union", "AGO": "Angola", "ARM": "Armenia", "AZE": "Azerbaijan", "BRB": "Barbados", "BEN": "Benin", "BOL": "Bolivia", "CMR": "Cameroon",
    "CRI": "Costa Rica", "CIV": "Ivory Coast", "DOM": "Dominican Republic", "ECU": "Ecuador", "SLV": "El Salvador", "ETH": "Ethiopia", "GAB": "Gabon", "GEO": "Georgia",
    "GHA": "Ghana", "GTM": "Guatemala", "HND": "Honduras", "IRQ": "Iraq", "JAM": "Jamaica", "LVA": "Latvia", "MDV": "Maldives", "MNG": "Mongolia", "MNE": "Montenegro",
    "MOZ": "Mozambique", "NAM": "Namibia", "PAN": "Panama", "PNG": "Papua New Guinea", "PRY": "Paraguay", "RWA": "Rwanda", "SEN": "Senegal", "SVK": "Slovakia",
    "SUR": "Suriname", "TJK": "Tajikistan", "TZA": "Tanzania", "UGA": "Uganda", "URY": "Uruguay", "UZB": "Uzbekistan", "ZMB": "Zambia", "BLR": "Belarus", "BLZ": "Belize",
    "COG": "Congo", "BIH": "Bosnia and Herzegovina", "ALB": "Albania", "MKD": "North Macedonia", "MDA": "Moldova", "KGZ": "Kyrgyzstan", "LAO": "Laos", "HKG": "Hong Kong", "SGP": "Singapore", "MAC": "Macau",
}
