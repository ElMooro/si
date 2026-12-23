"""BlackRock's dated holdings of a fund, turned into compact rows.  Pure except nothing: the caller asks, this reads.

A day of a fund = [[bond, ISO3, sector, coupon, maturity, price, yield, duration, value], ...] for government bonds only.
Cash, currency forwards and anything with no price are left out."""
import eb_core as C

API = ("https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v2/get-product-data?appType=PRODUCT_PAGE"
       "&appSubType=ISHARES&targetSite=us-ishares&locale=en_US&portfolioId=%d&userType=individual&component=holdings")
FUNDS = {"EMB": 239572, "EMHY": 239527, "LEMB": 239528}
FROM = {"EMB": "2007-12", "EMHY": "2012-04", "LEMB": "2011-10"}
SECTORS = {"Sovereign": "S", "Treasuries": "S", "Agency": "A", "Government Guaranteed": "A", "Owned No Guarantee": "A", "Local Authority": "A"}

ISO = {
    "Angola": "AGO", "Argentina": "ARG", "Armenia": "ARM", "Azerbaijan": "AZE", "Bahrain": "BHR", "Bangladesh": "BGD", "Barbados": "BRB",
    "Belarus": "BLR", "Belize": "BLZ", "Benin": "BEN", "Bolivia": "BOL", "Brazil": "BRA", "Bulgaria": "BGR", "Cameroon": "CMR", "Chile": "CHL",
    "China": "CHN", "Colombia": "COL", "Congo": "COG", "Costa Rica": "CRI", "Cote D'Ivoire (Ivory Coast)": "CIV", "Croatia (Hrvatska)": "HRV",
    "Czech Republic": "CZE", "Dominican Republic": "DOM", "Ecuador": "ECU", "Egypt": "EGY", "El Salvador": "SLV", "Ethiopia": "ETH", "Gabon": "GAB",
    "Georgia": "GEO", "Ghana": "GHA", "Guatemala": "GTM", "Honduras": "HND", "Hungary": "HUN", "India": "IND", "Indonesia": "IDN", "Iraq": "IRQ",
    "Israel": "ISR", "Jamaica": "JAM", "Jordan": "JOR", "Kazakhstan": "KAZ", "Kenya": "KEN", "Korea (South)": "KOR", "Kuwait": "KWT", "Latvia": "LVA",
    "Lebanon": "LBN", "Lithuania": "LTU", "Malaysia": "MYS", "Maldives": "MDV", "Mexico": "MEX", "Mongolia": "MNG", "Montenegro": "MNE", "Morocco": "MAR",
    "Mozambique": "MOZ", "Namibia": "NAM", "Nigeria": "NGA", "Oman": "OMN", "Pakistan": "PAK", "Panama": "PAN", "Papua New Guinea": "PNG", "Paraguay": "PRY",
    "Peru": "PER", "Philippines": "PHL", "Poland": "POL", "Qatar": "QAT", "Romania": "ROU", "Russian Federation": "RUS", "Rwanda": "RWA", "Saudi Arabia": "SAU",
    "Senegal": "SEN", "Serbia": "SRB", "Slovak Republic": "SVK", "Slovenia": "SVN", "South Africa": "ZAF", "Sri Lanka": "LKA", "Suriname": "SUR",
    "Tajikistan": "TJK", "Tanzania": "TZA", "Thailand": "THA", "Trinidad and Tobago": "TTO", "Tunisia": "TUN", "Turkey": "TUR", "Uganda": "UGA",
    "Ukraine": "UKR", "United Arab Emirates": "ARE", "Uruguay": "URY", "Uzbekistan": "UZB", "Venezuela": "VEN", "Vietnam": "VNM", "Viet Nam": "VNM", "Zambia": "ZMB",
    "Bosnia and Herzegovina": "BIH", "Albania": "ALB", "Macedonia": "MKD", "North Macedonia": "MKD", "Moldova": "MDA", "Kyrgyzstan": "KGZ", "Laos": "LAO", "Estonia": "EST",
}
SKIP = {"United States", "European Union", "Cayman Islands", "Luxembourg", "Netherlands", "United Kingdom", "Supranational", "Ireland", "-", "", None}


def url(fund, ymd=None):
    return API % FUNDS[fund] + ("&asOfDate=" + ymd.replace("-", "") if ymd else "")


def read(payload):
    """(day, rows, {country name not known: count})"""
    p = payload["componentsByNameMap"]["holdings"]["containersByNameMap"]["all"]["dataPointsByNameMap"]
    day = str((p.get("asOfDate") or {}).get("value") or "")
    day = "%s-%s-%s" % (day[:4], day[4:6], day[6:8]) if len(day) == 8 else None

    def col(name):
        v = (p.get(name) or {}).get("value")
        return v if isinstance(v, list) else []
    names, out, odd = col("issueName"), [], {}
    cols = {k: col(k) for k in ("isin", "cusip", "countryOfRisk", "sectorName", "assetClass", "couponRate", "maturityDate", "unitPrice", "yieldToMaturity", "modifiedDuration", "duration", "marketValue")}

    def g(k, i):
        return cols[k][i] if i < len(cols[k]) else None
    for i in range(len(names)):
        s = SECTORS.get(g("sectorName", i))
        if not s or g("assetClass", i) != "Fixed Income":
            continue
        name = g("countryOfRisk", i)
        iso = ISO.get(name)
        if not iso:
            if name not in SKIP:
                odd[name] = odd.get(name, 0) + 1
            continue
        px, mv = g("unitPrice", i), g("marketValue", i)
        key = g("isin", i) or g("cusip", i)
        if not key or not C.fin(px) or px <= 0 or not C.fin(mv) or mv <= 0:
            continue
        mat = str(g("maturityDate", i) or "")
        dur = g("modifiedDuration", i)
        out.append([key, iso, s, g("couponRate", i), "%s-%s-%s" % (mat[:4], mat[4:6], mat[6:8]) if len(mat) == 8 else None, px, g("yieldToMaturity", i), dur if C.fin(dur) else g("duration", i), round(mv)])
    return day, out, odd
