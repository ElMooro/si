"""Places as the Treasury (and other sources) spell them -> ISO 3166 three-letter codes.

GENERATED from the world map kit's own table (jh-world-map.js: COUNTRIES and ALIAS), so a country the page can draw is a
country the engine can name.  tests/deployment/test_capital_inflows_countries.py holds the two equal.  Do not edit by hand.
"""
import re
import unicodedata

NAMES = {
    "afghanistan": "AFG", "albania": "ALB", "algeria": "DZA", "american samoa": "ASM", "andorra": "AND", "angola": "AGO", "anguilla": "AIA",
    "antigua and barbuda": "ATG", "arab republic of egypt": "EGY", "argentina": "ARG", "armenia": "ARM", "aruba": "ABW", "australia": "AUS",
    "austria": "AUT", "azerbaijan": "AZE", "bahamas": "BHS", "bahrain": "BHR", "bangladesh": "BGD", "barbados": "BRB", "belarus": "BLR",
    "belgium": "BEL", "belize": "BLZ", "benin": "BEN", "bermuda": "BMU", "bhutan": "BTN", "bolivia": "BOL", "bonaire": "BES",
    "bonaire sint eustatius and saba": "BES", "bosnia": "BIH", "bosnia and herzegovina": "BIH", "botswana": "BWA", "brazil": "BRA", "britain": "GBR",
    "british virgin islands": "VGB", "brunei": "BRN", "brunei darussalam": "BRN", "bulgaria": "BGR", "burkina faso": "BFA", "burma": "MMR",
    "burundi": "BDI", "cabo verde": "CPV", "cambodia": "KHM", "cameroon": "CMR", "canada": "CAN", "cape verde": "CPV", "cayman islands": "CYM",
    "central african republic": "CAF", "chad": "TCD", "chile": "CHL", "china": "CHN", "china mainland": "CHN", "china proxy": "CHN",
    "chinese taipei": "TWN", "colombia": "COL", "comoros": "COM", "congo": "COG", "congo brazzaville": "COG", "congo kinshasa": "COD",
    "cook islands": "COK", "costa rica": "CRI", "cote divoire": "CIV", "croatia": "HRV", "cuba": "CUB", "curacao": "CUW", "cyprus": "CYP",
    "czech republic": "CZE", "czechia": "CZE", "democratic republic of the congo": "COD", "denmark": "DNK", "djibouti": "DJI", "dominica": "DMA",
    "dominican republic": "DOM", "dr congo": "COD", "east timor": "TLS", "ecuador": "ECU", "egypt": "EGY", "el salvador": "SLV", "emirates": "ARE",
    "equatorial guinea": "GNQ", "eritrea": "ERI", "estonia": "EST", "eswatini": "SWZ", "ethiopia": "ETH", "falkland islands": "FLK",
    "faroe islands": "FRO", "federated states of micronesia": "FSM", "fiji": "FJI", "finland": "FIN", "france": "FRA", "french guiana": "GUF",
    "french polynesia": "PYF", "gabon": "GAB", "gambia": "GMB", "georgia": "GEO", "germany": "DEU", "ghana": "GHA", "gibraltar": "GIB",
    "great britain": "GBR", "greece": "GRC", "greenland": "GRL", "grenada": "GRD", "guadeloupe": "GLP", "guam": "GUM", "guatemala": "GTM",
    "guernsey": "GGY", "guinea": "GIN", "guinea bissau": "GNB", "guyana": "GUY", "haiti": "HTI", "honduras": "HND", "hong kong": "HKG",
    "hong kong sar": "HKG", "hungary": "HUN", "iceland": "ISL", "india": "IND", "indonesia": "IDN", "iran": "IRN", "iraq": "IRQ", "ireland": "IRL",
    "islamic republic of iran": "IRN", "isle of man": "IMN", "israel": "ISR", "italy": "ITA", "ivory coast": "CIV", "jamaica": "JAM", "japan": "JPN",
    "jersey": "JEY", "jordan": "JOR", "kazakhstan": "KAZ", "kenya": "KEN", "kiribati": "KIR", "korea": "KOR", "korea north": "PRK",
    "korea south": "KOR", "kosovo": "XKX", "kuwait": "KWT", "kyrgyz republic": "KGZ", "kyrgyzstan": "KGZ", "lao pdr": "LAO", "laos": "LAO",
    "latvia": "LVA", "lebanon": "LBN", "lesotho": "LSO", "liberia": "LBR", "libya": "LBY", "liechtenstein": "LIE", "lithuania": "LTU",
    "luxembourg": "LUX", "macao": "MAC", "macao sar": "MAC", "macau": "MAC", "macedonia": "MKD", "madagascar": "MDG", "malawi": "MWI",
    "malaysia": "MYS", "maldives": "MDV", "mali": "MLI", "malta": "MLT", "marshall islands": "MHL", "martinique": "MTQ", "mauritania": "MRT",
    "mauritius": "MUS", "mayotte": "MYT", "mexico": "MEX", "micronesia": "FSM", "moldova": "MDA", "monaco": "MCO", "mongolia": "MNG",
    "montenegro": "MNE", "montserrat": "MSR", "morocco": "MAR", "mozambique": "MOZ", "myanmar": "MMR", "n korea": "PRK", "namibia": "NAM",
    "nauru": "NRU", "nepal": "NPL", "netherlands": "NLD", "new caledonia": "NCL", "new zealand": "NZL", "nicaragua": "NIC", "niger": "NER",
    "nigeria": "NGA", "nkorea": "PRK", "north korea": "PRK", "north macedonia": "MKD", "northern mariana islands": "MNP", "norway": "NOR",
    "oman": "OMN", "pakistan": "PAK", "palau": "PLW", "palestine": "PSE", "panama": "PAN", "papua new guinea": "PNG", "paraguay": "PRY",
    "peoples republic of china": "CHN", "peru": "PER", "philippines": "PHL", "poland": "POL", "portugal": "PRT", "puerto rico": "PRI",
    "qatar": "QAT", "republic of congo": "COG", "republic of korea": "KOR", "republic of the congo": "COG", "republic of yemen": "YEM",
    "reunion": "REU", "romania": "ROU", "russia": "RUS", "russian federation": "RUS", "rwanda": "RWA", "s korea": "KOR", "saint barthelemy": "BLM",
    "saint kitts and nevis": "KNA", "saint lucia": "LCA", "saint martin": "MAF", "saint martin french part": "MAF",
    "saint vincent and the grenadines": "VCT", "samoa": "WSM", "san marino": "SMR", "sao tome and principe": "STP", "saudi": "SAU",
    "saudi arabia": "SAU", "senegal": "SEN", "serbia": "SRB", "seychelles": "SYC", "sierra leone": "SLE", "singapore": "SGP", "sint maarten": "SXM",
    "sint maarten dutch part": "SXM", "skorea": "KOR", "slovak republic": "SVK", "slovakia": "SVK", "slovenia": "SVN", "solomon islands": "SLB",
    "somalia": "SOM", "south africa": "ZAF", "south korea": "KOR", "south sudan": "SSD", "spain": "ESP", "sri lanka": "LKA", "st barthelemy": "BLM",
    "st kitts and nevis": "KNA", "st lucia": "LCA", "st martin": "MAF", "st vincent and the grenadines": "VCT", "sudan": "SDN", "suriname": "SUR",
    "swaziland": "SWZ", "sweden": "SWE", "switzerland": "CHE", "syria": "SYR", "syrian arab republic": "SYR", "taiwan": "TWN",
    "taiwan province of china": "TWN", "tajikistan": "TJK", "tanzania": "TZA", "thailand": "THA", "the bahamas": "BHS", "the gambia": "GMB",
    "the netherlands": "NLD", "timor leste": "TLS", "togo": "TGO", "tonga": "TON", "trinidad": "TTO", "trinidad and tobago": "TTO", "tunisia": "TUN",
    "turkey": "TUR", "turkiye": "TUR", "turkmenistan": "TKM", "turks and caicos islands": "TCA", "tuvalu": "TUV", "uae": "ARE", "uganda": "UGA",
    "uk": "GBR", "ukraine": "UKR", "united arab emirates": "ARE", "united kingdom": "GBR", "united states": "USA", "united states of america": "USA",
    "united states virgin islands": "VIR", "uruguay": "URY", "us": "USA", "us virgin islands": "VIR", "usa": "USA", "uzbekistan": "UZB",
    "vanuatu": "VUT", "venezuela": "VEN", "viet nam": "VNM", "vietnam": "VNM", "virgin islands british": "VGB", "west bank and gaza": "PSE",
    "western sahara": "ESH", "yemen": "YEM", "zambia": "ZMB", "zimbabwe": "ZWE",
}


def plain(text):
    """The same folding the map kit uses: accents off, lower case, punctuation to spaces."""
    s = unicodedata.normalize("NFD", str(text or ""))
    s = "".join(ch for ch in s if not unicodedata.combining(ch)).lower().replace(".", "").replace("'", "")
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def iso3(name):
    p = plain(name)
    return NAMES.get(p) or NAMES.get(re.sub(r"^the ", "", p))
