"""The order figures the page draws and tests: id, name, how it is read, months until it is public at a month's end, and the group it stands in."""

# id: (short name, what it is in plain words, kind, lag, group)
US = {
    "us:AMTMNO": ("US factory orders", "Everything ordered from US factories in a month", "amt", 2, "US totals"),
    "us:DGORDER": ("US durable goods orders", "Goods made to last three years or more: machines, cars, planes, computers", "amt", 2, "US totals"),
    "us:NEWORDER": ("US business equipment orders", "Capital goods without defense and aircraft: what companies order to grow", "amt", 2, "US totals"),
    "us:ADXTNO": ("US durable orders without transportation", "Durable goods without the big swings of aircraft orders", "amt", 2, "US totals"),
    "us:ATCGNO": ("US capital goods orders", "All equipment, defense and aircraft included", "amt", 2, "US totals"),
    "us:ACDGNO": ("US consumer durables orders", "Cars, appliances and furniture", "amt", 2, "US totals"),
    "USA:oi": ("US factory survey, new orders", "The ISM survey's answer on new orders, on the OECD's free scale", "bal", 1, "US surveys"),
    "us:NOCDFSA066MSFRBPHI": ("Philadelphia Fed new orders", "Factories around Philadelphia", "bal", 0, "US surveys"),
    "us:NOFDFSA066MSFRBPHI": ("Philadelphia Fed orders expected", "The same factories on the next six months", "lvl", 0, "US surveys"),
    "us:NOCDISA066MSFRBNY": ("New York Fed new orders", "Factories in New York State", "bal", 0, "US surveys"),
    "us:dallas": ("Dallas Fed new orders", "Factories in Texas", "bal", 0, "US surveys"),
    "us:richmond": ("Richmond Fed new orders", "Factories from Maryland to the Carolinas", "bal", 0, "US surveys"),
    "us:kc": ("Kansas City Fed new orders", "Factories in the central states", "bal", 0, "US surveys"),
    "us:SOANDI": ("Chicago Fed orders and sales", "The sales, orders and stocks part of its national index", "bal", 1, "US surveys"),
    "us:NOBNDIF066MSFRBPHI": ("Philadelphia Fed services orders", "Service companies around Philadelphia", "bal", 0, "US surveys"),
}
WORLD = {
    "DEU:orders": ("Germany factory orders", "Volume, after prices", "amt", 2, "Abroad"),
    "EA20:ob": ("Euro area order books", "How full factories call their order books", "lvl", 1, "Abroad"),
    "CHN:orders": ("China new orders", "Official factory survey, 50 = no change", "idx", 1, "Abroad"),
    "TWN:orders": ("Taiwan export orders", "Chips, phones and computers ordered from the world's electronics workshop", "amt", 1, "Abroad"),
    "JPN:orders": ("Japan machinery orders", "Private companies, without ships", "amt", 2, "Abroad"),
    "KOR:oi": ("South Korea factory orders", "Bank of Korea's survey", "lvl", 1, "Abroad"),
    "GBR:orders": ("UK factory order books", "CBI survey", "lvl", 0, "Abroad"),
    "CAN:orders": ("Canada factory orders", "Million Canadian dollars", "amt", 2, "Abroad"),
    "SWE:orders": ("Sweden factory orders", "Volume, after prices", "amt", 2, "Abroad"),
}
ALL = dict(US, **WORLD)

# M3 root: (industry, does it carry true orders)  - the industries whose factories take orders ahead of shipping
IND = {
    "A31A": "Steel", "AANM": "Aluminum and other metals", "A31C": "Iron foundries", "A32S": "Metal products", "A33C": "Construction machinery", "A33D": "Oil and mining machinery", "A33E": "Industrial machinery, chip tools included",
    "A33H": "Heating and air conditioning", "A33I": "Metalworking machines", "A33M": "Material handling", "ATGP": "Turbines and generators", "ACRP": "Computers", "A34X": "Communications equipment", "A34H": "Electronic components",
    "A34K": "Medical and measuring instruments", "A35A": "Lighting", "A35B": "Household appliances", "A35C": "Electrical equipment", "AMVP": "Cars and parts", "ANAP": "Civil aircraft", "ADAP": "Defense aircraft", "A36Z": "Ships and boats", "A37S": "Furniture",
}
# what the total is made of: whole industries that don't overlap
PARTS = {"A31S": "Metals", "A32S": "Metal products", "A33S": "Machinery", "A34S": "Computers and electronics", "A35S": "Electrical equipment and appliances", "AMVP": "Cars and parts", "ANAP": "Civil aircraft", "ADAP": "Defense aircraft",
         "A36Z": "Ships and boats", "A37S": "Furniture", "AMNM": "Food, fuel, chemicals and other nondurables"}
# the listed industries whose business each one is (names of the industry panel); a fund that holds them
STOCKS = {"A31A": ("Steel", "SLX"), "AANM": ("Aluminum", None), "A32S": ("Metal Fabrication", None), "A33C": ("Farm & Heavy Construction Machinery", None), "A33D": ("Oil & Gas Equipment & Services", "OIH"), "A33E": ("Semiconductor Equipment & Materials", "SMH"),
          "A33H": ("Building Products & Equipment", None), "A33I": ("Tools & Accessories", None), "A33M": ("Specialty Industrial Machinery", "XLI"), "ATGP": ("Specialty Industrial Machinery", "XLI"), "ACRP": ("Computer Hardware", None), "A34X": ("Communication Equipment", None),
          "A34H": ("Semiconductors", "SMH"), "A34K": ("Scientific & Technical Instruments", None), "A35B": ("Furnishings Fixtures & Appliances", None), "A35C": ("Electrical Equipment & Parts", "GRID"), "AMVP": ("Auto Manufacturers", "CARZ"),
          "ANAP": ("Aerospace & Defense", "ITA"), "ADAP": ("Aerospace & Defense", "ITA"), "A37S": ("Furnishings Fixtures & Appliances", None)}

# countries on the map: ISO3 -> (name, series, kind)
LAND = {"USA": ("United States", "USA:oi", "bal"), "CHN": ("China", "CHN:orders", "idx"), "JPN": ("Japan", "JPN:orders", "amt"), "DEU": ("Germany", "DEU:orders", "amt"), "IND": ("India", "IND:ob", "lvl"), "GBR": ("United Kingdom", "GBR:orders", "lvl"),
        "FRA": ("France", "FRA:ob", "lvl"), "ITA": ("Italy", "ITA:ob", "lvl"), "CAN": ("Canada", "CAN:orders", "amt"), "BRA": ("Brazil", "BRA:ob", "lvl"), "KOR": ("South Korea", "KOR:oi", "lvl"), "TWN": ("Taiwan", "TWN:orders", "amt"),
        "AUS": ("Australia", "AUS:oi", "lvl"), "ESP": ("Spain", "ESP:ob", "lvl"), "IDN": ("Indonesia", "IDN:ob", "lvl"), "TUR": ("Turkey", "TUR:ob", "lvl"), "NLD": ("Netherlands", "NLD:ob", "lvl"), "CHE": ("Switzerland", "CHE:oi", "lvl"),
        "POL": ("Poland", "POL:ob", "lvl"), "SWE": ("Sweden", "SWE:orders", "amt"), "BEL": ("Belgium", "BEL:ob", "lvl"), "AUT": ("Austria", "AUT:ob", "lvl"), "NOR": ("Norway", "NOR:oi", "lvl"), "IRL": ("Ireland", "IRL:ob", "lvl"), "DNK": ("Denmark", "DNK:ob", "lvl"),
        "FIN": ("Finland", "FIN:orders", "amt"), "PRT": ("Portugal", "PRT:ob", "lvl"), "GRC": ("Greece", "GRC:ob", "lvl"), "CZE": ("Czechia", "CZE:ob", "lvl"), "ROU": ("Romania", "ROU:ob", "lvl"), "HUN": ("Hungary", "HUN:ob", "lvl"), "SVK": ("Slovakia", "SVK:ob", "lvl"),
        "BGR": ("Bulgaria", "BGR:ob", "lvl"), "HRV": ("Croatia", "HRV:ob", "lvl"), "SVN": ("Slovenia", "SVN:ob", "lvl"), "LTU": ("Lithuania", "LTU:ob", "lvl"), "LVA": ("Latvia", "LVA:ob", "lvl"), "EST": ("Estonia", "EST:ob", "lvl"), "LUX": ("Luxembourg", "LUX:ob", "lvl"),
        "CHL": ("Chile", "CHL:ob", "lvl"), "COL": ("Colombia", "COL:oi", "lvl"), "ZAF": ("South Africa", "ZAF:oi", "lvl"), "NZL": ("New Zealand", "NZL:oi", "lvl")}

# the producer price that takes an industry's own price rises out of its orders (its wider group's; before 2004 the price of capital equipment for those that start later)
PRICE = {"A31A": "331", "A31C": "331", "AANM": "331", "A32S": "332", "A33C": "333", "A33D": "333", "A33E": "333", "A33H": "333", "A33I": "333", "A33M": "333", "ATGP": "333", "ACRP": "334", "A34X": "334", "A34H": "334", "A34K": "334", "A35A": "335", "A35B": "335",
         "A35C": "335", "AMVP": "336", "ANAP": "336", "ADAP": "336", "A36Z": "336", "A37S": "337"}
WHOLE = {"A31S": "331", "A32S": "332", "A33S": "333", "A34S": "334", "A35S": "335", "A36S": "336", "A37S": "337"}


def unit(s):
    """how a figure is written: $m, C$m, Y bn, an index, or points of a survey"""
    if s.startswith("us:") and s[3:] not in ("NOCDFSA066MSFRBPHI", "NOFDFSA066MSFRBPHI", "NOCDISA066MSFRBNY", "NOBNDIF066MSFRBPHI", "SOANDI", "dallas", "richmond", "kc") or s.startswith("calc:real"):
        return "$m"
    if s.startswith("TWN:"):
        return "$m"
    if s in ("CAN:orders", "CAN:backlog"):
        return "C$m"
    if s.startswith("JPN:"):
        return "Ybn"
    if s in ("DEU:orders", "DEU:construction", "DEU:home", "DEU:abroad", "GBR:construction", "FIN:orders", "SWE:orders", "CHN:orders", "calc:three"):
        return "ix"
    return "pt"
