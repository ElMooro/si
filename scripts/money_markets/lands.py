"""The money markets abroad: where each country's overnight and 3-month rates come from.  iso3 (OECD): BIS area, name, own source if it has a daily one"""
LANDS = {
    "EA20": ("XM", "Euro area", "EA"), "JPN": ("JP", "Japan", "JP"), "CHN": ("CN", "China", "CN"), "GBR": ("GB", "United Kingdom", "GB"), "CAN": ("CA", "Canada", "CA"), "AUS": ("AU", "Australia", "AU"),
    "CHE": ("CH", "Switzerland", "CH"), "KOR": ("KR", "South Korea", None), "IND": ("IN", "India", None), "BRA": ("BR", "Brazil", "BR"), "MEX": ("MX", "Mexico", None), "SWE": ("SE", "Sweden", "SE"),
    "NOR": ("NO", "Norway", "NO"), "HKG": ("HK", "Hong Kong", "HK"), "POL": ("PL", "Poland", None), "TUR": ("TR", "Turkey", None), "IDN": ("ID", "Indonesia", None), "DNK": ("DK", "Denmark", None),
    "ISR": ("IL", "Israel", None), "ZAF": ("ZA", "South Africa", None), "CZE": ("CZ", "Czech Republic", "CZ"), "HUN": ("HU", "Hungary", None), "ROU": ("RO", "Romania", None), "CHL": ("CL", "Chile", None),
    "COL": ("CO", "Colombia", None), "NZL": ("NZ", "New Zealand", None), "ISL": ("IS", "Iceland", None), "CRI": ("CR", "Costa Rica", None)}
EURO = "AUT BEL BGR HRV CYP EST FIN FRA DEU GRC IRL ITA LVA LTU LUX MLT NLD PRT SVK SVN ESP".split()
