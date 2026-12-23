"""mf_catalog - every series the manufacturing engine reads, with its plain name and how to show it.

kind: idx  = an index or a level in units (shown with 1-month change, 3-month annualised growth, change on the year)
      pct  = a percentage level such as capacity use (changes in points)
      di   = a diffusion index from a survey (above 0 more firms say better than worse)
      usd  = dollars (growth rates)
      ratio = a ratio (changes in the ratio)
All are FRED copies of the official releases (Federal Reserve G.17, Census M3, BLS, regional Federal Reserve
surveys, Cass, AAR, IMF primary commodity prices).
"""

VERSION = "1.0.0"

# (key, name, FRED id, kind)
OUTPUT = [
    ("total", "Total industry", "INDPRO", "idx"),
    ("manufacturing", "Manufacturing", "IPMAN", "idx"),
    ("durable", "Durable manufacturing", "IPDMAN", "idx"),
    ("nondurable", "Nondurable manufacturing", "IPNMAN", "idx"),
    ("mining", "Mining", "IPMINE", "idx"),
    ("final_products", "Final products", "IPFINAL", "idx"),
    ("consumer_goods", "Consumer goods", "IPCONGD", "idx"),
    ("durable_consumer", "Durable consumer goods", "IPDCONGD", "idx"),
    ("nondurable_consumer", "Nondurable consumer goods", "IPNCONGD", "idx"),
    ("business_equipment", "Business equipment", "IPBUSEQ", "idx"),
    ("materials", "Materials", "IPMAT", "idx"),
    ("iron_steel", "Iron and steel products", "IPG3311A2S", "idx"),
    ("nonferrous", "Nonferrous metals (ex aluminum)", "IPG3314S", "idx"),
    ("metal_ore_mining", "Metal ore mining", "IPG2122S", "idx"),
]

CAPACITY = [
    ("total", "Total industry", "TCU", "pct"),
    ("manufacturing", "Manufacturing", "CUMFNS", "pct"),
    ("durable", "Durable manufacturing", "CAPUTLGMFDS", "pct"),
    ("nondurable", "Nondurable manufacturing", "CAPUTLGMFNS", "pct"),
    ("high_tech", "High technology industries", "CAPUTLHITEK2S", "pct"),
    ("ex_high_tech", "Manufacturing excluding high technology", "CAPUTLX4HTK2S", "pct"),
    ("mining", "Mining", "CAPUTLG21S", "pct"),
    ("iron_steel", "Iron and steel products", "CAPUTLG3311A2S", "pct"),
]
CAPACITY_GROWTH = [("total", "Total industry capacity", "CAPB50001S", "idx"),
                   ("primary_metals", "Primary metals capacity", "CAPG331S", "idx")]

ORDERS = [
    ("new_orders", "New orders, all manufacturing", "AMTMNO", "usd"),
    ("durable_orders", "New orders, durable goods", "DGORDER", "usd"),
    ("durable_ex_transport", "Durable goods excluding transportation", "ADXTNO", "usd"),
    ("capital_goods", "Nondefense capital goods orders", "ANDENO", "usd"),
    ("core_capital_goods", "Core capital goods (nondefense excluding aircraft)", "NEWORDER", "usd"),
    ("consumer_goods_orders", "Consumer goods orders", "ACOGNO", "usd"),
    ("nondurable_orders", "Nondurable goods orders", "AMNMNO", "usd"),
    ("primary_metals_orders", "Primary metals orders", "A31SNO", "usd"),
    ("shipments", "Shipments, all manufacturing", "AMTMVS", "usd"),
    ("backlog", "Unfilled orders (backlog), all manufacturing", "AMTMUO", "usd"),
    ("inventories", "Inventories, all manufacturing", "AMTMTI", "usd"),
    ("inv_sales_mfg", "Manufacturers' inventories to sales", "MNFCTRIRSA", "ratio"),
    ("inv_sales_business", "All business inventories to sales", "ISRATIO", "ratio"),
]

# regional Federal Reserve manufacturing surveys (FRED copies); Richmond comes from its own workbook
SURVEYS = [
    ("empire", "New York Fed Empire State", {"activity": "GACDISA066MSFRBNY", "new_orders": "NOCDISA066MSFRBNY",
                                              "shipments": "SHCDISA066MSFRBNY", "employment": "NECDISA066MSFRBNY",
                                              "prices_paid": "PPCDISA066MSFRBNY", "future": "GAFDISA066MSFRBNY"}),
    ("philly", "Philadelphia Fed", {"activity": "GACDFSA066MSFRBPHI", "shipments": "SHCDFSA066MSFRBPHI",
                                     "employment": "NECDFSA066MSFRBPHI", "prices_paid": "PPCDFSA066MSFRBPHI",
                                     "future": "GAFDFSA066MSFRBPHI"}),
    ("dallas", "Dallas Fed Texas", {"activity": "BACTSAMFRBDAL"}),
]
RICHMOND_URL = ("https://www.richmondfed.org/-/media/RichmondFedOrg/region_communities/regional_data_analysis/"
                "regional_economy/surveys_of_business_conditions/manufacturing/data/mfg_historicaldata.xlsx")
RICHMOND_COLS = {"composite": "sa_mfg_composite", "shipments": "sa_mfg_ship_c", "new_orders": "sa_mfg_new_orders_c",
                 "employment": "sa_mfg_emp_c", "backlog": "sa_mfg_bk_logs_c", "capacity_use": "sa_mfg_cap_util_c"}

JOBS = [
    ("payrolls", "Manufacturing payrolls (thousands)", "MANEMP", "idx"),
    ("hours", "Average weekly hours, manufacturing", "AWHMAN", "pct"),
    ("overtime", "Average weekly overtime hours, manufacturing", "AWOTMAN", "pct"),
    ("pay", "Average hourly earnings, production workers", "CES3000000008", "idx"),
]

FREIGHT = [
    ("cass_shipments", "Cass freight shipments", "FRGSHPUSM649NCIS", "idx"),
    ("cass_spending", "Cass freight spending", "FRGEXPUSM649NCIS", "idx"),
    ("rail_carloads", "Rail freight carloads", "RAILFRTCARLOADSD11", "idx"),
]

METALS = [
    ("metals_index", "Metals price index (IMF)", "PMETAINDEXM", "idx"),
    ("copper", "Copper ($ per tonne)", "PCOPPUSDM", "usd"),
    ("aluminum", "Aluminum ($ per tonne)", "PALUMUSDM", "usd"),
    ("nickel", "Nickel ($ per tonne)", "PNICKUSDM", "usd"),
    ("zinc", "Zinc ($ per tonne)", "PZINCUSDM", "usd"),
    ("lead", "Lead ($ per tonne)", "PLEADUSDM", "usd"),
    ("tin", "Tin ($ per tonne)", "PTINUSDM", "usd"),
    ("iron_ore", "Iron ore ($ per tonne)", "PIORECRUSDM", "usd"),
    ("metal_ppi", "Producer prices, metals and metal products", "WPU10", "idx"),
    ("iron_steel_ppi", "Producer prices, iron and steel", "WPU101", "idx"),
    ("steel_mill_ppi", "Producer prices, steel mill products", "WPU1017", "idx"),
    ("nonferrous_ppi", "Producer prices, nonferrous metals", "WPU102", "idx"),
    ("primary_metals_orders", "Primary metals new orders", "A31SNO", "usd"),
    ("iron_steel_output", "Iron and steel output", "IPG3311A2S", "idx"),
    ("iron_steel_capacity_use", "Iron and steel capacity use", "CAPUTLG3311A2S", "pct"),
]

RECESSION = "USREC"
AISI_URL = "https://www.steel.org/industry-data/"

# OECD Key Economic Indicators, manufacturing production (warehouse copy kept by the OECD cycle engine)
KEI_KEY = "data/warm/oecd/cycle/DF_KEI.csv.gz"
KEI_NAMES = {"USA": "United States", "CHN": "China", "DEU": "Germany", "JPN": "Japan", "KOR": "Korea",
             "GBR": "United Kingdom", "FRA": "France", "ITA": "Italy", "CAN": "Canada", "MEX": "Mexico",
             "IND": "India", "BRA": "Brazil", "ESP": "Spain", "TUR": "Turkey", "POL": "Poland", "TWN": "Taiwan",
             "NLD": "Netherlands", "AUS": "Australia", "SWE": "Sweden", "AUT": "Austria", "BEL": "Belgium",
             "CHE": "Switzerland", "CZE": "Czechia", "HUN": "Hungary", "IRL": "Ireland", "DNK": "Denmark",
             "FIN": "Finland", "NOR": "Norway", "PRT": "Portugal", "GRC": "Greece", "SVK": "Slovakia",
             "SVN": "Slovenia", "HRV": "Croatia", "ISR": "Israel", "CHL": "Chile", "COL": "Colombia", "ZAF": "South Africa",
             "IDN": "Indonesia", "RUS": "Russia", "LTU": "Lithuania", "LVA": "Latvia", "EST": "Estonia",
             "LUX": "Luxembourg", "NZL": "New Zealand", "ISL": "Iceland", "CRI": "Costa Rica",
             "EA20": "Euro area", "EU27_2020": "European Union", "OECD": "OECD", "G7": "G7"}


def fred_ids():
    ids = []
    for table in (OUTPUT, CAPACITY, CAPACITY_GROWTH, ORDERS, JOBS, FREIGHT, METALS):
        ids += [r[2] for r in table]
    for _, _, d in SURVEYS:
        ids += list(d.values())
    ids.append(RECESSION)
    seen, out = set(), []
    for s in ids:
        if s not in seen:
            seen.add(s)
            out.append(s)
    return out
