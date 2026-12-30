"""What every US industry makes, uses, sells and ships: the map from an industry's stocks to the public series that see its business first.

ip      Federal Reserve G.17 code (output, capacity in use, capacity); several = the first that exists
m3      Census M3 root (orders NO, backlog UO, shipments VS, stock TI)
bea     prefixes of the Bureau of Economic Analysis' detailed use table: what the industry buys (metals, freight) and who buys from it
price   what its product sells for (World Bank commodity names, or PPI series)
cost    what it buys, where one material rules
drive   other public series that move first for it (keys of inputs.SERIES)
etf     a fund that holds it, if one does
"""
SAME = {"Industrial Metals & Minerals": "Other Industrial Metals & Mining", "Computer Systems": "Computer Hardware", "Shipping & Ports": "Marine Shipping",
        "Furnishings": "Furnishings Fixtures & Appliances", "Drug Manufacturers - Major": "Drug Manufacturers - General",
        "Diversified Industrials": "Conglomerates", "Savings & Cooperative Banks": "Banks - Regional", "Solar": "Solar"}

_ = """
Steel | ip G3311A2 G331 | m3 A31A | bea 331110 331200 3315 | price steel | cost ironore coal | drive cons_total auto_sales | etf SLX
Aluminum | ip G3313 | m3 AANM | bea 331313 33131B | price Aluminum | cost power | drive auto_sales | etf -
Copper | ip G21223 G2122 | m3 AANM | bea 212230 331420 | price Copper | drive permits power_cons | etf COPX
Other Industrial Metals & Mining | ip G2122 | bea 2122A0 331410 331490 | price Iron~ore Nickel Zinc Copper | etf PICK
Gold | ip G21222 | bea - | price Gold | cost oil | etf GDX
Silver | ip G21222 | bea - | price Silver | cost oil | etf SIL
Other Precious Metals & Mining | ip G21222 | bea - | price Platinum Silver Gold | cost oil | etf -
Uranium | bea - | drive - | etf URA
Coking Coal | ip N2121 | bea 2121 | price coal | drive steel_out | etf -
Thermal Coal | ip N2121 | bea 2121 | price coal gas | etf -
Metal Fabrication | ip G332 | m3 A32S | bea 3321 3323 3326 3327 3328 3329 | price fabmetal | cost steel | drive nonres_cons | etf -
Tools & Accessories | ip N3322 G3335 | m3 A33I | bea 3322 3325 333517 33351B 333991 | price machinery | cost steel | etf -
Specialty Industrial Machinery | ip G333 | m3 A33S | bea 3332 3336 3339 | price machinery | cost steel | drive capgoods | etf XLI
Farm & Heavy Construction Machinery | ip G3331 | m3 A33C | bea 33311 333120 336120 336500 | price consmach | cost steel | drive truck_sales nonres_cons | etf -
Industrial Distribution | ip GMFD | m3 AMTM | bea 4238 | drive philly_orders | etf -
Electrical Equipment & Parts | ip G3353 G335 | m3 A35C | bea 3353 3359 | price elecequip | cost Copper | drive power_cons | etf GRID
Scientific & Technical Instruments | ip G3345 | m3 A34K | bea 3345 | price instruments | drive capgoods | etf -
Pollution & Treatment Controls | ip G3333A9 | m3 A33H | bea 333413 | drive capgoods | etf -
Building Products & Equipment | ip G3334 G332 | m3 A33H | bea 3334 3219 332320 332913 | price buildprod | cost lumber steel | drive permits | etf ITB
Building Materials | ip G3273 G327 | m3 ACMS | bea 3273 3274 2123 3279 | price cement | cost gas | drive cons_total permits | etf -
Lumber & Wood Production | ip N3211 G321 | bea 3211 3212 113 | price lumber | drive permits | etf WOOD
Residential Construction | bea 2334 | cost lumber | drive permits home_sales | etf ITB
Engineering & Construction | bea 2332 | drive nonres_cons power_cons mfg_cons | etf -
Infrastructure Operations | bea - | etf -
Aerospace & Defense | ip G3364 | m3 ANAP | bea 3364 336992 334511 | price aircraft | cost Aluminum Nickel | drive defense_orders | etf ITA
Airlines | bea 481 | price airfare | cost oil | etf JETS
Airports & Air Services | bea - | etf -
Railroads | bea 482 | price railrate | cost oil | drive rail_cars rail_boxes | etf -
Trucking | bea 484 | price truckrate | cost oil | drive truck_tons cass_ship | etf -
Integrated Freight & Logistics | bea 492 493 48A | price truckrate | cost oil | drive cass_ship truck_tons | etf IYT
Marine Shipping | bea 483 | price shiprate | cost oil | drive world_trade | etf BOAT
Auto Manufacturers | ip G3361 | m3 AMVP | bea 3361 | price autos | cost steel Aluminum | drive auto_sales | etf CARZ
Auto Parts | ip G3363 | m3 ABTP | bea 3363 3362 32621 | price autoparts | cost steel Aluminum Rubber | drive auto_sales | etf CARZ
Recreational Vehicles | ip G3362 | bea 33621 336612 336991 3369 | drive auto_sales | etf -
Auto & Truck Dealerships | bea 441 | drive auto_sales | etf -
Semiconductors | ip G3344 | m3 A34H | bea 334413 | price chips | drive tech_orders | etf SMH
Semiconductor Equipment & Materials | ip G3332 G3344 | m3 A33E | bea 333242 | price chips | drive tech_orders mfg_cons | etf SMH
Electronic Components | ip G3344 | m3 A34H | bea 334418 33441A | price elcomp | cost Copper Gold | drive tech_orders | etf -
Computer Hardware | ip G3341 | m3 ACRP | bea 33411 | price computers | drive tech_orders | etf -
Communication Equipment | ip G3342 | m3 A34X | bea 3342 | price commequip | drive tech_orders | etf -
Consumer Electronics | ip G3343 | bea 3343 | drive retail | etf -
Electronics & Computer Distribution | ip G3344 | m3 A34H | bea 4234 | drive tech_orders | etf -
Solar | ip N221114T8 | bea - | cost Silver | drive power_cons | etf TAN
Furnishings Fixtures & Appliances | ip G3352 G337 | m3 A35B | bea 3352 3371 3372 3351 | price furniture | cost lumber steel | drive home_sales permits | etf -
Business Equipment & Supplies | ip G3372A9 | m3 A37S | bea 3399 | drive capgoods | etf -
Security & Protection Services | ip G3353 | bea 5616 | etf -
Conglomerates | ip GMF | m3 ATCG | bea - | drive capgoods | etf -
Oil & Gas E&P | ip G21112 G211 | bea 211 | price oil gas | etf XOP
Oil & Gas Integrated | ip G211 | bea - | price oil gas | etf XLE
Oil & Gas Drilling | ip N213111 | bea 213111 | price oil | cost steel | etf OIH
Oil & Gas Equipment & Services | ip G213 | m3 A33D | bea 21311A 333130 | price oil | cost steel | etf OIH
Oil & Gas Midstream | ip N2212T | bea 486 | price gas oil | etf AMLP
Oil & Gas Refining & Marketing | ip G32411 | m3 A24S | bea 3241 | price refined | cost oil | etf CRAK
Chemicals | ip G3251 G325@4 | m3 A25S | bea 3251 3252 | price chemicals | cost gas oil | etf -
Specialty Chemicals | ip G3255T9 G325@4 | m3 A25C | bea 3255 3259 | price speccem | cost gas oil | etf XLB
Agricultural Inputs | ip G3253 | m3 A25A | bea 3253 | price Urea DAP Potassium | cost gas | drive crops | etf MOO
Paper & Paper Products | ip G3221 G322 | m3 A22S | bea 3221 | price paper | cost gas | etf -
Packaging & Containers | ip G3222 G322 | m3 A22S | bea 3222 332430 3261 32721 | price paper | cost Aluminum resin | etf -
Textile Manufacturing | ip G313A4 | m3 A13S | bea 313 314 | cost Cotton | etf -
Apparel Manufacturing | ip G315A6 | m3 A15S | bea 315 | cost Cotton | drive retail | etf -
Footwear & Accessories | ip G315A6 | bea 316 | cost Cotton Rubber | drive retail | etf -
Packaged Foods | ip G311 | m3 A11S | bea 311 | price foodppi | cost crops | etf PBJ
Farm Products | ip G3116 G3112 | m3 A11A | bea 111 112 | price crops meat | cost Maize | etf -
Confectioners | ip G3113 | bea 3113 | cost Cocoa Sugar | etf -
Beverages - Brewers | ip N31212 | m3 A12A | bea 312120 | cost Barley Aluminum | etf -
Beverages - Non-Alcoholic | ip N31211 | m3 A12A | bea 312110 | cost Sugar Aluminum | etf -
Beverages - Wineries & Distilleries | ip G3121 | bea 312130 312140 | cost Maize | etf -
Tobacco | ip G3122 | m3 A12B | bea 3122 | etf -
Household & Personal Products | ip G3256 | bea 3256 | cost Palm oil | etf -
Drug Manufacturers - General | ip G3254 | m3 A25B | bea 3254 | etf PPH
Drug Manufacturers - Specialty & Generic | ip G3254 | m3 A25B | bea - | etf -
Medical Devices | ip N3391 | bea 334510 334517 | etf IHI
Medical Instruments & Supplies | ip N3391 | bea 33911 | etf IHI
Utilities - Regulated Electric | ip G2211 | bea 2211 | cost gas coal | drive power_use | etf XLU
Utilities - Regulated Gas | ip G2212 | bea 2212 | cost gas | etf -
Utilities - Regulated Water | bea 2213 | etf PHO
Utilities - Diversified | ip G2211A2 | bea - | cost gas | drive power_use | etf XLU
Utilities - Independent Power Producers | ip G22111 | bea - | price gas | drive power_use | etf -
Utilities - Renewable | ip N221114T8 | bea - | price gas | etf ICLN
Waste Management | bea 562 | drive cass_ship | etf -
Rental & Leasing Services | bea 532 | drive nonres_cons | etf -
Staffing & Employment Services | bea 5613 | drive temp_help | etf -
Home Improvement Retail | bea 444 | drive home_sales permits | etf -
Specialty Retail | bea 4B0 | drive retail | etf XRT
Apparel Retail | bea - | drive retail | cost Cotton | etf XRT
Department Stores | bea 452 | drive retail | etf -
Discount Stores | bea - | drive retail | etf -
Internet Retail | bea 454 | drive retail | etf -
Grocery Stores | bea 445 | drive retail | etf -
Food Distribution | bea 4244 | drive retail | etf -
Restaurants | bea 722 | cost crops | drive retail | etf -
Luxury Goods | bea 339910 | cost Gold | drive retail | etf -
Leisure | ip G339 | bea 339920 339930 713900 | drive retail | etf -
Lodging | bea 721 | etf -
Resorts & Casinos | bea 7132 | etf -
Gambling | bea - | etf -
Travel Services | bea 5615 | etf -
Telecom Services | bea 517 | etf -
Broadcasting | bea 515 | etf -
Entertainment | bea 512 | etf -
Publishing | ip G5131P | bea 5111 | etf -
Advertising Agencies | bea 5418 | etf -
Software - Application | bea 5112 | drive tech_orders | etf IGV
Software - Infrastructure | bea - | drive tech_orders | etf IGV
Information Technology Services | bea 5415 518 | drive tech_orders | etf -
Internet Content & Information | bea 5191 | etf -
Consulting Services | bea 5416 | etf -
Specialty Business Services | bea 5614 5619 5611 | etf -
Personal Services | bea 812 | etf -
Education & Training Services | bea 611 | etf -
Medical Care Facilities | bea 622 621 623 | etf -
Medical Distribution | bea 4242 | etf -
Diagnostics & Research | bea 6215 5417 | etf -
Healthcare Plans | bea 5241 | etf -
Banks - Regional | bea 522 52A | drive permits | etf KRE
Banks - Diversified | bea - | etf KBE
Capital Markets | bea 523 | etf -
REIT - Industrial | bea - | drive cass_ship | etf -
REIT - Office | bea 531ORE | etf -
"""


def table():
    out = {}
    for line in _.strip().split("\n"):
        p = [x.strip() for x in line.split("|")]
        d = {"ip": [], "m3": [], "bea": [], "price": [], "cost": [], "drive": [], "etf": []}
        for x in p[1:]:
            k, *v = x.split()
            d[k] = [y.replace("~", " ") for y in v if y != "-"]
        out[p[0]] = d
    return out


MAP = table()

# jobs in the industry, from the Bureau of Labor Statistics' monthly count of payrolls (CES)
# (UP: FRED holds only the parent industry's count)
UP = {"3133110001": "3133100001", "3133130001": "3133100001", "1021220001": "1021200001", "3133310001": "3133300001", "3133340001": "3133300001", "3133530001": "3133500001", "3133620001": "3133600101",
      "3133630001": "3133600101", "3133640001": "3133600001", "3133910001": "3133900001", "3232540001": "3232500001", "4200000001": "USTRADE", "5051320001": "USINFO", "6054170001": "USPBS", "6054180001": "USPBS",
      "6056132001": "6056100001", "6056160001": "6056100001", "7072250001": "7072200001"}
HIRE = {}
for _k, _v in {
    "3133110001": "Steel", "3133130001": "Aluminum", "1021220001": "Copper|Other Industrial Metals & Mining|Gold|Silver|Other Precious Metals & Mining", "1021210001": "Coking Coal|Thermal Coal",
    "3133200001": "Metal Fabrication|Tools & Accessories", "3133300001": "Specialty Industrial Machinery|Industrial Distribution", "3133310001": "Farm & Heavy Construction Machinery",
    "3133530001": "Electrical Equipment & Parts", "3133450001": "Scientific & Technical Instruments", "3133340001": "Building Products & Equipment|Pollution & Treatment Controls", "3132700001": "Building Materials",
    "3132100001": "Lumber & Wood Production", "2023610001": "Residential Construction", "2023700001": "Engineering & Construction", "3133640001": "Aerospace & Defense", "4348100001": "Airlines",
    "4348200001": "Railroads", "4348400001": "Trucking", "4349200001": "Integrated Freight & Logistics", "4348300001": "Marine Shipping", "3133600101": "Auto Manufacturers", "3133630001": "Auto Parts",
    "3133620001": "Recreational Vehicles", "4244110001": "Auto & Truck Dealerships", "3133440001": "Semiconductors|Semiconductor Equipment & Materials|Electronic Components", "3133410001": "Computer Hardware",
    "3133420001": "Communication Equipment", "3133700001": "Furnishings Fixtures & Appliances|Business Equipment & Supplies", "6056160001": "Security & Protection Services", "1021100001": "Oil & Gas E&P|Oil & Gas Integrated",
    "1021300001": "Oil & Gas Drilling|Oil & Gas Equipment & Services", "4348600001": "Oil & Gas Midstream", "3232400001": "Oil & Gas Refining & Marketing", "3232500001": "Chemicals|Specialty Chemicals|Agricultural Inputs|Household & Personal Products",
    "3232200001": "Paper & Paper Products|Packaging & Containers", "3231500001": "Apparel Manufacturing|Footwear & Accessories", "3231100001": "Packaged Foods|Farm Products|Confectioners",
    "3232540001": "Drug Manufacturers - General|Drug Manufacturers - Specialty & Generic|Biotechnology", "3133910001": "Medical Devices|Medical Instruments & Supplies",
    "4422000001": "Utilities - Regulated Electric|Utilities - Regulated Gas|Utilities - Regulated Water|Utilities - Diversified|Utilities - Independent Power Producers|Utilities - Renewable",
    "6056200001": "Waste Management", "5553200001": "Rental & Leasing Services", "6056132001": "Staffing & Employment Services", "4244400001": "Home Improvement Retail", "4244500001": "Grocery Stores",
    "4200000001": "Specialty Retail|Apparel Retail|Department Stores|Discount Stores|Internet Retail", "7072250001": "Restaurants", "7072100001": "Lodging|Resorts & Casinos", "7071300001": "Leisure|Gambling",
    "5051700001": "Telecom Services", "5051200001": "Entertainment", "6054180001": "Advertising Agencies", "5051320001": "Software - Application|Software - Infrastructure", "6054150001": "Information Technology Services",
    "5051900001": "Internet Content & Information", "6054160001": "Consulting Services", "6056100001": "Specialty Business Services", "8081200001": "Personal Services", "6561000001": "Education & Training Services",
    "6562200001": "Medical Care Facilities", "6054170001": "Diagnostics & Research", "5552200001": "Banks - Regional|Banks - Diversified|Credit Services|Mortgage Finance", "5552300001": "Capital Markets|Asset Management",
    "5552400001": "Healthcare Plans|Insurance - Life|Insurance - Property & Casualty|Insurance - Diversified|Insurance - Specialty|Insurance - Reinsurance|Insurance Brokers", "5553100001": "Real Estate Services",
}.items():
    for _n in _v.split("|"):
        HIRE[_n] = "CES" + UP.get(_k, _k) if not UP.get(_k, _k).startswith("US") else UP[_k]
