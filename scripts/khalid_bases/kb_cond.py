"""What Khalid asked for beside the shape itself (pure): firm when the market dumps, back first when it recovers, money into its industry's funds.

"stock holds firm and barely moves and barely declines when market dumps hard. And it recovers faster and stronger when market recovering. Also big
etf inflows help especially at the breakout with force out of range." (Jan 2 2027)"""
import numpy as np

import industry_etf_catalog as C

FALL, YEARS, FIRM = 7.0, 6, .5
ALIAS = {
    "Medical Devices": "Medical - Devices", "Telecom Services": "Telecommunications Services", "Oil & Gas E&P": "Oil & Gas Exploration & Production",
    "Specialty Industrial Machinery": "Industrial - Machinery", "Medical Care Facilities": "Medical - Care Facilities",
    "Capital Markets": "Financial - Capital Markets", "Specialty Chemicals": "Chemicals - Specialty",
    "Utilities - Regulated Electric": "Regulated Electric", "Health Information Services": "Medical - Healthcare Information Services",
    "Diagnostics & Research": "Medical - Diagnostics & Research", "Auto Parts": "Auto - Parts",
    "Electronic Components": "Hardware, Equipment & Parts", "Credit Services": "Financial - Credit Services",
    "Other Industrial Metals & Mining": "Industrial Materials", "Real Estate Services": "Real Estate - Services",
    "Apparel Retail": "Apparel - Retail", "Semiconductor Equipment & Materials": "Semiconductors", "Internet Retail": "Specialty Retail",
    "Scientific & Technical Instruments": "Hardware, Equipment & Parts", "Building Products & Equipment": "Construction",
    "Medical Instruments & Supplies": "Medical - Instruments & Supplies", "Auto Manufacturers": "Auto - Manufacturers",
    "Industrial Distribution": "Industrial - Distribution", "Resorts & Casinos": "Gambling, Resorts & Casinos",
    "Electronics & Computer Distribution": "Technology Distributors", "Gambling": "Gambling, Resorts & Casinos",
    "Farm Products": "Agricultural Farm Products", "Utilities - Regulated Gas": "Regulated Gas", "Apparel Manufacturing": "Apparel - Manufacturers",
    "Airlines": "Airlines, Airports & Air Services", "Mortgage Finance": "Financial - Mortgages",
    "Farm & Heavy Construction Machinery": "Agricultural - Machinery", "Auto & Truck Dealerships": "Auto - Dealerships",
    "Insurance Brokers": "Insurance - Brokers", "Building Materials": "Construction Materials", "Medical Distribution": "Medical - Distribution",
    "Furnishings Fixtures & Appliances": "Furnishings, Fixtures & Appliances", "Utilities - Renewable": "Renewable Utilities",
    "Paper & Paper Products": "Paper, Lumber & Forest Products", "Healthcare Plans": "Medical - Healthcare Plans",
    "Recreational Vehicles": "Auto - Recreational Vehicles", "Pollution & Treatment Controls": "Industrial - Pollution & Treatment Controls",
    "Footwear & Accessories": "Apparel - Footwear & Accessories", "Furnishings": "Furnishings, Fixtures & Appliances",
    "Tools & Accessories": "Manufacturing - Tools & Accessories", "Metal Fabrication": "Manufacturing - Metal Fabrication",
    "Textile Manufacturing": "Manufacturing - Textiles", "Utilities - Diversified": "Diversified Utilities",
    "Utilities - Regulated Water": "Regulated Water", "Other Precious Metals & Mining": "Other Precious Metals",
    "Airports & Air Services": "Airlines, Airports & Air Services", "Thermal Coal": "Coal", "Coking Coal": "Coal",
    "Home Improvement Retail": "Home Improvement", "Lodging": "Travel Lodging",
    "Financial Data & Stock Exchanges": "Financial - Data & Stock Exchanges", "Lumber & Wood Production": "Paper, Lumber & Forest Products",
    "Utilities - Independent Power Producers": "Independent Power Producers", "Beverages - Brewers": "Beverages - Alcoholic",
    "Confectioners": "Food Confectioners", "Drug Manufacturers - Major": "Drug Manufacturers - General"}


def funds_of(industry, sector, have):
    """the closest funds of an industry among those with a share count on file, the sector fund only when nothing is closer"""
    fs = [f["ticker"] for f in C.etfs_for(ALIAS.get(industry, industry), sector)]
    near, sec = [f for f in fs if f in have and f != C.SECTOR_ETF.get(sector or "")], C.SECTOR_ETF.get(sector or "")
    return near[:3] or ([sec] if sec in have else [])


def firm_fast(ep, se, spans, t, day_of):
    """one name's figures in the S&P 500's falls of the last six years that are over: (median share of the fall it took, share of falls it came back
    from sooner, how many).  ep, se = (falls x 3) of the name and of SPY; spans = [{d, low, fall}]"""
    use = [j for j, c in enumerate(spans) if c["low"] < t and day_of(t) - day_of(c["low"]) < 366 * YEARS and ep[j, 2] >= .5 and np.isfinite(ep[j, 1])]
    if not use:
        return None, None, 0
    took = [-float(ep[j, 0]) / (-spans[j]["fall"] / 100) for j in use]
    return float(np.median(took)), float(np.mean([ep[j, 1] < se[j, 1] for j in use])), len(use)


def creations(rows):
    """a fund's [(day, NAV, shares)] oldest first -> [(day, money in less out, net assets)]; a split of the fund's own shares is no money"""
    out = []
    for (d0, n0, s0), (d1, n1, s1) in zip(rows, rows[1:]):
        if not (s0 and s1 and n0 and n1):
            continue
        q = s1 / s0
        if (q > 1.45 or q < .69) and .8 < (s1 * n1) / (s0 * n0) < 1.25:
            continue
        out.append((d1, (s1 - s0) * n1, s1 * n1))
    return out


def money(fund_rows, fs, months):
    """money into a group of funds over three months as a share of what they held before, for every month: (share, its rank in the three years before)"""
    ix = {m: i for i, m in enumerate(months)}
    flow, held = np.zeros(len(months)), np.zeros(len(months))
    seen = np.zeros(len(months), bool)
    for f in fs:
        last = {}
        for d, v, a in fund_rows[f]:
            i = ix.get(d[:7])
            if i is not None:
                flow[i] += v
                seen[i] = True
                last[i] = a
        for i, a in last.items():
            held[i] += a
    three = np.convolve(flow, [1, 1, 1])[:len(months)]
    base = np.r_[[np.nan] * 3, held[:-3]] if len(months) > 3 else np.full(len(months), np.nan)
    share = np.where(seen & (base > 2e7), three / base, np.nan)
    rank = np.full(len(months), np.nan)
    for i in range(len(months)):
        past = share[max(0, i - 36):i]
        past = past[np.isfinite(past)]
        if np.isfinite(share[i]) and len(past) >= 12:
            rank[i] = (past < share[i]).mean()
    return share, rank
