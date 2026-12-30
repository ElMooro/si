"""The word lists and central bank names of the central bank tone book. Pure data and a counter; no network."""
from __future__ import annotations

import re

# Hawkish: talk of higher rates or inflation pressure. Dovish: talk of lower rates, support or weakness.
# Phrases are counted where they stand as words; a longer phrase is counted instead of the shorter one inside it.
HAWK = [
    "remove accommodation", "removing accommodation", "withdraw accommodation", "withdrawal of accommodation", "withdraw stimulus", "withdrawing stimulus",
    "raise interest rates", "raising interest rates", "raised interest rates", "raise rates", "raising rates", "raise the policy rate", "raising the policy rate",
    "rate increase", "rate increases", "rate hike", "rate hikes", "further increases", "hike", "hikes", "hiking",
    "tighten", "tightened", "tightening", "tighter monetary policy", "restrictive",
    "inflationary pressure", "inflationary pressures", "price pressures", "wage pressures", "upside risks to inflation", "upside risk to inflation",
    "inflation risks", "overheating", "above target", "above our target", "above the target", "elevated inflation", "persistent inflation",
    "second-round effects", "second round effects", "vigilant", "de-anchoring", "unanchored", "normalisation of monetary policy", "normalization of monetary policy",
]
DOVE = [
    "lower interest rates", "lowering interest rates", "lowered interest rates", "cut interest rates", "cutting interest rates", "reduce interest rates", "reducing interest rates",
    "rate cut", "rate cuts", "rate reduction", "rate reductions", "lower the policy rate", "lowering the policy rate", "cut rates", "cutting rates",
    "ease", "eased", "easing", "loosen", "loosening", "accommodative", "accommodation", "quantitative easing", "asset purchases",
    "stimulus", "stimulate", "downside risks", "downside risk", "slack", "weak demand", "weaker demand", "disinflation", "deflation", "deflationary",
    "below target", "below our target", "below the target", "undershoot", "undershooting", "support the economy", "support growth", "support economic activity",
    "rising unemployment", "unemployment rose", "recession",
]

_ALL = sorted([(p, 1) for p in HAWK] + [(p, -1) for p in DOVE], key=lambda x: -len(x[0]))
_RX = re.compile(r"\b(" + "|".join(re.escape(p) for p, _ in _ALL) + r")\b")
_SIDE = {p: s for p, s in _ALL}
_WORD = re.compile(r"[a-z]+")


def count(text):
    """-> (hawkish phrases, dovish phrases, words)"""
    t = (text or "").lower()
    h = d = 0
    for m in _RX.finditer(t):
        if _SIDE[m.group(1)] > 0:
            h += 1
        else:
            d += 1
    return h, d, len(_WORD.findall(t))


# central bank -> (short id, name, policy area for the BIS policy rate, group)
# the bank named earliest in the speech's description (the speaker's own), then in its title
BANKS = [
    (r"federal reserve", "FED", "Federal Reserve", "US", "Americas"),
    (r"european central bank", "ECB", "European Central Bank", "XM", "Euro area"),
    (r"bank of japan", "BOJ", "Bank of Japan", "JP", "Asia-Pacific"),
    (r"bank of england", "BOE", "Bank of England", "GB", "Europe"),
    (r"bank of canada", "BOC", "Bank of Canada", "CA", "Americas"),
    (r"reserve bank of australia", "RBA", "Reserve Bank of Australia", "AU", "Asia-Pacific"),
    (r"reserve bank of new zealand", "RBNZ", "Reserve Bank of New Zealand", "NZ", "Asia-Pacific"),
    (r"swiss national bank", "SNB", "Swiss National Bank", "CH", "Europe"),
    (r"sveriges riksbank|riksbank|bank of sweden", "RIKS", "Sveriges Riksbank", "SE", "Europe"),
    (r"norges bank|central bank of norway", "NORG", "Norges Bank", "NO", "Europe"),
    (r"danmarks nationalbank|national bank of denmark", "DNB", "Danmarks Nationalbank", "DK", "Europe"),
    (r"reserve bank of india", "RBI", "Reserve Bank of India", "IN", "Asia-Pacific"),
    (r"people's bank of china|people’s bank of china", "PBOC", "People's Bank of China", "CN", "Asia-Pacific"),
    (r"bank of korea", "BOK", "Bank of Korea", "KR", "Asia-Pacific"),
    (r"bank indonesia", "BI", "Bank Indonesia", "ID", "Asia-Pacific"),
    (r"bank negara malaysia|central bank of malaysia", "BNM", "Bank Negara Malaysia", "MY", "Asia-Pacific"),
    (r"bangko sentral|central bank of the philippines", "BSP", "Bangko Sentral ng Pilipinas", "PH", "Asia-Pacific"),
    (r"bank of thailand", "BOT", "Bank of Thailand", "TH", "Asia-Pacific"),
    (r"monetary authority of singapore", "MAS", "Monetary Authority of Singapore", "SG", "Asia-Pacific"),
    (r"hong kong monetary authority", "HKMA", "Hong Kong Monetary Authority", "HK", "Asia-Pacific"),
    (r"central bank of the republic of turkey|central bank of the republic of türkiye|central bank of turkey", "CBRT", "Central Bank of Türkiye", "TR", "Emerging Europe"),
    (r"bank of israel", "BOI", "Bank of Israel", "IL", "Middle East"),
    (r"national bank of poland|narodowy bank polski", "NBP", "National Bank of Poland", "PL", "Emerging Europe"),
    (r"czech national bank", "CNB", "Czech National Bank", "CZ", "Emerging Europe"),
    (r"magyar nemzeti bank|central bank of hungary|national bank of hungary", "MNB", "Magyar Nemzeti Bank", "HU", "Emerging Europe"),
    (r"national bank of romania", "BNR", "National Bank of Romania", "RO", "Emerging Europe"),
    (r"south african reserve bank", "SARB", "South African Reserve Bank", "ZA", "Africa"),
    (r"central bank of brazil|banco central do brasil", "BCB", "Central Bank of Brazil", "BR", "Americas"),
    (r"bank of mexico|banco de m[eé]xico", "BANXICO", "Bank of Mexico", "MX", "Americas"),
    (r"central bank of chile|banco central de chile", "BCCH", "Central Bank of Chile", "CL", "Americas"),
    (r"bank of the republic|banco de la rep[uú]blica|central bank of colombia", "BANREP", "Bank of the Republic (Colombia)", "CO", "Americas"),
    (r"central reserve bank of peru|central bank of peru", "BCRP", "Central Reserve Bank of Peru", "PE", "Americas"),
    (r"central bank of argentina|banco central de la rep[uú]blica argentina", "BCRA", "Central Bank of Argentina", "AR", "Americas"),
    (r"saudi arabian monetary|saudi central bank", "SAMA", "Saudi Central Bank", "SA", "Middle East"),
    (r"central bank of the russian federation|bank of russia", "CBR", "Bank of Russia", "RU", "Emerging Europe"),
    (r"central bank of iceland", "CBI", "Central Bank of Iceland", "IS", "Europe"),
    (r"state bank of pakistan", "SBP", "State Bank of Pakistan", "PK", "Asia-Pacific"),
    (r"central bank of sri lanka", "CBSL", "Central Bank of Sri Lanka", "LK", "Asia-Pacific"),
    (r"bangladesh bank", "BB", "Bangladesh Bank", "BD", "Asia-Pacific"),
    (r"reserve bank of fiji", "RBF", "Reserve Bank of Fiji", "FJ", "Asia-Pacific"),
    (r"bank of mauritius", "BOM", "Bank of Mauritius", "MU", "Africa"),
    (r"central bank of kenya", "CBK", "Central Bank of Kenya", "KE", "Africa"),
    (r"bank of uganda", "BOU", "Bank of Uganda", "UG", "Africa"),
    (r"bank of zambia", "BOZ", "Bank of Zambia", "ZM", "Africa"),
    (r"bank of botswana", "BOB", "Bank of Botswana", "BW", "Africa"),
    (r"bank of namibia", "BON", "Bank of Namibia", "NA", "Africa"),
    (r"bank of ghana", "BOGH", "Bank of Ghana", "GH", "Africa"),
    (r"central bank of nigeria", "CBN", "Central Bank of Nigeria", "NG", "Africa"),
    (r"central bank of bahrain|bahrain monetary agency", "CBB", "Central Bank of Bahrain", "BH", "Middle East"),
    (r"central bank of the united arab emirates|central bank of the uae", "CBUAE", "Central Bank of the UAE", "AE", "Middle East"),
    (r"national bank of serbia", "NBS", "National Bank of Serbia", "RS", "Emerging Europe"),
    (r"bank of albania", "BOA", "Bank of Albania", "AL", "Emerging Europe"),
    (r"bulgarian national bank", "BNB", "Bulgarian National Bank", "BG", "Emerging Europe"),
    (r"national bank of ukraine", "NBU", "National Bank of Ukraine", "UA", "Emerging Europe"),
    (r"croatian national bank", "HNB", "Croatian National Bank", "HR", "Emerging Europe"),
    # euro area national central banks: the ECB sets their rate
    (r"central bank of luxembourg|banque centrale du luxembourg", "BCL", "Central Bank of Luxembourg", "XM", "Euro area"),
    (r"central bank of cyprus", "CBC", "Central Bank of Cyprus", "XM", "Euro area"),
    (r"central bank of malta", "CBM", "Central Bank of Malta", "XM", "Euro area"),
    (r"bank of slovenia", "BSI", "Bank of Slovenia", "XM", "Euro area"),
    (r"national bank of slovakia", "NBSK", "National Bank of Slovakia", "XM", "Euro area"),
    (r"bank of lithuania", "LB", "Bank of Lithuania", "XM", "Euro area"),
    (r"bank of latvia|latvijas banka", "LVB", "Latvijas Banka", "XM", "Euro area"),
    (r"bank of estonia|eesti pank", "EP", "Eesti Pank", "XM", "Euro area"),
    (r"deutsche bundesbank|bundesbank", "BUBA", "Deutsche Bundesbank", "XM", "Euro area"),
    (r"bank of france|banque de france", "BDF", "Bank of France", "XM", "Euro area"),
    (r"bank of italy|banca d'italia", "BDI", "Bank of Italy", "XM", "Euro area"),
    (r"bank of spain|banco de espa[nñ]a", "BDE", "Bank of Spain", "XM", "Euro area"),
    (r"netherlands bank|nederlandsche bank", "DNBNL", "De Nederlandsche Bank", "XM", "Euro area"),
    (r"central bank of ireland|central bank and financial services authority of ireland", "CBIE", "Central Bank of Ireland", "XM", "Euro area"),
    (r"bank of finland", "BOF", "Bank of Finland", "XM", "Euro area"),
    (r"national bank of belgium", "NBB", "National Bank of Belgium", "XM", "Euro area"),
    (r"bank of greece", "BOG", "Bank of Greece", "XM", "Euro area"),
    (r"bank of portugal|banco de portugal", "BDP", "Bank of Portugal", "XM", "Euro area"),
    (r"austrian national bank|oesterreichische nationalbank|national bank of austria", "OENB", "Austrian National Bank", "XM", "Euro area"),
]
_BANK_RX = [(re.compile(p), b, n, a, g) for p, b, n, a, g in BANKS]
INFO = {b: {"id": b, "name": n, "area": a, "group": g} for _, b, n, a, g in BANKS}


def bank_of(description, title="", author=""):
    """the bank named first in the description (the speaker's own), else in the title"""
    for text in (description, title, author):
        t = (text or "").lower()
        best = None
        for rx, b, n, a, g in _BANK_RX:
            m = rx.search(t)
            if m and (best is None or m.start() < best[0]):
                best = (m.start(), b)
        if best:
            return best[1]
    return None
