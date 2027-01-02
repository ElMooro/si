"""wh_kinds - what sort of hiding place a fund is, read from its own name first, then from its provider's class (pure).

The order of the rules matters: a bet on a fall or a geared fund is set aside before anything else, because a fund that gains when the
market falls is a trade, not a place to wait."""
import re

KINDS = [("cash", "Cash and Treasury bills"), ("tshort", "Short Treasuries"), ("tlong", "Longer Treasuries"), ("tips", "Inflation-protected bonds"), ("ig", "Investment-grade bonds"),
         ("muni", "Municipal bonds"), ("hy", "High-yield bonds and loans"), ("wbond", "Bonds outside the US"), ("gold", "Gold and precious metals"), ("lowvol", "Low-volatility stocks"),
         ("dividend", "Dividend stocks"), ("staples", "Consumer staples"), ("utilities", "Utilities"), ("health", "Health care"), ("guard", "Hedged and buffered stocks"), ("income", "Option-income stocks"),
         ("us", "Other US stocks"), ("world", "Stocks outside the US"), ("reit", "Real estate"), ("commodity", "Commodities"), ("currency", "Currencies"), ("alt", "Managed futures and mixed funds")]
NAME = dict(KINDS)
STOCK_KINDS = ("lowvol", "dividend", "staples", "utilities", "health", "guard", "income", "us", "world", "reit")

GEARED = re.compile(r"proshares (ultra|short)|\bultrashort (s&p|qqq|dow|russell|msci|ftse|bloomberg|oil|gold|silver|euro|yen|semi|tech|financ|real|basic|health|industr|consumer|util|7-10|20\+)|(?<![\w.])-?[1-4](\.\d+)?x\b|\bultra(pro)?\b(?![\s-]*(short|low)[\s-]*(term|duration|bond|income|treas|maturity|fixed|muni|gov|core|corp|t-?bill|invest))|\bultrapro\b|\bleveraged?\b|\binverse\b|\bbear\b|\bdaily (bull|short|target)|\bshort (s&p|qqq|dow|russell|msci|high yield|20\+|7-10|euro|real|oil|gold|vix|bitcoin|ether|financ|basic|smallcap|midcap|ftse|innovation)|\bvix\b|\bvolatility (futures|index)|\bshort-?s?eller|\bactive bear|\bshort strategy", re.I)
RULES = [
    ("crypto", r"bitcoin|\bether(eum)?\b|crypto|solana|\bxrp\b|blockchain|digital asset|litecoin|dogecoin"),
    ("lowvol", r"low[\s-]*vol|min(imum)?[\s-]*vol|low[\s-]*beta|anti-beta|defensive equity|lower volatility|reduced volatility"),
    ("muni", r"\bmuni|tax[\s-]*(exempt|free)|california|new york.*(bond|tax)|national tax"),
    ("tips", r"\btips\b|inflation[\s-]*(protected|indexed|linked)|real return|inflation protection"),
    ("hy", r"high[\s-]*yield(?!.*(div|equity|stock))|junk|senior loan|bank loan|floating rate loan|fallen angel|leveraged loan|\bclo\b.*(bbb|b-bb|mezz)|bb-b|\bbbb? clo|private credit"),
    ("guard", r"buffer|floor|defined risk|hedged equity|tail risk|downside|put[\s-]*write|collar|swan|defined outcome|risk[\s-]*managed|max(imum)?[\s-]*(loss|protect)|protective|laddered allocation|power buffer|structured outcome|barrier"),
    ("cash", r"t-?bills?\b|treasury bill|0-3 month|1-3 month|0-1 year|3[\s-]*month|6[\s-]*month|ultra[\s-]*short|ultrashort|\bcash\b|money market|floating rate (treas|note)|treasury floating|\b0-12 month|1-12 month|enhanced (short|maturity)|short maturity|\bbil\b|box|liquid(ity)? (income|reserve)|less than one year|\baaa clo|clo.*\baaa|floating rate"),
    ("wbond", r"(emerg|international|global|foreign|ex-?us|world|china|asia|euro|sovereign).*(bond|debt|fixed income|sovereign|treasur|govern)|(bond|debt).*(ex-?us|international|emerging)"),
    ("tshort", r"\b(1-3|0-5|1-5|0-2|1-2|2-3|3-5|[123][\s-]*year|short[\s-]*(term|duration)?)\b.*(treas|govern)|treas.*(\bshort|\b1-3|\b0-5|\b1-5|\b[23][\s-]*year)|(us|u\.s\.) treasury (2|3|12 month) "),
    ("tlong", r"treas(ur(y|ies))?\b|\bgovernment bond|govt|\bstrips\b|\bzero coupon"),
    ("ig", r"\bbonds?\b|corporate|aggregate|fixed income|mortgage|\bmbs\b|\bgnma\b|credit|\bdebt\b|investment grade|total return|securitized|core plus|income opportunit|bulletshares|ibonds|target maturity|\bclo\b|preferred"),
    ("gold", r"\bgold\b(?!.*(miner|explor|equit))|precious metal|\bsilver\b(?!.*(miner|explor))|platinum|palladium"),
    ("income", r"covered call|buy[\s-]*write|premium income|option income|yieldmax|yieldboost|enhanced options|0dte|weekly pay|overlay income|high income etf|equity premium|income maximizer|weeklypay"),
    ("staples", r"staples|food & bev"), ("utilities", r"utilit"), ("health", r"health|pharma|biotech|medical|genom"),
    ("reit", r"real estate|\breits?\b|mortgage real"),
    ("commodity", r"commodit|\boil\b(?!.*(serv|explor|equip|producer))|natural gas(?!.*equit)|copper(?!.*miner)|agricultur(?!.*(equit|business))|corn|wheat|soybean|sugar|carbon|uranium trust|gasoline"),
    ("currency", r"currency|\bdollar\b.*(index|bull|fund)|currencyshares|\byen\b|swiss franc|\bfranc\b|\beuro trust|british pound|\bus dollar\b"),
    ("alt", r"managed futures|multi[\s-]*asset|allocation|long[/\s-]*short|market neutral|absolute return|hedge fund|hedge multi|multi[\s-]*strategy|merger|arbitrage|alternativ|trend|risk parity|balanced|target (date|risk|retirement)|macro|anti-?beta|60/40|portfolio etf"),
    ("dividend", r"dividend|\bdiv\b|high yield|aristocrat|shareholder yield|equity income|quality income"),
    ("world", r"international|emerging|global|world|\bex[\s-]*us\b|ex-u\.s|europe|japan|china|india|korea|taiwan|brazil|mexico|germany|france|united kingdom|\bu\.?k\.?\b|australia|canada|asia|pacific|eafe|msci (?!usa|kld)|latin|africa|hong kong|swiss|switzerland|singapore|vietnam|israel|spain|italy|netherlands|sweden|frontier|acwi|developed|foreign|kraneshares|turkey|poland|chile|peru|indonesia|malaysia|philippines|thailand|saudi|qatar|uae|argentina|colombia|greece|norway|denmark|austria|belgium|ireland"),
]
RULES = [(k, re.compile(p, re.I)) for k, p in RULES]
CLASS = {"fixed income": "ig", "commodities": "commodity", "currency": "currency", "multi-asset": "alt", "alternatives": "alt"}


def kind(name, cls=None):
    """a kind of KINDS, "geared" for a bet on a fall or a geared fund, "crypto", or "us" when nothing else fits"""
    n = " %s " % (name or "")
    if GEARED.search(n):
        return "geared"
    fixed = str(cls or "").lower() == "fixed income"
    for k, p in RULES:
        if p.search(n):
            return "ig" if fixed and k in STOCK_KINDS + ("alt",) else k
    return CLASS.get(str(cls or "").lower(), "us")


def settle(k, swing, corr):
    """the name's kind checked against how the fund really moves: what swings like stocks is no cash, what mirrors the market upside down is a bet on a fall"""
    if corr is not None and corr < -0.6:
        return "geared"
    if k in ("us", "world") and swing is not None and swing < 5 and (corr or 0) < 0.6:
        return "ig" if k == "us" else "wbond"
    if k == "cash" and swing is not None and swing > 2.5:
        return "ig" if swing < 9 else "us"
    if k in ("tshort", "ig", "muni", "tips") and swing is not None and swing > 14:
        return "us" if (corr or 0) > 0.6 else "tlong"
    return k
