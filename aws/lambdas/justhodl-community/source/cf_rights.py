"""Which charts other people may see. The same rule as the X desk (jh-post-x-rules.js, jh-post-x.js judgeId): only sources
that let their figures be shown are 'ok'; market prices are licensed to the owner alone. tests/run_tests.py keeps the two equal."""
import re
import time
from datetime import datetime, timezone

OK = {
    "nyfed": "Federal Reserve Bank of New York", "nyfed-research": "Federal Reserve Bank of New York",
    "ofr": "Office of Financial Research", "ofr-fsi": "Office of Financial Research", "ofr-hfm": "Office of Financial Research",
    "ofr-bsrm": "Office of Financial Research", "bls": "U.S. Bureau of Labor Statistics", "census": "U.S. Census Bureau",
    "census-us": "U.S. Census Bureau", "bea": "U.S. Bureau of Economic Analysis", "treasury": "U.S. Treasury",
    "ustpar": "U.S. Treasury", "tic": "U.S. Treasury", "eia": "U.S. Energy Information Administration",
    "cftc": "CFTC Commitments of Traders", "fed-board": "Board of Governors of the Federal Reserve System",
    "dol": "U.S. Department of Labor", "nasa": "NASA", "sec-edgar": "SEC EDGAR", "sec-midas": "SEC MIDAS", "sec-dera": "SEC",
    "sec-bulk": "SEC", "ecb": "ECB statistics", "eurostat": "Eurostat", "bis": "BIS", "bisfx": "BIS",
    "imf": "International Monetary Fund", "coinmetrics": "Coin Metrics community data (CC BY-NC 4.0)", "wsts": "WSTS, www.wsts.org",
}
MAX_AGE_D = 70


def judge(sym, fred=None, now=None):
    """-> the source to credit when everybody may see it, else None. fred = data/x-post/fred-rights.json."""
    s = str(sym or "").strip()
    m = re.match(r"^([A-Za-z][A-Za-z0-9-]*):(.+)$", s)
    if not m:
        return None
    if m.group(1) == "feed":
        return "Open data"                       # the feed's own charts (cf_open), each with its source beside it
    p, rest = m.group(1).lower(), m.group(2)
    if p == "lib":
        lm = re.match(r"^([a-z0-9-]+)/", rest, re.I)
        p = lm.group(1).lower() if lm else ""
    if p == "fred":
        fid = re.split(r"[~@]", rest)[0].upper()
        if not fred or not fred.get("ids"):
            return None
        ids = {i if isinstance(i, str) else i.get("id") for i in fred["ids"]}
        try:
            at = datetime.fromisoformat(str(fred.get("generated_at")).replace("Z", "+00:00"))
            at = at if at.tzinfo else at.replace(tzinfo=timezone.utc)
            fresh = (now or time.time()) - at.timestamp() < MAX_AGE_D * 86400
        except ValueError:
            fresh = False
        return None if fid in ids or not fresh else f"FRED, Federal Reserve Bank of St. Louis ({fid})"
    return OK.get(p)


def judge_all(syms, fred=None, now=None):
    got = [judge(s, fred, now) for s in syms]
    return "; ".join(dict.fromkeys(got)) if got and all(got) else None
