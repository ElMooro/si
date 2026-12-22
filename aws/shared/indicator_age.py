"""How old an indicator's reading may be before it stops counting as today's.

Feeds that union many sources keep the last value they ever had. Without an age
rule a reading from 2021 sits beside this week's and every engine that takes a
breadth over the whole set counts it. This module reads the date in each source's
own spelling, says how old a reading may be for its kind, and gives central bank
policy rates from the BIS, with the euro area's rate for its member countries.
"""
import re
from datetime import date

EURO = frozenset("AT BE BG HR CY EE FI FR DE GR IE IT LV LT LU MT NL PT SK SI ES".split())
PRICE_SOURCES = ("yahoo", "fleet", "fmp", "finviz")
MONTHLY = re.compile(r"(IPYY|IPMM|RSYY|RSMM|IRYY|IRMM|CIR|MPRYY|INBR|UR|UP|CCI|BCOI|MPMI|SPMI|CPMI|BM|LG|CBBS|M0|M1|M2|M3)$")
MAX_PRICE, MAX_POLICY, MAX_WEEKLY, MAX_MONTHLY, MAX_YEARLY = 14, 150, 35, 215, 760
MAX_TE_MONTH, MAX_TE_QUARTER = 100, 165


def as_day(asof):
    """The day a reading belongs to: 2026-07-31, bis:2026-12-15, oecd:2023-11,
    imf:2026-M08, 05/08/2026, wb:2025 (the year's last day). None when undated."""
    s = str(asof or "")
    m = re.search(r"(\d\d)/(\d\d)/(\d{4})", s)
    if m:
        y, mo, d = int(m[3]), int(m[2]), int(m[1])
    else:
        m = re.search(r"((?:19|20)\d\d)(?:-?(Q)([1-4])|-M?(\d\d)(?:-(\d\d))?)?", s)
        if not m:
            return None
        y = int(m[1])
        if m[2]:
            mo, d = int(m[3]) * 3, 28
        elif m[4]:
            mo, d = int(m[4]), int(m[5] or 28)
        else:
            mo, d = 12, 31
    try:
        return date(y, mo, min(d, 28) if mo == 2 else d)
    except ValueError:
        return None


def limit_days(symbol, source, day=None):
    s, src = str(symbol), str(source or "").lower()
    if src.startswith(PRICE_SOURCES):
        return MAX_PRICE
    if src.startswith("cftc"):
        return MAX_WEEKLY
    if s.endswith("INTR"):
        return MAX_POLICY
    if src.startswith("wb:"):
        return MAX_YEARLY
    if src.startswith("te:") and day is not None:
        # This feed gives no frequency, only the day a period ends. It stopped at the end of July 2026 and its weekly and
        # monthly readings (July's unemployment rate, continuing claims of Jul 18) went on counting as today's in December.
        if (day.month, day.day) in ((12, 31), (12, 28)):
            return MAX_YEARLY
        return MAX_TE_QUARTER if (day.month, day.day) in ((3, 31), (6, 30), (9, 30)) else MAX_TE_MONTH
    return MAX_MONTHLY if MONTHLY.search(s) else MAX_YEARLY


def aged(symbol, source, asof, today):
    """(True, day) when the reading is too old for its kind or carries no date."""
    day = as_day(asof)
    if day is None:
        # Central banks' own feeds and curated rows name themselves instead of a day.
        return str(source or "").lower().startswith(("fleet", "yahoo")), None
    return (today - day).days > limit_days(symbol, source, day), day


def policy_rate(symbol, family, today):
    """(rate, asof, source) for <CC>INTR from the BIS family {cc: [value, asof]}."""
    m = re.match(r"^([A-Z]{2})INTR$", str(symbol or ""))
    if not m or m[1] in ("US", "EU"):
        return None
    cc = m[1]
    hit = (family or {}).get("XM" if cc in EURO else cc)
    if not hit or hit[0] is None:
        return None
    day = as_day(hit[1])
    if day is None or (today - day).days > MAX_POLICY:
        return None
    return hit[0], hit[1], "bis:CBPOL" + (" euro area rate" if cc in EURO else "")
