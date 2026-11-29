"""The dollar's own indexes, and where a shortage of dollars shows: what the Dollar desk's map draws beside the currencies.

Four blocks, each read from the site's own warehouse (no provider is asked):

  fred      every card of the Dollar desk (dw_catalog.CATALOG, the page's DOLLAR_CATALOG), measured with the cards' own
            arithmetic so the map and the card under it print the same figure.  A FRED series is read through the site's
            resolver (the data worker's /series, which answers from the warehouse) - the same door the cards use; the eight
            dollar-shortage cards are read from data/ciss-dollar-shortage.json
  baskets   the currencies each index is made of, with the publisher's weights where it gives them
  shortage  gauges   the fifteen measures of data/ciss-dollar-shortage.json (justhodl-ciss-stress, daily)
            swaps    who has dollars drawn on the Federal Reserve's swap lines, central bank by central bank
                     (data/warm/nyfed-markets/fxs-history.json.gz, the NY Fed's own list of operations)
            holders  Treasuries held, by country (data/tic-flows.json, Treasury's table of major holders)

Nothing here may stop the currencies: lambda_function calls extend() inside a try, and every block has its own.
"""
from datetime import date, datetime, timedelta
import calendar
import json
import math
import time
import urllib.parse
import urllib.request

import dw_catalog as C
import dw_universe as U

RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev/series?id="
AGENT = "JustHodlBot/1.0 justhodl-dollar-desk"
SHORTAGE_KEY = "data/ciss-dollar-shortage.json"
SWAPS_KEY = "data/warm/nyfed-markets/fxs-history.json.gz"
HOLDERS_KEY = "data/tic-flows.json"
STATE_KEY = "data/dollar-desk/fred-state.json"
STATE_SCHEMA = "dollar-desk-fred-state.v1"
FLOW = "flows:ecb-dollar/"

ASK_AGAIN_HOURS = 20           # a series is asked for at most once a day ...
ENDED_AFTER = 400              # ... and one whose source stopped printing, once a week
KEEP_DAYS = 480                # of each series: a year and the cards' tolerance, which is all their arithmetic reads
SPARK = 60                     # and the last sixty prints for the small line
PAUSE = 0.35                   # between one ask and the next: never a burst

# the cards' own windows (MacroData.metricFromObservations): how far back, and how stale a print may be to stand for that day
TOLERANCE = {"D": 3, "W": 5, "M": 16, "Q": 45, "Y": 95}
CALC_DXY = (50.14348112, (("DEXUSEU", -0.576), ("DEXJPUS", 0.136), ("DEXUSUK", -0.119), ("DEXCAUS", 0.091), ("DEXSDUS", 0.042), ("DEXSZUS", 0.036)))

# ---------------------------------------------------------------------------------------------------- what each index is made of
# Federal Reserve, "Total Trade Weights" of the broad dollar index, the 2026 column, in effect since 2 February 2026
# (federalreserve.gov/releases/h10/weights).  The seven marked advanced are the AFE index; the other nineteen the EME index.
FED_WEIGHTS_AS_OF = "2026-02-02"
FED_BROAD = (("EUR", 21.007, True), ("MXN", 14.801, False), ("CAD", 12.769, True), ("CNY", 10.891, False), ("GBP", 5.246, True), ("JPY", 5.182, True), ("KRW", 3.621, False),
             ("INR", 3.351, False), ("TWD", 2.983, False), ("CHF", 2.975, True), ("VND", 2.614, False), ("SGD", 2.212, False), ("BRL", 1.889, False), ("MYR", 1.439, False),
             ("AUD", 1.436, True), ("THB", 1.426, False), ("HKD", 1.070, False), ("ILS", 0.874, False), ("CLP", 0.691, False), ("IDR", 0.688, False), ("COP", 0.664, False),
             ("SEK", 0.624, True), ("PHP", 0.621, False), ("SAR", 0.462, False), ("ARS", 0.377, False), ("RUB", 0.087, False))
# the goods-only indexes the Fed stopped in 2019: the same seven "major" currencies; the other nineteen had Venezuela where
# the indexes of today have Vietnam.  Their last weights are not carried here: the members are.
OLD_MAJOR = ("EUR", "CAD", "JPY", "GBP", "CHF", "AUD", "SEK")
OLD_OITP = ("MXN", "CNY", "TWD", "KRW", "SGD", "HKD", "MYR", "BRL", "THB", "PHP", "IDR", "INR", "ILS", "SAR", "RUB", "ARS", "VES", "CLP", "COP")
# the G-10 index of 1971-1998 weighed ten countries' own currencies by their 1972-76 world trade; five of them are now the euro,
# which is where the DXY's 57.6% comes from
G10 = (("DEU", 20.8), ("JPN", 13.6), ("FRA", 13.1), ("GBR", 11.9), ("CAN", 9.1), ("ITA", 9.0), ("NLD", 8.3), ("BEL", 6.4), ("SWE", 4.2), ("CHE", 3.6))
DXY_WEIGHTS = (("EUR", 57.6), ("JPY", 13.6), ("GBP", 11.9), ("CAD", 9.1), ("SEK", 4.2), ("CHF", 3.6))

BASKET_OF = {}
for _sid in ("calc:dxy",):
    BASKET_OF[_sid] = "dxy"
for _sid in ("DTWEXBGS", "TWEXBGSMTH", "RTWEXBGS", "TWEXBGSANL"):
    BASKET_OF[_sid] = "broad"
for _sid in ("DTWEXAFEGS", "TWEXAFEGSMTH", "RTWEXAFEGS", "TWEXAFEGSANL"):
    BASKET_OF[_sid] = "afe"
for _sid in ("DTWEXEMEGS", "TWEXEMEGSMTH", "RTWEXEMEGS", "TWEXEMEGSANL"):
    BASKET_OF[_sid] = "eme"
for _sid in ("DTWEXM", "TWEXM", "TWEXMMTH", "TWEXMANL", "TWEXMPA"):
    BASKET_OF[_sid] = "major"
for _sid in ("DTWEXB", "TWEXB", "TWEXBMTH", "TWEXBANL", "TWEXBPA"):
    BASKET_OF[_sid] = "broad_goods"
for _sid in ("DTWEXO", "TWEXO", "TWEXOMTH", "TWEXOANL", "TWEXOPA"):
    BASKET_OF[_sid] = "oitp"
for _sid in ("TWEXMTHY", "TWEX"):
    BASKET_OF[_sid] = "g10"
LEG_OF = {"DEXUSEU": "EUR", "DEXJPUS": "JPY", "DEXUSUK": "GBP", "DEXCAUS": "CAD", "DEXSDUS": "SEK", "DEXSZUS": "CHF", FLOW + "AUX_EURUSD": "EUR"}
NO_BASKET = {"BIS": "The BIS weighs 64 economies in its broad index and 27 in its narrow one, by its own trade weights; they are not carried here, so no basket is drawn.",
             "OECD": "The OECD weighs its own set of trading partners; they are not carried here, so no basket is drawn.",
             "state": "One series for each of the fifty states, weighted by that state's exports: a map of the states, not of the world."}

# ------------------------------------------------------------------------------------------------- the swap lines' central banks
CENTRAL_BANKS = {
    "European Central Bank": ("EUR", "ECB"), "Bank of Japan": ("JPY", "Bank of Japan"), "Swiss National Bank": ("CHF", "Swiss National Bank"),
    "Bank of England": ("GBP", "Bank of England"), "Bank of Canada": ("CAD", "Bank of Canada"), "Monetary Authority of Singapore": ("SGD", "MAS"),
    "Banco de Mexico": ("MXN", "Banco de México"), "Danmarks Nationalbank": ("DKK", "Danmarks Nationalbank"), "Bank of Korea": ("KRW", "Bank of Korea"),
    "Reserve Bank of Australia": ("AUD", "Reserve Bank of Australia"), "Norges Bank": ("NOK", "Norges Bank"), "Reserve Bank of New Zealand": ("NZD", "Reserve Bank of New Zealand"),
    "Banco Central do Brasil": ("BRL", "Banco Central do Brasil"), "Sveriges Riksbank": ("SEK", "Sveriges Riksbank"),
}
STANDING = ("EUR", "JPY", "GBP", "CHF", "CAD")          # the five lines made permanent on 31 October 2013; the others were opened for a crisis and have lapsed
DOLLAR_SWAP = "U.S. Dollar Liquidity Swap"

# ------------------------------------------------------------------------------------------------------- Treasury's country names
HOLDER_ISO = {
    "Japan": "JPN", "United Kingdom": "GBR", "China, Mainland": "CHN", "Belgium": "BEL", "Cayman Islands": "CYM", "Canada": "CAN", "Luxembourg": "LUX", "Ireland": "IRL",
    "France": "FRA", "Taiwan": "TWN", "Switzerland": "CHE", "Singapore": "SGP", "Hong Kong": "HKG", "India": "IND", "Norway": "NOR", "Brazil": "BRA", "Korea, South": "KOR",
    "Saudi Arabia": "SAU", "Bermuda": "BMU", "United Arab Emirates": "ARE", "Mexico": "MEX", "Germany": "DEU", "Australia": "AUS", "Bahamas": "BHS", "Israel": "ISR",
    "Thailand": "THA", "Spain": "ESP", "Netherlands": "NLD", "Kuwait": "KWT", "Italy": "ITA", "Philippines": "PHL", "Poland": "POL", "Sweden": "SWE", "Peru": "PER",
    "Colombia": "COL", "Chile": "CHL", "El Salvador": "SLV", "Vietnam": "VNM", "Indonesia": "IDN", "Turkey": "TUR", "Iraq": "IRQ", "Kazakhstan": "KAZ", "South Africa": "ZAF",
    "Malaysia": "MYS", "Denmark": "DNK", "Russia": "RUS", "Egypt": "EGY", "Qatar": "QAT", "Oman": "OMN", "Austria": "AUT", "Portugal": "PRT", "Finland": "FIN",
}


def num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def sig(v, digits=7):
    """A float cut to what a reader can use; the arithmetic is done before this."""
    if v is None:
        return None
    return float("%.*g" % (digits, v))


# -------------------------------------------------------------------------------------------------------- the cards' arithmetic
def months_back(day, months):
    """A month, a quarter or a year before `day`, held to the target month's last day (31 Dec less a quarter is 30 Sep).  Pure."""
    y, m = day.year, day.month - months
    while m <= 0:
        y, m = y - 1, m + 12
    return date(y, m, min(day.day, calendar.monthrange(y, m)[1]))


def card(obs):
    """What a card of the Dollar desk prints for [(day, value)] oldest first: MacroData.metricFromObservations, line for line.

    The change over a horizon is measured from the last print on or before the target day, and only when that print is no
    staler than the horizon's tolerance; otherwise there is no figure.  Pure."""
    last_day, last = obs[-1]
    ld = date.fromisoformat(last_day)
    targets = {"D": ld - timedelta(days=1), "W": ld - timedelta(days=7), "M": months_back(ld, 1), "Q": months_back(ld, 3), "Y": months_back(ld, 12)}
    chg = {}
    for horizon, cutoff in targets.items():
        iso, prior = cutoff.isoformat(), None
        for d, v in reversed(obs):
            if d <= iso:
                prior = (d, v)
                break
        ok = prior is not None and (cutoff - date.fromisoformat(prior[0])).days <= TOLERANCE[horizon] and prior[1] != 0
        chg[horizon] = (last - prior[1]) / abs(prior[1]) * 100.0 if ok else None
    tail = [date.fromisoformat(d) for d, _ in obs[-9:]]
    gaps = sorted(g for g in ((b - a).days for a, b in zip(tail, tail[1:])) if g > 0)
    return {"last": last, "date": last_day, "chg": chg, "spacing": gaps[len(gaps) // 2] if gaps else None}


def clean(pairs):
    """[(day, value)] oldest first from whatever a source gives: [[day, value]] or {d: [], v: []}; a blank print is no print.  Pure."""
    if isinstance(pairs, dict):
        pairs = zip(pairs.get("d") or [], pairs.get("v") or [])
    out = []
    for row in pairs or []:
        try:
            d, v = str(row[0])[:10], num(row[1])
        except (TypeError, IndexError, KeyError):
            continue
        if len(d) == 10 and v is not None and row[1] != "":
            out.append((d, v))
    out.sort()
    return out


def keep(obs):
    """The part of a series worth keeping between runs: the last KEEP_DAYS days and never fewer than the last SPARK prints.  Pure."""
    if not obs:
        return []
    floor = (date.fromisoformat(obs[-1][0]) - timedelta(days=KEEP_DAYS)).isoformat()
    i = next((k for k, (d, _) in enumerate(obs) if d >= floor), len(obs) - 1)
    return obs[min(i, max(0, len(obs) - SPARK)):]


def dxy_from(legs):
    """calc:dxy as the desk works it out: ICE's formula on FRED's six daily rates, a value on each day all six printed.  Pure."""
    scale, parts = CALC_DXY
    maps = [dict(legs.get(sid) or []) for sid, _ in parts]
    out = []
    for d, _ in legs.get(parts[0][0]) or []:
        value = scale
        for (_, power), m in zip(parts, maps):
            x = m.get(d)
            if x is None or x <= 0:
                value = None
                break
            value *= x ** power
        if value is not None and math.isfinite(value):
            out.append((d, value))
    return out


def ended(last_day, spacing, today):
    """A series its source no longer prints: silent for more than 400 days, and for more than two of its own steps.  Pure."""
    age = (today - date.fromisoformat(last_day)).days
    return age > max(ENDED_AFTER, 2.2 * (spacing or 0))


# --------------------------------------------------------------------------------------------------------- reading the warehouse
def fred_ids():
    return [sid for _, items in C.CATALOG for sid, _, _ in items if ":" not in sid]


def ask(url, timeout=40):
    req = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read())


def due(kept, now):
    """Whether a kept series is asked for again: at most once in twenty hours; one its source ended, once a week.  Pure."""
    if not kept or not kept.get("obs") or not kept.get("read_at"):
        return True
    hours = (now - datetime.fromisoformat(kept["read_at"])).total_seconds() / 3600.0
    if hours < ASK_AGAIN_HOURS:
        return False
    if ended(kept["obs"][-1][0], kept.get("spacing"), now.date()):
        return hours >= 7 * 24
    return True


def refresh(state, now, fetch, deadline, pause=None, sleep=time.sleep, clock=time.monotonic):
    """Ask the site's resolver for each series that is due, one at a time; what was read before stands when a request fails."""
    kept, errors, asked = state.setdefault("fred", {}), {}, 0
    pause = PAUSE if pause is None else pause
    for sid in fred_ids():
        if not due(kept.get(sid), now):
            continue
        if clock() >= deadline:
            errors["time"] = "some series were not asked for in this run; what was read before is used"
            break
        try:
            if asked:
                sleep(pause)
            asked += 1
            payload = fetch(RESOLVER + urllib.parse.quote("fred:" + sid, safe=""))
            obs = clean((payload or {}).get("obs"))
            if len(obs) < 2:
                raise ValueError("no observations")
            kept[sid] = {"read_at": now.isoformat(), "via": str((payload or {}).get("source") or "")[:120], "n": len(obs), "from": obs[0][0],
                         "spacing": card(obs)["spacing"], "obs": [[d, v] for d, v in keep(obs)]}
        except Exception as exc:                            # noqa: BLE001 - one refused series must not cost the others
            errors[sid] = type(exc).__name__ + (", the series read on %s is used" % kept[sid]["read_at"][:10] if kept.get(sid) else "")
    return errors, asked


# ------------------------------------------------------------------------------------------------------------------- the blocks
def family_kind(name):
    low = name.lower()
    return "BIS" if "bis" in low else "state" if "by state" in low else None


def fred_block(kept, shortage_doc, today):
    """Every card of the desk with the figures the card prints: {families, series}.  Pure."""
    obs_of = {sid: [(d, v) for d, v in (rec.get("obs") or [])] for sid, rec in (kept or {}).items()}
    flows = (shortage_doc or {}).get("series") or {}
    families, series, missing = [], {}, []
    for name, items in C.CATALOG:
        kind = family_kind(name)
        families.append({"name": name, "ids": [sid for sid, _, _ in items], "ended": name.startswith("Ended")})
        for sid, title, unit in items:
            if sid == "calc:dxy":
                obs, n, first = dxy_from(obs_of), None, None
            elif sid.startswith(FLOW):
                obs = clean(flows.get(sid[len(FLOW):]))
                n, first = len(obs), obs[0][0] if obs else None
            else:
                obs = obs_of.get(sid) or []
                n, first = (kept.get(sid) or {}).get("n"), (kept.get(sid) or {}).get("from")
            row = {"title": title, "unit": unit}
            if sid in BASKET_OF:
                row["basket"] = BASKET_OF[sid]
            elif sid in LEG_OF:
                row["ccy"] = LEG_OF[sid]
            elif kind:
                row["no_basket"] = "OECD" if "OECD" in title else kind
            if len(obs) < 2:
                row["missing"] = True
                missing.append(sid)
                series[sid] = row
                continue
            c = card(obs)
            row.update({"last": sig(c["last"]), "date": c["date"], "chg": {h: (None if v is None else round(v, 4)) for h, v in c["chg"].items()}, "spacing": c["spacing"],
                        "ended": ended(c["date"], c["spacing"], today), "spark": [sig(v, 6) for _, v in obs[-SPARK:]], "spark_from": obs[-SPARK:][0][0]})
            if n:
                row["n"] = n
            if first:
                row["from"] = first
            series[sid] = row
    return {"families": families, "series": series, "missing": missing, "cards": sum(len(f["ids"]) for f in families)}


def members(ccy):
    """The countries on the map that an index means by a currency: its own issuer (quoted in the bank or not), or the members of the euro area."""
    return [iso for iso, _, code, how, _, _, _ in U.COUNTRIES if code == ccy and how in ("own", "euro", "none")]


def baskets_block():
    """{key: {name, members: [{ccy, w?, iso}], ...}} for every index the desk carries that has a basket of currencies.  Pure."""
    def rows(pairs):
        return [{"ccy": ccy, "w": w, "iso": members(ccy)} if w is not None else {"ccy": ccy, "iso": members(ccy)} for ccy, w in pairs]

    def share(group):
        total = sum(w for _, w, _ in group)
        return [(ccy, round(w / total * 100.0, 3)) for ccy, w, _ in group]

    afe, eme = [x for x in FED_BROAD if x[2]], [x for x in FED_BROAD if not x[2]]
    fed = "Federal Reserve, total trade weights in effect since %s" % FED_WEIGHTS_AS_OF
    return {
        "dxy": {"name": "DXY", "long": "The ICE U.S. Dollar Index: six currencies, weights fixed since the euro began in 1999", "source": "ICE; the exponents of its formula", "members": rows(DXY_WEIGHTS)},
        "broad": {"name": "Fed broad", "long": "The Federal Reserve's broad dollar index: 26 currencies, weighted by trade in goods and services", "source": fed, "as_of": FED_WEIGHTS_AS_OF,
                  "members": rows([(c, w) for c, w, _ in FED_BROAD])},
        "afe": {"name": "Fed advanced", "long": "The dollar against the advanced foreign economies: the seven advanced currencies of the broad index", "source": fed + ", rescaled to the seven", "as_of": FED_WEIGHTS_AS_OF,
                "members": rows(share(afe))},
        "eme": {"name": "Fed emerging", "long": "The dollar against the emerging market economies: the other nineteen currencies of the broad index", "source": fed + ", rescaled to the nineteen", "as_of": FED_WEIGHTS_AS_OF,
                "members": rows(share(eme))},
        "major": {"name": "Major currencies (ended)", "long": "The Fed's goods-only major currencies index, 1973 to 2019: the same seven advanced currencies", "source": "Federal Reserve; members only, its last weights are not carried", "ended": True,
                  "members": rows([(c, None) for c in OLD_MAJOR])},
        "oitp": {"name": "Other trading partners (ended)", "long": "The Fed's goods-only index of other important trading partners, 1995 to 2019: nineteen currencies, with Venezuela where today's index has Vietnam",
                 "source": "Federal Reserve; members only, its last weights are not carried", "ended": True, "members": rows([(c, None) for c in OLD_OITP])},
        "broad_goods": {"name": "Broad, goods only (ended)", "long": "The Fed's goods-only broad index, 1973 to 2019: the seven major currencies and the nineteen other trading partners", "source": "Federal Reserve; members only, its last weights are not carried",
                        "ended": True, "members": rows([(c, None) for c in OLD_MAJOR + OLD_OITP])},
        "g10": {"name": "G-10 (ended)", "long": "The Fed's G-10 index, 1971 to 1998: ten countries' own currencies weighted by their 1972-76 world trade. Five of them became the euro, which is where the DXY's 57.6% comes from",
                "source": "Federal Reserve Bulletin, 1978; multilateral trade weights", "ended": True, "by_country": True,
                "members": [{"ccy": next((c[2] for c in U.COUNTRIES if c[0] == iso), None), "w": w, "iso": [iso]} for iso, w in G10]},
    }


def thin(values, most=SPARK):
    if len(values) <= most:
        return list(values)
    step = (len(values) - 1) / float(most - 1)
    return [values[int(round(i * step))] for i in range(most)]


def gauges_block(doc):
    """The fifteen measures of the dollar-shortage document, as it states them, without their whole histories.  Pure."""
    measures = doc.get("measures") or {}
    out = {}
    for mid in doc.get("order") or []:
        m = measures.get(mid)
        if not isinstance(m, dict):
            continue
        out[mid] = {k: m.get(k) for k in ("label", "short", "what", "unit", "part", "worse", "value", "date", "status", "freq", "change", "pctile", "pctile_5y", "high", "low", "start", "source", "source_label", "key", "age_days")
                    if m.get(k) is not None}
        if m.get("spark"):
            out[mid]["spark"], out[mid]["spark_from"] = thin(m["spark"]), m.get("spark_from")
    return {"version": doc.get("version"), "generated_at": doc.get("generated_at"), "ecb": [i for i in doc.get("ecb") or [] if i in out], "order": [i for i in doc.get("order") or [] if i in out],
            "parts": [{"id": p.get("id"), "name": p.get("name"), "note": p.get("note"), "ids": [i for i in p.get("ids") or [] if i in out]} for p in doc.get("parts") or []],
            "measures": out}


def swaps_block(doc, today):
    """Dollars drawn on the Federal Reserve's swap lines, central bank by central bank, as the NY Fed's operations add up.  Pure."""
    iso_today = today.isoformat()
    rows = [o for o in (doc.get("rows") or []) if isinstance(o, dict) and o.get("operationType") == DOLLAR_SWAP and str(o.get("currency")) == "USD" and num(o.get("amount"))]
    by = {}
    for o in rows:
        by.setdefault(str(o.get("counterparty")), []).append(o)
    year_ago = (today - timedelta(days=365)).isoformat()
    banks, unknown = [], []
    for name in sorted(by):
        ops = sorted(by[name], key=lambda o: (str(o.get("settlementDate")), str(o.get("maturityDate"))))
        events = []
        for o in ops:
            events.append((str(o.get("settlementDate"))[:10], float(o["amount"])))
            events.append((str(o.get("maturityDate"))[:10], -float(o["amount"])))
        book, peak = 0.0, (0.0, None)
        for d, amt in sorted(events, key=lambda e: (e[0], e[1])):          # on one day, what matures leaves before what settles arrives
            book += amt
            if book > peak[0]:
                peak = (book, d)
        live = [o for o in ops if str(o.get("settlementDate"))[:10] <= iso_today < str(o.get("maturityDate"))[:10]]
        recent = [o for o in ops if str(o.get("settlementDate"))[:10] > year_ago]
        last = max(ops, key=lambda o: str(o.get("tradeDate")))
        ccy, short = CENTRAL_BANKS.get(name, (None, name))
        if ccy is None:
            unknown.append(name)
        banks.append({
            "bank": name, "short": short, "ccy": ccy, "iso": members(ccy) if ccy else [], "standing": ccy in STANDING,
            "now": sum(float(o["amount"]) for o in live),
            "live": [{"settled": str(o.get("settlementDate"))[:10], "matures": str(o.get("maturityDate"))[:10], "usd": float(o["amount"]), "rate": num(o.get("interestRate")), "days": o.get("termInDays")} for o in live],
            "last": {"traded": str(last.get("tradeDate"))[:10], "settled": str(last.get("settlementDate"))[:10], "matures": str(last.get("maturityDate"))[:10], "usd": float(last["amount"]),
                     "rate": num(last.get("interestRate")), "days": last.get("termInDays")},
            "peak": {"usd": peak[0], "date": peak[1]}, "ops": len(ops), "first": min(str(o.get("tradeDate"))[:10] for o in ops),
            "year": {"ops": len(recent), "usd": sum(float(o["amount"]) for o in recent), "largest": max([float(o["amount"]) for o in recent] or [0.0])},
        })
    banks.sort(key=lambda b: (-b["now"], -b["peak"]["usd"]))
    days = sorted(str(o.get("tradeDate"))[:10] for o in rows)
    return {"as_of": days[-1] if days else None, "from": days[0] if days else None, "operations": len(rows), "refreshed_at": doc.get("refreshed_at") or doc.get("banked_at"),
            "now": sum(b["now"] for b in banks), "drawing": sum(1 for b in banks if b["now"] > 0), "banks": banks, "unknown": unknown,
            "note": "Each operation is a central bank borrowing dollars from the Federal Reserve against its own currency, to lend on to its banks. "
                    "What is outstanding is every operation that has settled and not yet matured. The list begins in May 2010, so the 2008 draws are not in it; the largest book of each bank is the largest since then."}


def holders_block(doc):
    """Treasuries held by country, from Treasury's table of major holders as the TIC engine compiled it.  Pure."""
    rows, unknown = [], []
    for h in doc.get("top_holders") or []:
        name = str(h.get("country") or "")
        iso = HOLDER_ISO.get(name)
        if iso is None:
            unknown.append(name)
        rows.append({"name": name, "iso3": iso, "bn": num(h.get("current_b")), "chg_3m": num(h.get("3mo_change_b")), "chg_12m": num(h.get("yoy_change_b")), "pct_12m": num(h.get("yoy_pct")),
                     "as_of": str(h.get("as_of") or "")[:7]})
    rows = [x for x in rows if x["bn"] is not None]
    rows.sort(key=lambda x: -x["bn"])
    total = doc.get("total_foreign_holdings") or {}
    return {"as_of": str(doc.get("observation_date") or "")[:7], "compiled_at": doc.get("generated_at"), "rows": rows, "unknown": unknown,
            "total": {"bn": num(total.get("current_b")), "chg_3m": num(total.get("3mo_change_b")), "chg_12m": num(total.get("yoy_change_b")), "pct_12m": num(total.get("yoy_pct"))},
            "note": "Treasury counts a security where it is held, not by who owns it: Belgium, Luxembourg, Ireland, the Cayman Islands and the United Kingdom hold for owners elsewhere. "
                    "A fall is fewer Treasuries booked there (sold, matured, moved or marked down), not proof of a sale. Monthly, about seven weeks after the month ends; "
                    "only the countries Treasury lists by name are here."}


# -------------------------------------------------------------------------------------------------------------------- one call
def read_state(store):
    try:
        got = store.get(STATE_KEY)
        if got.get("schema") == STATE_SCHEMA and isinstance(got.get("fred"), dict):
            return got
    except Exception:                                       # noqa: BLE001 - no state yet: every series is asked for
        pass
    return {"schema": STATE_SCHEMA, "fred": {}}


def extend(desk, store, now, fetch=None, asking=True, budget_seconds=170, log=print, sleep=time.sleep):
    """Add fred, baskets and shortage to the desk document.  Returns (state or None when nothing was asked, summary).

    Each block stands alone: one that cannot be built is named in desk["notes"] and left out; the page draws what is there."""
    t0, today, notes = time.monotonic(), now.date(), desk.setdefault("notes", [])
    fetch = fetch or ask
    state, errors, asked = read_state(store), {}, 0
    if asking:
        try:
            errors, asked = refresh(state, now, fetch, t0 + budget_seconds, sleep=sleep)
        except Exception as exc:                            # noqa: BLE001
            errors = {"resolver": type(exc).__name__}
    shortage_doc = store.optional(SHORTAGE_KEY) or {}
    out = {"asked": asked, "errors": len(errors)}
    try:
        desk["fred"] = fred_block(state["fred"], shortage_doc, today)
        desk["fred"].update({"asked": asked, "errors": errors,
                             "rule": "Each figure is the card's own: the change from the last print on or before a week, a month, a quarter or a year earlier (a month is the same day of the month before, held to that month's last day), "
                                     "left blank when that print is staler than 5, 16, 45 or 95 days. FRED series are read from the site's warehouse through its resolver, each at most once a day; a series its source ended, once a week."})
        out["cards"], out["cards_missing"] = desk["fred"]["cards"], len(desk["fred"]["missing"])
    except Exception as exc:                                # noqa: BLE001
        notes.append("The FRED dollar indexes could not be put on the map this run (%s)." % type(exc).__name__)
    try:
        desk["baskets"] = baskets_block()
    except Exception as exc:                                # noqa: BLE001
        notes.append("The index baskets could not be built this run (%s)." % type(exc).__name__)
    shortage = {}
    try:
        if not shortage_doc.get("measures"):
            raise ValueError("the dollar-shortage document is not there")
        shortage["gauges"] = gauges_block(shortage_doc)
    except Exception as exc:                                # noqa: BLE001
        notes.append("The dollar-shortage measures could not be read this run (%s)." % type(exc).__name__)
    try:
        shortage["swaps"] = swaps_block(store.get(SWAPS_KEY), today)
        out["swap_banks"], out["swaps_now"] = len(shortage["swaps"]["banks"]), shortage["swaps"]["now"]
    except Exception as exc:                                # noqa: BLE001
        notes.append("The Federal Reserve's swap operations could not be read this run (%s)." % type(exc).__name__)
    try:
        shortage["holders"] = holders_block(store.get(HOLDERS_KEY))
        out["holders"] = len(shortage["holders"]["rows"])
    except Exception as exc:                                # noqa: BLE001
        notes.append("Treasury's table of holders could not be read this run (%s)." % type(exc).__name__)
    desk["shortage"] = shortage
    desk.setdefault("sources", []).extend([
        {"what": "Every FRED series of the Dollar desk's cards", "key": "the site's resolver, /series?id=fred:<ID> (warehouse: fred-scoped)", "engine": "justhodl-data-proxy"},
        {"what": "Dollar-shortage measures (ECB and Federal Reserve)", "key": SHORTAGE_KEY, "engine": "justhodl-ciss-stress"},
        {"what": "Federal Reserve swap-line operations, by central bank", "key": SWAPS_KEY, "engine": "NY Fed markets bank"},
        {"what": "Treasuries held, by country", "key": HOLDERS_KEY, "engine": "the TIC engine"},
    ])
    for sid, why in sorted(errors.items())[:6]:
        notes.append("FRED %s: %s." % (sid, why))
    if len(errors) > 6:
        notes.append("%d more FRED series were not read this run; what was read before is used." % (len(errors) - 6))
    out["seconds"] = round(time.monotonic() - t0, 1)
    log("dollar part: %s" % json.dumps(out))
    if asked:
        state["updated_at"] = now.isoformat()
    return (state if asked else None), out
