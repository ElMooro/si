"""justhodl-alarm-board: four alarm blocks for the desktop side bar - Treasury auctions, liquidity, stress, black swan.

Each block flashes when it signals trouble and says in plain words why, set against past crises (1998 to 2025).
Reads only what the fleet already keeps plus FRED series the site's resolver serves from the warehouse:
  - the Treasury auction bank (every auction since 1996: bid-to-cover, dealer and indirect take-up, tail)
  - the auction desk's recent alerts
  - FRED: Treasury securities held outright, the Fed's balance sheet, the Treasury's cash account, reverse repo,
    reserves, VIX, ICE BofA spreads, the Chicago and St. Louis Fed stress indexes, the 10-year less 3-month curve
  - the plumbing gauges (ICE BofA yields to worst, BTP-Bund, repo-rate spikes, daylight overdrafts, the 4-week bill)
  - the New York Fed's primary dealer fails to deliver and to receive, the SEC's fails to deliver
  - the ECB's CISS and sovereign stress (CISS) by country
  - the crisis score, the canary war room and early warning (today's readings only)
Writes data/alarm-board.json (today) and data/alarm-board-history.json (weekly since 1996).
{"dry_run": true} builds and writes nothing.
"""
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import ab_core as C

ENGINE = "justhodl-alarm-board"
VERSION = "1.2.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT = "data/alarm-board.json"
OUT_HISTORY = "data/alarm-board-history.json"
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
CLIENT = "JustHodl-AlarmBoard/1.0"
AUCTION_BANK = "data/warm/treasury-auctions/history-full.json.gz"
DOCS = {
    "auction_desk": "data/auction-desk.json",
    "plumbing": "data/plumbing-gauges.json",
    "fails": "data/settlement-fails.json",
    "sec_ftd": "data/fails-to-deliver/market-history.json",
    "ciss": "data/ciss-sovereign-history.json",
    "crisis": "data/crisis-score.json",
    "canary": "data/canary-warroom.json",
    "early": "data/early-warning.json",
    "lists": "data/watch-barometers/edge.json",
}
FRED = ("TREAST", "WSHOSHO", "WALCL", "WTREGEN", "RRPONTSYD", "WRESBAL", "VIXCLS", "BAMLH0A0HYM2", "BAMLC0A0CM",
        "NFCI", "STLFSI4", "T10Y3M", "WLCFLL", "TERAUCT")
MIN_ROWS = {"TERAUCT": 300}   # term auction credit only ran Dec 2007 to Apr 2010 (about 390 weeks)
SOV = ("IT", "ES", "FR", "BE", "PT", "GR", "IE", "AT", "NL", "FI", "DE")
COUNTRY = {"IT": "Italy", "ES": "Spain", "FR": "France", "BE": "Belgium", "PT": "Portugal", "GR": "Greece", "IE": "Ireland",
           "AT": "Austria", "NL": "Netherlands", "FI": "Finland", "DE": "Germany", "US": "United States", "GB": "United Kingdom",
           "CN": "China", "EA": "Euro area"}


def read_bucket(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def fred(sid, timeout=60):
    """[[date, value], ...] of a FRED series as the site's resolver serves it from the warehouse."""
    url = RESOLVER + "/series?id=" + urllib.parse.quote("fred:" + sid)
    last = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": CLIENT}), timeout=timeout) as resp:
                doc = json.loads(resp.read())
            rows = []
            for row in doc.get("obs") or []:
                try:
                    rows.append([str(row[0])[:10], float(row[1])])
                except (TypeError, ValueError, IndexError):
                    continue
            if len(rows) < MIN_ROWS.get(sid, 500):
                raise ValueError("%s: only %d observations served" % (sid, len(rows)))
            return rows
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (attempt + 1))
    raise last


def gather(s3, serve=fred, log=print):
    inputs, missing = {"fred": {}}, []
    for name, key in DOCS.items():
        try:
            inputs[name] = read_bucket(s3, key)
        except Exception as e:  # noqa: BLE001
            missing.append("%s (%s)" % (key, type(e).__name__))
    try:
        bank = read_bucket(s3, AUCTION_BANK)
        rows = bank.get("rows") if isinstance(bank, dict) else bank
        inputs["auctions"] = list(rows.values()) if isinstance(rows, dict) else list(rows or [])
    except Exception as e:  # noqa: BLE001
        missing.append("%s (%s)" % (AUCTION_BANK, type(e).__name__))
    inputs["auctions"] = merge_desk_auctions(inputs.get("auctions") or [], (inputs.get("auction_desk") or {}).get("auctions") or [])
    for sid in FRED:
        try:
            inputs["fred"][sid] = serve(sid)
        except Exception as e:  # noqa: BLE001
            missing.append("FRED %s (%s)" % (sid, type(e).__name__))
        time.sleep(0.15)
    log("gathered: %d FRED series, %d auctions, missing %s" % (len(inputs["fred"]), len(inputs.get("auctions") or []), missing))
    return inputs, missing


def _yes(x):
    return "Yes" if x is True or str(x).lower() in ("true", "yes", "y") else "No"


def merge_desk_auctions(bank_rows, desk_rows):
    """The bank is refreshed in batches; the auction desk carries the latest 200 auctions. Add the ones the bank lacks."""
    seen = {"%s|%s" % (str(r.get("auction_date"))[:10], r.get("cusip")) for r in bank_rows if isinstance(r, dict)}
    out = list(bank_rows)
    for r in desk_rows:
        if not isinstance(r, dict):
            continue
        key = "%s|%s" % (str(r.get("auction_date"))[:10], r.get("cusip"))
        if key in seen:
            continue
        hy, hm = r.get("high_yield"), r.get("high_minus_median_bp")
        med = None
        try:
            med = float(hy) - float(hm) / 100.0
        except (TypeError, ValueError):
            pass
        out.append({"auction_date": r.get("auction_date"), "cusip": r.get("cusip"), "security_type": r.get("type"),
                    "security_term": r.get("term"), "original_security_term": r.get("original_term") or r.get("term"),
                    "inflation_index_security": _yes(r.get("tips")), "floating_rate": _yes(r.get("floating_rate")),
                    "bid_to_cover_ratio": r.get("btc"), "primary_dealer_accepted": r.get("pd"), "direct_bidder_accepted": r.get("direct"),
                    "indirect_bidder_accepted": r.get("indirect"), "high_yield": hy, "median_yield": med, "_from": "auction-desk"})
        seen.add(key)
    return out


def gauge(inputs, gid):
    for g in (inputs.get("plumbing") or {}).get("gauges") or []:
        if g.get("id") == gid and g.get("dates") and g.get("values"):
            return g
    return None


def gauge_rows(g):
    return [(d, v) for d, v in zip(g["dates"], g["values"]) if v is not None]


def from_gauge(inputs, gid, mid, name, what, unit=None, places=None, abs_value=False):
    g = gauge(inputs, gid)
    if not g:
        return None
    rows = C.clean(gauge_rows(g))
    u = unit if unit is not None else ("%" if g.get("unit") == "%" else ("bp" if g.get("unit") == "bp" else ""))
    p = places if places is not None else (g.get("places") if isinstance(g.get("places"), int) else 2)
    direction = g.get("stress") or "higher"
    stress = None
    if abs_value or direction == "either":
        stress = [(d, abs(v)) for d, v in rows]
        direction = "higher"
    m = C.measure(mid, name, rows, u, direction, p, what=what, source="Plumbing gauges: " + str(g.get("publisher") or ""), stress_rows=stress)
    if m:
        m["href"] = "/plumbing.html"
        m["desk_level"] = (g.get("now") or {}).get("level")
    return m


def fred_measure(inputs, sid, mid, name, unit, direction, places, what, transform=None, source=None, since=None):
    rows = inputs["fred"].get(sid)
    if not rows:
        return None
    rows = C.clean(rows)
    if since:
        rows = [r for r in rows if r[0] >= since]
    if transform:
        rows = transform(rows)
    return C.measure(mid, name, rows, unit, direction, places, what=what, source=source or "FRED " + sid)


# ------------------------------------------------------------------ the four blocks

def auction_block(inputs):
    rows = C.auction_rows(inputs.get("auctions") or [])
    scored = C.auction_weakness(rows)
    ms = []
    idx = C.auction_index(scored)
    m = C.measure("auction_weakness", "Coupon auction demand (six weeks)", idx, "", "higher", 2,
                  what="Every 2- to 30-year note and bond auction scored against the 12 before it of the same maturity: lower bid-to-cover, "
                       "more left with dealers, fewer foreign and fund buyers, a bigger tail. Above 0 means weaker than usual.",
                  source="US Treasury auction results (FiscalData), every auction since 1996")
    ms.append(m)
    long_idx = C.auction_index([a for a in scored if a["tenor"] >= 10], window_days=63)
    ms.append(C.measure("auction_long", "Long bond auction demand (10 to 30 years, nine weeks)", long_idx, "", "higher", 2,
                        what="The same score for the 10-, 20- and 30-year auctions alone, where buyers have backed away first in past scares.",
                        source="US Treasury auction results (FiscalData)"))
    # The latest auctions in plain words
    recent = [a for a in scored if a["d"] >= (scored[-1]["d"] if scored else "")[:7]] if scored else []
    last = scored[-8:] if scored else []
    detail = []
    for a in reversed(last):
        word = "weak" if a["weak"] >= 1.0 else ("soft" if a["weak"] >= 0.4 else ("strong" if a["weak"] <= -0.6 else "normal"))
        detail.append({"date": a["d"], "tenor": "%d-year" % a["tenor"], "btc": round(a["btc"], 2),
                       "dealers": None if a["pd"] is None else round(a["pd"], 1), "indirect": None if a["ind"] is None else round(a["ind"], 1),
                       "tail_bp": None if a["spread"] is None else round(a["spread"], 1), "score": round(a["weak"], 2), "word": word})
    del recent
    alerts = []
    for it in ((inputs.get("auction_desk") or {}).get("alerts") or {}).get("items") or []:
        if str(it.get("severity")) in ("watch", "warn", "alert") and it.get("text"):
            alerts.append({"date": it.get("date"), "term": it.get("term"), "type": it.get("type"), "text": it.get("text")})
    note = ""
    if m and m.get("episodes"):
        weak = [C.SHORT[e] for e, p in m["episodes"].items() if p.get("rank") is not None and p["rank"] >= 80]
        firm = [C.SHORT[e] for e, p in m["episodes"].items() if p.get("rank") is not None and p["rank"] < 50]
        if weak or firm:
            note = "On its record, auction demand was weaker than usual (worst fifth) around %s%s." % (", ".join(weak) or "none of the listed crises",
                   ("; it held up in " + ", ".join(firm) + ", when money ran into Treasuries") if firm else "")
    b = C.block("auctions", "Treasury auctions", ms, "/alarm-board.html#auctions", note=note)
    if alerts:
        b["why"].insert(1, "The auction desk flagged %d auction%s in the last two weeks: %s" % (len(alerts), "" if len(alerts) == 1 else "s", alerts[0]["text"]))
    b["recent"] = detail
    b["alerts"] = alerts[:6]
    return b


def net_liquidity(inputs):
    walcl, tga, rrp = (C.clean(inputs["fred"].get(s)) for s in ("WALCL", "WTREGEN", "RRPONTSYD"))
    if not (walcl and tga and rrp):
        return []
    a = C.combine(walcl, tga, lambda x, y: x - y)
    return C.combine(a, rrp, lambda x, y: x - y * 1000.0)   # RRP in billions, the rest in millions


def liquidity_block(inputs):
    ms = []
    held = "TREAST" if inputs["fred"].get("TREAST") else "WSHOSHO"
    ms.append(fred_measure(inputs, held, "fed_treasuries", "Fed's Treasury holdings, 13-week change", "%chg", "lower", 2,
                           "Treasury securities the Fed holds outright. Falling holdings drain cash from the market (quantitative tightening); buying adds it.",
                           transform=lambda r: C.change(r, 91)))
    ms.append(fred_measure(inputs, "WALCL", "fed_balance", "Fed balance sheet, 13-week change", "%chg", "lower", 2,
                           "Everything the Fed holds. It jumps in a crisis when the Fed lends; it shrinks under tightening.",
                           transform=lambda r: C.change(r, 91)))
    nl = net_liquidity(inputs)
    if nl:
        ms.append(C.measure("net_liquidity", "Net liquidity, 13-week change", C.change(nl, 91), "%chg", "lower", 2,
                            what="The Fed's balance sheet less the Treasury's cash account and reverse repo: the cash actually left in markets.",
                            source="FRED WALCL, WTREGEN, RRPONTSYD"))
    ms.append(fred_measure(inputs, "WRESBAL", "reserves_drop", "Bank reserves below their 1-year high", "%", "higher", 1,
                           "How far banks' cash at the Fed sits below its high of the past year. Scarce reserves came before the 2019 repo spike.",
                           transform=lambda r: C.drawdown(r), since="2003-01-01"))
    ms.append(from_gauge(inputs, "hy_ytw", "hy_ytw_liq", "ICE BofA high yield yield to worst",
                         "What junk bonds pay at their worst call date (ICE BofA semi-annual yield to worst). It climbs when money leaves credit."))
    ms.append(from_gauge(inputs, "ig_ytw", "ig_ytw", "ICE BofA investment grade yield to worst",
                         "The same for investment grade corporate bonds."))
    tf = (inputs.get("fails") or {}).get("treasury") or {}
    if tf.get("gross"):
        ms.append(C.measure("tsy_fails", "Treasury fails to deliver and receive (dealers)", tf["gross"], "$bn", "higher", 1,
                            what="Treasuries primary dealers failed to deliver or receive in the week. Fails pile up when collateral is scarce.",
                            source="New York Fed primary dealer statistics (FR 2004C), weekly since 2013"))
    ms.append(from_gauge(inputs, "repo_spike", "repo_spike", "Overnight repo rate over the Fed's target",
                         "The overnight Treasury repo rate above the Fed's target. It shot up in September 2019 and March 2020."))
    ms.append(from_gauge(inputs, "dlod_peak", "dlod_peak", "Banks' daylight overdrafts at the Fed (peak)",
                         "The most banks borrowed from the Fed inside the day. It rises when banks run short of cash for payments."))
    lend = C.fed_lending(inputs["fred"].get("WLCFLL"), inputs["fred"].get("TERAUCT"))
    if lend:
        ms.append(C.lending_measure(lend))
        ms.append(C.measure("fed_lending", "Banks' borrowing from the Fed", lend, "$bn", "higher", 1,
                            what="Every loan on the Fed's books plus term auction credit while it ran, against its record since 2002.",
                            source="Federal Reserve H.4.1 (FRED WLCFLL, TERAUCT), weekly"))
    return C.block("liquidity", "Liquidity", ms, "/alarm-board.html#liquidity")


def ciss_rows(inputs, sid):
    s = ((inputs.get("ciss") or {}).get("series") or {}).get(sid) or {}
    return list(zip(s.get("d") or [], s.get("v") or []))


def stress_block(inputs):
    ms = []
    tot = (inputs.get("fails") or {}).get("totals") or {}
    if tot.get("ftd"):
        ms.append(C.measure("fails_deliver", "Fails to deliver, all securities (dealers)", tot["ftd"], "$bn", "higher", 1,
                            what="Securities primary dealers failed to deliver in the week, across Treasuries, agencies, mortgages and corporates.",
                            source="New York Fed primary dealer statistics (FR 2004C)"))
    if tot.get("ftr"):
        ms.append(C.measure("fails_receive", "Fails to receive, all securities (dealers)", tot["ftr"], "$bn", "higher", 1,
                            what="Securities primary dealers were owed and did not receive in the week.",
                            source="New York Fed primary dealer statistics (FR 2004C)"))
    sec = inputs.get("sec_ftd") or {}
    usd = ((sec.get("measured") or {}).get("usd") or {}).get("x")
    if usd and sec.get("dates"):
        ms.append(C.measure("sec_ftd", "Stock fails to deliver vs normal (SEC)", list(zip(sec["dates"], usd)), "x", "higher", 2,
                            what="Dollar value of shares and funds failing to deliver, as a multiple of normal for the time of year.",
                            source="SEC fails-to-deliver data, daily since 2004"))
    ms.append(from_gauge(inputs, "ccc_ytw", "ccc_ytw", "ICE BofA CCC yield to worst",
                         "What the riskiest junk bonds pay at their worst call date. It breaks out first when credit cracks."))
    ms.append(from_gauge(inputs, "hy_ytw", "hy_ytw", "ICE BofA high yield yield to worst",
                         "What junk bonds pay at their worst call date (ICE BofA semi-annual yield to worst)."))
    ms.append(fred_measure(inputs, "BAMLH0A0HYM2", "hy_oas", "ICE BofA high yield spread", "%", "higher", 2,
                           "Junk bond yields over Treasuries."))
    ms.append(fred_measure(inputs, "BAMLC0A0CM", "ig_oas", "ICE BofA investment grade spread", "%", "higher", 2,
                           "Investment grade corporate yields over Treasuries."))
    ms.append(from_gauge(inputs, "btp_bund", "btp_bund", "BTP-Bund spread (Italy over Germany, 10 years)",
                         "Italy's ten-year yield over Germany's. It blew out in 2011-12 and jumps whenever the euro area is under strain."))
    # CISS: one measure per country, the worst euro country and the US join the block, the rest are listed
    countries = []
    for cc in SOV:
        m = C.measure("sov_" + cc.lower(), "%s sovereign stress (ECB)" % COUNTRY[cc], ciss_rows(inputs, "SOV_" + cc), "", "higher", 3,
                      what="The ECB's sovereign systemic stress index for %s: bond yields, volatility and bid-ask spreads." % COUNTRY[cc],
                      source="ECB sovereign CISS, weekly since 2000")
        if m:
            m["country"] = cc
            countries.append(m)
    for cc in ("US", "GB", "CN"):
        m = C.measure("ciss_" + cc.lower(), "%s financial stress (ECB CISS)" % COUNTRY[cc], ciss_rows(inputs, "CISS_" + cc), "", "higher", 3,
                      what="The ECB's composite indicator of systemic stress for %s: money, bond, equity, currency and bank markets." % COUNTRY[cc],
                      source="ECB CISS")
        if m:
            m["country"] = cc
            countries.append(m)
    countries.sort(key=lambda m: -(m["rank"] if m["rank"] is not None else -1))
    sov = [m for m in countries if m["id"].startswith("sov_")]
    if sov:
        ms.append(sov[0])
    us = next((m for m in countries if m["id"] == "ciss_us"), None)
    if us:
        ms.append(us)
    b = C.block("stress", "Stress", ms, "/alarm-board.html#stress")
    b["countries"] = [{"id": m["id"], "country": COUNTRY.get(m["country"], m["country"]), "value": m["value"], "date": m["date"],
                       "rank": m["rank"], "band": m["band"], "level": m["level"], "worst": m["worst"]} for m in countries]
    b["_countries"] = countries
    return b


def watchlist_sign(doc):
    """Khalid, 2026-12-26: "implement those finding into all my different engines where needed to enehance them". His watchlists whose record
    held as warnings of an S&P 500 fall of 10% or more within 26 weeks (South Korea; Chile), joined into one score from 0 to 100
    (scripts/watch_barometers/edge.py). On from 80 up. With it, this board's own test gets better at every count of signs, on 1996-2026:
    a listed crisis began within six months of 27% of the weeks with a sign on (25% without it), 26% with two (24%), 29% with three (28%)."""
    f = (doc or {}).get("fall") or {}
    h = f.get("hist") or {}
    if f.get("now") is None or not h.get("v"):
        return None
    start = datetime.fromtimestamp(h["d0"] * 86400, timezone.utc).date().toordinal()
    end = datetime.now(timezone.utc).date().toordinal()
    state = [(datetime.fromordinal(min(start + 7 * i, end)).date().isoformat(), 2 if v >= 90 else 1 if v >= 80 else 0) for i, v in enumerate(h["v"]) if v is not None]
    if not state or C.ordinal(state[-1][0]) < end - 21:
        return None                                                # a score that stopped coming is no sign
    names = " and ".join(str(x[2]).split(",")[0] for x in f.get("lists") or [])
    q = ((f.get("fifths") or [{}])[-1].get("q") or [[None, 0]] * 5)[int(min(f["now"] // 20, 4))][0]
    lvl = state[-1][1]
    return {"id": "watchlists", "name": "Your watchlists' fall warning", "unit": "", "places": 0, "direction": "higher",
            "what": "Your %s watchlists, the two whose record held as warnings of a 10%% fall in the S&P 500. 80 or more of 100 is a sign." % names,
            "source": "Your watchlists, JustHodl", "date": state[-1][0], "value": f["now"], "rank": None, "band": C.BAND_NAMES[lvl], "level": lvl,
            "since": state[0][0], "worst": None, "episodes": {}, "like": None, "like_name": None, "href": "/barometers.html",
            "why": "Your %s lists read %d of 100%s." % (names, round(f["now"]), "" if q is None else "; from there a 10%% S&P 500 fall followed within 26 weeks %d%% of the time since 2011, against %d%% usually" % (
                round(100 * q), round(100 * (f.get("usual") or 0)))),
            "_ranks": None, "_state": state}


def black_swan_block(inputs, weeks):
    """Early signs, each with its own record: fear (VIX), credit widening fast, financial conditions, St. Louis stress,
    the curve turning back up after an inversion; plus the fleet's own crisis score, canaries, early warning and plumbing."""
    signs = []
    signs.append(fred_measure(inputs, "VIXCLS", "vix", "Fear gauge (VIX)", "", "higher", 1,
                              "Expected stock swings over the next month. Spikes come with every crash."))
    signs.append(fred_measure(inputs, "BAMLH0A0HYM2", "hy_widening", "Junk spread, 3-month widening", "pp", "higher", 2,
                              "How fast junk bond spreads have widened over three months. Fast widening came before 2007-08, 2015-16, 2020.",
                              transform=lambda r: C.change(r, 91, pct=False)))
    signs.append(fred_measure(inputs, "NFCI", "nfci", "Chicago Fed financial conditions", "", "higher", 2,
                              "105 measures of money, debt and stock markets. Above 0 is tighter than average."))
    signs.append(fred_measure(inputs, "STLFSI4", "stlfsi", "St. Louis Fed financial stress", "", "higher", 2,
                              "18 rates and spreads in one stress index. Above 0 is more stress than usual."))
    signs = [s for s in signs if s]
    curve = C.clean(inputs["fred"].get("T10Y3M"))
    if curve:
        state = C.reinversion(curve)
        now = state[-1][1]
        lvl = {0: 0, 1: 1, 2: 2}[now]
        band = C.BAND_NAMES[lvl]
        rows_on = [(d, s) for d, s in state]
        signs.append({"id": "curve_turn", "name": "Yield curve turning back up after an inversion", "unit": "%", "places": 2,
                      "direction": "higher", "what": "The 10-year less 3-month Treasury curve back above zero within a year of being inverted. "
                      "This last step came months before the 2001, 2008 and 2020 recessions.", "source": "FRED T10Y3M",
                      "date": curve[-1][0], "value": curve[-1][1], "rank": None, "band": band, "level": lvl, "since": curve[0][0],
                      "worst": None, "episodes": {}, "like": None, "like_name": None,
                      "why": ("10-year less 3-month curve %s: %s." % (C.fmt(curve[-1][1], "%", 2),
                              "back above zero within a year of an inversion, the step that came before past recessions" if now else "no turn after an inversion")),
                      "_ranks": None, "_state": rows_on})
    lists = watchlist_sign(inputs.get("lists"))
    if lists:
        signs.append(lists)
    # Fleet readings, today only
    fleet = []
    cs = inputs.get("crisis") or {}
    cs = dict(cs, **(cs.get("without_lists") or {}))            # his lists have a sign of their own above: not counted twice
    if cs.get("band"):
        lvl = C.level_of(cs["band"]) if cs["band"] in C.BAND_NAMES else 0
        fleet.append({"id": "crisis_score", "name": "Crisis score", "value": cs.get("score"), "band": C.BAND_NAMES[lvl], "level": lvl,
                      "date": cs.get("as_of"), "href": "/crisis-score.html",
                      "why": "Crisis score %s (%s): it crossed its alarm line ahead of past crises." % (round(cs.get("score") or 0), cs["band"])})
    cw = (inputs.get("canary") or {}).get("master") or {}
    if cw.get("band"):
        lvl = C.level_of(cw["band"]) if cw["band"] in C.BAND_NAMES else 0
        fleet.append({"id": "canaries", "name": "Canaries firing", "value": cw.get("early_warning_0_100"), "band": C.BAND_NAMES[lvl], "level": lvl,
                      "href": "/canary-warroom.html",
                      "why": "%s of %s canaries firing; early warning %s (%s)." % (cw.get("n_firing"), cw.get("n_canaries"), cw.get("early_warning_0_100"), cw["band"])})
    ew = inputs.get("early") or {}
    counts = ew.get("counts") or {}
    if counts:
        alert, warn = int(counts.get("alert") or 0), int(counts.get("warn") or 0)
        lvl = 3 if alert else (1 if warn >= 2 else 0)
        flags = [f for f in (ew.get("flags") or []) if isinstance(f, dict) and str(f.get("level") or f.get("severity") or "") in ("warn", "alert")]
        text = "; ".join(str(f.get("text") or f.get("title") or f.get("name") or "") for f in flags[:2] if (f.get("text") or f.get("title") or f.get("name")))
        fleet.append({"id": "early_warning", "name": "Early warning flags", "value": alert * 10 + warn, "band": C.BAND_NAMES[lvl], "level": lvl,
                      "href": "/early-warning.html",
                      "why": "Early warning: %d alert%s, %d warning%s%s." % (alert, "" if alert == 1 else "s", warn, "" if warn == 1 else "s", (" (" + text + ")") if text else "")})
    pg = inputs.get("plumbing") or {}
    gs = pg.get("gauges") or []
    if gs:
        hot = [g for g in gs if str((g.get("now") or {}).get("level")) in ("high", "extreme")]
        lvl = 3 if any((g.get("now") or {}).get("level") == "extreme" for g in gs) else (1 if len(hot) >= 2 else 0)
        fleet.append({"id": "plumbing", "name": "Plumbing gauges at high or extreme", "value": len(hot), "band": C.BAND_NAMES[lvl], "level": lvl,
                      "href": "/plumbing.html",
                      "why": "%d of %d plumbing gauges at high or extreme%s." % (len(hot), len(gs), (": " + ", ".join(str(g.get("short") or g.get("id")) for g in hot[:3])) if hot else "")})
    # Weekly history of the signs that have one
    for s in signs:
        if s.get("_ranks") is not None:
            s["_weekly"] = [None if r is None else C.level_of(C.band_of(r)) for r in C.weekly_ranks(s, weeks)]
        elif s.get("_state") is not None:
            s["_weekly"] = [C.value_on(s["_state"], w, 10) for w in weeks]
    counts_hist = C.sign_count_history(signs, weeks)
    on = [s for s in signs if (s["level"] or 0) >= 1] + [f for f in fleet if (f["level"] or 0) >= 1]
    n_on, n_all = len(on), len(signs) + len(fleet)
    worst = max([s["level"] or 0 for s in signs] + [f["level"] or 0 for f in fleet] + [0])
    lvl = 0
    if n_on >= 2:
        lvl = 1
    if n_on >= 3:
        lvl = 2
    if n_on >= 5:
        lvl = 3
    if n_on >= 7:
        lvl = 4
    if worst >= 4:
        lvl = max(lvl, 3)
    hist_on = counts_hist[-1] if counts_hist and counts_hist[-1] is not None else None
    before = C.before_crises(weeks, counts_hist)
    rate2 = C.follow_rate(weeks, counts_hist, 2)
    rate3 = C.follow_rate(weeks, counts_hist, 3)
    why = ["%d of %d early signs are on." % (n_on, n_all)] + [x["why"] for x in on[:4]]
    picks = [e for e in C.HEADLINE_EPISODES if e in before][:4]
    if picks:
        why.append("Signs on (of the %d with a record) in the four months before: %s." % (
            sum(1 for s in signs if s.get("_weekly") is not None), ", ".join("%s %d" % (C.SHORT[e], before[e]) for e in picks)))
    if rate3.get("weeks"):
        why.append("Honest record: in %d weeks with 3 or more signs on since 1996, a listed crisis began within six months %s%% of the time." % (rate3["weeks"], rate3["share"]))
    ms = sorted(signs, key=lambda m: (-(m["level"] or 0), -(m["rank"] if m.get("rank") is not None else -1)))
    return {"id": "black_swan", "title": "Black swan", "band": C.BAND_NAMES[lvl], "level": lvl, "score": None,
            "flagged": n_on, "parts": n_all, "why": why, "measures": ms, "fleet": fleet, "href": "/alarm-board.html#black_swan",
            "signs_on_now_with_record": hist_on, "before_crises": before, "follow_rate": {"two_or_more": rate2, "three_or_more": rate3},
            "_counts": counts_hist}


# ------------------------------------------------------------------ assemble

def block_history(b, weeks):
    """Weekly block score (mean of its two highest ranks) and band, plus each measure's weekly rank."""
    cols = {m["id"]: C.weekly_ranks(m, weeks) for m in b["measures"] if m.get("_ranks") is not None}
    scores, levels = [], []
    for i in range(len(weeks)):
        vals = sorted([c[i] for c in cols.values() if c[i] is not None], reverse=True)
        scores.append(round(sum(vals[:2]) / len(vals[:2]), 1) if vals else None)
        levels.append(max(C.level_of(C.band_of(v)) for v in vals) if vals else None)
    return scores, levels, {k: [None if v is None else round(v) for v in c] for k, c in cols.items()}


def episode_scores(weeks, scores):
    out = {}
    for eid, _n, start, end in C.EPISODES:
        s = C.ordinal(start)
        e = C.ordinal(end) + C.PAD_DAYS
        vals = [x for w, x in zip(weeks, scores) if x is not None and s - 6 <= C.ordinal(w) <= e]
        if vals:
            out[eid] = max(vals)
    return out


def build(inputs, now=None):
    now = now or datetime.now(timezone.utc)
    today = now.date().isoformat()
    weeks = C.weekly_dates("1996-01-05", today)
    blocks = [auction_block(inputs), liquidity_block(inputs), stress_block(inputs), black_swan_block(inputs, weeks)]
    history = {"weeks": weeks, "blocks": {}}
    for b in blocks:
        if b["id"] == "black_swan":
            history["blocks"][b["id"]] = {"signs_on": b.pop("_counts"),
                                          "measures": {m["id"]: m["_weekly"] for m in b["measures"] if m.get("_weekly") is not None}}
            continue
        scores, levels, cols = block_history(b, weeks)
        if b["id"] == "stress":
            for m in b.pop("_countries", []):
                if m["id"] not in cols and m.get("_ranks") is not None:
                    cols[m["id"]] = [None if v is None else round(v) for v in C.weekly_ranks(m, weeks)]
        b["episodes"] = episode_scores(weeks, scores)
        picks = [e for e in C.HEADLINE_EPISODES if e in b["episodes"]][:4]
        if picks and b.get("score") is not None:
            b["why"].append("Block score %s today (the two most stressed parts against their own record); it reached %s." % (
                round(b["score"]), ", ".join("%d in %s" % (round(b["episodes"][e]), C.SHORT[e]) for e in picks)))
        history["blocks"][b["id"]] = {"score": scores, "level": levels, "measures": cols}
    for b in blocks:
        b["measures"] = [C.public_measure(m) for m in b["measures"]]
    order = sorted(blocks, key=lambda b: -(b["level"] or 0))
    lit = [b for b in blocks if (b["level"] or 0) > 0]
    headline = ("%d of 4 alarm blocks flashing: %s." % (len(lit), ", ".join("%s %s" % (b["title"], b["band"]) for b in order if b in lit))
                if lit else "No alarm block is flashing.")
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "as_of": today,
           "headline": headline, "bands": [{"band": n, "rank_at": at} for n, at in C.BANDS],
           "episodes": [{"id": e[0], "name": e[1], "from": e[2], "to": e[3]} for e in C.EPISODES],
           "blocks": blocks,
           "method": "Each part is ranked against its own record, one day at a time (no hindsight). A block flashes at its most stressed part: "
                     "WATCH from the worst 15% of its history, ELEVATED 8%, STRESSED 3%, CRISIS 0.5%. Black swan flashes when two or more early signs are on together.",
           "investment_advice": False}
    hist = {"engine": ENGINE, "version": VERSION, "generated_at": doc["generated_at"], "episodes": doc["episodes"], **history}
    return doc, hist


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    s3 = boto3.client("s3")
    t0 = time.time()
    inputs, missing = gather(s3)
    doc, hist = build(inputs)
    doc["missing"] = missing
    doc["duration_s"] = round(time.time() - t0, 1)
    parts = sum(len(b["measures"]) for b in doc["blocks"])
    if parts < 12:
        raise RuntimeError("only %d parts built; missing %s" % (parts, missing))
    if not event.get("dry_run"):
        body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
        s3.put_object(Bucket=BUCKET, Key=OUT, Body=body, ContentType="application/json", CacheControl="max-age=300")
        hbody = json.dumps(hist, separators=(",", ":"), allow_nan=False).encode()
        s3.put_object(Bucket=BUCKET, Key=OUT_HISTORY, Body=hbody, ContentType="application/json", CacheControl="max-age=3600")
    return {"ok": True, "headline": doc["headline"], "parts": parts, "missing": missing, "dry_run": bool(event.get("dry_run")),
            "blocks": {b["id"]: b["band"] for b in doc["blocks"]}}
