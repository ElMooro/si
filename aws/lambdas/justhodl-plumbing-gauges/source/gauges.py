"""The plumbing gauges' document (pure: inputs in, document out).

Thirteen gauges the fleet did not watch: two from sources it did not hold (the New York Fed's reserve demand elasticity,
the Federal Reserve's daylight overdrafts, kept by justhodl-plumbing-sources) and the rest from series its warehouse already
kept but no engine read (eleven; the OFR hedge fund monitor: Form PF, Treasury futures positions, the dealers' survey; and the
Treasury's own par yields). Each is graded against itself (gauge_math) and carried with its whole record, so a reader
sees today beside every past strain. No score is made of them and nothing here is advice.
"""
from datetime import date
import bisect

import gauge_math as G

CONTRACT = "plumbing-gauges.v1"
GROUPS = (("reserves", "Reserves and payments"), ("treasury", "Treasury market"), ("funds", "Hedge funds' borrowing"), ("dealers", "Dealers' terms"))
NYFED = "Federal Reserve Bank of New York"
BOARD = "Board of Governors of the Federal Reserve System"
OFR = "Office of Financial Research"
OFR_HFM = "https://www.financialresearch.gov/hedge-fund-monitor/"
PAD = {"d": 20, "w": 4, "b": 2, "q": 1}
GAP = {"d": 5, "w": 2, "b": 1, "q": 0}
BASIS_PARTS = ("TU", "FV", "TY", "US", "UXY", "WN")
MIN_RECORD = 20


def ofr_rows(body):
    """[(date, value)] of an OFR series body ({timeseries: {aggregation: [[date, value], ...]}}), oldest first."""
    ts = body.get("timeseries") if isinstance(body, dict) else None
    rows = {}
    for part in (ts.values() if isinstance(ts, dict) else []):
        for r in part if isinstance(part, list) else []:
            if isinstance(r, (list, tuple)) and len(r) >= 2 and r[1] is not None:
                rows[str(r[0])[:10]] = float(r[1])
    return sorted(rows.items())


def _ratio(a, b, scale=1.0):
    b = dict(b)
    return [(d, scale * v / b[d]) for d, v in a if b.get(d)]


def _how_times(steps, width, unit_word, least_text):
    return ("Against its usual value of the year before%s: elevated from %s times, high from %s, extreme from %s; a five-year high clearly above normal is also high%s."
            % ("" if width <= 1 else " (the middle of its last %d %s)" % (width, unit_word), _n(steps[0]), _n(steps[1]), _n(steps[2]), least_text))


def _n(x):
    return ("%g" % x)


def _spec(inputs):
    """Every gauge: its series and how it is graded. Returns a list of dicts ready for _finish."""
    ofr = inputs.get("ofr") or {}
    out = []

    rde = inputs.get("rde")
    if rde:
        c = rde["cols"]
        out.append({"id": "rde", "group": "reserves", "name": "Reserve demand elasticity", "short": "Reserve scarcity", "unit": "", "places": 2, "freq": "w", "stress": -1,
                    "publisher": NYFED, "url": rde.get("page"), "attribution": rde.get("attribution"), "late_after": 50,
                    "what": "How far the federal funds rate moves when reserves change, as the New York Fed estimates it. Near zero, banks have reserves to spare; the further below zero, the scarcer reserves are.",
                    "how": "Elevated once two thirds of the New York Fed's estimates lie below zero, high once nineteen twentieths do, extreme once the middle estimate is below -1.",
                    "dates": rde["dates"], "values": c["p50"], "graded": G.grade_band(c["p50"], c["p84"], c["p97_5"]),
                    "bands": {k: c[k] for k in ("p2_5", "p16", "p84", "p97_5")}, "published": "about three estimates a month, released monthly"})

    dl = inputs.get("dlod")
    if dl:
        for gid, col, name, short, what in (
                ("dlod_peak", "peak", "Daylight overdrafts, peak", "Intraday overdrafts, peak",
                 "The most that banks together overdrew their Federal Reserve accounts during the day, averaged over a two-week period. It rises when banks run short of cash inside the day and lean on the Fed to make payments."),
                ("dlod_avg", "avg", "Daylight overdrafts, average", "Intraday overdrafts, average",
                 "Banks' overdrafts of their Federal Reserve accounts averaged over every minute of the day, over a two-week period.")):
            values = [v / 1000.0 for v in dl["cols"][col]]
            least = 2.0 if col == "peak" else 0.15
            out.append({"id": gid, "group": "reserves", "name": name, "short": short, "unit": "$bn", "places": 2, "freq": "b", "stress": 1, "publisher": BOARD, "url": dl.get("page"),
                        "attribution": dl.get("attribution"), "late_after": 150, "what": what,
                        "how": _how_times((1.25, 1.5, 2.0), 3, "periods", ", and only when it stands at least $%sbn above normal" % _n(least)),
                        "dates": dl["dates"], "values": values, "graded": G.grade_times(values, "b", width=3, steps=(1.25, 1.5, 2.0), least=least),
                        "published": "every two-week reserve period; the Board brings the file up to date once a quarter"})

    cmt = inputs.get("curve")
    if cmt:
        dates = sorted(cmt)
        values = [cmt[d] for d in dates]
        out.append({"id": "curve_fit", "group": "treasury", "name": "Treasury curve: distance from a smooth curve", "short": "Curve dislocation", "unit": "bp", "places": 1, "freq": "d", "stress": 1,
                    "publisher": "U.S. Treasury par yields (Federal Reserve H.15), this desk's arithmetic", "url": "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/TextView?type=daily_treasury_yield_curve",
                    "attribution": "Treasury constant-maturity yields as the warehouse keeps them; the fit is this desk's.", "late_after": 9,
                    "what": "How far the Treasury's eleven par yields sit from the smooth curve nearest to them. It widens when parts of the market stop being priced against each other (it reached 30 bp in September 2008), and also when the curve has a kink such as the 20-year yielding more than the 30-year.",
                    "how": _how_times((1.5, 2.0, 3.0), 5, "days", ", and only when it stands at least 1 bp above normal"),
                    "dates": dates, "values": values, "graded": G.grade_times(values, "d", width=5, steps=(1.5, 2.0, 3.0), least=1.0), "published": "every business day"})

    short = ofr_rows(ofr.get("TFF-LF_TREAS_SHORT_POS10YREQV") or {})
    parts = {p: dict(ofr_rows(ofr.get("TFF-LF_%s_SHORT_POS10YREQV" % p) or {})) for p in BASIS_PARTS}
    if short and all(parts[p] for p in BASIS_PARTS):
        have = dict(short)
        for d in sorted(set(parts["TY"])):
            if d > short[-1][0] and all(d in parts[p] for p in BASIS_PARTS):
                have[d] = sum(parts[p][d] for p in BASIS_PARTS)          # the contracts add up to the total; they are sometimes newer
        short = sorted(have.items())
    if short:
        dates, values = [d for d, _ in short], [v / 1e9 for _, v in short]
        out.append({"id": "basis_short", "group": "treasury", "name": "Leveraged funds' short Treasury futures", "short": "Basis-trade size", "unit": "$bn", "places": 0, "freq": "w", "stress": 1,
                    "publisher": OFR + " (from the CFTC's Traders in Financial Futures)", "url": OFR_HFM, "attribution": "OFR Hedge Fund Monitor.", "late_after": 28,
                    "what": "Leveraged funds' short positions in Treasury futures, in ten-year equivalents. Most of it is the cash-futures basis trade, financed in repo: its size is the amount that has to be unwound if financing is pulled.",
                    "how": _how_times((1.25, 1.5, 2.0), 1, "weeks", "") + " A large reading is a build-up, not a strain by itself.",
                    "dates": dates, "values": values, "graded": G.grade_times(values, "w", width=1, steps=(1.25, 1.5, 2.0), least=25.0), "published": "weekly, Tuesday positions"})
        moved = G.change(values, 4)
        keep = [i for i, v in enumerate(moved) if v is not None]
        out.append({"id": "basis_unwind", "group": "treasury", "name": "Short Treasury futures: four-week change", "short": "Basis-trade unwind", "unit": "%", "places": 1, "freq": "w", "stress": -1,
                    "publisher": OFR + " (from the CFTC's Traders in Financial Futures)", "url": OFR_HFM, "attribution": "OFR Hedge Fund Monitor; the change is this desk's.", "late_after": 28,
                    "what": "The change in those short positions over four weeks. A fast fall is the trade being unwound: it fell 17% in the four weeks to 31 March 2020.",
                    "how": "Fixed steps: elevated at a fall of 10% in four weeks, high at 15%, extreme at 25%.",
                    "dates": [dates[i] for i in keep], "values": [moved[i] for i in keep], "graded": G.grade_floor([moved[i] for i in keep], (-10.0, -15.0, -25.0), stress=-1),
                    "published": "weekly, Tuesday positions"})

    gav, nav, repo = ofr_rows(ofr.get("FPF-ALLQHF_GAV_SUM") or {}), ofr_rows(ofr.get("FPF-ALLQHF_NAV_SUM") or {}), ofr_rows(ofr.get("FPF-BORROW_REPO_SUM") or {})
    funds = (("hf_leverage", "Hedge funds' leverage", "Hedge-fund leverage", "x", 2, _ratio(gav, nav),
              "Gross assets over net assets of every qualifying hedge fund (those above $500 million), from their Form PF filings."),
             ("hf_repo", "Hedge funds' repo borrowing against their net assets", "Hedge-fund repo borrowing", "%", 0, _ratio(repo, nav, 100.0),
              "What qualifying hedge funds borrow in repo, as a share of their net assets. It was 27% in 2018 and 47% in March 2020."),
             ("hf_overnight", "Hedge funds' financing due within a day", "Financing due in a day", "%", 1, ofr_rows(ofr.get("FPF-ALLQHF_FINANCINGLIQUIDTYLE1_PERCENT") or {}),
              "The share of qualifying hedge funds' financing that lenders can call within one day."),
             ("rv_leverage", "Relative-value funds' leverage", "Relative-value leverage", "x", 1, ofr_rows(ofr.get("FPF-STRATEGY_RV_LEVERAGERATIO_GAVWMEAN") or {}),
              "Gross over net assets of relative-value funds, the ones that run the Treasury basis trade (average weighted by gross assets)."),
             ("repo_top10", "Ten largest funds' share of hedge-fund repo borrowing", "Repo borrowing in ten funds", "%", 1, ofr_rows(ofr.get("FPF-BORROW_REPO_GAVN10_PERCENT") or {}),
              "How much of all qualifying hedge funds' repo borrowing sits in the ten largest funds."))
    for gid, name, short_name, unit, places, rows, what in funds:
        if not rows:
            continue
        dates, values = [d for d, _ in rows], [v for _, v in rows]
        out.append({"id": gid, "group": "funds", "name": name, "short": short_name, "unit": unit, "places": places, "freq": "q", "stress": 1, "publisher": OFR + " (from SEC Form PF)", "url": OFR_HFM,
                    "attribution": "OFR Hedge Fund Monitor.", "late_after": 240, "what": what + " A high reading is a build-up that makes a squeeze worse, not a squeeze.",
                    "how": "Against its whole record since 2013: elevated in the top quarter of it, high in the top tenth or at a new high.",
                    "dates": dates, "values": values, "graded": G.grade_record(values), "published": "quarterly, about five months after the quarter ends"})

    for gid, key, name, short_name, what, floors, stress in (
            ("scoos_terms", "SCOOS-NET_HF_CREDITTERMS", "Dealers tightening terms on hedge funds", "Dealers tightening terms",
             "The share of dealers that tightened non-price terms (haircuts, covenants, triggers) for hedge funds over the quarter, less the share that eased, from the Federal Reserve's survey of senior credit officers.",
             (10.0, 25.0, 50.0), 1),
            ("scoos_leverage", "SCOOS-NET_HF_LEVERAGEUSE", "Hedge funds' use of leverage, as dealers see it", "Funds cutting leverage",
             "The share of dealers reporting that hedge funds used more of the leverage offered to them over the quarter, less the share reporting less. A deep negative is funds cutting leverage at once.",
             (-20.0, -40.0, -60.0), -1)):
        rows = ofr_rows(ofr.get(key) or {})
        if not rows:
            continue
        dates, values = [d for d, _ in rows], [v for _, v in rows]
        words = ("at +%g, high at +%g, extreme at +%g" % floors) if stress > 0 else ("at %g, high at %g, extreme at %g" % floors)
        out.append({"id": gid, "group": "dealers", "name": name, "short": short_name, "unit": "net %", "places": 0, "freq": "q", "stress": stress,
                    "publisher": OFR + " (from the Federal Reserve's Senior Credit Officer Opinion Survey)", "url": OFR_HFM, "attribution": "OFR Hedge Fund Monitor.", "late_after": 150,
                    "what": what, "how": "Fixed steps in net percent of dealers: elevated %s." % words,
                    "dates": dates, "values": values, "graded": G.grade_floor(values, floors, stress=stress), "published": "quarterly", "pad": 2})
    return out


def _finish(spec, today):
    g, dates, values, places = spec["graded"], spec["dates"], spec["values"], spec["places"]
    if len(dates) != len(values) or dates != sorted(set(dates)):
        raise ValueError("gauge %s: the series is not a record in date order" % spec["id"])
    last, stress = len(dates) - 1, spec["stress"]
    age = (date.fromisoformat(today) - date.fromisoformat(dates[last])).days
    doc = {k: spec[k] for k in ("id", "group", "name", "short", "unit", "places", "freq", "publisher", "url", "attribution", "what", "how", "published")}
    doc.update(stress="higher" if stress > 0 else "lower", first=dates[0], last=dates[last], n=len(dates), dates=dates, values=[round(v, places + 2) for v in values],
               grade=g["grade"])
    for key in ("level", "normal", "x", "rank"):
        column = g[key]
        if key == "level" and all(a == b for a, b in zip(column, values)):
            continue
        if any(v is not None for v in column):
            doc[key] = [None if v is None else (v if key == "rank" else round(v, places + 2 if key != "x" else 3)) for v in column]
    if spec.get("bands"):
        doc["bands"] = spec["bands"]
    doc["now"] = {"date": dates[last], "value": doc["values"][last], "previous": doc["values"][last - 1], "previous_date": dates[last - 1], "grade": g["grade"][last],
                  "level": G.LEVELS[g["grade"][last]], "smoothed": G.rounded(g["level"][last], places + 2), "normal": G.rounded(g["normal"][last], places + 2),
                  "x": G.rounded(g["x"][last], 3), "rank": g["rank"][last], "age_days": age, "late": age > spec["late_after"]}
    whole = sorted(stress * v for v in values)
    doc["now"]["record_rank"] = int(100.0 * bisect.bisect_left(whole, stress * values[last]) / len(whole))
    top = max(range(len(values)), key=lambda i: stress * values[i])
    doc["record"] = {"value": doc["values"][top], "date": dates[top]}
    runs = G.stretches(dates, doc["values"], g["grade"], stress=stress, gap=GAP[spec["freq"]])
    for run in runs:
        run["level"] = G.LEVELS[run["level"]]
    doc["alarms"] = runs
    doc["episodes"] = {}
    for key, _, start, end in G.EPISODES:
        if end < dates[0] or start > dates[last]:
            continue
        read = G.episode_reading(dates, doc["values"], g["grade"], start, end, spec.get("pad", PAD[spec["freq"]]), stress=stress)
        if read:
            read["level"] = G.LEVELS[read["level"]]
            doc["episodes"][key] = read
    return doc


def build(inputs, generated):
    """The document. inputs: {rde, dlod (the bank's two documents), ofr {mnemonic: body}, curve {date: bp}}."""
    today = generated[:10]
    gauges, left_out = [], []
    for spec in _spec(inputs):
        if len(spec["dates"]) < MIN_RECORD:                   # a handful of observations is not a record to grade against
            left_out.append(spec["id"])
            continue
        gauges.append(_finish(spec, today))
    if len(gauges) < 6:
        raise ValueError("only %d gauges could be built: the warehouse is not as expected" % len(gauges))
    counts = {name: sum(1 for g in gauges if g["now"]["level"] == name) for name in G.LEVELS}
    above = sorted((g for g in gauges if g["now"]["grade"]), key=lambda g: -g["now"]["grade"])
    worst = max(g["now"]["grade"] for g in gauges)
    return {
        "contract": CONTRACT, "generated_at": generated, "math": G.VERSION, "n": len(gauges),
        "groups": [{"id": gid, "name": name, "gauges": [g["id"] for g in gauges if g["group"] == gid]} for gid, name in GROUPS],
        "headline": {"counts": counts, "worst": G.LEVELS[worst], "above_normal": [{"id": g["id"], "name": g["short"], "level": g["now"]["level"]} for g in above],
                     "late": [g["id"] for g in gauges if g["now"]["late"]], "newest": max(g["last"] for g in gauges)},
        "levels": list(G.LEVELS), "left_out": left_out,
        "episodes": [{"id": k, "name": n, "from": a, "to": b} for k, n, a, b in G.EPISODES],
        "gauges": gauges,
        "notes": [
            "Each gauge is one published series read against itself; no score is made of them, and a level says how unusual today is, not what happens next.",
            "Build-up gauges (the size of the basis trade, hedge funds' leverage and repo borrowing) show how much would have to be unwound; strain gauges (reserve scarcity, overdrafts, curve dislocation, a fast unwind, dealers tightening) show it happening.",
            "Form PF figures arrive about five months after the quarter they describe; daylight overdrafts up to four months after the period; the dealers' survey is quarterly.",
            "The curve gauge reads the Treasury's eleven par yields, not every bond: it is a rough measure of dislocation, and a kink in the curve's shape moves it too.",
            "Not included because no free official source publishes them: the cross-currency basis, uncleared bilateral repo, and prices of every Treasury security.",
        ],
        "calls_eligible": False, "execution_eligible": False,
    }


def summary(doc):
    return {"n": doc["n"], "counts": doc["headline"]["counts"], "above_normal": doc["headline"]["above_normal"], "late": doc["headline"]["late"],
            "newest": doc["headline"]["newest"], "generated_at": doc["generated_at"]}
