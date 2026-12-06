"""The plumbing gauges' document (pure: inputs in, document out).

Twenty-three gauges the fleet did not watch: two from sources it did not hold (the New York Fed's reserve demand elasticity,
the Federal Reserve's daylight overdrafts, kept by justhodl-plumbing-sources) and the rest from series its warehouse already
kept (the OFR hedge fund monitor: Form PF, Treasury futures positions, the dealers' survey; the Treasury's own par yields;
the repo board's overnight rate; the Fed's exchange rates and bill rate; ICE BofA yields to worst; Italy's yield over
Germany's; the Eurosystem's foreign-currency lending). Each is graded against itself (gauge_math) and carried with its whole record, so a reader
sees today beside every past strain. No score is made of them and nothing here is advice.
"""
from datetime import date
import bisect

import gauge_math as G

CONTRACT = "plumbing-gauges.v2"
GROUPS = (("reserves", "Reserves and payments"), ("money", "Money-market rates"), ("treasury", "Treasury market"), ("markets", "Dollar, credit and Europe"),
          ("funds", "Hedge funds' borrowing"), ("dealers", "Dealers' terms"))
NYFED = "Federal Reserve Bank of New York"
BOARD = "Board of Governors of the Federal Reserve System"
OFR = "Office of Financial Research"
OFR_HFM = "https://www.financialresearch.gov/hedge-fund-monitor/"
PAD = {"d": 20, "w": 4, "b": 2, "q": 1}
GAP = {"d": 5, "w": 2, "b": 1, "q": 0}
CARRY = {"d": 2, "w": 3, "b": 6, "q": 9}                      # months a gauge's newest reading stands for in the combined view: the time its publisher takes
BASIS_PARTS = ("TU", "FV", "TY", "US", "UXY", "WN")
FX_LEGS = ("DEXUSEU", "DEXJPUS", "DEXUSUK", "DEXCAUS", "DEXSDUS", "DEXSZUS")
YIELDS = (("ig_ytw", "BAMLC0A0CMSYTW", "US investment-grade yield to worst", "IG yield to worst", 0.4, "US investment-grade corporate bonds"),
          ("hy_ytw", "BAMLH0A0HYM2SYTW", "US high-yield yield to worst", "High-yield yield to worst", 0.75, "US high-yield corporate bonds"),
          ("ccc_ytw", "BAMLH0A3HYCSYTW", "US CCC and lower yield to worst", "CCC yield to worst", 1.5, "the weakest US corporate bonds (rated CCC and lower)"),
          ("eurohy_ytw", "BAMLHE00EHYISYTW", "Euro high-yield yield to worst", "Euro high-yield yield", 0.75, "euro high-yield corporate bonds"),
          ("em_ytw", "BAMLEMCBPISYTW", "Emerging-market corporate yield to worst", "EM corporate yield", 0.5, "emerging-market corporate bonds"))
FRED_ICE = "https://fred.stlouisfed.org/categories/32413"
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
                    "dates": rde["dates"], "values": c["p50"], "mode": "band", "graded": G.grade_band(c["p50"], c["p84"], c["p97_5"]),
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
                        "dates": dl["dates"], "values": values, "mode": "times", "graded": G.grade_times(values, "b", width=3, steps=(1.25, 1.5, 2.0), least=least),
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
                    "dates": dates, "values": values, "mode": "times", "graded": G.grade_times(values, "d", width=5, steps=(1.5, 2.0, 3.0), least=1.0), "published": "every business day"})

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
                    "dates": dates, "values": values, "mode": "times", "graded": G.grade_times(values, "w", width=1, steps=(1.25, 1.5, 2.0), least=25.0), "published": "weekly, Tuesday positions"})
        moved = G.change(values, 4)
        keep = [i for i, v in enumerate(moved) if v is not None]
        out.append({"id": "basis_unwind", "group": "treasury", "name": "Short Treasury futures: four-week change", "short": "Basis-trade unwind", "unit": "%", "places": 1, "freq": "w", "stress": -1,
                    "publisher": OFR + " (from the CFTC's Traders in Financial Futures)", "url": OFR_HFM, "attribution": "OFR Hedge Fund Monitor; the change is this desk's.", "late_after": 28,
                    "what": "The change in those short positions over four weeks. A fast fall is the trade being unwound: it fell 17% in the four weeks to 31 March 2020.",
                    "how": "Fixed steps: elevated at a fall of 10% in four weeks, high at 15%, extreme at 25%.",
                    "dates": [dates[i] for i in keep], "values": [moved[i] for i in keep], "mode": "floor", "signed": True, "graded": G.grade_floor([moved[i] for i in keep], (-10.0, -15.0, -25.0), stress=-1),
                    "published": "weekly, Tuesday positions"})

    repo = [(str(d)[:10], float(v)) for d, v in inputs.get("repo_target") or [] if v is not None]
    if repo:
        dates, values = [d for d, _ in repo], [round(v, 1) for _, v in repo]
        out.append({"id": "repo_spike", "group": "money", "name": "US overnight repo rate over the Fed's target", "short": "US repo rate spike", "unit": "bp", "places": 1, "freq": "d", "stress": 1,
                    "publisher": "Federal Reserve Bank of New York (dealers' survey rate to February 2018, SOFR since), as the repo board keeps it", "url": "https://www.newyorkfed.org/markets/reference-rates/sofr",
                    "attribution": "The repo board's own record of the overnight Treasury repo rate less the middle of the Fed's target.", "late_after": 9,
                    "what": "What it costs to borrow cash overnight against Treasuries, over the middle of the Fed's target. A spike is cash refusing to lend even against the safest collateral: +312 bp on 17 September 2019.",
                    "how": "Fixed steps in basis points over the target: elevated at +15, high at +30, extreme at +100.",
                    "dates": dates, "values": values, "mode": "floor", "signed": True, "graded": G.grade_floor(values, (15.0, 30.0, 100.0)), "published": "every business day"})

    bill = inputs.get("bill4w") or []
    if bill:
        dates, values = [d for d, _ in bill], [v for _, v in bill]
        out.append({"id": "bill4w", "group": "money", "name": "Four-week Treasury bill against the Fed's target", "short": "4-week bill spike", "unit": "bp", "places": 1, "freq": "d", "stress": 0,
                    "publisher": BOARD + " (H.15: four-week bill, secondary market; the target for the federal funds rate)", "url": "https://www.federalreserve.gov/releases/h15/", "late_after": 9,
                    "attribution": "Federal Reserve H.15 rates as the warehouse keeps them (FRED DTB4WK, DFEDTAR, DFEDTARU, DFEDTARL).",
                    "what": "The four-week bill's secondary-market rate less the middle of the Fed's target. A spike above it is the market refusing a bill or drowning in new ones (+66 bp on 26 May 2023, days before the debt limit was lifted); a plunge below it is a run into bills: 2.9 points below on 20 August 2007, 1.9 points below in September 2008, 1.6 points below in the debt-limit scare of April 2023.",
                    "how": "Fixed steps in basis points, either way: elevated at +15 or -75, high at +30 or -125, extreme at +60 or -175.",
                    "dates": dates, "values": values, "mode": "either", "signed": True, "graded": G.grade_either(values, (15.0, 30.0, 60.0), (-75.0, -125.0, -175.0)), "published": "every business day"})

    fx = inputs.get("fx") or {}
    if all(fx.get(leg) for leg in FX_LEGS):
        rows = G.dollar_index(fx)
        dates, values = [d for d, _ in rows], [v for _, v in rows]
        out.append({"id": "dxy", "group": "markets", "name": "Dollar index (DXY), rebuilt from the Fed's exchange rates", "short": "Dollar index (DXY)", "unit": "", "places": 2, "freq": "d", "stress": 1,
                    "publisher": "Federal Reserve H.10 exchange rates, the index's own weights", "url": "https://www.federalreserve.gov/releases/h10/current/", "late_after": 24,
                    "attribution": "Six H.10 noon rates as the warehouse keeps them; the index arithmetic is this desk's (it follows the traded index within a tenth of a percent on average).",
                    "what": "The dollar against the euro, yen, pound, Canadian dollar, krona and franc. A dollar that jumps is the world short of dollars: it rose 22% from July to November 2008.",
                    "how": "Graded on its pace, not its level: elevated at a rise of 5% in thirteen weeks, high at 8%, extreme at 12%.",
                    "dates": dates, "values": values, "mode": "pace", "pace_over": "thirteen weeks", "graded": G.grade_pace(values, 65, (5.0, 8.0, 12.0)), "published": "every business day; the Fed releases the week's rates the following Monday"})

    ytw = inputs.get("ytw") or {}
    for gid, sid, name, short_name, least, what in YIELDS:
        rows = [(str(d)[:10], float(v)) for d, v in ytw.get(sid) or [] if v is not None]
        if not rows:
            continue
        dates, values = [d for d, _ in rows], [v for _, v in rows]
        out.append({"id": gid, "group": "markets", "name": name, "short": short_name, "unit": "%", "places": 2, "freq": "d", "stress": 1,
                    "publisher": "ICE BofA indices, from FRED (%s)" % sid, "url": FRED_ICE, "late_after": 9,
                    "attribution": "ICE BofA index data from FRED, as the warehouse has kept it since 1996.",
                    "what": "What %s yield if held to the worst date for the holder (semi-annual yield to worst). It carries both the level of rates and the price of credit, so it also rises when the Fed raises rates." % what,
                    "how": _how_times((1.25, 1.5, 2.0), 5, "days", ", and only when it stands at least %s points above normal" % _n(least)),
                    "dates": dates, "values": values, "mode": "times", "graded": G.grade_times(values, "d", width=5, steps=(1.25, 1.5, 2.0), least=least), "published": "every business day"})

    btp = inputs.get("btp") or []
    if btp:
        dates, values = [d for d, _ in btp], [v for _, v in btp]
        out.append({"id": "btp_bund", "group": "markets", "name": "BTP - Bund: Italy's ten-year yield over Germany's (German less Italian, sign turned)", "short": "BTP-Bund spread", "unit": "bp", "places": 0, "freq": "d", "stress": 1,
                    "publisher": "the repo board's banked daily history; since it ended, Italy's ten-year yield less the Bundesbank's Bund yield", "url": "https://www.bundesbank.de/en/statistics/money-and-capital-markets/interest-rates-and-yields",
                    "attribution": inputs.get("btp_note") or "Daily spread as the warehouse keeps it.", "late_after": 9,
                    "what": "How much more Italy pays than Germany to borrow for ten years. It is the euro area's fracture gauge: 727 bp in the currency crisis of October 1992, 556 bp in November 2011.",
                    "how": _how_times((1.25, 1.5, 2.0), 5, "days", ", and only when it stands at least 50 bp above normal"),
                    "dates": dates, "values": values, "mode": "times", "graded": G.grade_times(values, "d", width=5, steps=(1.25, 1.5, 2.0), least=50.0), "published": "every business day"})

    claims = [(str(d)[:10], float(v)) for d, v in inputs.get("fx_claims") or [] if v is not None]
    if claims:
        dates, values = [d for d, _ in claims], [v for _, v in claims]
        out.append({"id": "fx_claims", "group": "markets", "name": "Eurosystem claims on euro-area residents in foreign currency", "short": "Eurosystem FX claims", "unit": "EUR bn", "places": 1, "freq": "w", "stress": 1,
                    "publisher": "European Central Bank, the Eurosystem's weekly financial statement, as the CISS engine keeps it", "url": "https://www.ecb.europa.eu/press/pr/wfs/html/index.en.html", "late_after": 24,
                    "attribution": "ECB weekly financial statement (item 3 of the assets), from the dollar-shortage document.",
                    "what": "What the Eurosystem has lent to banks in the euro area in foreign currency, mostly dollars drawn on the Fed's swap line. It jumps when Europe's banks cannot find dollars in the market: 249 bn in December 2008, 154 bn in May 2020.",
                    "how": _how_times((1.25, 1.5, 2.0), 1, "weeks", ", and only when it stands at least 5 bn above normal"),
                    "dates": dates, "values": values, "mode": "times", "graded": G.grade_times(values, "w", width=1, steps=(1.25, 1.5, 2.0), least=5.0), "published": "weekly"})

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
                    "dates": dates, "values": values, "mode": "record", "graded": G.grade_record(values), "published": "quarterly, about five months after the quarter ends"})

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
                    "dates": dates, "values": values, "mode": "floor", "graded": G.grade_floor(values, floors, stress=stress), "published": "quarterly", "pad": 2})
    return out


def _finish(spec, today):
    g, dates, values, places = spec["graded"], spec["dates"], spec["values"], spec["places"]
    if len(dates) != len(values) or dates != sorted(set(dates)):
        raise ValueError("gauge %s: the series is not a record in date order" % spec["id"])
    last, stress = len(dates) - 1, spec["stress"]
    far = G.far(stress)
    age = (date.fromisoformat(today) - date.fromisoformat(dates[last])).days
    doc = {k: spec[k] for k in ("id", "group", "name", "short", "unit", "places", "freq", "publisher", "url", "attribution", "what", "how", "published")}
    doc.update(stress="higher" if stress > 0 else "lower" if stress < 0 else "either", first=dates[0], last=dates[last], n=len(dates), dates=dates, values=[round(v, places + 2) for v in values],
               grade=g["grade"])
    doc["mode"] = spec["mode"]
    for key in ("signed", "pace_over"):                       # a figure written with its sign; the window a pace is measured over
        if spec.get(key):
            doc[key] = spec[key]
    # the smoothed line and its normal are kept for every reading; "times normal" is their quotient, so it is not stored twice
    for key in ("level", "normal", "pace") + (("rank",) if spec["mode"] == "record" else ()):
        column = g.get(key)
        if not column or (key == "level" and all(a == b for a, b in zip(column, values))):
            continue
        if any(v is not None for v in column):
            doc[key] = [None if v is None else (v if key == "rank" else round(v, 2 if key == "pace" else places + 2)) for v in column]
    if spec.get("bands"):
        doc["bands"] = spec["bands"]
    doc["now"] = {"date": dates[last], "value": doc["values"][last], "previous": doc["values"][last - 1], "previous_date": dates[last - 1], "grade": g["grade"][last],
                  "level": G.LEVELS[g["grade"][last]], "smoothed": G.rounded(g["level"][last], places + 2), "normal": G.rounded(g["normal"][last], places + 2),
                  "x": G.rounded(g["x"][last], 3), "rank": g["rank"][last], "pace": G.rounded((g.get("pace") or [None])[-1], 2), "age_days": age, "late": age > spec["late_after"]}
    whole = sorted(far(v) for v in values)
    doc["now"]["record_rank"] = int(100.0 * bisect.bisect_left(whole, far(values[last])) / len(whole))
    top = max(range(len(values)), key=lambda i: far(values[i]))
    doc["record"] = {"value": doc["values"][top], "date": dates[top]}
    runs = G.stretches(dates, doc["values"], g["grade"], stress=stress, gap=GAP[spec["freq"]])
    for run in runs:
        run["level"] = G.LEVELS[run["level"]]
    doc["alarms"] = runs
    doc["_graded"] = [v if v is not None else 0.0 for v in (g.get("pace") or g["level"])]      # what the grade was read from; used for the combined view, not published
    doc["_stress"] = stress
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
    """The document. inputs: {rde, dlod (the bank's two documents), ofr {mnemonic: body}, curve {date: bp}, fx {H.10 id: rows},
    ytw {FRED id: rows}, btp [(date, bp)], btp_note, repo_target [(date, bp)], bill4w [(date, bp)], fx_claims [(date, EUR bn)]}."""
    today = generated[:10]
    gauges, left_out = [], []
    for spec in _spec(inputs):
        if len(spec["dates"]) < MIN_RECORD:                   # a handful of observations is not a record to grade against
            left_out.append(spec["id"])
            continue
        gauges.append(_finish(spec, today))
    if len(gauges) < 6:
        raise ValueError("only %d gauges could be built: the warehouse is not as expected" % len(gauges))
    months = G.month_range(min(g["first"] for g in gauges), max(g["last"] for g in gauges))
    combined = {"months": months, "grade": {}, "rank": {}}
    for g in gauges:
        grades, ranks = G.monthly(g["dates"], g.pop("_graded"), g["grade"], months, stress=g.pop("_stress"), carry=CARRY[g["freq"]])
        combined["grade"][g["id"]] = "".join("-" if v is None else str(v) for v in grades)
        combined["rank"][g["id"]] = ranks
    for name, level in (("have", None), ("elevated", 1), ("high", 2), ("extreme", 3)):
        combined[name] = [sum(1 for row in combined["grade"].values() if (row[i] != "-" if level is None else row[i] == str(level))) for i in range(len(months))]
    counts = {name: sum(1 for g in gauges if g["now"]["level"] == name) for name in G.LEVELS}
    above = sorted((g for g in gauges if g["now"]["grade"]), key=lambda g: -g["now"]["grade"])
    worst = max(g["now"]["grade"] for g in gauges)
    return {
        "contract": CONTRACT, "generated_at": generated, "math": G.VERSION, "n": len(gauges),
        "groups": [{"id": gid, "name": name, "gauges": [g["id"] for g in gauges if g["group"] == gid]} for gid, name in GROUPS],
        "headline": {"counts": counts, "worst": G.LEVELS[worst], "above_normal": [{"id": g["id"], "name": g["short"], "level": g["now"]["level"]} for g in above],
                     "late": [g["id"] for g in gauges if g["now"]["late"]], "newest": max(g["last"] for g in gauges)},
        "levels": list(G.LEVELS), "left_out": left_out, "combined": combined,
        "episodes": [{"id": k, "name": n, "from": a, "to": b} for k, n, a, b in G.EPISODES],
        "gauges": gauges,
        "notes": [
            "Each gauge is one published series read against itself; no score is made of them, and a level says how unusual today is, not what happens next.",
            "Build-up gauges (the size of the basis trade, hedge funds' leverage and repo borrowing) show how much would have to be unwound; strain gauges (reserve scarcity, overdrafts, curve dislocation, a fast unwind, dealers tightening) show it happening.",
            "Form PF figures arrive about five months after the quarter they describe; daylight overdrafts up to four months after the period; the dealers' survey is quarterly.",
            "The curve gauge reads the Treasury's eleven par yields, not every bond: it is a rough measure of dislocation, and a kink in the curve's shape moves it too.",
            "The dollar index is rebuilt from the Fed's H.10 rates, which arrive a week or two late; yields to worst carry the level of rates as well as credit; BTP-Bund joins a banked daily history to current official yields.",
            "The combined view counts, month by month, how many gauges stood above their normal at any time in the month (the top line counts today's readings); a slow gauge keeps its last reading until its next one.",
            "Not included because no free official source publishes them: the cross-currency basis, uncleared bilateral repo, and prices of every Treasury security.",
        ],
        "calls_eligible": False, "execution_eligible": False,
    }


def summary(doc):
    return {"n": doc["n"], "counts": doc["headline"]["counts"], "above_normal": doc["headline"]["above_normal"], "late": doc["headline"]["late"],
            "newest": doc["headline"]["newest"], "generated_at": doc["generated_at"]}
