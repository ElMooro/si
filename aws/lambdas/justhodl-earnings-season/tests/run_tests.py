"""Tests for es_build (pure). Run: python3 aws/lambdas/justhodl-earnings-season/tests/run_tests.py"""
import importlib.util
import pathlib
import sys

HERE = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("es_build", HERE.parent / "source" / "es_build.py")
B = importlib.util.module_from_spec(spec)
spec.loader.exec_module(B)

sys.path.insert(0, str(HERE.parent / "source"))
import eb_build as EB  # noqa: E402

FAILS = []


def check(name, cond, info=""):
    if not cond:
        FAILS.append("%s %s" % (name, info))


def t_season():
    check("dec nov-quarter -> Q4", B.season_of("2026-12-17") == "2026Q4", B.season_of("2026-12-17"))
    check("jan bank -> Q4", B.season_of("2027-01-14") == "2026Q4")
    check("feb apple -> Q4", B.season_of("2027-02-04") == "2026Q4")
    check("late feb retailer -> Q4", B.season_of("2027-02-20") == "2026Q4")
    check("april bank -> Q1", B.season_of("2027-04-14") == "2027Q1")
    check("late oct -> Q3", B.season_of("2026-10-30") == "2026Q3")
    check("fast november-quarter reporter -> Q4", B.season_of("2026-12-09") == "2026Q4")
    check("10-K by March 2 -> Q4", B.season_of("2027-03-02") == "2026Q4")
    check("january-quarter retailer early march -> Q4", B.season_of("2027-03-06") == "2026Q4")
    check("october quarter in late november -> Q3", B.season_of("2026-11-25") == "2026Q3")
    check("end", str(B.season_end("2026Q4")) == "2026-12-31" and str(B.season_end("2026Q1")) == "2026-03-31")
    check("add", B.season_add("2026Q4", 1) == "2027Q1" and B.season_add("2026Q1", -1) == "2025Q4")
    check("label", B.season_label("2026Q3") == "Q3 2026")


def t_membership():
    now = {"AAA": {}, "NEW": {}, "BRK.B": {}}
    ch = [{"date": "2020-06-01", "addedTicker": "NEW", "removedTicker": "OLD"},
          {"date": "2010-01-04", "addedTicker": "BRK.B", "removedTicker": ""}]
    at = B.membership(now, ch)
    check("today", at("2026-01-01") == {"AAA", "NEW", "BRK-B"}, at("2026-01-01"))
    check("before swap", at("2020-05-31") == {"AAA", "OLD", "BRK-B"}, at("2020-05-31"))
    check("on swap day", at("2020-06-01") == {"AAA", "NEW", "BRK-B"})
    check("before add", at("2009-12-31") == {"AAA", "OLD"}, at("2009-12-31"))


def t_small():
    check("verdict beat", B.verdict(1.01, 1.0) == 1)
    check("verdict inline", B.verdict(1.004, 1.0) == 0)
    check("verdict miss", B.verdict(0.9, 1.0) == -1)
    check("surprise", abs(B.surprise(1.1, 1.0) - 10.0) < 1e-9)
    check("surprise neg est", abs(B.surprise(-0.05, -0.10) - 50.0) < 1e-9)
    check("cap", B.surprise(5, 0.01) == 100.0)
    reps = [{"date": "2025-01-30"}, {"date": "2025-04-30"}, {"date": "2025-07-30"}, {"date": "2025-10-30"}, {"date": "2026-01-29"}]
    check("year ago", B.year_ago(reps, 4)["date"] == "2025-01-30")
    check("no year ago", B.year_ago(reps, 2) is None)
    px = [["2026-01-28", 100], ["2026-01-29", 101], ["2026-01-30", 110]]
    sp = [["2026-01-28", 1000], ["2026-01-29", 1000], ["2026-01-30", 1010]]
    check("reaction", B.reaction(px, sp, "2026-01-29") == 9.0, B.reaction(px, sp, "2026-01-29"))
    check("reaction edge", B.reaction(px, sp, "2026-01-30") is None)


def t_build():
    # two current members, one former member that left in 2024; four seasons of reports
    now = {"BIG": {"name": "Big Co", "sector": "Technology", "mc": 3e12}, "SML": {"name": "Small Co", "sector": "Energy", "mc": 1e10}}
    ch = [{"date": "2024-03-18", "addedTicker": "SML", "removedTicker": "GONE"}]
    E = {
        "BIG": [{"date": "2025-10-30", "epsActual": 1.0, "epsEstimated": 0.9, "revenueActual": 100e9, "revenueEstimated": 98e9},
                {"date": "2026-01-29", "epsActual": 1.2, "epsEstimated": 1.1, "revenueActual": 110e9, "revenueEstimated": 111e9},
                {"date": "2026-10-29", "epsActual": 1.3, "epsEstimated": 1.2, "revenueActual": 120e9, "revenueEstimated": 115e9},
                {"date": "2027-01-28", "epsActual": None, "epsEstimated": 1.5, "revenueActual": None, "revenueEstimated": 130e9}],
        "SML": [{"date": "2025-10-28", "epsActual": 2.0, "epsEstimated": 2.0, "revenueActual": 10e9, "revenueEstimated": 10e9},
                {"date": "2026-10-28", "epsActual": 1.5, "epsEstimated": 2.0, "revenueActual": 9e9, "revenueEstimated": 10e9}],
        "GONE": [{"date": "2023-10-20", "epsActual": 1.0, "epsEstimated": 0.5, "revenueActual": 5e9, "revenueEstimated": 4e9},
                 {"date": "2024-10-20", "epsActual": 1.0, "epsEstimated": 0.5, "revenueActual": 5e9, "revenueEstimated": 4e9}],
    }
    P = {"BIG": [["2026-10-28", 100.0], ["2026-10-29", 100.0], ["2026-10-30", 106.0]],
         "SML": [["2026-10-27", 50.0], ["2026-10-28", 50.0], ["2026-10-29", 45.0]]}
    S = [["2026-10-27", 1000.0], ["2026-10-28", 1000.0], ["2026-10-29", 1000.0], ["2026-10-30", 1010.0]]
    doc = B.build(now, ch, E, P, S, "2026-12-16", upcoming_cal={"BIG": {"date": "2027-01-28", "eps_e": 1.5}})
    check("current", doc["current"] == "2026Q4" and doc["last_full"] == "2026Q3", (doc["current"], doc["last_full"]))
    q3 = doc["last"]
    check("q3 n", q3["n"] == 2, q3["n"])
    check("q3 beat", q3["eps_beat"] == 50.0 and q3["eps_miss"] == 50.0, (q3["eps_beat"], q3["eps_miss"]))
    check("q3 rev beat", q3["rev_beat"] == 50.0)
    # revenue surprise: (120+9)/(115+10) - 1 = 3.2%
    check("q3 rev surprise", q3["rev_surp"] == 3.2, q3["rev_surp"])
    # revenue growth: (120+9)/(100+10) - 1 = 17.27%
    check("q3 rev growth", q3["rev_growth"] == 17.27, q3["rev_growth"])
    check("q3 eps growing", q3["eps_growing"] == 50.0)
    check("q3 eps growth med", q3["eps_growth_med"] == 2.5, q3["eps_growth_med"])  # +30% and -25% -> median 2.5
    # reactions: BIG +6% vs +1% = +5; SML -10% vs 0 = -10
    check("react", q3["react_beat"] == 5.0 and q3["react_miss"] == -10.0, (q3["react_beat"], q3["react_miss"]))
    q4_2025 = next(s for s in doc["seasons"] if s["key"] == "2025Q4")
    check("former member counted while in the index", next(s for s in doc["seasons"] if s["key"] == "2023Q3")["n"] == 1)
    check("former member gone after leaving", next(s for s in doc["seasons"] if s["key"] == "2024Q3")["n"] == 0)
    check("q4 2025", q4_2025["n"] == 1 and q4_2025["eps_beat"] == 100.0)
    check("leaders first", [c["t"] for c in doc["companies"]] == ["BIG", "SML"])
    check("next", doc["companies"][0]["next"]["date"] == "2027-01-28")
    check("company last", doc["companies"][0]["last"]["eps_v"] == 1 and doc["companies"][0]["last"]["rev_yoy"] == 20.0)
    check("streak", doc["companies"][0]["last"]["streak"] == 3, doc["companies"][0]["last"]["streak"])
    check("year ago block", q3["year_ago"]["eps_beat"] == 50.0, q3["year_ago"])
    check("sectors", q3["sectors"]["Technology"]["eps_beat"] == 100.0 and q3["sectors"]["Energy"]["eps_beat"] == 0.0)
    check("rules", "season" in doc["rules"] and "reaction" in doc["rules"])
    check("first season", doc["seasons"][0]["key"] == "1996Q1")


def t_beats():
    now = {"BIG": {"name": "Big Co", "sector": "Technology", "mc": 3e12}, "MIS": {"name": "Miss Co", "sector": "Energy", "mc": 5e10},
           "TRN": {"name": "Turn Co", "sector": "Energy", "mc": 2e10}, "BRK": {"name": "Broke Co", "sector": "Utilities", "mc": 1e10}}
    ch = [{"date": "2024-03-18", "addedTicker": "MIS", "removedTicker": "GONE"}]

    def rows(spec, start=2025):
        out, y, m = [], 2025, 1
        dates = ["2025-01-29", "2025-04-29", "2025-07-29", "2025-10-29", "2026-01-29", "2026-04-29", "2026-07-29", "2026-10-29"]
        for ds, (e, r) in zip(dates[-len(spec):], spec):
            out.append({"date": ds, "epsActual": 1.0 + e * 0.1, "epsEstimated": 1.0,
                        "revenueActual": None if r is None else 100.0 + r, "revenueEstimated": None if r is None else 100.0})
        return out
    E = {"BIG": rows([(1, 1), (1, 1), (1, 1), (1, 1), (1, -1), (1, 1)]),
         "MIS": rows([(1, 1), (-1, -1), (-1, -1), (-1, 1)]),
         "TRN": rows([(-1, 0), (-1, 0), (-1, 0), (1, 1)]),
         "BRK": rows([(1, 1), (1, 1), (1, 1), (1, 1), (1, 1), (0, None)]),
         "GONE": [{"date": "2023-10-20", "epsActual": 1.0, "epsEstimated": 0.5, "revenueActual": 5e9, "revenueEstimated": 4e9}]}
    E["BIG"].append({"date": "2027-01-28", "epsActual": None, "epsEstimated": 1.5})
    doc = EB.build(now, ch, E, "2026-12-16", min_n=1)
    c = {r["t"]: r for r in doc["companies"]}
    check("beats leaders first", [r["t"] for r in doc["companies"]] == ["BIG", "MIS", "TRN", "BRK"])
    check("beat run", c["BIG"]["eb"] == 6 and c["BIG"]["em"] == 0, (c["BIG"]["eb"], c["BIG"]["em"]))
    check("both run broken by revenue miss", c["BIG"]["bb"] == 1 and c["BIG"]["rb"] == 1, (c["BIG"]["bb"], c["BIG"]["rb"]))
    check("miss run", c["MIS"]["em"] == 3 and c["MIS"]["eb"] == 0 and c["MIS"]["rm"] == 0, c["MIS"])
    check("longest", c["MIS"]["lm"] == 3 and c["BIG"]["lb"] == 6)
    check("turned", c["TRN"].get("turned") == 3 and c["TRN"]["eb"] == 1, c["TRN"])
    check("broke on in-line", c["BRK"].get("broke") == 5 and c["BRK"]["eb"] == 0, c["BRK"])
    check("in-line revenue ends run", c["TRN"]["rb"] == 1 and c["TRN"]["rm"] == 0)
    check("boards", doc["boards"]["beating"] == ["BIG"] and doc["boards"]["missing"] == ["MIS"]
          and doc["boards"]["turned"] == ["TRN"] and doc["boards"]["broke"] == ["BRK"], doc["boards"])
    check("future row ignored", c["BIG"]["last"]["date"] == "2026-10-29")
    check("cols", len(doc["cols"]) == 40 and doc["cols"][-1] == "2026Q4" and doc["cols"][-2] == "2026Q3")
    check("heat cell", c["MIS"]["q"][-2] == [-1, -10.0, 1, 1.0], c["MIS"]["q"][-2])
    check("b4", c["BIG"]["b4"] == 4 and c["BIG"]["b4_prev"] is None and c["MIS"]["b4"] == 1)
    check("recent flags", doc["flags"]["n"] == 4 and doc["flags"]["beat"] == 2 and doc["flags"]["miss"] == 1 and doc["flags"]["inline"] == 1, doc["flags"])
    q3 = next(s for s in doc["seasons"] if s["k"] == "2026Q3")
    check("season shares", q3["n"] == 4 and q3["beat"] == 50.0 and q3["miss"] == 25.0 and q3["run4"] == 25.0 and q3["miss2"] == 25.0, q3)
    check("season yoy", q3["beat_yoy"] == -50.0 and q3["run4_yoy"] == 25.0, (q3["beat_yoy"], q3["run4_yoy"]))
    check("sector shares", q3["sectors"]["Energy"] == [2, 50.0, 50.0], q3["sectors"])
    check("former member while in index", next(s for s in doc["seasons"] if s["k"] == "2023Q3")["n"] == 1)
    check("summary", doc["summary"]["longest"] == {"t": "BIG", "n": 6} and doc["summary"]["beating"] == 1)
    check("first season", doc["seasons"][0]["k"] == "1996Q1")


for fn in (t_season, t_membership, t_small, t_build, t_beats):
    try:
        fn()
    except Exception as exc:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        FAILS.append("%s raised %r" % (fn.__name__, exc))
print("FAIL\n" + "\n".join(FAILS) if FAILS else "all es_build tests pass")
sys.exit(1 if FAILS else 0)
