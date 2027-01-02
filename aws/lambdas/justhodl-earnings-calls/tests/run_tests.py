"""Tests for ec_build (pure). Run: python3 aws/lambdas/justhodl-earnings-calls/tests/run_tests.py
Release sentences below are copied from the companies' own SEC earnings releases (2026)."""
import importlib.util
import pathlib
from datetime import datetime, timezone

HERE = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("ec_build", HERE.parent / "source" / "ec_build.py")
B = importlib.util.module_from_spec(spec)
spec.loader.exec_module(B)

FAILS = []


def check(name, cond, info=""):
    if not cond:
        FAILS.append("%s %s" % (name, info))


MU = ("<p>Investor Webcast</p><p>Micron will host a conference call on Wednesday, September 30, 2026 at 2&#58;30 p.m. "
      "Mountain time to discuss its fourth quarter financial results and provide forward-looking guidance for its first quarter. A live webcast of the call will be available "
      "online at investors.micron.com. A webcast replay will be available for one year after the call.</p>")
GIS = ("General Mills will issue pre-recorded remarks at 6:30 a.m. Eastern time) and will hold a live, webcasted "
       "question-and-answer session beginning at 8&#58;00 a.m. Eastern time. The pre-recorded remarks and the webcast "
       "will be made available at www.generalmills.com/investors.")
COST = ("A conference call to discuss these results is scheduled for 2&#58;00 p.m. (PT) today, December 10, 2026, and "
        "is available via a webcast on investor.costco.com (click on Events &amp; Presentations).")
JBL = ("Meeting and Replay Information&#58; Jabil will hold a conference call today at 8&#58;30 a.m. ET to discuss its "
       "earnings. To access the live audio webcast and view the accompanying slide presentation, visit the Investor "
       "Relations section of Jabil's website, located at https&#58;&#47;&#47;investors.jabil.com. An archived replay.")
PAYX = ("Webcast Details The Company will host an Earnings Conference Call on September 23, 2026 at 9:30 a.m. Eastern "
        "Time. The live webcast will be available for replay on our Investor Relations portal at "
        "https://investor.paychex.com.")
DIRECT = ("Conference Call Information. The company will host a conference call at 5:00 p.m. ET. "
          "The live webcast can be accessed at <a href=\"https://edge.media-server.com/mmc/p/abc123\">this link</a> "
          "or on the investor relations page at ir.example.com. Follow us on https://twitter.com/example.")
NOISE = ("This press release contains forward-looking statements about the conference call at 9:00 a.m. ET. "
         "Visit https://www.sec.gov for filings.")


def t_read():
    f = datetime(2026, 12, 16, 12, 33, tzinfo=timezone.utc)
    mu = B.read_release(MU, f)
    check("mu time", (mu["hh"], mu["mm"], mu["zone"]) == (14, 30, "MT"), mu)
    check("mu date", mu["date"] == "2026-09-30", mu)
    check("mu url", mu["url"] == "https://investors.micron.com", mu)
    g = B.read_release(GIS, f)
    check("gis live q&a, not the pre-recorded remarks", (g["hh"], g["mm"]) == (8, 0), g)
    check("gis url", g["url"] == "https://www.generalmills.com/investors", g)
    c = B.read_release(COST, f)
    check("cost PT + date", (c["hh"], c["zone"], c["date"]) == (14, "PT", "2026-12-10"), c)
    j = B.read_release(JBL, f)
    check("jbl today", j["today"] and j["date"] == "2026-12-16" and (j["hh"], j["mm"]) == (8, 30), j)
    check("jbl url", j["url"] == "https://investors.jabil.com", j)
    p = B.read_release(PAYX, f)
    check("paychex url (x.com is not a social host here)", p["url"] == "https://investor.paychex.com", p)
    d = B.read_release(DIRECT, f)
    check("direct webcast host wins", d["url"] == "https://edge.media-server.com/mmc/p/abc123", d)
    check("direct 5pm", (d["hh"], d["zone"]) == (17, "ET"), d)
    check("forward-looking text ignored", B.read_release(NOISE, f) is None, B.read_release(NOISE, f))


def t_time():
    check("dst summer", B.us_dst(B.date(2026, 7, 1)) and not B.us_dst(B.date(2026, 12, 17)))
    check("dst edges", B.us_dst(B.date(2026, 3, 8)) and not B.us_dst(B.date(2026, 3, 7))
          and not B.us_dst(B.date(2026, 11, 1)) and B.us_dst(B.date(2026, 10, 31)))
    st = B.to_utc(B.date(2026, 12, 17), 14, 30, "MT")
    check("mu dec 2:30 MT = 21:30 UTC", st.isoformat() == "2026-12-17T21:30:00+00:00", st)
    st = B.to_utc(B.date(2026, 9, 30), 14, 30, "MT")
    check("sept 2:30 MDT = 20:30 UTC", st.hour == 20, st)
    check("et date of an evening filing", str(B.et_date(datetime(2026, 12, 17, 1, 5, tzinfo=timezone.utc)))
          == "2026-12-16")


def t_plan():
    last_q = {"hh": 14, "mm": 30, "zone": "MT", "date": "2026-09-30", "url": "https://investors.micron.com",
              "quote": "q"}
    filed_sep = datetime(2026, 9, 30, 20, 2, tzinfo=timezone.utc)
    p = B.plan_call("2026-12-17", "amc", last_q, filed_sep, None)
    check("expected from last quarter", p["basis"] == "last_quarter" and p["start_utc"] == "2026-12-17T21:30:00Z", p)
    p = B.plan_call("2026-12-17", "bmo", last_q, filed_sep, None)
    check("last quarter time that clashes with the session is dropped", p["basis"] == "page_only"
          and p["start_utc"] is None and p["webcast_url"], p)
    today = {"hh": 8, "mm": 30, "zone": "ET", "date": "2026-12-16", "url": "https://investors.jabil.com", "quote": "q"}
    p = B.plan_call("2026-12-16", "bmo", today, datetime(2026, 12, 16, 12, 33, tzinfo=timezone.utc), None)
    check("this quarter's release", p["basis"] == "release" and p["start_utc"] == "2026-12-16T13:30:00Z", p)
    ann = {"hh": 10, "mm": 0, "zone": "ET", "date": "2026-12-18", "url": None, "quote": "a"}
    p = B.plan_call("2026-12-18", "bmo", last_q, filed_sep, ann)
    check("announcement beats last quarter", p["basis"] == "announced" and p["start_utc"] == "2026-12-18T15:00:00Z"
          and p["webcast_url"] == "https://investors.micron.com", p)
    len_q = {"hh": 11, "mm": 0, "zone": "ET", "date": "2026-09-17", "url": "https://investors.lennar.com", "quote": "q"}
    p = B.plan_call("2026-12-16", "amc", len_q, datetime(2026, 9, 16, 20, 30, tzinfo=timezone.utc), None)
    check("results after the close, call next morning: keeps the one-day gap",
          p["basis"] == "last_quarter" and p["start_utc"] == "2026-12-17T16:00:00Z", p)
    p = B.plan_call("2026-12-10", "amc", last_q, datetime(2022, 9, 1, 20, 0, tzinfo=timezone.utc), None)
    check("a release years old is not last quarter's", p["basis"] == "unknown" and p.get("stale")
          and not p["webcast_url"], p)
    p = B.plan_call("2026-12-18", "bmo", None, None, None)
    check("nothing", p["basis"] == "unknown" and p["start_utc"] is None, p)


def t_status_order():
    now = datetime(2026, 12, 17, 22, 0, tzinfo=timezone.utc)
    check("live", B.status_at("2026-12-17T21:30:00Z", now) == "live")
    check("upcoming", B.status_at("2026-12-17T22:30:00Z", now) == "upcoming")
    check("ended", B.status_at("2026-12-17T20:30:00Z", now) == "ended")
    check("unknown", B.status_at(None, now) == "unknown")
    rows = [{"t": "BIG", "sp500": False, "date": "2026-12-17", "start_utc": "2026-12-17T13:00:00Z", "mcap_b": 900},
            {"t": "MU", "sp500": True, "date": "2026-12-17", "start_utc": "2026-12-17T21:30:00Z", "mcap_b": 875},
            {"t": "ACN", "sp500": True, "date": "2026-12-17", "start_utc": "2026-12-17T13:30:00Z", "mcap_b": 150},
            {"t": "CCL", "sp500": True, "date": "2026-12-18", "start_utc": None, "mcap_b": 30}]
    check("S&P 500 first, soonest first", [r["t"] for r in B.order_rows(rows)] == ["ACN", "MU", "CCL", "BIG"],
          [r["t"] for r in B.order_rows(rows)])


def t_fool():
    xml = ("<url><loc>https://www.fool.com/earnings/call-transcripts/2026/12/18/micron-mu-q1-2027-earnings-call-"
           "transcript/</loc></url><url><loc>https://www.fool.com/earnings/call-transcripts/2026/09/30/micron-mu-q4-"
           "2026-earnings-call-transcript/</loc></url>")
    idx = B.fool_index(xml)
    check("fool index", len(idx.get("MU", [])) == 2, idx)
    check("transcript after call", B.transcript_for("MU", "2026-12-17", idx or {}) ==
          "https://www.fool.com/earnings/call-transcripts/2026/12/18/micron-mu-q1-2027-earnings-call-transcript/")
    check("no transcript yet", B.transcript_for("MU", "2026-12-25", idx) is None)


for fn in (t_read, t_time, t_plan, t_status_order, t_fool):
    fn()
if FAILS:
    print("\n".join(FAILS))
    raise SystemExit(1)
print("all ec_build tests pass")
