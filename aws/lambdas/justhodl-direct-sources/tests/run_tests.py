"""Local tests of justhodl-direct-sources: made-up files in each publisher's own layout, a bank and a FRED in memory."""
import gzip
import io
import json
import os
import sys
import urllib.error
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
for p in (os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")):
    sys.path.insert(0, p)
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
try:
    import boto3  # noqa: F401
except ImportError:                                      # the rules are tested without AWS
    import types
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: None)
import ds_core as C
import ds_read as R

N = 0


def test(f):
    global N
    f()
    N += 1


def zipped(files):
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        for k, v in files.items():
            z.writestr(k, v)
    return b.getvalue()


FRB = """<kf:Series CURRENCY="NA" SERIES_NAME="RIFLGFCY10_N.B" UNIT="Percent" UNIT_MULT="1"><frb:Obs OBS_STATUS="A" OBS_VALUE="4.01" TIME_PERIOD="2026-12-21" /><frb:Obs OBS_STATUS="ND" OBS_VALUE="-9999" TIME_PERIOD="2026-12-22" /><frb:Obs OBS_STATUS="A" OBS_VALUE="4.05" TIME_PERIOD="2026-12-23" /></kf:Series>
<kf:Series SERIES_NAME="M2.M" UNIT="Currency"><frb:Obs OBS_STATUS="A" OBS_VALUE="22000.5" TIME_PERIOD="2026-10-31" /><frb:Obs OBS_STATUS="A" OBS_VALUE="22100.5" TIME_PERIOD="2026-11-30" /></kf:Series>"""


@test
def the_boards_packages():
    raw = zipped({"H15_data.xml": FRB, "H15_struct.xml": "<x/>"})
    d = dict(R.frb(raw))
    assert d["RIFLGFCY10_N.B"] == [["2026-12-21", 4.01], ["2026-12-23", 4.05]]            # a day without a figure stays out
    assert d["M2.M"] == [["2026-10-01", 22000.5], ["2026-11-01", 22100.5]]                # month ends become FRED's first day
    assert list(dict(R.frb(raw, {"M2.M"}))) == ["M2.M"]


@test
def bea_bls_census():
    b = dict(R.bea(["%SeriesCode,Period,Value", 'A191RC,2026Q2,"30,500,100"', 'A191RC,2026Q3,"30,900,200"', "DPCERG,2026M10,121.5"], {"A191RC"}))
    assert b == {"A191RC": [["2026-04-01", 30500100.0], ["2026-07-01", 30900200.0]]}
    l = ["series_id\tyear\tperiod\tvalue\tfootnote_codes\n", "LNS14000000      \t2026\tM10\t         4.4\t\n", "LNS14000000      \t2026\tM11\t         4.5\t\n", "LNS14000000      \t2026\tM13\t         4.3\t\n", "LNS1\t2026\tM01\t-\t\n"]
    assert dict(R.bls(l)) == {"LNS14000000": [["2026-10-01", 4.4], ["2026-11-01", 4.5]]}  # the yearly average is left out
    c = zipped({"a.csv": 'CATEGORIES\ncat_idx,cat_code,cat_desc,cat_indent\n1,44X72,Retail,0\n\nDATA TYPES\ndt_idx,dt_code,dt_desc,dt_unit\n1,SM,Sales,MLN$\n\nERROR TYPES\net_idx,et_code\n1,E\n\nGEO LEVELS\ngeo_idx,geo_code,geo_desc\n1,US,U.S.\n\nTIME PERIODS\nper_idx,per_name\n1,Oct2026\n2,Nov2026\n\nNOTES\nx\n\nDATA\nper_idx,cat_idx,dt_idx,et_idx,geo_idx,is_adj,val\n1,1,1,0,1,1,700100\n2,1,1,0,1,1,701200\n2,1,0,1,1,1,0.5\n'})
    assert dict(R.census(c)) == {"44X72.SM.US.SA": [["2026-10-01", 700100.0], ["2026-11-01", 701200.0]]}


@test
def plain_tables():
    assert dict(R.table_csv(b"Friday_of_Week,NFCI,ANFCI\n12/11/2026,-0.51,-0.4\n12/18/2026,-0.52,\n")) == {"NFCI": [["2026-12-11", -0.51], ["2026-12-18", -0.52]], "ANFCI": [["2026-12-11", -0.4]]}
    assert dict(R.table_csv(b"Month,YYYY,ICS_ALL\nNovember,2026,51.0\nDecember,2026,52.9\n", dates=("Month", "YYYY")))["ICS_ALL"][-1] == ["2026-12-01", 52.9]
    s = dict(R.sdmx_csv(b"KEY,FREQ,TIME_PERIOD,OBS_VALUE\nILM.W.U2,W,2026-W51,6100000\nFM.M,M,2026-11,2.1\n"))
    assert s == {"ILM.W.U2": [["2026-12-18", 6100000.0]], "FM.M": [["2026-11-01", 2.1]]}


@test
def units_and_history():
    assert C.scaled([["2026-01-01", 30900200.0]], -3) == [["2026-01-01", 30900.2]]
    assert C.scaled([["2026-01-01", 226.0]], 3) == [["2026-01-01", 226000.0]] and C.scaled([["a", 1.1]], 0) == [["a", 1.1]]
    assert C.join([["2025", 1.0], ["2026", 2.0]], [["2026", 3.0]]) == [["2025", 1.0], ["2026", 3.0]]


@test
def what_fred_works_out():
    ten, two = [["d1", 4.05], ["d2", 4.1]], [["d1", 3.52], ["d3", 3.5]]
    assert C.minus([ten, two]) == [["d1", 0.53]]
    assert C.average4([[["1", 220000.0], ["2", 221000.0], ["3", 230000.0], ["4", 224000.0]]]) == [["4", 223750.0]]
    f = C.forward5([[["d", 4.18]], [["d", 1.95]], [["d", 3.75]], [["d", 1.45]]])
    assert len(f) == 1 and abs(f[0][1] - 2.16) < 0.015
    u = [["%d-%02d-01" % (2025 + i // 12, i % 12 + 1), 4.0 if i < 14 else 4.6] for i in range(17)]
    s = C.sahm([u])
    assert s[-1][1] == 0.6 and s[0][1] == 0.2
    q = C.ratio_q([[["2026-07-01", 30000.0], ["2026-10-01", 31000.0]], [["2026-07-01", 20000.0], ["2026-08-01", 20000.0], ["2026-09-01", 20000.0], ["2026-10-01", 1.0]]])
    assert q == [["2026-07-01", 1.5]]                                                       # a quarter with a month missing waits
    assert C.month_mean([[["2026-10-01", 1.0], ["2026-10-02", 2.0], ["2026-11-02", 9.0]]]) == [["2026-10-01", 1.5]]


@test
def the_comparison():
    f = [["2026-%02d-01" % m, 100.0 + m / 10] for m in range(1, 12)]
    assert C.compare(f, f)["ok"] and C.compare(f, f + [["2026-12-01", 9.0]])["ok"]
    one = [list(x) for x in f]
    one[-1][1] += 0.3
    assert C.compare(f, one) == {"ok": True, "behind": 0, "n": 11, "off": 1, "off_days": ["2026-11-01"], "fred_last": "2026-11-01", "direct_last": "2026-11-01"}   # a revision on its way
    two = [list(x) for x in one]
    two[-2][1] += 0.3
    assert not C.compare(f, two)["ok"] and not C.compare(f, [[d, v * 1.02] for d, v in f])["ok"] and not C.compare(f, [])["ok"]
    assert C.late_rows(f, "2026-10-01") == [f[-1]] and C.late_rows(f, "2026-11-01") == [] and C.late_rows(f * 9, None) == []


# ------------------------------------------------------------------ one whole day, twice
class NoKey(Exception):
    pass


class Bank:
    class exceptions:
        NoSuchKey = NoKey

    def __init__(self):
        self.d = {}

    def get_object(self, Bucket, Key):
        if Key not in self.d:
            raise NoKey(Key)
        return {"Body": io.BytesIO(self.d[Key])}

    def put_object(self, Bucket, Key, Body, **k):
        self.d[Key] = Body

    def doc(self, k):
        b = self.d[k]
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


class Reply(io.BytesIO):
    def __init__(self, b, headers=None):
        super().__init__(b)
        self.headers = headers or {}


@test
def two_days():
    import lambda_function as L
    MAP = {"files": {"csv:a": {"kind": "table_csv", "url": "https://agency.example/a.csv"}, "bls:b": {"kind": "bls", "url": "https://labor.example/b"}, "csv:gone": {"kind": "table_csv", "url": "https://gone.example/x.csv"}},
           "series": {"DGS10": {"f": "csv:a", "s": "TEN", "p": "Agency"}, "DGS2": {"f": "csv:a", "s": "TWO", "p": "Agency"}, "UNRATE": {"f": "bls:b", "s": "LNS14000000", "p": "Labor"}, "LOST": {"f": "csv:gone", "s": "X", "p": "Gone"}},
           "calc": {"T10Y2Y": {"fn": "minus", "of": ["DGS10", "DGS2"], "p": "Agency"}}, "none": [{"owner": "S&P", "why": "licence", "ids": ["SP500"]}]}
    days = ["2026-12-%02d" % d for d in (14, 15, 16, 17, 18, 21, 22, 23)]
    a = "date,TEN,TWO\n" + "".join("%s,4.%02d,3.50\n" % (d, i) for i, d in enumerate(days))
    b = "".join("LNS14000000 \t2026\tM%02d\t%.1f\t\n" % (m, 4 + m / 10) for m in range(1, 12))
    fred = {"DGS10": [[d, 4 + i / 100] for i, d in enumerate(days[:-1])], "DGS2": [[d, 3.5] for d in days], "T10Y2Y": [[d, round(.5 + i / 100, 2)] for i, d in enumerate(days)], "UNRATE": [["2026-%02d-01" % m, 5 + m / 10] for m in range(1, 12)]}
    asked = []

    def ask(url, data=None, headers=None, timeout=0):
        asked.append(url)
        if "gone" in url:
            raise urllib.error.HTTPError(url, 404, "no", {}, None)
        if "stlouisfed" in url:
            sid = url.split("series_id=")[1].split("&")[0]
            return Reply(json.dumps({"observations": [{"date": d, "value": str(v)} for d, v in reversed(fred[sid])]}).encode())
        return Reply((a if "a.csv" in url else b).encode(), {"Last-Modified": "Wed"} if "a.csv" in url else {})
    L.s3, L.ask, L.GAP_S = Bank(), ask, 0
    L.managed_secret = lambda *a, **k: "k"
    real = json.load
    L.json.load = lambda f: MAP if str(getattr(f, "name", "")).endswith("ds_map.json") else real(f)
    path = os.path.join(HERE, "..", "source", "ds_map.json")
    made = not os.path.exists(path)
    if made:
        open(path, "w").write("{}")
    try:
        r = L.lambda_handler({})
        assert r["changed"] == 4 and r["compared"] == 4 and r["failed_files"] == ["csv:gone"] and r["same"] == 3, r
        s = L.s3.doc("data/warm/direct/s/T10Y2Y.json.gz")
        assert s["ok"] and s["obs"][-1] == ["2026-12-23", 0.57] and s["native"] == "worked out from DGS10, DGS2" and s["freq"] == "D"
        assert L.s3.doc("data/warm/direct/s/UNRATE.json.gz")["ok"] is False                   # 1 point off: kept, never stands in
        assert L.s3.doc("data/direct-late.json")["series"] == {"DGS10": {"after": "2026-12-22", "rows": [["2026-12-23", 4.07]], "source": "Agency"}}
        d = L.s3.doc("data/direct-sources.json")
        assert d["counts"]["same_as_fred"] == 3 and d["counts"]["ahead_of_fred"] == 1 and d["no_free_direct_source"][0]["ids"] == ["SP500"]
        fred["DGS10"].append(["2026-12-23", 4.07])
        del asked[:]
        r = L.lambda_handler({})
        assert r["changed"] == 0 and r["read"] == 0 and r["same"] == 3, r                      # nothing new: nothing is read or written again
        assert sorted(u.split("series_id=")[1].split("&")[0] for u in asked if "stlouis" in u) == ["DGS10", "UNRATE"]   # only the late one and the one that differs
        assert L.s3.doc("data/direct-late.json")["series"] == {}
    finally:
        L.json.load = real
        if made:
            os.remove(path)


@test
def bls_from_its_service_and_the_mirror():
    import lambda_function as L
    old = "LNS14000000 \t1990\tM01\t5.4\t\nLNS14000000 \t2026\tM10\t4.9\t\n"
    b = Bank()
    b.files = {"data/warm/bls-full/src/ln/x": old}
    b.download_file = lambda bucket, key, tmp: open(tmp, "w").write(b.files[key])
    asked = []

    def ask(url, data=None, headers=None, timeout=0):
        asked.append(json.loads(data))
        return Reply(json.dumps({"status": "REQUEST_SUCCEEDED", "Results": {"series": [{"seriesID": "LNS14000000", "data": [{"year": "2026", "period": "M11", "value": "4.5"}, {"year": "2026", "period": "M10", "value": "4.4"}, {"year": "2025", "period": "M10", "value": "-"}, {"year": "2025", "period": "M13", "value": "4.2"}]}]}}).encode())
    L.s3, L.ask, L.managed_secret, L.time.sleep = b, ask, lambda *a, **k: "secretkey", lambda s: None
    m = {"files": {"bls:x": {"kind": "bls", "bank": 1, "url": "data/warm/bls-full/src/ln/x"}}, "series": {"UNRATE": {"f": "bls:x", "s": "LNS14000000", "p": "BLS"}}}
    st = {}
    assert L.read_bls(m, st, lambda s: None) == {"UNRATE": [["1990-01-01", 5.4], ["2026-10-01", 4.4], ["2026-11-01", 4.5]]}      # the service's newer figure wins, the past comes from the mirror
    assert asked[0]["registrationkey"] == "secretkey" and int(asked[0]["endyear"]) - int(asked[0]["startyear"]) == 19
    assert L.read_bls(m, st, lambda s: None) == {}                                               # the same answer: nothing to write
    said = []

    def shut(*a, **k):
        raise urllib.error.HTTPError("u?secretkey", 403, "Forbidden", {}, None)
    L.ask = shut
    assert L.read_bls(m, st, said.append) == {} and "Forbidden" in st["files"]["bls:x"]["error"] and "secretkey" not in str(st) + str(said)
    assert C.compare([["2026-09-01", 1.0], ["2026-10-01", 2.0], ["2026-11-01", 3.0], ["2026-12-01", 4.0]], [["2026-09-01", 1.0], ["2026-10-01", 2.0], ["2026-11-01", 3.0]])["ok"] is False       # a month behind FRED: it never stands in


@test
def the_real_map():
    p = os.path.join(HERE, "..", "source", "ds_map.json")
    if not os.path.exists(p):
        return
    m = json.load(open(p))
    kinds = {"frb", "bea", "bls", "census", "lib"} | set(R.READERS)
    assert all(f["kind"] in kinds and (f["kind"] == "lib" or "bank" in f) != f["url"].startswith("http") for f in m["files"].values())
    assert all(x["f"] in m["files"] and x["s"] and x["p"] and abs(x.get("k", 0)) <= 9 for x in m["series"].values())
    al = set(m["series"]) | set(m["calc"])
    assert not set(m["series"]) & set(m["calc"])
    assert all(x["fn"] in C.CALC and {o for o in x["of"] if not o.startswith("natstats:")} <= al and x["p"] for x in m["calc"].values())
    none = [i for g in m["none"] for i in g["ids"]]
    assert not set(none) & al and len(none) == len(set(none)) and all(g["owner"] and g["why"] for g in m["none"])
    assert {f for f in m["files"]} == {x["f"] for x in m["series"].values()}


# ------------------------------------------------------------------ the stand-in the engines import
@test
def the_stand_in():
    import direct_stand_in as D
    assert D.urllib.request.urlopen is D.urlopen
    D._s3 = Bank()
    obs = [["%d-%02d-01" % (2025 + i // 12, i % 12 + 1), 100.0 + i] for i in range(23)]
    D._s3.put_object(Bucket="", Key=D.SERIES % "CPI", Body=gzip.compress(json.dumps({"ok": True, "obs": obs, "freq": "M", "source": "BLS", "native": "X"}).encode()))
    D._s3.put_object(Bucket="", Key=D.SERIES % "ODD", Body=json.dumps({"ok": False, "obs": obs, "freq": "M"}).encode())
    D._s3.put_object(Bucket="", Key=D.LATE, Body=json.dumps({"series": {"CPI": {"after": "2026-10-01", "rows": [["2026-11-01", 122.0]], "source": "BLS"}}}).encode())
    D._late, D.time.sleep = None, lambda s: None
    url = "https://api.stlouisfed.org/fred/series/observations?series_id=%s&api_key=k&file_type=json"

    def down(*a, **k):
        raise urllib.error.HTTPError("u", 429, "busy", {}, None)
    D._real = down
    d = json.loads(D.urlopen(url % "CPI" + "&sort_order=desc&limit=2").read())
    assert [o["value"] for o in d["observations"]] == ["122.0", "121.0"] and d["_direct"]["source"] == "BLS"
    y = json.loads(D.urlopen(url % "CPI" + "&units=pc1").read())["observations"]
    assert len(y) == 11 and y[0]["date"] == "2026-01-01" and abs(float(y[0]["value"]) - 12) < 1e-6
    assert D.urlopen("https://fred.stlouisfed.org/graph/fredgraph.csv?id=CPI&cosd=2026-11-01").read() == b"observation_date,CPI\n2026-11-01,122.0\n"
    for bad in (url % "ODD", url % "NONE", url % "CPI" + "&realtime_start=2020-01-01", url % "CPI" + "&frequency=q"):
        try:
            D.urlopen(bad)
            raise AssertionError(bad)
        except urllib.error.HTTPError as e:
            assert e.code == 429                                                              # FRED's own error is never hidden
    D._seen["LATER"] = {"ok": True, "obs": obs, "freq": "M", "source": "BLS", "native": "X", "short": "1950-01-01"}
    assert len(json.loads(D.urlopen(url % "LATER" + "&sort_order=desc&limit=5").read())["observations"]) == 5
    assert len(json.loads(D.urlopen(url % "LATER" + "&observation_start=2025-06-01").read())["observations"]) == 18
    try:
        D.urlopen(url % "LATER")
        raise AssertionError("a shorter history went out as the whole one")
    except urllib.error.HTTPError:
        pass
    full = {"count": 22, "observations": [{"date": a, "value": str(b), "realtime_start": "t", "realtime_end": "t"} for a, b in obs[:-1]]}
    D._real = lambda *a, **k: Reply(json.dumps(full).encode())
    d = json.loads(D.urlopen(url % "CPI").read())
    assert d["observations"][-1]["date"] == "2026-11-01" and d["count"] == 23 and d["_direct"]["rows"] == 1
    assert "_direct" not in json.loads(D.urlopen(url % "CPI" + "&units=pc1").read())           # only plain readings are added to
    D._real = lambda *a, **k: "untouched"
    assert D.urlopen("https://example.org/x") == "untouched"


@test
def a_worked_out_series_seen_for_the_first_time():
    import lambda_function as L
    m = {"calc": {"NEW": {"fn": "changes", "of": ["P"]}}}
    keep, L.stored = L.stored, lambda sid: {"obs": [["2026-01-01", 7.0], ["2026-01-02", 7.0], ["2026-01-03", 7.25]]} if sid == "P" else None
    try:
        got = {}
        L.work_out(m, got, rows={"NEW": {}})
        assert got == {}                                                                      # nothing changed, nothing to do
        L.work_out(m, got, rows={})
        assert [r[1] for r in got["NEW"]] == [7.0, 7.25], got                                 # its part did not change, but it was never made
    finally:
        L.stored = keep


@test
def a_series_of_the_statistics_bank_is_set_to_its_base_year_every_day():
    import lambda_function as L
    m = {"calc": {"JP": {"fn": "rebased", "kw": {"year": 2015}, "of": ["natstats:ns-japan/CPI.M"]}}}
    obs = [["%d-%02d-01" % (y, k + 1), 80.0 if y == 2015 else 100.0] for y in (2015, 2025) for k in range(12)]
    keep, L.load = L.load, lambda key, default=None: {"series": [{"id": "CPI.M", "obs": obs}]} if key == "data/warm/natstats/ns-japan/series.json.gz" else default
    try:
        got = {}
        L.work_out(m, got, rows={"JP": {}})
        assert got["JP"][0] == ["2015-01-01", 100.0] and got["JP"][-1] == ["2025-12-01", 125.0], got
        L.load = lambda key, default=None: default
        got = {}
        L.work_out(m, got, rows={"JP": {}})
        assert got == {}                                                                      # no bank, nothing changed
    finally:
        L.load = keep


@test
def japan_customs_months_to_come_are_no_reading():
    import ds_read as R
    raw = "\u300a\u4e16\u754c\u300b ,,\r\nWORLD  Monthly Data  (a thousand yen) ,,\r\nYears/Months,Exp-Total,Imp-Total\r\n,,\r\n2025/11,9708637437 ,9447402575 \r\n2026/11,10823561688 ,12045534021 \r\n2026/12,0 ,0 \r\n".encode("cp932")
    assert dict(R.customs_jp(raw, {"Exp-Total"})) == {"Exp-Total": [["2025-11-01", 9708637437.0], ["2026-11-01", 10823561688.0]]}


@test
def a_series_that_goes_on_after_fred_stopped():
    import direct_stand_in as D
    fred = [["%d-%02d-01" % (2010 + i // 12, i % 12 + 1), 100 + (i * 7 % 12) / 4] for i in range(168)]                       # ends December 2023
    own = [[d, round(v + 0.05, 4)] for d, v in fred] + [["%d-%02d-01" % (2024 + i // 12, i % 12 + 1), 101.0 + i % 3] for i in range(30)]
    c = C.carried_on(fred, own)
    assert c["ok"] and c["whole"] and c["n"] == 168 and c["off"] == 168, c
    assert not C.compare(fred[-40:], own)["ok"]                                               # not FRED's numbers any more, and never called the same
    near = C.carried_on(fred, own[:170])
    assert near["step"] < 0.1
    assert near["ok"] and not near["whole"]                                                   # two months behind is late, not stopped
    assert not C.carried_on(fred, [[d, -v] for d, v in own])["ok"] and not C.carried_on(fred, own[:160])["ok"]
    D._s3, D._late, D._seen, D.time.sleep = Bank(), None, {}, lambda s: None
    D._s3.put_object(Bucket="", Key=D.SERIES % "CLI", Body=json.dumps({"ok": True, "obs": own, "freq": "M", "source": "OECD", "native": "X", "rev": 1, "whole": 1}).encode())
    D._s3.put_object(Bucket="", Key=D.LATE, Body=json.dumps({"series": {"CLI": {"after": "2023-12-01", "rows": [], "source": "OECD", "whole": 1}}}).encode())
    old = json.dumps({"count": 168, "observations": [{"date": a, "value": str(b)} for a, b in fred]}).encode()
    D._real = lambda *a, **k: Reply(old)
    url = "https://api.stlouisfed.org/fred/series/observations?series_id=CLI&api_key=k&file_type=json"
    d = json.loads(D.urlopen(url).read())
    assert [float(o["value"]) for o in d["observations"]] == [v for _, v in own] and d["_direct"]["why"] == "FRED's copy has stopped"      # one vintage from first to last
    assert json.loads(D.urlopen(url + "&frequency=q").read())["count"] == 168                 # a question it can't answer exactly keeps FRED's answer
    assert D.urlopen("https://fred.stlouisfed.org/graph/fredgraph.csv?id=CLI").read().decode().strip().splitlines()[-1] == "2026-06-01,103.0"


@test
def a_file_its_page_links_to():
    import lambda_function as L
    f, keep, asked = {"kind": "book", "url": "https://www.example.org/page/", "find": r'href="([^"]*lmci[^"]*\.xlsx)"'}, L.ask, []

    def ask(url, *a, **k):
        asked.append(url)
        return Reply(b'<a href="%s">' % link if url.endswith("/page/") else b"new")
    try:
        L.ask, link = ask, b"/files/lmci-dec.xlsx"
        L.download("k", f, None, "/tmp/ds_test")
        assert asked[-1] == "https://www.example.org/files/lmci-dec.xlsx"
        link = b"https://elsewhere.example/lmci.xlsx"
        try:
            L.download("k", f, None, "/tmp/ds_test")
            raise AssertionError("followed a link to another site")
        except ValueError:
            pass
        L.ask = lambda url, *a, **k: Reply(json.dumps({"BEAAPI": {"Results": {"Data": [{"TimeSeriesId": "A", "TimePeriod": "2026Q3", "DataValue": "-1,234", "x": 1}]}}}).encode())
        L.managed_secret, was = lambda *a, **k: "key", L.managed_secret
        p, _ = L.download("b", {"kind": "bea_api", "url": "https://apps.bea.gov/api/data", "ask": {"datasetname": "ITA"}}, None, "/tmp/ds_test")
        L.managed_secret = was
        assert list(L.parse({"kind": "bea_api"}, p, {"A"})) == [("A", [["2026-07-01", -1234.0]])]
    finally:
        L.ask = keep


@test
def the_labor_departments_service_and_the_wait_for_its_key():
    import lambda_function as L
    rows = [{"rptdate": "1967-01-07", "c1": 166.5, "c2": 140.6, "c3": None, "c4": 346000, "c5": 208000, "c6": 1594000, "c7": 1134000, "c8": 0, "c9": 0},
            {"rptdate": "2026-12-12", "c1": 1, "c2": 1, "c3": 153000000, "c4": 250000, "c5": 224000, "c6": 1900000, "c7": 1897000, "c8": 217500, "c9": 1902000}]
    d = dict(R.dol_api(json.dumps(rows).encode()))
    assert d["c5"] == [["1967-01-07", 208000.0], ["2026-12-12", 224000.0]] and d["c8"] == [["2026-12-12", 217500.0]]      # no average before four weeks
    assert d["IUR"] == [["2026-12-12", 1.2]] and "c1" not in d
    m = {"files": {}, "series": {}, "refused": [{"owner": "Department of Labor", "ids": ["ICSA"]}, {"owner": "EIA", "ids": ["DCOILWTICO"]}],
         "waiting": [{"owner": "Department of Labor", "secret": "/k", "files": {"dol_api:claims": {"kind": "dol_api"}}, "series": {"ICSA": {"f": "dol_api:claims", "s": "c5"}}}]}
    a = L.with_keys(json.loads(json.dumps(m)), lambda *_: "")
    assert not a["series"] and len(a["refused"]) == 2                                      # no key: they stay with FRED
    b = L.with_keys(json.loads(json.dumps(m)), lambda *_: "x")
    assert list(b["series"]) == ["ICSA"] and [g["owner"] for g in b["refused"]] == ["EIA"]
    keep, was = L.ask, L.managed_secret
    try:
        L.managed_secret = lambda *a, **k: "se/cret"

        def broken(url, *a, **k):
            raise ValueError("bad address " + url)
        L.ask = broken
        try:
            L.download("k", {"kind": "dol_api", "url": "https://a.example/x", "secret": "/k"}, None, "/tmp/ds_test")
            raise AssertionError("no error")
        except ValueError as e:
            assert "se/cret" not in str(e) and "se%2Fcret" not in str(e)                   # the key never reaches a note
    finally:
        L.ask, L.managed_secret = keep, was


print("%d tests passed" % N)
