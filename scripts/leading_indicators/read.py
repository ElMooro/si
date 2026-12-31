"""read - where the Leading indicators come from. Free official sources only: the OECD, FRED, the national offices themselves, Eurostat, and
documents JustHodl already keeps. Each is asked once a run; what doesn't answer keeps its last good copy, named with its date. It starts no engine
and asks no paid service."""
from __future__ import annotations

import csv
import gzip
import io
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "market_ai")]

PUB, BANK = ("data/leading-indicators.json", "data/leading-indicators/"), "leading-indicators-bank/v1/"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "Mozilla/5.0 (compatible; daily data reader)"
OECD = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,"
MON = {m: i + 1 for i, m in enumerate("jan feb mar apr may jun jul aug sep oct nov dec".split())}


def web(url, timeout=90, tries=3, data=None, head=None):
    last = None
    for k in range(tries):
        try:
            h = dict({"User-Agent": UA}, **(head or {}))
            with urllib.request.urlopen(urllib.request.Request(url, headers=h, data=data), timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except urllib.error.HTTPError as ex:
            last = ex
            if ex.code in (400, 401, 403, 404, 410):                     # a refusal is an answer: never asked again by another way
                break
        except Exception as ex:  # noqa: BLE001
            last = ex
        time.sleep(4 * (k + 1))
    raise last


def num(v):
    try:
        x = float(str(v).replace(",", "").replace("\u2212", "-").strip())
        return x if x == x and abs(x) < 1e15 else None
    except ValueError:
        return None


def ym(y, m):
    return "%04d-%02d" % (int(y), int(m))


def monthly(rows, how="mean"):
    """daily or weekly readings -> {month: mean or last}"""
    d = {}
    for a, v in rows:
        d.setdefault(a[:7], []).append(v)
    return {m: (sum(v) / len(v) if how == "mean" else v[-1]) for m, v in d.items()}


def quarters(rows):
    """quarterly readings dated by the quarter's first month -> its last month"""
    return {ym(a[:4], (int(a[5:7]) - 1) // 3 * 3 + 3): v for a, v in rows}


def yoy(d):
    return {m: 100 * (v / d[p] - 1) for m, v in d.items() for p in [ym(int(m[:4]) - 1, m[5:7])] if d.get(p)}


# ---------------------------------------------------------------- the OECD
def sdmx(text):
    """an SDMX table as dictionaries"""
    r = csv.DictReader(io.StringIO(text))
    if not r.fieldnames or "OBS_VALUE" not in r.fieldnames:
        raise ValueError("not a table: " + text[:80].replace("\n", " "))
    return r


def oecd_get(url, wait=[0]):
    """curl, as the OECD's server answers other clients with an error; at most one question in fifteen seconds"""
    for k in range(4):
        time.sleep(max(0, wait[0] + 15 - time.time()))
        p = subprocess.run(["curl", "-sS", "--fail", "--compressed", "-L", "-m", "180", "-A", UA, url], capture_output=True)
        wait[0] = time.time()
        if p.returncode == 0:
            return p.stdout.decode("utf-8", "replace")
        time.sleep(20 * (k + 1))
    raise ValueError("the OECD didn't answer: " + p.stderr.decode()[-80:].strip())


def oecd(text):
    """-> {"cli": {area: {month: value}}, "bci": ..., "cci": ...}"""
    out = {"cli": {}, "bci": {}, "cci": {}}
    for r in sdmx(text):
        k, v = {"LI": "cli", "BCICP": "bci", "CCICP": "cci"}.get(r["MEASURE"]), num(r["OBS_VALUE"])
        if k and v is not None and re.fullmatch(r"\d{4}-\d\d", r["TIME_PERIOD"][:7]):
            out[k].setdefault(r["REF_AREA"], {})[r["TIME_PERIOD"][:7]] = round(v, 4)
    return out


def oecd_now():
    d = oecd(oecd_get(OECD + "DSD_STES@DF_CLI,4.1/.M.LI+BCICP+CCICP.IX._Z.AA.IX._Z.H?dimensionAtObservation=AllDimensions&format=csvfile"))
    if len(d["cli"]) < 15 or len(d["bci"]) < 30:
        raise ValueError("the OECD's table is short: %d and %d areas" % (len(d["cli"]), len(d["bci"])))
    return d


def editions(text, want):
    """what each month's edition said about the 14 months before it -> {edition: {area: [change over three months, over twelve]}}"""
    d = {}
    for r in sdmx(text):
        e = r.get("EDITION") or r.get("VERSION") or ""
        v = num(r["OBS_VALUE"])
        if v is not None and r["REF_AREA"] in want:
            d.setdefault(e[:4] + "-" + e[-2:], {}).setdefault(r["REF_AREA"], {})[r["TIME_PERIOD"][:7]] = v
    out = {}
    for e, by in d.items():
        for a, s in by.items():
            m = max(s)
            i = int(m[:4]) * 12 + int(m[5:]) - 1
            back = lambda n: s.get("%04d-%02d" % ((i - n) // 12, (i - n) % 12 + 1))    # noqa: E731,B023
            late = int(e[:4]) * 12 + int(e[5:]) - 1 - i
            if 0 <= late <= 4 and back(3) is not None:
                out.setdefault(e, {})[a] = [round(s[m] - back(3), 4), None if back(12) is None else round(s[m] - back(12), 4), late, round(s[m], 3)]
    return out


def oecd_editions(bank, now, want, log, since=1999):
    """the bank of first prints: whole years once, afterwards only the newest editions"""
    y, m = int(now[:4]), int(now[5:7])
    todo = [(yy, ["%04d%02d" % (yy, mm) for mm in range(1, (m if yy == y else 12) + 1)]) for yy in range(since, y + 1) if yy >= y or str(yy) not in bank.get("years", [])]
    if bank.get("years"):
        todo = [(yy, [e for e in es if e[:4] + "-" + e[4:] >= max(bank["e"])]) for yy, es in todo]
    for yy, es in todo:
        if not es:
            continue
        try:
            got = editions(oecd_get(OECD + "DSD_STES_REVISIONS@DF_STES_REVISIONS,4.0/.M.LI_AA.IX._T.%s?dimensionAtObservation=AllDimensions&format=csvfile&startPeriod=%d-%s" % ("+".join(es), int(es[0][:4]) - 2, "06")), want)
        except Exception as ex:  # noqa: BLE001
            log("  editions of %d: %s" % (yy, str(ex)[:100]))
            continue
        bank.setdefault("e", {}).update(got)
        if yy < y and got:
            bank.setdefault("years", []).append(str(yy))
        log("  editions of %d: %d" % (yy, len(got)))
    return bank


# ---------------------------------------------------------------- the national offices
def singapore(b):
    for r in json.loads(b)["Data"]["row"]:
        if re.search("leading", r.get("rowText", ""), re.I) or len(json.loads(b)["Data"]["row"]) == 1:
            out = {}
            for c in r["columns"]:
                k = re.fullmatch(r"(\d{4})\s*(\d)Q", c["key"].strip())
                if k and num(c["value"]) is not None:
                    out[ym(k[1], int(k[2]) * 3)] = num(c["value"])
            return out
    raise ValueError("no leading row")


def malaysia(b):
    return {r["date"][:7]: num(r["leading"]) for r in csv.DictReader(io.StringIO(b.decode("utf-8-sig"))) if num(r.get("leading")) is not None}


def taiwan(b):
    """a zip of tables; the one that has the column 領先指標綜合指數"""
    z = zipfile.ZipFile(io.BytesIO(b))
    for n in z.namelist():
        if not n.lower().endswith(".csv"):
            continue
        for enc in ("utf-8-sig", "cp950"):
            try:
                rows = list(csv.reader(io.StringIO(z.read(n).decode(enc))))
                break
            except UnicodeDecodeError:
                rows = []
        h = [c.strip() for c in rows[0]] if rows else []
        j = next((i for i, c in enumerate(h) if c.startswith("領先指標綜合指數")), None)
        if j is None:
            continue
        out = {}
        for r in rows[1:]:
            k = re.match(r"\s*(\d{4})\D?(\d{1,2})", r[0]) if r else None
            if k and len(r) > j and num(r[j]) is not None:
                out[ym(k[1], k[2])] = num(r[j])
        return out
    raise ValueError("no table with the leading index: %s" % z.namelist()[:5])


def cells(b):
    """every sheet of a workbook as rows"""
    import openpyxl
    w = openpyxl.load_workbook(io.BytesIO(b), read_only=True, data_only=True)
    return {s.title: [list(r) for r in s.iter_rows(values_only=True)] for s in w.worksheets}


def japan(sheets):
    """the Cabinet Office's long table: year and month columns, then the leading, coincident and lagging index. The year stands only in January."""
    for name, rows in sheets.items():
        head = next((i for i, r in enumerate(rows[:12]) for c in r if isinstance(c, str) and ("Leading" in c or "先行" in c)), None)
        if head is None:
            continue
        j = next(i for i, c in enumerate(rows[head]) if isinstance(c, str) and ("Leading" in c or "先行" in c))
        out, y = {}, None
        for r in rows[head + 1:]:
            if len(r) <= j or num(r[j]) is None:
                continue
            if isinstance(r[0], (date, datetime)) or isinstance(r[1], (date, datetime)):
                t = r[0] if isinstance(r[0], (date, datetime)) else r[1]
                out[ym(t.year, t.month)] = num(r[j])
                continue
            n = [int(x) for c in r[:j] for x in re.findall(r"\d+", str(c if not isinstance(c, float) else int(c)))]
            y = next((x for x in n if 1950 < x < 2100), y)
            m = [x for x in n if 1 <= x <= 12]
            if y and m:
                out[ym(y, m[-1])] = num(r[j])
        if len(out) > 200:
            return out
    raise ValueError("no leading index in the workbook: %s" % list(sheets)[:6])


def dated(sheets, words):
    """a workbook whose first columns hold months: the first number column whose heads name one of the words, else the first number column"""
    best = {}
    for rows in sheets.values():
        at = [(i, next(c for c in r[:4] if isinstance(c, (date, datetime)))) for i, r in enumerate(rows) if any(isinstance(c, (date, datetime)) for c in r[:4])]
        if len(at) < 100:
            continue
        top = rows[max(0, at[0][0] - 8):at[0][0]]
        wide = max(len(r) for r in rows)
        ok = [j for j in range(1, wide) if sum(1 for i, _ in at if len(rows[i]) > j and num(rows[i][j]) is not None and not isinstance(rows[i][j], datetime)) > .8 * len(at)]
        named = [j for j in ok if any(len(r) > j and isinstance(r[j], str) and re.search(words, r[j], re.I) for r in top)]
        for j in (named or ok)[:1]:
            d = {ym(t.year, t.month): num(rows[i][j]) for i, t in at if len(rows[i]) > j and num(rows[i][j]) is not None}
            best = d if len(d) > len(best) else best
    if not best:
        raise ValueError("no monthly column: %s" % {k: len(v) for k, v in sheets.items()})
    return best


def sarb(b):
    d = json.loads(b)
    d = d if isinstance(d, list) else next(v for v in d.values() if isinstance(v, list))
    out = {}
    for r in d:
        p = next((str(v) for k, v in r.items() if re.search("period|date", k, re.I) and re.match(r"\d{4}", str(v))), None)
        v = next((num(v) for k, v in r.items() if re.search("value", k, re.I) and num(v) is not None), None)
        if p and v is not None:
            out[ym(p[:4], re.sub(r"\D", "", p)[4:6])] = v
    return out


def norway(net=web):
    u = "https://data.ssb.no/api/v0/en/table/11721"
    q, meta = [], json.loads(net(u))
    for v in meta["variables"]:
        t = list(zip(v["values"], v["valueTexts"]))
        if v["code"] == "Tid":
            continue
        pick = [a for a, b in t if re.search(r"gross domestic product mainland norway, market", b, re.I)] or \
               [a for a, b in t if re.search(r"^constant \d{4}.prices, seasonally adjusted|^change in volume from the previous month, seas", b, re.I)][:1]
        if not pick:
            raise ValueError("no choice for " + v["code"])
        q.append({"code": v["code"], "selection": {"filter": "item", "values": pick[:1]}})
    d = json.loads(net(u, data=json.dumps({"query": q, "response": {"format": "json"}}).encode(), head={"Content-Type": "application/json"}))
    k = next(i for i, c in enumerate(d["columns"]) if c["code"] == "Tid")
    return {r["key"][k][:4] + "-" + r["key"][k][-2:]: num(r["values"][0]) for r in d["data"] if num(r["values"][0]) is not None}


def bcrp(b, code=1):
    out = {}
    for p in json.loads(b)["periods"]:
        a = str(p.get("name")).split(".")
        if len(a) == 2 and a[0][:3].lower() in MON and num((p.get("values") or [None] * 4)[code]) is not None:
            out[ym(a[1], MON[a[0][:3].lower()])] = num(p["values"][code])
    return out


def finland(doc):
    s = [x for x in doc["series"] if re.search("trend indicator", x["name"], re.I)]
    s = [x for x in s if re.search(r"seasonally adjusted|trend", re.sub("trend indicator of output, monthly", "", x["name"], flags=re.I), re.I) and not re.search("change|%", x["name"] + str(x.get("unit")), re.I)] or s
    if not s:
        raise ValueError("no trend indicator in the bank")
    return {o[0][:7]: o[1] for o in max(s, key=lambda x: len(x["obs"]))["obs"]}


def chile(have, now, net=web):
    out = dict(have or {})
    for y in range(int(now[:4]) - 1 if out else 1997, int(now[:4]) + 1):
        try:
            for r in json.loads(net("https://mindicador.cl/api/imacec/%d" % y, tries=2))["serie"]:
                out[r["fecha"][:7]] = num(r["valor"])
        except Exception:  # noqa: BLE001 - a year that isn't there yet
            if y < int(now[:4]) - 1 and y > 2005:
                raise
        time.sleep(.6)
    return out


def eurostat(path, net=web):
    out = {}
    for r in sdmx(net("https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/%s?format=SDMX-CSV" % path).decode("utf-8-sig")):
        k = re.fullmatch(r"(\d{4})-(?:Q(\d)|(\d\d))", r["TIME_PERIOD"])
        if k and num(r["OBS_VALUE"]) is not None:
            out[ym(k[1], int(k[2]) * 3 if k[2] else k[3])] = num(r["OBS_VALUE"])
    if not out:
        raise ValueError("an empty table")
    return out


class Sources:
    def __init__(self, log=print):
        import store
        self.st, self.log, self.kept, self.key = store, log, {}, None

    def once(self, k, how):
        if k not in self.kept:
            try:
                self.kept[k] = how()
            except Exception as ex:  # noqa: BLE001
                self.kept[k] = ex
        if isinstance(self.kept[k], Exception):
            raise self.kept[k]
        return self.kept[k]

    def fred(self, sid):
        def go():
            import sources
            self.key = self.key or sources.fred_key()
            own, _ = sources.direct(sid)
            try:
                d = {o["date"]: float(o["value"]) for o in sources.fred(sid, self.key, observation_start="1945-01-01") if o["value"] != "."}
            except Exception:  # noqa: BLE001
                if not own:
                    raise
                d = {}
            d.update(dict(own))                                      # the publisher's own file first, FRED for the rest
            return sorted(d.items())
        return self.once("f" + sid, go)

    def px(self, s):
        def go():
            d = json.loads(web(PROXY + "/yf-ohlc?symbol=" + urllib.parse.quote(s) + "&range=max&interval=1d", 120))
            out = {}
            for x in d.get("bars") or []:
                t, c = x.get("time"), x.get("close")
                if t is not None and c:
                    out[t[:10] if isinstance(t, str) else (date(1970, 1, 1) + timedelta(seconds=t)).isoformat()] = float(c)
            if len(out) < 500:
                raise ValueError("no closes for " + s)
            return sorted(out.items())
        return self.once("p" + s, go)

    def doc(self, k):
        def go():
            d = self.st.get(k)
            if not d:
                raise ValueError("no document " + k)
            return d
        return self.once("d" + k, go)

    def bank(self, name, default=None):
        return self.st.get(BANK + name + ".json.gz", default=default)

    def keep(self, name, doc):
        assert re.fullmatch(r"[a-z]+", name)
        self.st.s3().put_object(Bucket=self.st.BUCKET, Key=BANK + name + ".json.gz", Body=gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6), ContentType="application/octet-stream",
                                CacheControl="no-store")

    def put(self, key, doc):
        assert key == PUB[0] or (key.startswith(PUB[1]) and re.fullmatch(r"[a-z0-9-]+\.json", key[len(PUB[1]):])), "may not write " + key
        self.st.s3().put_object(Bucket=self.st.BUCKET, Key=key, Body=gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6),
                                ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=600")

    # ---- one question each
    def tw(self):
        page = "https://data.gov.tw/dataset/6099"
        u = "https://ws.ndc.gov.tw/Download.ashx?u=LzAwMS9hZG1pbmlzdHJhdG9yLzEwL3JlbGZpbGUvNTc4MS82MzkyL2VhMjM1YmQ5LWQwNTItNGE2OS1hYmZjLWQ1Yzc4NWQzZDBlMi56aXA%3d&n=5pmv5rCj5oyH5qiZ5Y%2bK54eI6JmfLnppcA%3d%3d&icon=.zip"
        try:
            t = web(page, 60, 2).decode("utf-8", "replace").replace("&amp;", "&").replace("\\u0026", "&")
            u = next(iter(re.findall(r"https://ws\.ndc\.gov\.tw/Download\.ashx\?[^\"'<>\s\\]+zip[^\"'<>\s\\]*", t)), u)
        except Exception:  # noqa: BLE001 - the page only says whether the file has moved
            pass
        return taiwan(web(u))

    def jp(self):
        t = web("https://www.esri.cao.go.jp/en/stat/di/di-e.html").decode("utf-8", "replace")
        a = re.findall(r'href="([^"]*\d{4}ci\.xlsx?)"', t)
        if not a:
            raise ValueError("no workbook on the page")
        return japan(cells(web(urllib.parse.urljoin("https://www.esri.cao.go.jp/en/stat/di/di-e.html", a[0]))))

    def py(self):
        t = web("https://www.bcp.gov.py/indicador-mensual-de-actividad-economica-del-paraguay-imaep-").decode("utf-8", "replace")
        a = [x for x in re.findall(r'href="([^"]+\.xlsx?[^"]*)"', t, re.I)]
        if not a:
            raise ValueError("no workbook on the page")
        a.sort(key=lambda x: not re.search("imaep", x, re.I))
        return yoy(dated(cells(web(urllib.parse.urljoin("https://www.bcp.gov.py/", a[0].replace("&amp;", "&").replace(" ", "%20")))), "imaep|general|global"))

    def jp_tools(self):
        k = self.doc("data/warm/early-warning/machinery-orders.json.gz")["kinds"]
        return {m[:7]: v["machine_tools"] for m, v in k.items() if num(v.get("machine_tools")) is not None}

    def offices(self, now, bank):
        """-> {key: how to ask}"""
        return {"tw": self.tw, "jp": self.jp, "py": self.py, "jp_tools": self.jp_tools,
                "sg": lambda: singapore(web("https://tablebuilder.singstat.gov.sg/api/table/tabledata/M240421?limit=3000")),
                "my": lambda: malaysia(web("https://storage.dosm.gov.my/mei/mei.csv")),
                "za": lambda: sarb(web("https://custom.resbank.co.za/SarbWebApi/WebIndicators/Shared/GetTimeseriesObservations/KBP7090N/1960-01-01/" + now)),
                "no": norway, "pe": lambda: yoy(bcrp(self.st.raw("data/warm/bcrp/cycle/PERU.json.gz"))),
                "cl": lambda: chile((bank.get("cl") or {}).get("o"), now), "fi": lambda: finland(self.doc("data/warm/natstats/ns-finland/series.json.gz")),
                "eu_esi": lambda: eurostat("ei_bssi_m_r2/M.BS-ESI-I.SA.EA21"), "eu_ind": lambda: eurostat("ei_bsin_m_r2/M.BS-ICI.SA.BAL.EA21"),
                "eu_gdp_y": lambda: eurostat("namq_10_gdp/Q.CLV_PCH_SM.SCA.B1GQ.EA21"),
                "eu_gdp_q": lambda: {m: 100 * ((1 + v / 100) ** 4 - 1) for m, v in eurostat("namq_10_gdp/Q.CLV_PCH_PRE.SCA.B1GQ.EA21").items()}}


def today():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")
