"""ns_read - one reader for each way the publishers serve their tables.  A read is a plan entry {"k": kind, ...}; READ[kind](net, e)
gives named series back (ns_core shapes).  Every address is the publisher's own public service, asked without a key."""
import csv
import io
import itertools
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import date

import ns_core as N
import ns_taiwan as T
import ns_words as W

UA = {"User-Agent": "Mozilla/5.0 (compatible; JustHodl personal research; statistics reader)", "Accept": "*/*", "Accept-Language": "en"}


class Net:
    """One publisher's connection: requests one after another with a pause between, and a wall clock on each answer."""

    def __init__(self, gap=0.5, deadline=None):
        self.gap, self.deadline, self.last, self.calls = gap, deadline, 0.0, 0

    def get(self, url, timeout=45, wall=120, cap=160_000_000, headers=None, data=None, tries=3):
        err = None
        for k in range(tries):
            if self.deadline and time.time() > self.deadline:
                raise TimeoutError("out of time")
            pause = self.gap - (time.time() - self.last)
            if pause > 0:
                time.sleep(pause)
            t = time.time()
            try:
                self.calls += 1
                with urllib.request.urlopen(urllib.request.Request(url, headers=dict(UA, **(headers or {})), data=data), timeout=timeout) as h:
                    buf, n = [], 0
                    while True:
                        b = h.read(262144)
                        if not b:
                            break
                        buf.append(b)
                        n += len(b)
                        if time.time() - t > wall or n > cap:
                            raise TimeoutError("slow or too large answer at %d bytes" % n)
                self.last = time.time()
                return b"".join(buf)
            except urllib.error.HTTPError as e:
                self.last = time.time()
                err = RuntimeError("HTTP %s %s" % (e.code, N.clean(e.read(160).decode("utf-8", "replace"))[:90]))
                if e.code not in (429, 500, 502, 503, 504):
                    raise err
                time.sleep(min(20, 5 * (k + 1)) if e.code == 429 else 2 * (k + 1))
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as e:
                self.last = time.time()
                err = RuntimeError("%s %s" % (type(e).__name__, str(e)[:90]))
                if "slow or too large" in str(e):
                    raise err
                time.sleep(1.5 * (k + 1))
        raise err

    def json(self, url, **k):
        return json.loads(self.get(url, **k).decode("utf-8-sig", "replace"))

    def text(self, url, enc="utf-8", **k):
        return self.get(url, **k).decode(enc, "replace").lstrip("\ufeff")


def _tid(e):
    return N.slugid(re.sub(r"\.px$", "", str(e.get("id") or e["t"]).rstrip("/").split("/")[-1], flags=re.I))


# ---------------------------------------------------------------- PxWeb and the PxWeb-like

def _stem(name):
    return re.sub(r"quarter_[ivx]+|\d{4}|[^a-z]+", "", urllib.parse.unquote(name).lower())


def px(net, e):
    quote = lambda t: e["base"] + "/".join(urllib.parse.quote(p, safe="%") for p in t.split("/"))
    url = quote(e["t"])
    try:
        meta = net.json(url)
    except (RuntimeError, ValueError):                               # some offices put the quarter in the file's name: look in its folder for the new one
        folder, _, last = e["t"].rpartition("/")
        new = next((x["id"] for x in net.json(quote(folder)) if x.get("type") == "t" and x["id"] != last and _stem(x["id"]) == _stem(last)), None)
        if not new:
            raise
        url = quote(folder + "/" + new)
        meta = net.json(url)
    if e.get("fmt") == "json":
        meta = N.px_growth_years(meta)
    q, cells = N.px_select(meta, e.get("w"), e.get("cap", 60000), e.get("smax", 40), e.get("home"))
    fmts = [e["fmt"]] if e.get("fmt") else ["json-stat2", "json-stat"]
    err = None
    for f in fmts:
        q["response"]["format"] = f
        try:
            doc = json.loads(net.get(url, data=json.dumps(q).encode("utf-8"), headers={"Content-Type": "application/json"}, wall=100).decode("utf-8-sig", "replace"))
            if f == "json":
                doc = N.px_rows(meta, q, doc)
            break
        except RuntimeError as ex:
            err = ex
    else:
        raise err
    out = N.jsonstat(doc, title=e.get("n") or meta.get("title"), cat=e["c"], prefix=_tid(e) + ".")
    # one January a year is no yearly series: a table whose months could not be put in line stays out
    return [x for x in out if x["freq"] != "A" or not any(N.part_of_year(b) for b in x["name"].split(", ")[1:])]


def dst(net, e):
    """Statistics Denmark: /tableinfo then /data (JSON-stat 1)."""
    info = net.json("https://api.statbank.dk/v1/tableinfo/%s?lang=en&format=JSON" % e["t"])
    meta = {"variables": [{"code": v["id"], "text": v["text"], "time": v.get("time"), "values": [x["id"] for x in v["values"]], "valueTexts": [x["text"] for x in v["values"]]} for v in info["variables"]]}
    q, _ = N.px_select(meta, e.get("w"), e.get("cap", 60000), e.get("smax", 40), e.get("home"))
    body = {"table": e["t"], "lang": "en", "format": "JSONSTAT", "variables": [{"code": v["code"], "values": v["selection"]["values"]} for v in q["query"]]}
    doc = json.loads(net.get("https://api.statbank.dk/v1/data", data=json.dumps(body).encode(), headers={"Content-Type": "application/json"}))
    return N.jsonstat(doc, title=e.get("n") or info.get("description") or info.get("text"), cat=e["c"], prefix=e["t"] + ".", unit=N.clean(info.get("unit")) or None)


def cso(net, e):
    """Ireland's PxStat: a whole table as JSON-stat 2."""
    doc = net.json("https://ws.cso.ie/public/api.restful/PxStat.Data.Cube_API.ReadDataset/%s/JSON-stat/2.0/en" % e["t"])
    out = N.jsonstat(doc, title=e.get("n") or doc.get("label"), cat=e["c"], prefix=e["t"] + ".")
    return _filter(out, e)


def _filter(rows, e):
    if e.get("re"):
        rx = re.compile(e["re"], re.I)
        rows = [s for s in rows if rx.search(s["name"])]
    if e.get("not"):
        rx = re.compile(e["not"], re.I)
        rows = [s for s in rows if not rx.search(s["name"])]
    return rows[:e.get("max", 3000)]


# ---------------------------------------------------------------- SDMX

def sdmx(net, e):
    """Any SDMX service that answers CSV: e["u"] is the full data address, e["a"] the Accept header."""
    raw = net.text(e["u"], headers={"Accept": e.get("a") or "application/vnd.sdmx.data+csv;version=1.0.0;labels=both"}, wall=150)
    rows = N.sdmx_csv(raw, title=e["n"], cat=e["c"], keep=e.get("keep"), prefix=e["t"] + ".")
    if not rows and raw.lstrip().startswith("<"):
        rows = N.sdmx_xml(raw, title=e["n"], cat=e["c"], prefix=e["t"] + ".")
    return _filter(rows, e)


def sdx(net, e):
    """An SDMX dataflow in two questions: the newest value of every series (which names them), then the whole history of the ones kept."""
    acc = e.get("a") or "application/vnd.sdmx.data+csv;version=1.0.0;labels=both"

    def ask(key, q, cap):
        raw = net.text(e["base"] + e["flow"] + "/" + key + ("?" + (q + e.get("x", "")).lstrip("&") if q or e.get("x") else ""), headers={"Accept": acc}, wall=150, cap=cap)
        return N.semicolons(raw) if raw[:400].split("\n")[0].count(";") > 3 else raw
    raw = ask(e.get("key", "all"), "lastNObservations=1", 60_000_000)
    dims, keys = N.csv_dims(raw)
    if not keys:
        raise RuntimeError("no series in " + raw[:80])
    pick, live = N.choose_series(dims, keys, e.get("smax", 40), e.get("home"), e.get("w"))
    if e.get("v2"):                                                  # SDMX REST 2: whole series keys side by side
        key = ",".join(".".join(k) for k in live[:60])
    else:
        key = ".".join("" if len(p) == len(d[2]) and len(p) > 1 else "+".join(p) for p, d in zip(pick, dims))
    full = ask(urllib.parse.quote(key, safe="+.:_-,"), "", 90_000_000)
    keep = set(live)
    rows = N.sdmx_csv(full, title=e["n"], cat=e["c"], prefix=e["t"] + ".", only=(len(dims), keep))
    return _filter(rows, e)


FR_UNITS = {"SO": None, "POURCENT": "percent", "UNITE": "number", "EUROS": "euros", "POINT": "points", "INDICE": "index", "PERSONNES": "persons", "INDIVIDUS": "persons", "ENTREPRISES": "companies", "LOGEMENTS": "dwellings", "HEURES": "hours", "TAUX": "rate", "CENT_US": "US cents", "METRES_CARRES": "square metres", "COUR_NORV": "Norwegian kroner"}


def insee(net, e):
    return [dict(s, unit=FR_UNITS.get(s["unit"], s["unit"])) for s in _insee(net, e)]


def _insee(net, e):
    """INSEE's BDM: a whole dataflow, or series by their number (idbank)."""
    u = "https://bdm.insee.fr/series/sdmx/data/" + ("SERIES_BDM/" + "+".join(e["ids"]) if e.get("ids") else e["t"] + (("/" + e["key"]) if e.get("key") else ""))
    return _filter(N.sdmx_xml(net.text(u, wall=150), title=e.get("n", ""), cat=e["c"]), e)


# ---------------------------------------------------------------- one-off services

def ons(net, e):
    raw = net.text("https://www.ons.gov.uk/file?uri=" + e["u"], wall=200, timeout=60, enc="utf-8")
    return N.ons_csv(raw, cat=e["c"], want=e.get("re"), drop=e.get("not"))[:e.get("max", 4000)]


JP_UNITS = {"000": "index", "001": "percent", "002": "percent a year", "003": "points", "061": "cases", "066": "dwellings", "081": "hours", "090": "persons", "093": "persons, ten thousands", "100": "vehicles",
            "104": "ratio", "112": "yen per US dollar", "116": "yen", "120": "yen, millions", "121": "yen, hundred millions", "122": "yen, billions", "134": "guest nights"}


def jp_name(n):
    """The dashboard puts the kind of change first: "(Changes from same month of previous year (%)) Money stock" -> "Money stock, % change on a year"."""
    n = N.clean(n)
    n = n.replace("Active opening rate", "Job openings to applicants ratio").replace("New opening rate", "New job openings to applicants ratio").replace("\uff0f", ", ")
    m = re.match(r"\((Annualized rate of )?changes from (same month of previous year|previous month|previous quarter)( \(%\))?\) ?(.*)$", n, re.I)
    if m:
        return "%s, %schange on %s%s" % (m.group(4), "% " if m.group(3) else "", {"same": "a year"}.get(m.group(2)[:4].lower(), "the month before" if "month" in m.group(2).lower() else "the quarter before"), ", annualized" if m.group(1) else "")
    m = re.match(r"\((Contributions?[^)]*(?:\([^)]*\))?[^)]*)\) ?(.*)$", n)
    return "%s, %s" % (m.group(2), m.group(1)[:1].lower() + m.group(1)[1:]) if m else n


def estat_dash(net, e):
    """Japan's Statistics Dashboard (no registration): one indicator, whole country, every cycle it is published at."""
    out = []
    for code in e["ids"]:
        u = "https://dashboard.e-stat.go.jp/api/1.0/Json/getData?Lang=EN&IndicatorCode=%s&RegionCode=00000&MetaGetFlg=Y" % code
        d = net.json(u)["GET_STATS"]
        rows = ((d.get("STATISTICAL_DATA") or {}).get("DATA_INF") or {}).get("DATA_OBJ") or []
        by = {}
        for r in rows if isinstance(rows, list) else [rows]:
            v = r["VALUE"]
            t = str(v.get("@time") or "")
            y, tail = t[:4], t[4:]
            p, f = None, None
            if tail in ("CY00", "FY00"):
                p, f = N.ymd(y, 4 if tail[0] == "F" else 1), "A"
            elif re.fullmatch(r"\d{2}00", tail):
                p, f = N.ymd(y, tail[:2]), "M"
            elif re.fullmatch(r"[1-4]Q00", tail):
                p, f = N.ymd(y, int(tail[0]) * 3 - 2), "Q"
            x = N.num(v.get("$"))
            if p and x is not None:
                by.setdefault((f, tail[:2] if f == "A" else "", str(v.get("@isSeasonal") or "1"), v.get("@unit")), []).append((p, x))
        nm = jp_name(e["names"].get(code, code))
        for (f, kind, sa, unit), obs in by.items():
            tag = {"A": " (fiscal years)" if kind == "FY" else "", "M": "", "Q": ""}[f]
            out.append({"id": "%s.%s%s%s" % (code, f, "F" if kind == "FY" else "", "SA" if sa == "2" else ""), "name": (re.sub(r"on the (?:month|quarter) before", "on a year", nm) if f == "A" else nm) + (", seasonally adjusted" if sa == "2" else "") + tag,
                        "unit": JP_UNITS.get(str(unit)), "freq": f, "cat": e["cats"].get(code, e["c"]), "obs": obs})
    return N.finish(out)


def _plain(t):
    return re.sub(r"[^a-z0-9áéíóúñ]+", "", str(t or "").lower())


def bcrp(net, e):
    """Peru's central bank: up to ten series in one address, whole history."""
    out = []
    ids = list(e["ids"])
    for i in range(0, len(ids), 10):
        part = sorted(ids[i:i + 10])                                 # the service answers in the order of the codes, not of the question
        f = e["f"]
        span = {"M": "1990-1/2100-12", "Q": "1980-1/2100-4", "A": "1950/2100", "D": "1995-1-1/2100-12-31"}[f]
        d = net.json("https://estadisticas.bcrp.gob.pe/estadisticas/series/api/%s/json/%s/ing" % ("-".join(part), span))
        names = [N.clean(s["name"]) for s in d["config"]["series"]]
        if len(names) != len(part):
            continue
        want = {_plain(e["names"].get(c)): c for c in part if e["names"].get(c)}
        part = [want.get(_plain(n), None if _plain(n) in want or len(want) == len(part) else c) for n, c in zip(names, part)]
        for k, code in enumerate(part):
            if not code:
                continue
            obs = []
            for r in d["periods"]:
                nm = r["name"].replace("Set.", "Sep.").replace("Ene.", "Jan.").replace("Abr.", "Apr.").replace("Ago.", "Aug.").replace("Dic.", "Dec.")
                m = re.fullmatch(r"(\d{1,2})\.(\w{3})\.(\d{2})", nm)
                if m:
                    p = (N.ymd((2000 if int(m.group(3)) < 60 else 1900) + int(m.group(3)), N.MONTHS.get(m.group(2).lower(), 0) or 1, m.group(1)), "D")
                else:
                    m = re.fullmatch(r"[QT]([1-4])\.(\d{2})", nm)
                    p = (N.ymd((2000 if int(m.group(2)) < 60 else 1900) + int(m.group(2)), int(m.group(1)) * 3 - 2), "Q") if m else N.period(nm)
                v = N.num(r["values"][k]) if k < len(r["values"]) else None
                if p and p[0] and v is not None:
                    obs.append((p[0], v))
            out.append({"id": code, "name": "Peru, %s: %s" % (e["labels"].get(e["cats"].get(code), "statistics"), W.spanish(names[k])), "unit": e.get("units", {}).get(code), "freq": f, "cat": e["cats"].get(code, e["c"]), "obs": obs})
    return N.finish(out)


def bcra(net, e):
    """Argentina's central bank, monetary statistics v4: each variable's whole history, 3,000 rows a page."""
    out = []
    for vid, name, cat, unit in e["ids"]:
        obs, off = [], 0
        while True:
            d = net.json("https://api.bcra.gob.ar/estadisticas/v4.0/Monetarias/%s?limit=3000&offset=%d" % (vid, off))
            res = d.get("results") or []
            det = (res[0].get("detalle") if res and "detalle" in res[0] else res) or []
            obs += [(r["fecha"][:10], N.num(r["valor"])) for r in det]
            off += len(det)
            if len(det) < 3000 or off > 30000:
                break
        out.append({"id": str(vid), "name": name, "unit": unit, "freq": "D" if len(obs) > 600 else "M", "cat": cat, "obs": obs})
    return N.finish(out)


def ar_series(net, e):
    """Argentina's open time series service: up to 40 series in one CSV."""
    out, ids = [], [x[0] for x in e["ids"]]
    meta = {x[0]: x for x in e["ids"]}
    for i in range(0, len(ids), 20):
        part = ids[i:i + 20]
        d = net.json("https://apis.datos.gob.ar/series/api/series/?" + urllib.parse.urlencode({"ids": ",".join(part), "limit": 5000, "format": "json", "metadata": "none"}))
        cols = {c: [] for c in part}
        for r in d["data"]:
            for c, v in zip(part, r[1:]):
                if v is not None:
                    cols[c].append((r[0][:10], v))
        for c in part:
            out.append({"id": c, "name": meta[c][1], "unit": meta[c][3] if len(meta[c]) > 3 else None, "freq": e.get("f", "M"), "cat": meta[c][2], "obs": cols[c]})
    return N.finish(out)


def ibge(net, e):
    """Brazil's IBGE aggregates: one table, chosen variables, whole country, whole history."""
    u = "https://servicodados.ibge.gov.br/api/v3/agregados/%s/periodos/all/variaveis/%s?localidades=N1[all]%s" % (e["t"], e["v"], ("&classificacao=" + e["cl"]) if e.get("cl") else "")
    out = []
    for var in net.json(u, wall=150):
        for res in var["resultados"]:
            lab = [x for c in res["classificacoes"] for x in c["categoria"].values()]
            codes = [x for c in res["classificacoes"] for x in c["categoria"]]
            for s in res["series"]:
                obs, f = [], None
                for k, v in s["serie"].items():
                    if e.get("q"):
                        p = (N.ymd(k[:4], int(k[4:]) * 3 - 2), "Q") if len(k) == 6 and int(k[4:]) <= 4 else None
                    else:
                        p = N.period(k)
                    x = N.num(v)
                    if p and x is not None:
                        obs.append((p[0], x))
                        f = p[1]
                out.append({"id": ".".join([str(e["t"]), str(var["id"])] + codes), "name": W.portuguese(", ".join([e["n"], N.clean(var["variavel"])] + lab))[:300], "unit": W.portuguese(var.get("unidade") or "") or None, "freq": f, "cat": e["c"], "obs": obs})
    return _filter(N.finish(out), e)


def ipea(net, e):
    """Brazil's Ipeadata (OData): one code at a time, whole history (some start in the 1940s)."""
    out = []
    for code, name, cat, f in e["ids"]:
        d = net.json("http://www.ipeadata.gov.br/api/odata4/ValoresSerie(SERCODIGO='%s')" % code)
        out.append({"id": code, "name": name, "unit": None, "freq": f, "cat": cat, "obs": [((v["VALDATA"] or "")[:10], N.num(v["VALVALOR"])) for v in d["value"]]})
    return N.finish(out)


def opendosm(net, e):
    """Malaysia's OpenDOSM: rows of {date, one or more measures, one or more classes}."""
    d = net.json("https://api.data.gov.my/%s?id=%s&limit=100000" % (e.get("api", "opendosm"), e["t"]), wall=150)
    return _records(d, e, "date")


def _records(rows, e, datecol, prefix=None):
    """Plain records -> series: `m` {column: name} are the measures, `by` the columns that tell series apart."""
    acc = {}
    where = e.get("where") or {}
    if not e.get("m") and rows:                                      # no measures named: every number column is one, every text column tells series apart
        head = [k for k in rows[0] if k != datecol and not k.startswith("_")]
        nums = [k for k in head if any(isinstance(r.get(k), (int, float)) and not isinstance(r.get(k), bool) for r in rows[:400])]
        e = dict(e, m={k: (e.get("n") or "") + ", " + k.replace("_", " ") for k in nums}, by=[k for k in head if k not in nums and any(isinstance(r.get(k), str) for r in rows[:400])])
    for r in rows:
        if any(not re.fullmatch(rx, str(r.get(k)), re.I) for k, rx in where.items()):
            continue
        p = N.period(r.get(datecol))
        if not p:
            continue
        key = tuple(str(r.get(k)) for k in e.get("by", []))
        for col, nm in e["m"].items():
            v = N.num(r.get(col))
            if v is not None:
                acc.setdefault((col, key), []).append((p[0], v))
    out = []
    for (col, key), obs in acc.items():
        lab = [e.get("lab", {}).get(x, x.replace("_", " ")) for x in key if x not in ("None", "nan")]
        out.append({"id": N.slugid(".".join([prefix or str(e["t"]), col] + list(key))), "name": ", ".join([e["m"][col]] + lab)[:300], "unit": e.get("units", {}).get(col) or e.get("unit"), "freq": e.get("f") or _step(obs), "cat": e["c"], "obs": obs})
    return _filter(N.finish(out), e)


def _step(obs):
    """The frequency of dated rows, from the usual distance between them."""
    d = sorted({o[0] for o in obs})[-13:]
    if len(d) < 3:
        return "M"
    gap = sorted((date.fromisoformat(b) - date.fromisoformat(a)).days for a, b in zip(d, d[1:]))[len(d) // 2 - 1]
    return "D" if gap < 6 else "W" if gap < 20 else "M" if gap < 60 else "Q" if gap < 150 else "A"


def singstat_find(net, e):
    """Singapore's office gives a table a new number when it changes the base year or puts two tables together.  e["find"] = the words to look for,
    e["re"] = what the title must say, e["row"] = what the row must say when the table holds more than that: every table that fits is read and the
    one whose figures run furthest is kept, under the plan's own steady number e["t"]."""
    seen = {}
    for w in e["find"]:
        d = net.json("https://tablebuilder.singstat.gov.sg/api/table/resourceid?keyword=%s&searchOption=all" % urllib.parse.quote(w))
        for r in (d.get("Data") or {}).get("records") or []:
            if r.get("id"):
                seen[str(r["id"])] = N.clean(r.get("title"))
    fits = [i for i, t in seen.items() if re.search(e["re"], t, re.I)]
    best, end = [], []
    for i in fits[:6]:
        rows = singstat(net, {"t": i, "c": e["c"]})
        rows = [s for s in rows if len(rows) == 1 or re.search(e["row"], s["name"].rsplit(", ", 1)[-1], re.I)]
        end.append([i, rows[0]["obs"][-1][0] if rows else None])
        if rows and (not best or rows[0]["obs"][-1][0] > best[0]["obs"][-1][0]):
            best = rows[:1]
    if not best:
        raise RuntimeError("no table fits: %s of %d %s" % (end, len(seen), [i + " " + t[:40] for i, t in seen.items() if re.search("leading|composite", t, re.I)][:6]))
    if (date.today() - date.fromisoformat(best[0]["obs"][-1][0])).days > 400:
        raise RuntimeError("the newest figure is old: %s" % end)
    return [dict(best[0], id=e["t"] + ".1", name=e["n"])]


def singstat(net, e):
    """Singapore's Table Builder: a time series table, rows = series."""
    if e.get("find"):
        return singstat_find(net, e)
    d = net.json("https://tablebuilder.singstat.gov.sg/api/table/tabledata/%s?limit=3000" % e["t"])["Data"]
    out = []
    for r in d.get("row") or []:
        obs, f = [], None
        for c in r.get("columns") or []:
            p, v = N.period(c.get("key")), N.num(c.get("value"))
            if p and v is not None:
                obs.append((p[0], v))
                f = p[1]
        out.append({"id": "%s.%s" % (e["t"], r.get("seriesNo")), "name": "%s, %s" % (e.get("n") or N.clean(d.get("title")), N.clean(r.get("rowText"))), "unit": r.get("uoM"), "freq": f, "cat": e["c"], "obs": obs})
    return _filter(N.finish(out), e)


def tw_cbc(net, e):
    """Taiwan's central bank: one table of its monthly bulletin, every column named by up to three heads; the ones ns_taiwan names are kept."""
    cat, unit, first, second, yoy = T.CBC[e["t"]] if e["t"] in T.CBC else ("trade", "US dollars, millions", None, {}, False)
    tab = json.loads(net.get("https://cpx.cbc.gov.tw/API/DataAPI/Get?FileName=" + e["t"], wall=90).decode("utf-8-sig", "replace"))["data"]
    st = tab["structure"]
    heads = [[N.clean(h.get("data") if isinstance(h, dict) else h) for h in st[k]] for k in sorted(st) if st[k]]
    cols = list(itertools.product(*heads))
    if any(len(r) - 1 != len(cols) for r in tab["dataSets"][-3:]):
        raise RuntimeError("the table's heads do not match its columns: %d and %d" % (len(cols), len(tab["dataSets"][-1]) - 1))
    keep = {}
    for i, c in enumerate(cols):
        c0, rest, grow = c[0], [x for x in c[1:] if x not in T.PLAIN], False
        if "年增率" in rest:
            rest, grow = [x for x in rest if x != "年增率"], True
        if first is None:                                                # the balance of payments: item and side in one head
            item, _, side = c0.rpartition("-")
            if item not in T.BOP or side not in T.SIDES:
                continue
            nm = "%s, %s" % (T.BOP[item], T.SIDES[side])
        else:
            nm = first.get(c0)
        if not nm or (grow and not yoy) or any(x not in second for x in rest):
            continue
        x = (nm,) if isinstance(nm, str) else nm
        keep[i] = (", ".join([x[0]] + [second[r] for r in rest] + ([T.YOY] if grow else [])), "Percent" if grow else x[1] if len(x) > 1 else unit, x[2] if len(x) > 2 else cat, grow, [])
    f = "M"
    for row in tab["dataSets"]:
        p = N.period(row[0])
        if not p:
            continue
        f = p[1]
        for i, k in keep.items():
            v = N.num(row[i + 1])
            if v is not None and not (k[3] and v == -100):               # -100.00 stands where the year before is missing
                k[4].append((p[0], v))
    return _filter(N.finish([{"id": "%s.%d" % (e["t"], i + 1), "name": k[0], "unit": k[1], "freq": f, "cat": k[2], "obs": k[4]} for i, k in keep.items()]), e)


TW_AUCTIONS = "https://www.cbc.gov.tw/public/data/OpenData/%E5%9C%8B%E5%BA%AB%E5%B1%80/%E5%82%B5%E5%88%B8%E7%A7%91/Bond-Auction-Results.csv"


def tw_auctions(net, e):
    """Taiwan's Treasury auctions since 2005 (central bank open data): the average yield the winners got, one series a maturity, dated the
    bond's issue day.  A bond's name starts with the year it belongs to ("111-1"): a date a year earlier than that is a typing slip.  Where a
    bond and its later reopening carry the same day, the first sale's yield stays."""
    raw = net.get(TW_AUCTIONS, wall=60)
    try:
        t = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        t = raw.decode("cp950", "replace")
    q = list(csv.reader(io.StringIO(t)))
    head = [N.clean(x) for x in q[0]]
    name, day, yrs, avg, low, high = (head.index(x) for x in ("期別", "發行日期", "年期", "加權平均利率", "最低得標利率", "最高得標利率"))
    by = {}
    for r in q[1:]:
        if len(r) < len(head):
            continue
        m, n = re.fullmatch(r"\s*(\d{2,3})\.(\d{1,2})\.(\d{1,2})\s*", r[day]), N.num(r[yrs])
        v, lo, hi = N.num(r[avg]), N.num(r[low]), N.num(r[high])
        if not m or not n or None in (v, lo, hi) or not lo - 1e-9 <= v <= hi + 1e-9:
            continue
        y, own = int(m.group(1)), re.match(r"\D*(\d{2,3})", r[name])
        y = max(y, int(own.group(1))) if own and int(own.group(1)) - y == 1 else y
        d, again = N.ymd(y + 1911, m.group(2), m.group(3)), not re.match(r"\s*\d", r[name])
        o = by.setdefault(int(n), {})
        if d and not (again and d in o):
            o[d] = v
    return _filter(N.finish([{"id": "AUCTION.%d" % n, "name": "%d year Treasury auction, average yield (by issue day)" % n, "unit": "Percent", "freq": "D", "cat": e["c"], "obs": sorted(o.items())} for n, o in sorted(by.items())]), e)


def tw_dgbas(net, e):
    """Taiwan's statistics office: chosen columns of one table, both sexes together, whole history."""
    cat, want = T.DGBAS[e["t"]]
    d = net.json("https://nstatdb.dgbas.gov.tw/dgbasAll/webMain.aspx?sdmx/%s/%s.1+2+3+4..M.&startTime=1950&endTime=%d" % (e["t"], "+".join(sorted(want, key=int)), date.today().year), wall=90)["data"]
    dims = d["structure"]["dimensions"]
    ser, when = dims["series"], [N.period(x["id"].replace("-M", "M")) for x in dims["observation"][0]["values"]]
    out = []
    for key, s in d["dataSets"][0]["series"].items():
        at = [ser[i]["values"][int(k)]["id"] for i, k in enumerate(key.split(":"))]
        if at[0] not in want or any(x != "1" for x in at[1:]):
            continue
        nm, unit = want[at[0]]
        obs = [(when[int(i)][0], N.num(v[0] if v else None)) for i, v in s["observations"].items() if when[int(i)]]
        out.append({"id": "%s.%s" % (e["t"], at[0]), "name": nm, "unit": unit, "freq": "M", "cat": cat,      # an index of 0 is a month not yet published
                    "obs": [o for o in obs if o[1] is not None and not (unit == "Index" and o[1] == 0)]})
    return _filter(N.finish(out), e)


def boi(net, e):
    """Bank of Israel: chosen series of one dataflow by their codes, whole history."""
    names = {x[0]: x for x in e["ids"]}
    raw = net.text("https://edge.boi.gov.il/FusionEdgeServer/sdmx/v2/data/dataflow/BOI.STATISTICS/%s/1.0/%s?format=csv" % (e["t"], ",".join(names)), wall=120)
    import csv
    acc = {}
    for r in csv.DictReader(io.StringIO(raw)):
        p, v = N.period(r.get("TIME_PERIOD")), N.num(r.get("OBS_VALUE"))
        if r.get("SERIES_CODE") in names and p and v is not None:
            acc.setdefault(r["SERIES_CODE"], [p[1], []])[1].append((p[0], v))
    out = []
    for c, (f, obs) in acc.items():
        out.append({"id": c, "name": names[c][1], "unit": names[c][2], "freq": f, "cat": names[c][3], "obs": obs})
    return N.finish(out)


def il_cbs(net, e):
    """Israel's price index service: every index by its code, all pages."""
    out = []
    for code, name in e["ids"]:
        lev, yoy, page = [], [], 1
        while page < 12:
            d = net.json("https://api.cbs.gov.il/index/data/price?id=%s&format=json&lang=en&PageSize=1000&Page=%d&startPeriod=01-1985" % (code, page))
            m = (d.get("month") or [{}])[0].get("date") or []
            for r in m:
                day = N.ymd(r["year"], r["month"])
                lev.append((day, N.num((r.get("currBase") or {}).get("value"))))
                yoy.append((day, N.num(r.get("percentYear"))))
            pg = d.get("paging") or {}
            if not m or page >= int(pg.get("last_page") or pg.get("lastPage") or 1):
                break
            page += 1
        out.append({"id": str(code) + ".YOY", "name": name + ", change on a year earlier", "unit": "Percent", "freq": "M", "cat": e["c"], "obs": yoy})
        out.append({"id": str(code), "name": name + ", index as published (the base changes)", "unit": "Index", "freq": "M", "cat": e["c"], "obs": lev})
    return N.finish(out)


def flat(net, e):
    """A JSON list of records at one address."""
    d = net.json(e["u"], headers=e.get("h"), wall=120)
    for k in e.get("path") or []:
        d = d[k]
    if e.get("ym"):
        for r in d:
            r["_d"] = "%s-%02d" % (r.get(e["ym"][0]), int(r.get(e["ym"][1]) or 0))
    return _records(d, e, "_d" if e.get("ym") else e["d"], prefix=e["t"])


def csvfile(net, e):
    """A CSV at one address with a header row; `d` names the date column (or [year, month])."""
    import csv
    raw = net.text(e["u"], enc=e.get("enc", "utf-8"), wall=150)
    lines = raw.splitlines()[e.get("skip", 0):]
    rows = list(csv.DictReader(io.StringIO("\n".join(lines)), delimiter=e.get("sep", ",")))
    if isinstance(e["d"], list):
        for r in rows:
            m = str(r.get(e["d"][1]) or "").strip()
            mm = N.MONTHS.get(m.lower()) or (int(m) if m.isdigit() else 0)
            r["_d"] = "%s-%02d" % (str(r.get(e["d"][0]) or "").strip(), mm)
    if not e.get("m"):
        e = dict(e, m={c: c for c in (rows[0] if rows else {}) if c not in (e["d"], "_d") and c})
    return _records(rows, e, "_d" if isinstance(e["d"], list) else e["d"], prefix=e["t"])


def rba(net, e):
    """Reserve Bank of Australia statistical tables (CSV): metadata rows, then dated rows."""
    import csv
    raw = net.text("https://www.rba.gov.au/statistics/tables/csv/%s.csv" % e["t"], enc="utf-8")
    rows = list(csv.reader(io.StringIO(raw)))
    head = {}
    data = []
    for r in rows:
        if not r:
            continue
        k = r[0].strip().lower()
        if k in ("title", "description", "frequency", "type", "units", "source", "publication date", "series id"):
            head[k] = r
        else:
            p = N.period(r[0]) or _dmy(r[0])
            if p:
                data.append((p[0], r))
    ids = head.get("series id") or []
    out = []
    for c in range(1, len(ids)):
        if not ids[c].strip():
            continue
        fr = (head.get("frequency") or [""] * 99)[c].strip()[:1].upper()
        nm = N.clean((head.get("description") or head.get("title"))[c] or head["title"][c])
        obs = [(d if fr in ("D", "W", "") else d[:8] + "01", N.num(r[c]) if c < len(r) else None) for d, r in data]
        out.append({"id": ids[c].strip(), "name": nm, "unit": N.clean((head.get("units") or [""] * 99)[c]), "freq": fr or None, "cat": e["c"], "obs": [o for o in obs if o[1] is not None]})
    return _filter(N.finish(out), e)


def _dmy(s):
    m = re.fullmatch(r"(\d{1,2})-([A-Za-z]{3})-(\d{4})", s.strip())
    return (N.ymd(m.group(3), N.MONTHS[m.group(2).lower()], m.group(1)), "D") if m and m.group(2).lower() in N.MONTHS else None


def bpstat(net, e):
    """Banco de Portugal: a dataset's series as JSON-stat 2."""
    out = []
    u = "https://bpstat.bportugal.pt/data/v1/domains/%s/datasets/%s/?lang=EN&page_size=%d" % (e["dom"], e["t"], e.get("page", 60))
    d = net.json(u)
    out += N.jsonstat(d, title=e.get("n") or d.get("label"), cat=e["c"], prefix="")
    return _filter(out, e)


def ine_es(net, e):
    """Spain's INE: every series of one table, whole history."""
    d = net.json("https://servicios.ine.es/wstempus/js/EN/DATOS_TABLA/%s?tip=AM&nult=%d" % (e["t"], e.get("nult", 600)), wall=150)
    out = []
    for s in d:
        obs, f = [], None
        for r in s.get("Data") or []:
            fk = str(r.get("T3_Periodo") or "")
            y = r.get("Anyo")
            m = re.fullmatch(r"M(\d{2})", fk)
            q = re.fullmatch(r"(?:T|Q)([1-4])", fk) or re.fullmatch(r"QUARTER ([1-4])", fk, re.I)
            if m:
                p, f = N.ymd(y, m.group(1)), "M"
            elif q:
                p, f = N.ymd(y, int(q.group(1)) * 3 - 2), "Q"
            elif fk in ("A", ""):
                p, f = N.ymd(y), "A"
            else:
                p = None
            if p:
                obs.append((p, N.num(r.get("Valor"))))
        out.append({"id": s.get("COD") or N.slugid(s["Nombre"]), "name": N.clean(s["Nombre"]).rstrip(". "), "unit": s.get("T3_Unidad"), "freq": f, "cat": e["c"], "obs": obs})
    return _filter(N.finish(out), e)


def cbs_nl(net, e):
    """Statistics Netherlands (OData 3): typed rows, topics as measures."""
    base = "https://opendata.cbs.nl/ODataApi/odata/%s/" % e["t"]
    props = net.json(base + "DataProperties?$format=json")["value"]
    topics = {p["Key"]: (N.clean(p["Title"]), N.clean(p.get("Unit"))) for p in props if p.get("Type") == "Topic" and p.get("Key")}
    props_title = {p["Key"]: N.clean(p["Title"]) for p in props if p.get("Key")}
    dims = [p["Key"] for p in props if p.get("Type") in ("Dimension", "GeoDimension", "GeoDetail")]
    lab = {d: {r["Key"]: N.clean(r["Title"]) for r in net.json(base + d + "?$format=json&$select=Key,Title")["value"]} for d in dims}
    pick = N.choose([(d, props_title.get(d, d), list(lab[d]), list(lab[d].values())) for d in dims if lab[d]], e.get("smax", 24), e.get("home"))
    cond = ["(%s)" % " or ".join("%s eq '%s'" % (d, k.replace("'", "''")) for k in ks) for d, ks in pick.items() if len(ks) < len(lab[d])]
    cond.append("(substringof('MM',Periods) or substringof('KW',Periods) or substringof('JJ',Periods))")
    rows = net.json(base + "TypedDataSet?$format=json&$filter=" + urllib.parse.quote(" and ".join(cond)), wall=100)["value"]
    acc = {}
    for r in rows:
        p = r.get("Periods") or ""
        m = re.fullmatch(r"(\d{4})(MM|KW|JJ|HJ)(\d{2})", p.strip())
        if not m:
            continue
        y, k, n = m.groups()
        d, fr = {"MM": (N.ymd(y, n), "M") if k == "MM" else None, "KW": (N.ymd(y, int(n) * 3 - 2), "Q") if k == "KW" else None, "JJ": (N.ymd(y), "A"), "HJ": (N.ymd(y, 1 if n == "01" else 7), "S")}[k]
        key = tuple((r.get(x) or "").strip() for x in dims)
        for t in topics:
            v = N.num(r.get(t))
            if v is not None:
                acc.setdefault((t, key, fr), []).append((d, v))
    lab = {d: {k.strip(): v for k, v in m.items()} for d, m in lab.items()}
    best = {}
    for (t, key, fr) in acc:                                             # the finest frequency each series has
        if "MQSA".index(fr) < "MQSA".index(best.get((t, key), "A")) or (t, key) not in best:
            best[(t, key)] = fr
    out = [{"id": "%s.%s" % (e["t"], ".".join([t] + [k for k in key if k])), "name": ", ".join([e["n"], topics[t][0]] + [lab[d].get(k, k) for d, k in zip(dims, key)])[:300], "unit": topics[t][1] or None, "freq": fr, "cat": e["c"], "obs": acc[(t, key, fr)]}
           for (t, key), fr in best.items()]
    return _filter(N.finish(out), e)


CBR_EN = {
    # the Bank of Russia writes its column heads in Russian; only heads named here are kept
    2: "up to 30 days, demand included", 4: "31 to 90 days", 5: "91 to 180 days", 6: "181 days to 1 year", 7: "up to 1 year, demand included", 9: "1 to 3 years", 10: "over 3 years", 11: "over 1 year", 110: "all terms",
    1: "demand", 12: "total", 13: "M0", 14: "transferable deposits of other financial organisations", 15: "transferable deposits of companies", 16: "transferable deposits of households",
    20: "other deposits of other financial organisations", 21: "other deposits of companies", 22: "other deposits of households", 24: "foreign currency deposits of other financial organisations",
    25: "foreign currency deposits of companies", 26: "foreign currency deposits of households", 27: "deposit and savings certificates",
    28: "balance", 29: "exports", 30: "imports", 31: "receivable", 32: "payable", 33: "net acquisition of financial assets", 34: "net incurrence of liabilities", 35: "total", 36: "in roubles", 40: "in foreign currency",
    101: "roubles per US dollar", 102: "roubles per euro", 103: "roubles per yuan", 107: ""}
CBR_UNIT = {1: "Percent a year", 2: "Percent", 3: "Roubles, billions", 4: "US dollars, millions", 5: "Months", 6: "Roubles, millions", 7: "Number", 9: "Points", 10: "Roubles"}


def cbr(net, e):
    """Bank of Russia data service: one dataset, all its elements, whole history.  The service dates a month or a quarter by the day after it
    ends, and a stock by the first day of the next month, so every date goes back one period.  Running totals ("Jan - Feb") are left out."""
    d = net.json("https://www.cbr.ru/dataservice/data?y1=1990&y2=2100&publicationId=%s&datasetId=%s%s" % (e["p"], e["t"], ("&measureId=%s" % e["me"]) if e.get("me") else ""))
    out = {}
    for r in d.get("RawData") or []:
        v, dt, lab = N.num(r.get("obs_val")), str(r.get("date") or "")[:10], N.clean(r.get("dt"))
        el = r.get("element_id")
        if v is None or not re.fullmatch(r"\d{4}-\d{2}-01", dt) or (el is not None and el not in CBR_EN):
            continue
        if re.fullmatch(r"(I|II|III|IV) \S+ \d{4}", lab):
            f, back = "Q", 3
        elif re.fullmatch(r"\S+ \d{4}|\d{2}\.\d{2}\.\d{4}", lab) and r.get("periodicity") == "month":
            f, back = "M", 1
        else:
            continue
        n = int(dt[:4]) * 12 + int(dt[5:7]) - 1 - back
        out.setdefault((el, f), [r.get("unit_id"), []])[1].append((N.ymd(n // 12, n % 12 + 1), v))
    rows = []
    for (el, f), (u, obs) in out.items():
        nm = CBR_EN.get(el) or ""
        rows.append({"id": "%s%s" % (e["t"], ".%s" % el if el is not None else ""), "name": e["n"] + (", " + nm if nm and not (nm == "total" and e.get("notot")) else ""), "unit": CBR_UNIT.get(u), "freq": f, "cat": e["c"], "obs": obs})
    return _filter(N.finish(rows), e)


NBU_HOW = {"PCCM_": ("change on a year earlier", "YOY"), "PCPM_": ("change on a month earlier", "MOM"), "PCCP_": ("year to date, change on a year earlier", "YTD"), "PC_C_3": ("real change on a year earlier", "YOY")}
NBU_CPI = {"01": "food and non-alcoholic drinks", "02": "alcohol and tobacco", "03": "clothing and footwear", "04": "housing, water, electricity and gas", "05": "furnishings and household equipment", "06": "health",
           "07": "transport", "08": "communication", "09": "recreation and culture", "10": "education", "11": "restaurants and hotels", "12": "miscellaneous goods and services"}
NBU_IND = {"BCDE": "industry", "B": "mining", "C": "manufacturing", "D": "electricity and gas"}


def nbu_rows(t, rows):
    """One answer of Ukraine's central bank directory -> [(id, name, unit, frequency, value)], the whole country only."""
    out = []
    for r in rows:
        v, how, api = N.num(r.get("value")), r.get("tzep"), r.get("id_api") or ""
        nm = N.clean(r.get("txten")).rstrip(". ")
        if v is None or v == -99 or not nm:                             # -99 stands where a figure is not out yet
            continue
        nm = nm[:1].upper() + nm[1:]
        if t == "inflation":
            if r.get("ku") not in (None, "NULL") or how not in ("PCCM_", "PCPM_"):
                continue
            if api == "prices_price_ppi_":
                if r.get("mcrk110") not in NBU_IND:
                    continue
                key, nm = "PPI." + r["mcrk110"], "Producer prices, " + NBU_IND[r["mcrk110"]]
            elif r.get("mcrd081") == "Total":
                key, nm = ("CORE", "Core consumer prices") if api == "prices_price_ci_" else ("CPI", "Consumer prices")
            elif r.get("mcrd081") in NBU_CPI and api == "prices_price_cpi_":
                key, nm = "CPI." + r["mcrd081"], "Consumer prices, " + NBU_CPI[r["mcrd081"]]
            else:
                continue
            out.append((key + "." + NBU_HOW[how][1], nm + ", " + NBU_HOW[how][0], "Percent", v))
        elif t == "activity":
            if r.get("mcrk110") != "TOTAL" or r.get("mcr210i") not in ("TOTAL", None):
                continue
            if how in ("PCCM_", "PCPM_", "PCCP_"):                      # written as an index, the period before = 100
                out.append((api.strip("_") + "." + NBU_HOW[how][1], nm + ", " + NBU_HOW[how][0], "Percent", round(v - 100, 4)))
        elif t == "gdp":
            if r.get("mcrk110") != "TOTAL" or not re.match(r"ea_gdp_es_", api):
                continue
            if how == "PC_C_3":
                out.append((api + ".YOY", nm + ", " + NBU_HOW[how][0], "Percent", v))
            elif how == "F_":
                out.append((api, nm + ", current prices", "Hryvnias, millions", v))
        elif t == "wages":
            if api == "lmss_fund_pay_wage" and how == "N_ONE" and r.get("mcrk110") == "TOTAL" and v > 0:
                out.append((api, nm, "Hryvnias", v))
        elif t == "monetary":
            if r.get("k076") == "Total" and api in ("M0", "M1", "M2", "M3"):
                out.append((api, nm if api == "M0" else "Money supply " + api, "Hryvnias, millions", v))
        elif t == "res":
            out.append((api, nm, "US dollars, millions", v))
        elif t == "key":
            out.append((api, nm + ", on the first of the month", "Percent", v))
        elif t == "survey":
            if how == "index" and (api == "m_survey_BAEI" or re.match(r"m_survey_DI_sector_|m_survey_[^_]*$", api)):
                out.append((api, "Business activity expectations index" + ("" if "BAEI" in nm else ", " + nm.lower()), "Points", v))
    return out


NBU_ASK = {
    # what we call it: (directory, its question, first year, months between dates, months a date is set back).  The bank dates a month, a quarter and
    # a stock by the first day after it (its January 2010 row holds December 2009's 12.3% inflation), so all but the policy rate go back.
    "inflation": ("inflation?period=m&date=%Y%m", 2008, 1, 1), "activity": ("economicactivity?period=m&date=%Y%m", 2011, 1, 1), "gdp": ("economicactivity?period=q&date=%Y%m", 2010, 3, 3),
    "wages": ("labormarket?period=m&date=%Y%m", 2010, 1, 1), "monetary": ("monetary?date=%Y%m01", 2003, 1, 1), "res": ("res?date=%Y%m", 2003, 1, 1), "key": ("key?date=%Y%m01", 2000, 1, 0), "survey": ("survey?period=m&date=%Y%m01", 2019, 1, 1)}


def nbu(net, e, today=None):
    """National Bank of Ukraine: a directory answers one date at a time, so the whole history is read once and the last months after that."""
    q, first, step, back = NBU_ASK[e["t"]]
    t = today or date.today()
    last = t.year * 12 + t.month - 1
    start = first * 12 if not e.get("have") else last - (14 if step == 1 else 30)
    acc = {}
    for n in range(start - start % step, last + 1, step):
        rows = net.json("https://bank.gov.ua/NBUStatService/v1/statdirectory/" + q.replace("%Y", "%04d" % (n // 12)).replace("%m", "%02d" % (n % 12 + 1)) + "&json")
        m = n - back
        for i, nm, u, v in nbu_rows(e["t"], rows if isinstance(rows, list) else []):
            acc.setdefault(i, [nm, u, []])[2].append((N.ymd(m // 12, m % 12 + 1), v))
            acc[i][0] = nm
    return _filter(N.finish([{"id": "%s.%s" % (e["t"], i), "name": nm, "unit": u, "freq": "Q" if step == 3 else "M", "cat": e["c"], "obs": o} for i, (nm, u, o) in acc.items()], min_obs=4), e)


MOSPI = {
    # India's statistics ministry: {read: [(path, fixed parameters, first year of the base)]}, newest base last so it wins
    "cpi": ("cpi/getCPIIndex", [({"base_year": "2012", "series": "Current"}, 2013, 2025), ({"base_year": "2024"}, 2026, 2100)]),
    "iip": ("iip/getIIPMonthly", [({"base_year": "2011-12", "type": "General"}, 2012, 2100), ({"base_year": "2022-23", "type": "General"}, 2023, 2100)]),
}


def mospi(net, e):
    """India's MOSPI service, a year at a time: all India, urban and rural together, the headline groups."""
    path, bases = MOSPI[e["t"]]
    acc, bad = {}, []
    this = date.today().year
    for fixed, y0, y1 in bases:
        for y in range(y0, min(y1, this) + 1):
            page = 1
            while page < 20:
                q = dict(fixed, year=y, Format="JSON", limit=100, page=page)
                if e["t"] == "cpi":
                    q.update(sector_code=3, state_code=99)
                try:
                    d = net.json("https://api.mospi.gov.in/api/%s?%s" % (path, urllib.parse.urlencode(q)), tries=2)
                except (RuntimeError, ValueError) as ex:
                    bad.append("%s %s: %s" % (fixed["base_year"], y, str(ex)[:60]))
                    break
                rows = d.get("data") or []
                for r in rows:
                    if str(r.get("state") or "All India") != "All India" or str(r.get("sector") or "Combined") != "Combined":
                        continue
                    m = N.MONTHS.get(str(r.get("month") or "").strip().lower())
                    p = N.ymd(r.get("year") or y, m) if m else None
                    if not p:
                        continue
                    lab = [N.clean(r[k]) for k in ("type", "category", "majorgroup", "major_group", "group", "subgroup", "sub_group", "sub_category", "item") if r.get(k)]
                    lab = [x for i, x in enumerate(lab) if x and x not in lab[:i]]
                    for col, nm, un in (("index", "index", "Index"), ("index_value", "index", "Index"), ("inflation", "change on a year earlier", "Percent"), ("growth_rate", "change on a year earlier", "Percent")):
                        v = N.num(r.get(col))
                        if v is not None:
                            acc.setdefault((fixed["base_year"], nm, un, tuple(lab)), {})[p] = v
                if len(rows) < 100:
                    break
                page += 1
    if not acc:
        raise RuntimeError("no rows; " + "; ".join(bad[:3]))
    ttl = {"cpi": "Consumer price index", "iip": "Index of industrial production"}[e["t"]]
    out = {}
    for (base, nm, un, lab), o in acc.items():
        key = (nm, lab) if un == "Percent" else (nm, lab, base)           # a yearly change joins across bases, an index does not
        s = out.setdefault(key, {"id": N.slugid(".".join([e["t"], "yoy" if un == "Percent" else "idx" + base.replace("-", "")] + list(lab)))[:120], "name": ", ".join([ttl] + list(lab) + [nm + ("" if un == "Percent" else " (%s = 100)" % base)]), "unit": un, "freq": "M", "cat": e["c"], "obs": []})
        s["obs"] += list(o.items())
    return _filter(N.finish(list(out.values())), dict(e, max=e.get("max", 120)))


def riksbank(net, e):
    out = []
    for sid, name in e["ids"]:
        d = net.json("https://api.riksbank.se/swea/v1/Observations/%s/1985-01-01/2100-12-31" % sid)
        out.append({"id": sid, "name": name, "unit": e.get("unit"), "freq": "D", "cat": e["c"], "obs": [(r["date"], N.num(r["value"])) for r in d]})
    return N.finish(out)


def wb_gem(net, e):
    """World Bank Global Economic Monitor (source 15): one indicator, every country it covers, monthly."""
    out, page = {}, 1
    names = {}
    while page < 30:
        d = net.json("https://api.worldbank.org/v2/country/all/indicator/%s?source=15&format=json&per_page=20000&page=%d&date=%s" % (e["t"], page, "1987Q1:2100Q4" if e.get("q") else "1987M01:2100M12"), wall=120)
        for r in d[1] or []:
            v, p = N.num(r.get("value")), N.period(r.get("date"))
            if v is not None and p:
                c = r.get("countryiso3code") or r["country"]["id"]
                names[c] = r["country"]["value"]
                out.setdefault(c, []).append((p[0], v))
        if page >= int(d[0].get("pages") or 1):
            break
        page += 1
    return N.finish([{"id": "%s.%s" % (e["t"], c), "name": "%s, %s" % (e["n"], names[c]), "unit": e.get("unit"), "freq": "Q" if e.get("q") else "M", "cat": e["c"], "obs": o} for c, o in out.items()])


def xlsx_rows(raw, sheet=None):
    """First (or named) sheet of an xlsx -> rows of cell values, blanks kept in place (stdlib only)."""
    z = zipfile.ZipFile(io.BytesIO(raw))
    ss = []
    if "xl/sharedStrings.xml" in z.namelist():
        t = z.read("xl/sharedStrings.xml").decode("utf-8", "replace")
        ss = [N.html_unescape("".join(re.findall(r"<t[^>]*>([^<]*)</t>", x))) for x in re.findall(r"<si>(.*?)</si>", t, re.S)]
    wb = z.read("xl/workbook.xml").decode("utf-8", "replace")
    rel = dict(re.findall(r'<Relationship\b(?=[^>]*Id="([^"]+)")(?=[^>]*Target="([^"]+)")', z.read("xl/_rels/workbook.xml.rels").decode("utf-8", "replace")))
    sheets = []
    for m in re.finditer(r"<sheet\b([^>]*)/>", wb):
        a = dict(re.findall(r'([\w:]+)="([^"]*)"', m.group(1)))
        sheets.append((N.html_unescape(a.get("name", "")), rel.get(a.get("r:id"), "")))
    path = next((p for n, p in sheets if sheet and re.search(sheet, n, re.I)), None if sheet else sheets[0][1])
    if path is None:
        raise ValueError("no sheet like %s in %s" % (sheet, [n for n, _ in sheets][:12]))
    x = z.read(("xl/" + path) if not path.startswith("/") else path[1:]).decode("utf-8", "replace")
    out = []
    for rm in re.finditer(r"<row\b[^>]*?(?:/>|>(.*?)</row>)", x, re.S):
        row = []
        for cm in re.finditer(r'<c\b([^>]*?)(?:/>|>(.*?)</c>)', rm.group(1) or "", re.S):
            a = dict(re.findall(r'(\w+)="([^"]*)"', cm.group(1)))
            col = 0
            for ch in re.match(r"[A-Z]+", a.get("r", "A")).group(0):
                col = col * 26 + ord(ch) - 64
            while len(row) < col - 1:
                row.append(None)
            body = cm.group(2) or ""
            v = re.search(r"<v>([^<]*)</v>", body)
            if a.get("t") == "s" and v:
                row.append(ss[int(v.group(1))])
            elif a.get("t") == "inlineStr":
                row.append(N.html_unescape("".join(re.findall(r"<t[^>]*>([^<]*)</t>", body))))
            else:
                row.append(N.html_unescape(v.group(1)) if v else None)
        out.append(row)
    return out


def pinksheet(net, e):
    """World Bank commodity prices (the Pink Sheet), monthly since 1960: the workbook's address is on the commodity page."""
    page = net.text("https://www.worldbank.org/en/research/commodity-markets")
    m = re.search(r'https?://[^"\']*CMO-Historical-Data-Monthly\.xlsx', page)
    if not m:
        raise RuntimeError("the commodity page no longer links the monthly workbook")
    raw = net.get(m.group(0), wall=120)
    out = []
    for sheet, cat in (("Monthly Prices", "commodities"), ("Monthly Indices", "commodity-indexes")):
        rows = xlsx_rows(raw, sheet)
        first = next(i for i, r in enumerate(rows) if r and re.fullmatch(r"\d{4}M\d{2}", str(r[0] or "")))
        width = max(len(r) for r in rows[first:first + 5])
        names = [""] * width
        units = [None] * width
        for r in rows[max(0, first - 6):first]:
            for c in range(1, min(width, len(r))):
                t = N.clean(r[c])
                if not t:
                    continue
                if t.startswith("("):
                    units[c] = t.strip("()")
                elif not re.fullmatch(r"[A-Z0-9_]+", t) or sheet.endswith("Indices"):
                    names[c] = t.rstrip("*").strip()
        for c in range(1, width):
            if not names[c]:
                continue
            obs = [(N.period(r[0])[0], N.num(r[c]) if c < len(r) else None) for r in rows[first:] if r and N.period(r[0])]
            out.append({"id": N.slugid(("index_" if sheet.endswith("Indices") else "") + names[c]).lower(), "name": names[c] + (" price index" if sheet.endswith("Indices") else ", monthly price"), "unit": units[c] or ("Index, 2010 = 100" if sheet.endswith("Indices") else None), "freq": "M", "cat": cat, "obs": [o for o in obs if o[1] is not None]})
    return N.finish(out)


READ = {k: v for k, v in list(globals().items()) if callable(v) and k in (
    "px", "dst", "cso", "sdmx", "insee", "ons", "estat_dash", "bcrp", "bcra", "ar_series", "ibge", "ipea", "opendosm", "singstat", "tw_cbc", "il_cbs", "flat",
    "csvfile", "rba", "bpstat", "ine_es", "cbs_nl", "cbr", "riksbank", "wb_gem", "pinksheet", "sdx", "mospi", "boi", "nbu", "tw_dgbas", "tw_auctions")}

import ns_more as M  # noqa: E402 - they use this module's workbook reader
import ns_world as WD  # noqa: E402
READ.update(M.READ)
READ.update(WD.READ)
stamp = WD.stamp
