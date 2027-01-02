"""ops 10702 (watchlist task, read only): still-blank ECONOMICS rows searched at national statistics offices and central
banks that publish free, keyless data with a search interface.

Khalid Dec 20 20:54 / 20:56 UTC: "are you sure fred, ecb and other government agencies dont reliese them for free?" and
"If there any other free gov sources that release them data we can add them anr wite them to my system".
Publishers asked, each by the row's real indicator name:
  FI  Statistics Finland (pxdata.stat.fi PxWeb: table search, then the table's last periods)
  SG  Singapore Department of Statistics (tablebuilder.singstat.gov.sg: resource search, then table data)
  AU  Australian Bureau of Statistics (data.api.abs.gov.au SDMX: dataflow names, then last observations)
  GB  Office for National Statistics (api.beta.ons.gov.uk search, then the time series' data)
  JP  Bank of Japan (stat-search.boj.or.jp API: series names per database, then data)
A candidate counts when its name shares an indicator word and one of its last three values (level or the change the
row's name asks for, units 10^3k for big figures) equals TradingView's figure.  Each row keeps what the publisher
offered for the per-row reason.  Embeds pack "n702"."""
import importlib.util as iu
import json
import pathlib
import re
import sys
import time
import urllib.parse

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def load(path, name):
    spec = iu.spec_from_file_location(name, ROOT / path)
    m = iu.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


M = load("aws/ops/STAGED/ops_10373_econ_free_match2.py", "m73")
A = load("aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py", "embedmod")
STOP = set("the of and in to from rate index total change s a by n yoy mom qoq".split())
LOG = []


def words(s):
    return {x for x in re.split(r"[^a-z0-9]+", (s or "").lower()) if x and len(x) > 2 and x not in STOP}


def jget(url, data=None, headers=None, timeout=60):
    return json.loads(M.get(url, data=data, headers=headers, timeout=timeout))


def ind_of(desc):
    return re.sub(r"^(United Kingdom|[A-Z][a-z]+)\s", "", desc)


# ---------------------------------------------------------------- Statistics Finland (PxWeb)
def statfin(ind):
    base = "https://pxdata.stat.fi/PxWeb/api/v1/en/StatFin"
    out = {}
    try:
        tabs = jget(base + "?query=" + urllib.parse.quote(ind))
    except Exception as ex:  # noqa: BLE001
        LOG.append("statfin search %s: %r" % (ind, ex))
        return out
    for t in tabs[:6]:
        path = "/".join(x for x in (t.get("path") or "").split("/") if x)
        url = "%s/%s/%s" % (base, path, t.get("id"))
        try:
            meta = jget(url)
            q = []
            cells = 1
            for v in meta.get("variables") or []:
                vals = v.get("values") or []
                if v.get("time") or re.search(r"month|quarter|year|kuukausi|vuosi", v.get("code", ""), re.I):
                    q.append({"code": v["code"], "selection": {"filter": "top", "values": ["16"]}})
                else:
                    keep = vals if len(vals) <= 40 else vals[:40]
                    cells *= max(1, len(keep))
                    q.append({"code": v["code"], "selection": {"filter": "item", "values": keep}})
            if cells > 4000:
                continue
            body = json.dumps({"query": q, "response": {"format": "json-stat2"}}).encode()
            d = jget(url, data=body, headers={"Content-Type": "application/json"})
            out.update(parse_jsonstat2(d, "statfin:%s/%s" % (path, t.get("id")), t.get("text") or ""))
        except Exception as ex:  # noqa: BLE001
            LOG.append("statfin table %s: %r" % (t.get("id"), ex))
    return out


def parse_jsonstat2(d, prefix, label):
    ids, size, dim, val = d.get("id") or [], d.get("size") or [], d.get("dimension") or {}, d.get("value") or []
    if not ids:
        return {}
    cats = []
    for name in ids:
        idx = dim[name]["category"].get("index")
        order = sorted(idx, key=lambda c: idx[c]) if isinstance(idx, dict) else list(idx or [])
        lab = dim[name]["category"].get("label") or {}
        cats.append([(c, lab.get(c, c)) for c in order])
    roles = d.get("role") or {}
    tname = (roles.get("time") or [None])[0] or next((n for n in ids if re.search(r"month|quarter|year|time|kuukausi|vuosi", n, re.I)), ids[-1])
    tpos = ids.index(tname)
    mult, acc = [], 1
    for s in reversed(size):
        mult.insert(0, acc)
        acc *= s
    out = {}
    items = val.items() if isinstance(val, dict) else enumerate(val)
    for flat, v in items:
        if v is None:
            continue
        flat = int(flat)
        coord = [(flat // mult[k]) % size[k] for k in range(len(size))]
        key = ".".join(cats[k][coord[k]][0] for k in range(len(ids)) if k != tpos)
        title = label + " | " + " | ".join(cats[k][coord[k]][1] for k in range(len(ids)) if k != tpos and size[k] > 1)
        p = cats[tpos][coord[tpos]][0]
        p = re.sub(r"^(\d{4})M(\d{2})$", r"\1-\2", p)
        p = re.sub(r"^(\d{4})Q(\d)$", r"\1-Q\2", p)
        try:
            out.setdefault(prefix + ":" + key, {"title": title[:300], "pts": []})["pts"].append((M.period(p) or p, float(v)))
        except (TypeError, ValueError):
            pass
    return out


# ---------------------------------------------------------------- SingStat
def singstat(ind):
    out = {}
    try:
        d = jget("https://tablebuilder.singstat.gov.sg/api/table/resourceid?keyword=%s&searchOption=all" % urllib.parse.quote(ind),
                 headers={"Accept": "application/json"})
    except Exception as ex:  # noqa: BLE001
        LOG.append("singstat search %s: %r" % (ind, ex))
        return out
    recs = ((d.get("Data") or {}).get("records") or [])[:5]
    for rec in recs:
        rid = rec.get("id")
        try:
            t = jget("https://tablebuilder.singstat.gov.sg/api/table/tabledata/%s?limit=60" % rid, headers={"Accept": "application/json"})
            data = t.get("Data") or {}
            for row in data.get("row") or []:
                pts = []
                for c in row.get("columns") or []:
                    try:
                        pts.append((M.period(re.sub(r"^(\d{4}) (\d)Q$", r"\1-Q\2", re.sub(r"^(\d{4}) ([A-Z][a-z]{2})$", lambda m: "%s-%02d" % (
                            m.group(1), "JanFebMarAprMayJunJulAugSepOctNovDec".index(m.group(2)) // 3 + 1), c.get("key", "")))) or c.get("key"), float(c.get("value"))))
                    except (TypeError, ValueError, AttributeError):
                        pass
                out["singstat:%s:%s" % (rid, row.get("seriesNo"))] = {"title": "%s | %s" % (data.get("title", ""), row.get("rowText", "")), "pts": sorted(pts)}
        except Exception as ex:  # noqa: BLE001
            LOG.append("singstat table %s: %r" % (rid, ex))
    return out


# ---------------------------------------------------------------- ABS
_ABS = {"flows": None}


def abs_(ind):
    out = {}
    if _ABS["flows"] is None:
        try:
            d = jget("https://data.api.abs.gov.au/rest/dataflow/ABS?detail=allstubs", headers={"Accept": "application/vnd.sdmx.structure+json"})
            _ABS["flows"] = [(f["id"], f.get("name") or "") for f in ((d.get("data") or {}).get("dataflows") or [])]
        except Exception as ex:  # noqa: BLE001
            LOG.append("abs flows: %r" % ex)
            _ABS["flows"] = []
    iw = words(ind)
    fl = sorted(((len(iw & words(n)), i, n) for i, n in _ABS["flows"]), reverse=True)
    for hit, fid, name in fl[:3]:
        if not hit:
            break
        try:
            raw = M.get("https://data.api.abs.gov.au/rest/data/ABS,%s/all?lastNObservations=16&format=csvfilewithlabels" % fid, timeout=90).decode("utf-8", "replace")
            import csv
            import io
            for row in csv.DictReader(io.StringIO(raw)):
                key = ".".join(v.split(":")[0] for k, v in row.items() if k not in ("TIME_PERIOD: Time Period", "OBS_VALUE", "DATAFLOW") and ":" in k
                               and not k.startswith("OBS_") and not k.startswith("TIME") and k.split(":")[0] not in ("UNIT_MEASURE", "UNIT_MULT", "OBS_STATUS", "OBS_COMMENT", "DECIMALS"))
                title = name + " | " + " | ".join(v.split(": ", 1)[-1] for k, v in row.items() if ":" in str(v) and not k.startswith("TIME") and not k.startswith("OBS"))
                tp = row.get("TIME_PERIOD: Time Period") or row.get("TIME_PERIOD") or ""
                try:
                    out.setdefault("abs:%s:%s" % (fid, key), {"title": title[:300], "pts": []})["pts"].append((M.period(tp) or tp, float(row.get("OBS_VALUE"))))
                except (TypeError, ValueError):
                    pass
        except Exception as ex:  # noqa: BLE001
            LOG.append("abs data %s: %r" % (fid, ex))
    return out


# ---------------------------------------------------------------- ONS
def ons(ind):
    out = {}
    try:
        d = jget("https://api.beta.ons.gov.uk/v1/search?q=%s&content_type=timeseries&limit=10" % urllib.parse.quote(ind))
    except Exception as ex:  # noqa: BLE001
        LOG.append("ons search %s: %r" % (ind, ex))
        return out
    for it in (d.get("items") or [])[:6]:
        uri = it.get("uri")
        if not uri:
            continue
        try:
            t = jget("https://www.ons.gov.uk%s/data" % uri)
            for freq in ("months", "quarters", "years"):
                pts = []
                for o in t.get(freq) or []:
                    try:
                        dt = o.get("date", "")
                        dt = re.sub(r"^(\d{4}) ([A-Z]{3})$", lambda m: "%s-%02d" % (m.group(1), "JANFEBMARAPRMAYJUNJULAUGSEPOCTNOVDEC".index(m.group(2)) // 3 + 1), dt)
                        dt = re.sub(r"^(\d{4}) (Q\d)$", r"\1-\2", dt)
                        pts.append((M.period(dt) or dt, float(o.get("value"))))
                    except (TypeError, ValueError):
                        pass
                if pts:
                    out["ons:%s:%s" % (it.get("cdid") or uri, freq)] = {"title": (t.get("description") or {}).get("title", it.get("title", ""))[:300], "pts": sorted(pts)[-24:]}
                    break
        except Exception as ex:  # noqa: BLE001
            LOG.append("ons data %s: %r" % (uri, ex))
    return out


# ---------------------------------------------------------------- Bank of Japan
_BOJ = {"meta": None}
BOJ_DBS = ("MD01", "MD02", "MD11", "MD13", "MD14", "FM01", "FM02", "FM08", "LA01", "LA02", "BP01", "PR01", "PR02", "CO", "IR01", "IR02")


def boj(ind):
    out = {}
    if _BOJ["meta"] is None:
        meta = []
        for db in BOJ_DBS:
            try:
                d = jget("https://www.stat-search.boj.or.jp/api/v1/getMetadata?format=json&lang=en&db=%s" % db)
                for s in (d.get("RESULTSET") or []):
                    if s.get("SERIES_CODE"):
                        meta.append((db, s["SERIES_CODE"], s.get("NAME_OF_TIME_SERIES") or "", s.get("LAST_UPDATE") or ""))
            except Exception as ex:  # noqa: BLE001
                LOG.append("boj meta %s: %r" % (db, ex))
        _BOJ["meta"] = meta
    iw = words(ind)
    ranked = sorted(((len(iw & words(n)), db, c, n) for db, c, n, _ in _BOJ["meta"]), reverse=True)[:12]
    for hit, db, code, name in ranked:
        if not hit:
            break
        try:
            d = jget("https://www.stat-search.boj.or.jp/api/v1/getDataCode?format=json&lang=en&db=%s&code=%s&startDate=202301" % (db, code))
            for s in d.get("RESULTSET") or []:
                vals = (s.get("VALUES") or {})
                pts = []
                for dt, v in zip(vals.get("SURVEY_DATES") or [], vals.get("VALUES") or []):
                    try:
                        dt = str(dt)
                        pts.append(("%s-%s-01" % (dt[:4], dt[4:6] if len(dt) >= 6 else "01"), float(v)))
                    except (TypeError, ValueError):
                        pass
                out["boj:%s:%s" % (db, code)] = {"title": name[:300], "pts": pts}
        except Exception as ex:  # noqa: BLE001
            LOG.append("boj data %s: %r" % (code, ex))
    return out


PUB = {"FI": ("Statistics Finland", statfin), "SG": ("Singapore Department of Statistics", singstat), "AU": ("Australian Bureau of Statistics", abs_),
       "GB": ("Office for National Statistics", ons), "JP": ("Bank of Japan", boj)}


def main():
    from ops_report import report
    rows = json.loads((ROOT / "aws/ops/STAGED/ops_10702_rows.json").read_text())
    t0 = time.time()
    with report("ops_10702_econ_national_publishers") as r:
        res = {}
        for i, row in sorted(rows.items()):
            cc = i.split(":")[1][:2]
            if cc not in PUB or time.time() - t0 > 3000:
                continue
            desc, tvv = row.get("desc") or "", row.get("tvv")
            pub, fn = PUB[cc]
            ind = re.sub(r"\b(YoY|MoM|QoQ)\b", "", ind_of(desc)).strip()
            pool = fn(ind) if tvv is not None else {}
            iw = words(ind)
            found = []
            for sid, s in pool.items():
                hit = len(iw & words(s["title"]))
                pts = sorted(p for p in s["pts"] if p[0] and re.match(r"^\d{4}-\d{2}-\d{2}$", str(p[0])))
                if not hit or len(pts) < 3:
                    continue
                for how in M.wants(desc):
                    j = M.judge(M.transform(pts, how), tvv, {}, None)
                    if j:
                        found.append({"tier": "exact" if j[0] >= 3 else "lag", "sid": sid, "title": s["title"][:160], "how": how, "scale": j[1],
                                      "last": j[2], "value": round(j[3], 4), "hit": hit, "r": (j[0], hit)})
            found.sort(key=lambda z: z["r"], reverse=True)
            for f in found:
                f.pop("r")
            newest = max((max((p[0] for p in s["pts"] if p[0]), default="") for s in pool.values()), default="")
            res[i] = {"desc": desc, "tvv": tvv, "publisher": pub, "seen": len(pool), "newest": newest, "found": found[:3],
                      "titles": sorted({s["title"][:70] for s in pool.values()})[:4]}
        n = sum(1 for v in res.values() if v["found"])
        r.kv(rows=len(res), with_match=n, elapsed_s=int(time.time() - t0), log_lines=len(LOG))
        for line in LOG[:40]:
            r.log("note: " + line[:200])
        for i, v in sorted(res.items()):
            f = (v["found"] or [None])[0]
            r.log("%-5s %-18s %-40s tv %s | %s seen %d | %s" % (f["tier"] if f else "none", i, v["desc"][:40], v["tvv"], v["publisher"][:22], v["seen"],
                                                              ("%s %s x%s %s=%s %s" % (f["sid"][:60], f["how"], f["scale"], f["last"], f["value"], f["title"][:70])) if f else "; ".join(v["titles"])[:150]))
        A.embed(r, "n702", res)
        r.ok("%d of %d rows have an equal value at their national publisher" % (n, len(res)))


if __name__ == "__main__":
    main()
