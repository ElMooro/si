"""ops 10320 - READ-ONLY. Khalid, 2026-12-18 14:51 UTC: "Make sure to map all the free ones. Thats why i told you
yesterday we had a wrong mapping for the missing ones more than anything".

ops 10318 matched only 67 of the 1,018 blank ECONOMICS rows to series the system already serves (World Bank, IMF
DataMapper, the search library). This probe measures two free sources that carry the rest of those measures for most
countries, before any of them is wired into the series service:

  IMF  the IMF's own SDMX service (api.imf.org, free, no key; the series service already reads 4 of its flows):
       every flow whose name fits a blank measure (monetary statistics for M0 / central bank balance sheet / loans,
       reserves for gold and FX reserves, trade in goods, interest rates, labour, industrial production, prices ...).
       Each blank row is compared with the series of its own country whose indicator name carries the row's measure,
       as level (also in thousands / millions / billions) or as YoY / MoM / QoQ.
  DBN  DBnomics (api.db.nomics.world, free, no key; mirrors ~90 official providers: national statistics offices and
       central banks, ILO, BIS, OECD, Eurostat, IMF): search by the row's own TradingView description, then the same
       value check on the matching series.

Only rows TradingView's public scanner gives a value for are tried (the 10318 pack). Writes nothing but its report.
"""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import importlib.util
import json
import re
import sys
import time
import urllib.parse
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, str(ROOT / rel))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


M = _load("ops10318", "aws/ops/STAGED/ops_10318_blank_rows_free_match.py")
A = M.A
T0 = time.time()
BUDGET_S = 52 * 60
IMF = "https://api.imf.org/external/sdmx/2.1"
DBN = "https://api.db.nomics.world/v22"
FLOW_RX = re.compile(r"(MFS|IRFCL|ITG|IMTS|DOT|MCDREO|IL|CPI|PPI|PI|LS|QNEA|ANEA|IP|ER|BOP|GFS|FSI|NEA|PCPS|IFS|EXR|IR)", re.I)
NAME_RX = re.compile(r"monetary|money|reserve|trade|interest|labou?r|employ|industr|production|price|exchange rate|"
                     r"national accounts|gdp|balance of payments|financial soundness|credit|bank", re.I)


MORE = {"monthly gdp": ["economic activity", "gdp", "gross domestic product"],
        "changes in inventories": ["changes in inventories", "change in inventories"],
        "bankruptcies": ["bankruptcies", "insolvencies"], "total vehicle sales": ["vehicle sales", "motor vehicle sales"],
        "banks balance sheet": ["total assets banks", "other depository corporations assets", "banks total assets"],
        "food inflation": ["food"], "gdp from manufacturing": ["manufacturing"], "zew economic sentiment index": ["zew"]}


def left():
    return BUDGET_S - (time.time() - T0)


def get(url, timeout=90, accept=None):
    h = {"Accept": accept} if accept else None
    for k in range(3):
        try:
            return M.http(url, headers=h, timeout=timeout)
        except Exception as e:  # noqa: BLE001
            code = getattr(e, "code", None)
            if code in (400, 404) or k == 2:
                raise
            time.sleep(3 + 4 * k)


def tag(el):
    return el.tag.rsplit("}", 1)[-1]


def concept_of(desc, country):
    c = (desc or "")
    if country and c.lower().startswith(country.lower()):
        c = c[len(country):]
    c = re.sub(r"\s+", " ", c).strip().lower()
    return c


def variants(concept):
    base = re.sub(r"\b(yoy|mom|qoq)\b", "", concept).strip()
    v = M.SYN.get(concept) or M.SYN.get(base) or MORE.get(base) or [base]
    return [M.toks(x) for x in v if M.toks(x)]


def fits(name, vs):
    t = set(M.toks(name))
    return any(all(w in t for w in v) for v in vs)


def main():
    from ops_report import report
    with report("ops_10320_econ_free_sources_probe") as r:
        try:
            pk = M.E86.unpack(ROOT / "aws/ops/reports/latest/ops_10318_blank_rows_free_match.md", "match")
            tv, done = pk["tv"], set(pk["matches"])
            raw = json.loads(M.E86.http(M.E86.WB + "/country?format=json&per_page=400"))
            iso2 = {c["iso2Code"]: (c["id"], c["name"]) for c in raw[1]}
            iso2.update({"EU": ("EMU", "Euro Area"), "EA": ("EMU", "Euro Area"), "UK": ("GBR", "United Kingdom"), "TW": ("TWN", "Taiwan")})
            rows = {}
            for i, v in tv.items():
                if not i.startswith("ECONOMICS:") or i in done or v[0] is None:
                    continue
                code = i.split(":", 1)[1]
                c2 = code[:2]
                if c2 not in iso2:
                    continue
                rows[i] = {"code": code, "iso3": iso2[c2][0], "desc": v[1] or "", "tv": float(v[0]), "unit": v[2], "suf": code[2:]}
            # the measure is the words every description of the same code suffix ends with (Albania Retail Sales YoY,
            # Armenia Retail Sales YoY -> "retail sales yoy"); the country is what comes before it
            groups = defaultdict(list)
            for x in rows.values():
                groups[x["suf"]].append(x["desc"].split())
            tail = {}
            for suf, ds in groups.items():
                if len(ds) == 1:
                    w = ds[0]
                    n = max(1, len(w) - 1)
                    tail[suf] = w[len(w) - n:] if len(w) > 1 else w
                    continue
                n = 0
                while all(len(d) > n for d in ds) and len({tuple(d[len(d) - n - 1:]) for d in ds}) == 1:
                    n += 1
                tail[suf] = ds[0][len(ds[0]) - n:] if n else ds[0][1:]
            for x in rows.values():
                t = tail[x["suf"]]
                w = x["desc"].split()
                x["concept"] = " ".join(t).lower()
                x["country"] = " ".join(w[:len(w) - len(t)]) or iso2[x["code"][:2]][1]
            r.kv(rows=len(rows), countries=len({x["iso3"] for x in rows.values()}))
            r.log("concepts: %s" % Counter(x["concept"] for x in rows.values()).most_common(45))
            hits = {}

            # ------------------------------------------------------------ IMF
            r.section("1. IMF SDMX flows")
            flows = []
            try:
                root = ET.fromstring(get(IMF + "/dataflow/IMF.STA", 120))
                for el in root.iter():
                    if tag(el) == "Dataflow":
                        nm = next((x.text for x in el if tag(x) == "Name" and x.get("{http://www.w3.org/XML/1998/namespace}lang", "en") == "en"), "") or ""
                        flows.append((el.get("id"), el.get("version"), nm))
            except Exception as e:  # noqa: BLE001
                r.warn("IMF dataflow list failed: %s" % str(e)[:160])
            r.log("IMF.STA flows %d: %s" % (len(flows), "; ".join("%s %s (%s)" % f for f in flows)[:6000]))
            want = [f for f in flows if (NAME_RX.search(f[2] or "") or FLOW_RX.fullmatch(f[0] or ""))
                    and "VINTAGE" not in (f[0] or "") and not re.search(r"_WCA|_AGG|METADATA|INPUTS|^GS_|^CO2E|^TEG|^CFBL|^WP", f[0] or "")]
            r.log("flows tried %d: %s" % (len(want), [f[0] for f in want]))
            imf_series = defaultdict(list)          # iso3 -> [(flow, key, name, obs, scale_attr, unit)]
            isos = sorted({x["iso3"] for x in rows.values()})
            fstat = {}
            for fid, ver, fname in want:
                if left() < 26 * 60:
                    r.warn("IMF part stopped for time at flow %s" % fid)
                    break
                try:
                    st = ET.fromstring(get("%s/dataflow/IMF.STA/%s/%s?references=all" % (IMF, fid, ver), 120))
                except Exception as e:  # noqa: BLE001
                    fstat[fid] = "structure failed %s" % str(e)[:80]
                    continue
                dims, cl, dim_cl = [], {}, {}
                for el in st.iter():
                    t = tag(el)
                    if t == "Codelist":
                        cid = el.get("id")
                        cl[cid] = {}
                        for c in el:
                            if tag(c) == "Code":
                                nm = next((x.text for x in c if tag(x) == "Name"), "") or ""
                                cl[cid][c.get("id")] = nm
                    elif t == "Dimension" and el.get("id") and el.get("id") not in [d for _, d in dims]:
                        dims.append((int(el.get("position") or len(dims) + 1), el.get("id")))
                        for x in el.iter():
                            if tag(x) == "Ref" and x.get("class") == "Codelist":
                                dim_cl[el.get("id")] = x.get("id")
                dims = [d for _, d in sorted(dims)]
                cdim = next((d for d in dims if d in ("COUNTRY", "REF_AREA", "JURISDICTION", "ECONOMY")), None)
                if not cdim:
                    fstat[fid] = "no country dimension %s" % dims
                    continue
                n = 0
                for b in range(0, len(isos), 40):
                    if left() < 26 * 60:
                        break
                    key = ".".join("+".join(isos[b:b + 40]) if d == cdim else "" for d in dims)
                    try:
                        raw = get("%s/data/IMF.STA,%s,%s/%s?startPeriod=2022" % (IMF, fid, ver, key), 150,
                                  "application/vnd.sdmx.structurespecificdata+xml;version=2.1")
                        droot = ET.fromstring(raw)
                    except Exception as e:  # noqa: BLE001
                        fstat.setdefault(fid + " errors", []).append(str(e)[:60])
                        continue
                    for el in droot.iter():
                        if tag(el) != "Series":
                            continue
                        at = dict(el.attrib)
                        iso = at.get(cdim)
                        obs = []
                        for o in el:
                            if tag(o) == "Obs":
                                try:
                                    obs.append((o.get("TIME_PERIOD"), float(o.get("OBS_VALUE"))))
                                except Exception:  # noqa: BLE001
                                    pass
                        if not obs:
                            continue
                        name = " ".join(cl.get(dim_cl.get(d, ""), {}).get(at.get(d), at.get(d) or "") for d in dims if d != cdim)
                        key1 = ".".join(at.get(d, "") for d in dims)
                        imf_series[iso].append((fid, key1, name, sorted(obs), at.get("SCALE") or at.get("UNIT_MULT"), at.get("UNIT")))
                        n += 1
                fstat[fid] = n
            r.log("IMF series read per flow: %s" % fstat)
            r.kv(imf_series=sum(len(v) for v in imf_series.values()))

            def period_date(pd):
                m = re.match(r"^(\d{4})-?M(\d\d)$", pd or "")
                if m:
                    return "%s-%s-01" % m.groups()
                m = re.match(r"^(\d{4})-?Q(\d)$", pd or "")
                if m:
                    return "%s-%02d-01" % (m.group(1), int(m.group(2)) * 3 - 2)
                return (pd + "-01-01")[:10] if re.match(r"^\d{4}$", pd or "") else (pd or "")[:10]

            imf_hits = 0
            for i, x in rows.items():
                vs = variants(x["concept"])
                cands = []
                for fid, key1, name, obs, sc, unit in imf_series.get(x["iso3"], []):
                    if not fits(name, vs):
                        continue
                    ob = [(period_date(a), b) for a, b in obs]
                    h = M.econ_check(x["tv"], ob, x["code"])
                    if h and M.fresh(ob[-1][0], M.freq_of(ob)):
                        cands.append((ob[-1][0], fid, key1, name, h))
                if cands:
                    cands.sort(reverse=True)
                    last, fid, key1, name, h = cands[0]
                    hits[i] = {"src": "imf", "flow": fid, "key": key1, "name": name[:150], "mode": h[0], "val": h[1], "date": h[2],
                               "scale": h[3], "last": last, "n_cands": len(cands), "tv": x["tv"], "desc": x["desc"]}
                    imf_hits += 1
            r.kv(imf_matched=imf_hits)

            # ------------------------------------------------------------ DBnomics
            r.section("2. DBnomics search by the row's own description")
            todo = [i for i in rows if i not in hits]
            dstat = Counter()

            def dbn(i):
                if left() < 5 * 60:
                    return i, None, "time"
                x = rows[i]
                q = "%s %s" % (x["country"], re.sub(r"\b(yoy|mom|qoq)\b", "", x["concept"]).strip())
                try:
                    s = json.loads(get("%s/search?q=%s&limit=6" % (DBN, urllib.parse.quote(q)), 40))
                except Exception as e:  # noqa: BLE001
                    return i, None, "search " + type(e).__name__
                docs = ((s.get("results") or {}).get("docs") or [])[:4]
                vs = variants(x["concept"])
                cands = []
                for d in docs:
                    pc, dc = d.get("provider_code"), d.get("code")
                    if not pc or not dc:
                        continue
                    try:
                        ss = json.loads(get("%s/series/%s/%s?q=%s&observations=1&limit=25&format=json" % (
                            DBN, pc, urllib.parse.quote(dc), urllib.parse.quote(q)), 50))
                    except Exception:  # noqa: BLE001
                        continue
                    for sr in ((ss.get("series") or {}).get("docs") or []):
                        nm = sr.get("series_name") or ""
                        if not fits(nm + " " + (d.get("name") or ""), vs):
                            continue
                        ob = [(period_date(a), float(b)) for a, b in zip(sr.get("period") or [], sr.get("value") or [])
                              if isinstance(b, (int, float))]
                        if len(ob) < 2:
                            continue
                        h = M.econ_check(x["tv"], ob[-40:], x["code"])
                        if h and M.fresh(ob[-1][0], M.freq_of(ob)):
                            cands.append((ob[-1][0], pc, dc, sr.get("series_code"), nm, h))
                if not cands:
                    return i, None, "no match (%d datasets)" % len(docs)
                cands.sort(reverse=True)
                return i, cands, "ok"

            with ThreadPoolExecutor(6) as ex:
                for i, c, why in ex.map(dbn, todo):
                    dstat[why.split(" (")[0]] += 1
                    if c:
                        last, pc, dc, sc, nm, h = c[0]
                        x = rows[i]
                        hits[i] = {"src": "dbnomics", "provider": pc, "dataset": dc, "series": sc, "name": nm[:150], "mode": h[0],
                                   "val": h[1], "date": h[2], "scale": h[3], "last": last, "n_cands": len(c), "tv": x["tv"], "desc": x["desc"]}
            r.log("DBnomics outcomes: %s" % dict(dstat))
            r.kv(dbn_matched=sum(1 for h in hits.values() if h["src"] == "dbnomics"))

            # ------------------------------------------------------------ summary
            r.section("3. summary by measure")
            by = defaultdict(Counter)
            for i, x in rows.items():
                by[x["concept"]]["rows"] += 1
                if i in hits:
                    by[x["concept"]][hits[i]["src"]] += 1
            for c, v in sorted(by.items(), key=lambda kv: -kv[1]["rows"])[:60]:
                r.log("%-40s %s" % (c[:40], dict(v)))
            prov = Counter((h.get("flow") or "%s/%s" % (h.get("provider"), h.get("dataset"))) for h in hits.values())
            r.log("hits by flow / dataset: %s" % prov.most_common(60))
            for i, h in sorted(hits.items())[:400]:
                r.log("hit %-22s %-9s %-8s tv %-16s src %-16s %s %s | %s" % (i, h["src"], h["mode"], h["tv"], h["val"], h["date"],
                      h.get("flow") or h.get("provider"), (h.get("key") or h.get("series") or "")[:60] + " " + h["name"][:70]))
            A.embed(r, "econ2", {"hits": hits, "rows": rows})
            r.kv(matched=len(hits), of_rows=len(rows), minutes=round((time.time() - T0) / 60, 1))
            r.ok("read-only: %d of %d blank economic rows have a free IMF or DBnomics series with TradingView's value" % (len(hits), len(rows)))
        except Exception as e:  # noqa: BLE001
            import traceback
            r.log(traceback.format_exc()[-3000:])
            r.fail("probe failed: %s" % e)


if __name__ == "__main__":
    main()
