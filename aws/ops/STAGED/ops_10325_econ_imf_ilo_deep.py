"""ops 10325 - READ-ONLY. Khalid, 2026-12-18 14:51 UTC: "Make sure to map all the free ones."

ops 10320 read 634,805 IMF series and matched only 1 of 843 blank ECONOMICS rows. Two reasons found in its code:
  1. it compared TradingView's value with only the last 3 observations of each IMF series, so a row whose TradingView
     figure is a few months behind (or ahead of) the IMF's latest never matched;
  2. its measure test was loose ("interest rate" fits lending, deposit and T-bill rates) and its unit test allowed any
     power of 1,000, so the few close calls it found were mostly the wrong measure.

This probe redoes the IMF part measure by measure, strictly:
  * only the IMF flow that carries the measure (MFS_IR for policy / deposit / lending / interbank rates, MFS_CBS for the
    monetary base and the central bank's balance sheet, MFS_DC / MFS_ODC for money and bank credit, IL for gold in
    tonnes, CPI / PPI for prices, PI for production, LS for unemployed persons, ITG for trade);
  * only indicator names that say the measure (policy-related rate, monetary base, broad money, gold volume ...);
  * rates and percentages at their own scale; levels at x1, x1,000, x1,000,000 or x1,000,000,000 only;
  * TradingView's value against every observation of the last two years (fresh dates only), latest match wins.
Also tries ILO's own data service for unemployed persons (thousands), which the IMF does not carry for most countries.

Writes nothing but its report (pack "deep": candidates per row, best first, for review before anything is wired).
"""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import csv
import importlib.util
import io
import json
import re
import sys
import time
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, str(ROOT / rel))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


P20 = _load("ops10320", "aws/ops/STAGED/ops_10320_econ_free_sources_probe.py")
M = P20.M
A = M.A
T0 = time.time()
BUDGET_S = 48 * 60
IMF = P20.IMF
GOLD_T = 31.1034768                     # tonnes per million fine troy ounces

# measure -> (flows, name phrases (any one, all words), level?, extra unit factors)
RATE = (1,)
LEVEL = (1, 1e3, 1e6, 1e9)
SPEC = {
    "interest rate": (["MFS_IR"], ["monetary policy", "policy related", "policy rate", "central bank policy", "refinancing rate",
                                   "repurchase rate", "repo rate", "discount rate", "rediscount rate", "bank rate", "central bank rate"], RATE),
    "deposit interest rate": (["MFS_IR"], ["deposit rate"], RATE),
    "bank lending rate": (["MFS_IR"], ["lending rate"], RATE),
    "interbank rate": (["MFS_IR"], ["interbank", "money market rate"], RATE),
    "overnight interbank average rate": (["MFS_IR"], ["interbank", "money market rate"], RATE),
    "money supply m0": (["MFS_CBS", "MFS_DC"], ["monetary base", "base money", "reserve money", "currency in circulation", "currency issued"], LEVEL),
    "money supply m1": (["MFS_DC", "MFS_ODC"], ["narrow money", "m1"], LEVEL),
    "money supply m2": (["MFS_DC", "MFS_ODC"], ["m2", "broad money"], LEVEL),
    "money supply m3": (["MFS_DC", "MFS_ODC"], ["m3", "broad money"], LEVEL),
    "central bank balance sheet": (["MFS_CBS"], ["total assets"], LEVEL),
    "banks balance sheet": (["MFS_ODC"], ["total assets"], LEVEL),
    "loans to private sector": (["MFS_DC", "MFS_ODC"], ["claims on private sector", "claims on other sectors"], LEVEL),
    "loan growth yoy": (["MFS_DC", "MFS_ODC"], ["claims on private sector", "claims on other sectors"], LEVEL),
    "gold reserves": (["IL"], ["gold volume", "gold fine troy ounces", "gold including gold deposits volume", "gold million fine troy"], (GOLD_T, GOLD_T / 1e6, GOLD_T * 1e-3)),
    "inflation rate yoy": (["CPI"], ["all items"], RATE),
    "inflation rate mom": (["CPI"], ["all items"], RATE),
    "core inflation rate yoy": (["CPI"], ["excluding food and energy", "core"], RATE),
    "food inflation yoy": (["CPI"], ["food and non alcoholic beverages", "food"], RATE),
    "producer prices index yoy": (["PPI"], ["producer price", "all", "total"], RATE),
    "producer price inflation mom": (["PPI"], ["producer price", "all", "total"], RATE),
    "industrial production yoy": (["PI"], ["industrial production", "industry"], RATE),
    "industrial production mom": (["PI"], ["industrial production", "industry"], RATE),
    "manufacturing production yoy": (["PI"], ["manufacturing"], RATE),
    "unemployed persons": (["LS"], ["unemployed", "unemployment persons", "unemployment number"], LEVEL),
    "balance of trade": (["ITG"], ["trade balance", "balance of trade", "goods balance"], LEVEL),
    "exports yoy": (["ITG"], ["exports"], RATE),
    "export prices": (["ITG"], ["export price", "unit value of exports"], RATE),
    "import prices": (["ITG"], ["import price", "unit value of imports"], RATE),
}


def left():
    return BUDGET_S - (time.time() - T0)


def same(a, b):
    return M.same(a, b)


def period_date(pd):
    m = re.match(r"^(\d{4})-?M(\d\d)$", pd or "")
    if m:
        return "%s-%s-01" % m.groups()
    m = re.match(r"^(\d{4})-?Q(\d)$", pd or "")
    if m:
        return "%s-%02d-01" % (m.group(1), int(m.group(2)) * 3 - 2)
    return (pd + "-01-01")[:10] if re.match(r"^\d{4}$", pd or "") else (pd or "")[:10]


def phrase_fits(name, phrases):
    t = set(M.toks(name))
    for p in phrases:
        w = M.toks(p)
        if w and all(x in t for x in w):
            return p
    return None


def check(tv, obs, factors, code):
    """latest observation (fresh, within two years) whose value, or yoy / mom of the level, equals tv: (mode, val, date, f)"""
    if not obs:
        return None
    f = M.freq_of(obs)
    lagmap = {"M": {"yoy": 12, "mom": 1}, "Q": {"yoy": 4, "qoq": 1}, "A": {"yoy": 1}}.get(f, {})
    modes = ["price"] + (["yoy", "mom", "qoq"] if code.endswith(("YY", "MM", "QQ")) or "yoy" in code.lower() else [])
    want = "yoy" if code.endswith("YY") else "mom" if code.endswith("MM") else "qoq" if code.endswith("QQ") else None
    if want:
        modes = ["price", want]
    n = len(obs)
    for i in range(n - 1, max(-1, n - 25), -1):
        d = obs[i][0]
        if not M.fresh(d, f):
            break
        for mode in modes:
            if mode == "price":
                for fac in factors:
                    if same(tv, obs[i][1] * fac):
                        return ("price", obs[i][1], d, fac)
            else:
                k = lagmap.get(mode)
                if k and i - k >= 0 and obs[i - k][1]:
                    v = (obs[i][1] / obs[i - k][1] - 1) * 100
                    if same(tv, round(v, 1)) or same(tv, v):
                        return (mode, round(v, 3), d, 1)
    return None


def main():
    from ops_report import report
    with report("ops_10325_econ_imf_ilo_deep") as r:
        try:
            pk = M.E86.unpack(ROOT / "aws/ops/reports/latest/ops_10320_econ_free_sources_probe.md", "econ2")
            rows = pk["rows"]
            want_rows = {i: x for i, x in rows.items() if x["concept"] in SPEC}
            r.kv(rows=len(rows), rows_with_a_measure=len(want_rows))
            by_flow = defaultdict(set)
            for x in want_rows.values():
                for fl in SPEC[x["concept"]][0]:
                    by_flow[fl].add(x["iso3"])
            r.log("flows needed: %s" % {k: len(v) for k, v in by_flow.items()})

            # flow versions
            root = ET.fromstring(P20.get(IMF + "/dataflow/IMF.STA", 120))
            ver = {}
            for el in root.iter():
                if P20.tag(el) == "Dataflow" and el.get("id") and "VINTAGE" not in el.get("id"):
                    ver.setdefault(el.get("id"), el.get("version"))
            r.log("versions: %s" % {k: ver.get(k) for k in by_flow})

            series = defaultdict(list)        # (flow, iso3) -> [(key, name, obs)]
            fstat = {}
            sample_names = defaultdict(Counter)
            for fid, isos in sorted(by_flow.items()):
                if fid not in ver:
                    fstat[fid] = "no such flow"
                    continue
                if left() < 14 * 60:
                    r.warn("stopped reading IMF at %s for time" % fid)
                    break
                try:
                    st = ET.fromstring(P20.get("%s/dataflow/IMF.STA/%s/%s?references=all" % (IMF, fid, ver[fid]), 150))
                except Exception as e:  # noqa: BLE001
                    fstat[fid] = "structure failed %s" % str(e)[:80]
                    continue
                dims, cl, dim_cl = [], {}, {}
                for el in st.iter():
                    t = P20.tag(el)
                    if t == "Codelist":
                        cid = el.get("id")
                        cl[cid] = {}
                        for c in el:
                            if P20.tag(c) == "Code":
                                nm = ""
                                for x in c:
                                    if P20.tag(x) == "Name" and x.get("{http://www.w3.org/XML/1998/namespace}lang", "en") == "en":
                                        nm = x.text or ""
                                        break
                                cl[cid][c.get("id")] = nm
                    elif t == "Dimension" and el.get("id") and el.get("id") not in [d for _, d in dims]:
                        dims.append((int(el.get("position") or len(dims) + 1), el.get("id")))
                        for x in el.iter():
                            if P20.tag(x) == "Ref" and x.get("class") == "Codelist":
                                dim_cl[el.get("id")] = x.get("id")
                dims = [d for _, d in sorted(dims)]
                cdim = next((d for d in dims if d in ("COUNTRY", "REF_AREA", "JURISDICTION", "ECONOMY")), None)
                if not cdim:
                    fstat[fid] = "no country dim %s" % dims
                    continue
                isos = sorted(isos)
                n = 0
                errs = Counter()
                for b in range(0, len(isos), 25):
                    key = ".".join("+".join(isos[b:b + 25]) if d == cdim else "" for d in dims)
                    try:
                        raw = P20.get("%s/data/IMF.STA,%s,%s/%s?startPeriod=2023" % (IMF, fid, ver[fid], key), 180,
                                      "application/vnd.sdmx.structurespecificdata+xml;version=2.1")
                        droot = ET.fromstring(raw)
                    except Exception as e:  # noqa: BLE001
                        errs[str(e)[:50]] += 1
                        continue
                    for el in droot.iter():
                        if P20.tag(el) != "Series":
                            continue
                        at = dict(el.attrib)
                        obs = []
                        for o in el:
                            if P20.tag(o) == "Obs":
                                try:
                                    obs.append((period_date(o.get("TIME_PERIOD")), float(o.get("OBS_VALUE"))))
                                except Exception:  # noqa: BLE001
                                    pass
                        if not obs:
                            continue
                        name = " | ".join(cl.get(dim_cl.get(d, ""), {}).get(at.get(d), at.get(d) or "") for d in dims if d != cdim)
                        series[(fid, at.get(cdim))].append((".".join(at.get(d, "") for d in dims), name, sorted(obs)))
                        sample_names[fid][name[:110]] += 1
                        n += 1
                fstat[fid] = {"series": n, "dims": dims, "errors": dict(errs)}
            r.log("IMF read: %s" % json.dumps(fstat)[:3000])
            for fid, c in sample_names.items():
                r.log("names %s (%d distinct): %s" % (fid, len(c), [k for k, _ in c.most_common(40)]))

            hits, near = {}, {}
            for i, x in want_rows.items():
                flows, phrases, factors = SPEC[x["concept"]]
                cands = []
                fit_n = 0
                for fl in flows:
                    for key, name, obs in series.get((fl, x["iso3"]), []):
                        p = phrase_fits(name, phrases)
                        if not p:
                            continue
                        fit_n += 1
                        h = check(x["tv"], obs, factors, x["code"])
                        if h:
                            cands.append((phrases.index(p), -int(h[2].replace("-", "")), fl, key, name, h, obs[-1][0]))
                if cands:
                    cands.sort()
                    rank, _, fl, key, name, h, last = cands[0]
                    hits[i] = {"src": "imfsdmx", "flow": fl, "ver": ver.get(fl), "key": key, "name": name[:160], "mode": h[0],
                               "val": h[1], "date": h[2], "scale": h[3], "last": last, "tv": x["tv"], "desc": x["desc"],
                               "others": [(c[3], c[4][:80], c[5][0], c[5][2]) for c in cands[1:4]]}
                else:
                    near[i] = fit_n
            r.kv(imf_hits=len(hits))

            # ---------------------------------------------------------------- ILO unemployed persons
            r.section("ILO unemployed persons")
            ilo_rows = {i: x for i, x in want_rows.items() if x["concept"] == "unemployed persons" and i not in hits}
            ilo_stat = Counter()

            def ilo(i):
                x = rows[i]
                best = None
                for sfx in ("M", "Q", "A"):
                    url = ("https://rplumber.ilo.org/data/indicator/?id=UNE_TUNE_SEX_AGE_NB_%s&ref_area=%s&sex=SEX_T&"
                           "classif1=AGE_YTHADULT_YGE15&timefrom=2022&type=label&format=.csv" % (sfx, x["iso3"]))
                    try:
                        raw = P20.get(url, 60).decode("utf-8-sig", "replace")
                    except Exception as e:  # noqa: BLE001
                        ilo_stat["%s %s" % (sfx, str(e)[:40])] += 1
                        continue
                    rd = list(csv.DictReader(io.StringIO(raw)))
                    obs = []
                    for row in rd:
                        tp = row.get("time") or row.get("Time") or ""
                        v = row.get("obs_value") or row.get("Observation value") or ""
                        try:
                            obs.append((period_date(tp.replace("M", "-M") if re.match(r"^\d{4}M\d\d$", tp) else tp), float(v)))
                        except ValueError:
                            continue
                    obs.sort()
                    if not obs:
                        ilo_stat[sfx + " empty"] += 1
                        continue
                    h = check(x["tv"], obs, (1e3,), x["code"])
                    if h:
                        best = {"src": "ilo", "indicator": "UNE_TUNE_SEX_AGE_NB_" + sfx, "ref_area": x["iso3"], "mode": h[0],
                                "val": h[1], "date": h[2], "scale": 1000, "last": obs[-1][0], "tv": x["tv"], "desc": x["desc"]}
                        ilo_stat[sfx + " match"] += 1
                        break
                    ilo_stat[sfx + " no match"] += 1
                return i, best

            with ThreadPoolExecutor(6) as ex:
                for i, b in ex.map(ilo, sorted(ilo_rows)):
                    if b:
                        hits[i] = b
            r.log("ILO outcomes: %s" % dict(ilo_stat))

            # ---------------------------------------------------------------- report
            r.section("hits")
            byc = defaultdict(Counter)
            for i, x in want_rows.items():
                byc[x["concept"]]["rows"] += 1
                if i in hits:
                    byc[x["concept"]][hits[i]["src"]] += 1
            for c, v in sorted(byc.items(), key=lambda kv: -kv[1]["rows"]):
                r.log("%-36s %s" % (c, dict(v)))
            for i, h in sorted(hits.items()):
                r.log("hit %-22s %-7s %-5s tv %-14s src %-14s x%-6s %s last %s | %s %s" % (
                    i, h["src"], h["mode"], h["tv"], h["val"], h["scale"], h["date"], h["last"],
                    h.get("flow") or h.get("indicator"), (h.get("key") or h.get("ref_area") or "") + " " + h.get("name", "")[:90]))
            r.log("rows with fitting names but no value match: %s" % sorted((i, n) for i, n in near.items() if n)[:120])
            A.embed(r, "deep", {"hits": hits, "near": near})
            r.kv(hits=len(hits), minutes=round((time.time() - T0) / 60, 1))
            r.ok("read-only: %d of %d blank economic rows have a strict free IMF / ILO match" % (len(hits), len(want_rows)))
        except Exception as e:  # noqa: BLE001
            import traceback
            r.log(traceback.format_exc()[-3000:])
            r.fail("probe failed: %s" % e)


if __name__ == "__main__":
    main()
