"""ops 10701 (watchlist task, read only): the still-blank European ECONOMICS rows matched against whole ECB and Eurostat tables.

Khalid Dec 20 20:54 / 20:56 UTC: "are you sure fred, ecb and other government agencies dont reliese them for free?" and
"If there any other free gov sources that release them data we can add them".  Earlier passes asked ECB and Eurostat for
a few named series per row.  This pass reads, for each European country with blank rows (euro area as U2 / I8 / I9),
every series of the ECB flows BSI (bank balance sheets, money, loans), MIR (bank rates), ILM (central bank balance
sheet), ICP (HICP parts), STS (production, permits, car registrations), RESR (house prices), LFSI (unemployed persons),
BOP (current account, flows), and of about 30 Eurostat tables (labour, production, retail, building, vacancies, house
prices, national accounts, confidence, prices, energy), with their last values.  For each row, a series counts when
its title shares an indicator word and one of its last three values (level or the change the row's name asks for,
units 10^3k for big figures) equals TradingView's figure.  Embeds pack "e701" with each row's best candidates."""
import csv
import importlib.util as iu
import io
import json
import pathlib
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def load(path, name):
    spec = iu.spec_from_file_location(name, ROOT / path)
    m = iu.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


M = load("aws/ops/STAGED/ops_10373_econ_free_match2.py", "m73")
A = load("aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py", "embedmod")
EUROPE = "EU AT BE BG CY CZ DE DK EE ES FI FR GR HR HU IE IT LT LU LV MT NL PL PT RO SE SI SK NO CH IS GB".split()
ECB = {"BSI": (11, 1), "MIR": (10, 1), "ILM": (7, 1), "ICP": (6, 1), "STS": (7, 1), "RESR": (11, 1), "LFSI": (7, 1), "BOP": (17, 2)}
ESTAT = ["une_rt_m", "sts_inpr_m", "sts_trtu_m", "sts_cobp_m", "sts_copr_m", "jvs_q_nace2", "prc_hpi_q", "namq_10_gdp", "nasq_10_ki",
         "ei_bssi_m_r2", "ei_bsco_m", "ei_bsin_m_r2", "ei_bsse_m_r2", "ei_bsrt_m_r2", "ei_bsbu_m_r2", "sts_inppd_m", "sts_inpi_m",
         "prc_hicp_manr", "prc_hicp_midx", "namq_10_a10", "namq_10_lp_ulc", "lc_lci_r2_q", "lfsq_ugad", "lfsq_eftpt", "namq_10_pe",
         "nrg_ti_gasm", "nrg_cb_oilm", "bop_c6_q", "gov_10q_ggdebt", "nasq_10_f_bs", "ei_lmjv_q_r2", "earn_mw_cur", "sts_inprgr_m",
         "ext_st_eu27_2020sitc", "teilm020", "irt_st_m", "irt_lt_mcby_m", "ei_isbu_m", "road_eqr_carmot"]
STOP = set("the of and in to from rate index total change s a by n yoy mom qoq euro area".split())
GEO_ESTAT = {"EU": ("EA20", "EA", "EA19", "EA21", "EU27_2020"), "GR": ("EL",), "GB": ("UK",)}


def words(s):
    return {x for x in re.split(r"[^a-z0-9]+", (s or "").lower()) if x and len(x) > 2 and x not in STOP}


def ecb_series(flow, cc):
    n0, ref = ECB[flow]
    areas = "U2+I8+I9" if cc == "EU" else cc
    raw, err = None, None
    for n in (n0, n0 - 1, n0 + 1, n0 - 2, n0 + 2):
        parts = [""] * n
        parts[0] = "M+Q+W" if flow == "ILM" else "M+Q"
        parts[ref] = areas
        url = "https://data-api.ecb.europa.eu/service/data/%s/%s?lastNObservations=16&format=csvdata" % (flow, ".".join(parts))
        try:
            raw = M.get(url, timeout=150).decode("utf-8", "replace")
            break
        except Exception as ex:  # noqa: BLE001
            err = repr(ex)[:60]
            if "404" in err:
                return {}, None
    if raw is None:
        return {}, err
    out = {}
    for row in csv.DictReader(io.StringIO(raw)):
        k = row.get("KEY") or ""
        v = row.get("OBS_VALUE")
        if not k or v in (None, ""):
            continue
        s = out.setdefault("ecb:%s:%s" % (flow, k[len(flow) + 1:] if k.startswith(flow + ".") else k), {"title": " ".join(
            x for x in (row.get("TITLE"), row.get("TITLE_COMPL")) if x)[:300], "pts": []})
        try:
            s["pts"].append((M.period(row.get("TIME_PERIOD")) or row.get("TIME_PERIOD"), float(v)))
        except (TypeError, ValueError):
            pass
    return out, None


def estat_series(ds, geos):
    out = {}
    for g in geos:
        url = "https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/%s?geo=%s&lastTimePeriod=16&lang=en" % (ds, g)
        try:
            d = json.loads(M.get(url, timeout=120))
        except Exception:  # noqa: BLE001
            continue
        ids, size, dim, val = d.get("id") or [], d.get("size") or [], d.get("dimension") or {}, d.get("value") or {}
        if not ids or not val:
            continue
        cats = []
        for name in ids:
            idx = dim[name]["category"]["index"]
            order = sorted(idx, key=lambda c: idx[c]) if isinstance(idx, dict) else list(idx)
            lab = dim[name]["category"].get("label") or {}
            cats.append([(c, lab.get(c, c)) for c in order])
        tpos = ids.index("time")
        mult = []
        acc = 1
        for s in reversed(size):
            mult.insert(0, acc)
            acc *= s
        for flat, v in val.items():
            flat = int(flat)
            coord = [(flat // mult[k]) % size[k] for k in range(len(size))]
            key = ".".join(cats[k][coord[k]][0] for k in range(len(ids)) if k != tpos)
            title = " | ".join(cats[k][coord[k]][1] for k in range(len(ids)) if k != tpos and ids[k] not in ("freq", "geo"))
            sid = "eurostat:%s:%s" % (ds.upper(), key)
            s = out.setdefault(sid, {"title": (d.get("label", ds) + " | " + title)[:300], "pts": []})
            s["pts"].append((M.period(cats[tpos][coord[tpos]][0]) or cats[tpos][coord[tpos]][0], float(v)))
        break
    return out


def main():
    from ops_report import report
    rows = json.loads((ROOT / "aws/ops/STAGED/ops_10700_econ_rows.json").read_text())
    rows = {i: v for i, v in rows.items() if i.split(":")[1][:2] in EUROPE}
    t0 = time.time()
    with report("ops_10701_econ_ecb_eurostat_bulk") as r:
        ccs = sorted({i.split(":")[1][:2] for i in rows})
        jobs = [("ecb", f, c) for c in ccs for f in ECB] + [("estat", d, c) for c in ccs for d in ESTAT]
        pool = {c: {} for c in ccs}
        errs = {}

        def run(job):
            kind, f, c = job
            if kind == "ecb":
                s, e = ecb_series(f, c)
                return c, f, s, e
            return c, f, estat_series(f, GEO_ESTAT.get(c, (c,))), None

        with ThreadPoolExecutor(max_workers=8) as ex:
            for c, f, s, e in ex.map(run, jobs):
                pool[c].update(s)
                if e:
                    errs["%s/%s" % (f, c)] = e
        r.kv(rows=len(rows), countries=len(ccs), series=sum(len(v) for v in pool.values()), fetch_s=int(time.time() - t0), errors=len(errs))
        r.log("errors: %s" % json.dumps(dict(list(errs.items())[:20])))
        r.log("series per country: %s" % json.dumps({c: len(v) for c, v in pool.items()}))
        res = {}
        for i, row in sorted(rows.items()):
            desc, tvv = row.get("desc") or "", row.get("tvv")
            c = i.split(":")[1][:2]
            if tvv is None:
                res[i] = {"reason": "TradingView gives no figure"}
                continue
            iw = words(re.sub(r"^(Euro Area|United Kingdom|Czech Republic|[A-Z][a-z]+)\s", "", desc))
            hows = list(M.wants(desc))
            found = []
            for sid, s in pool[c].items():
                tw = words(s["title"])
                hit = len(iw & tw)
                if not hit:
                    continue
                pts = sorted(p for p in s["pts"] if p[0])
                if len(pts) < 3:
                    continue
                for how in hows:
                    j = M.judge(M.transform(pts, how), tvv, {}, None)
                    if j:
                        found.append({"tier": "exact" if j[0] >= 3 else "lag", "sid": sid, "title": s["title"][:160], "how": how, "scale": j[1],
                                      "last": j[2], "value": round(j[3], 4), "hit": hit, "rank": (j[0], hit)})
            found.sort(key=lambda z: z["rank"], reverse=True)
            for f in found:
                f.pop("rank")
            res[i] = {"desc": desc, "tvv": tvv, "found": found[:4], "series_seen": len(pool[c])}
        n_ex = sum(1 for v in res.values() if any(f["tier"] == "exact" for f in v.get("found") or []))
        n_lag = sum(1 for v in res.values() if v.get("found") and not any(f["tier"] == "exact" for f in v["found"]))
        r.kv(exact=n_ex, lag_only=n_lag, elapsed_s=int(time.time() - t0))
        for i, v in sorted(res.items()):
            for f in (v.get("found") or [])[:2]:
                r.log("%-5s %-18s %-40s tv %s | %s %s x%s %s=%s h%d | %s" % (f["tier"], i, v["desc"][:40], v["tvv"], f["sid"][:70], f["how"], f["scale"],
                                                                         f["last"], f["value"], f["hit"], f["title"][:90]))
        A.embed(r, "e701", res)
        r.ok("%d rows with an equal value, %d with an earlier equal value, of %d" % (n_ex, n_lag, len(rows)))


if __name__ == "__main__":
    main()
