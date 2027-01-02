"""ops 10704 (watchlist task, read only): European blank ECONOMICS rows matched to ECB and Eurostat series of the SAME measure.

ops 10701 compared every series of whole ECB / Eurostat tables with a 0.6% tolerance and found mostly chance equalities
(half a million series).  This pass first narrows each row to its measure: the row's family (unemployed persons,
industrial production, M1, central bank balance sheet ...) names the ECB flows / Eurostat tables to read and words the
series title must carry; then a candidate counts only when one of its last three values (level or the change the row
asks for, units 10^3k) equals TradingView's figure within TradingView's own rounding (0.05 for figures under 100,
0.1% above).  For every row it also keeps the closest same-measure series and its value, for the per-row reason.
Embeds pack "e704"."""
import importlib.util as iu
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


B = load("aws/ops/STAGED/ops_10701_econ_ecb_eurostat_bulk.py", "b701")
M, A = B.M, B.A
B.ECB.update({"ILM": (7, 1)})
FAM = [
    (r"Unemployed Persons", ["une_rt_m", "LFSI"], r"unemploy", r"thousand|persons"),
    (r"Manufacturing Production", ["sts_inpr_m", "STS"], r"production", r"manufactur"),
    (r"Industrial Production", ["sts_inpr_m", "STS"], r"production", r"mining and quarrying; manufactur|total industry|industry \(except construction|except construction"),
    (r"Mining Production", ["sts_inpr_m"], r"production", r"mining"),
    (r"Retail Sales", ["sts_trtu_m"], r"retail", r"volume|deflated"),
    (r"Business Confidence", ["ei_bssi_m_r2", "ei_bsin_m_r2"], r"industr\w* confidence|business climate", None),
    (r"Consumer Confidence Index", ["ei_bsco_m", "ei_bssi_m_r2"], r"consumer confidence", None),
    (r"Capacity Utilization", ["ei_bsin_q_r2"], r"capacity", None),
    (r"Money Supply M0", ["BSI", "ILM"], r"banknotes|currency in circulation|base money|monetary base", None),
    (r"Money Supply M1", ["BSI"], r"\bM1\b", r"stock|outstanding"),
    (r"Money Supply M2", ["BSI"], r"\bM2\b", r"stock|outstanding"),
    (r"Money Supply M3", ["BSI"], r"\bM3\b", r"stock|outstanding"),
    (r"Central Bank Balance Sheet", ["ILM", "BSI"], r"total assets|total liabilit|balance sheet total", r"NCB|central bank|Eurosystem|national central"),
    (r"Banks Balance Sheet", ["BSI"], r"total assets|aggregated balance sheet", r"MFIs"),
    (r"Loans To Private Sector", ["BSI"], r"loans to .*(non-MFIs excluding general government|private)", r"stock|outstanding"),
    (r"Loan Growth", ["BSI"], r"loans to .*(non-MFIs excluding general government|private)", r"annual growth"),
    (r"Bank Lending Rate", ["MIR"], r"loans|cost of borrowing", None),
    (r"Deposit Interest Rate", ["MIR"], r"deposits", None),
    (r"Building Permits|Housing Starts", ["sts_cobp_m"], r"permit|dwelling", None),
    (r"Job Vacancies", ["jvs_q_nace2"], r"vacanc", None),
    (r"Core Inflation", ["ICP", "prc_hicp_manr"], r"excluding energy|energy, food|excl\.? energy", r"annual|rate of change"),
    (r"Food Inflation", ["ICP", "prc_hicp_manr"], r"food", r"annual|rate of change"),
    (r"Inflation Rate", ["ICP", "prc_hicp_manr"], r"all-items|all items|overall", r"annual|rate of change"),
    (r"House Price", ["prc_hpi_q", "RESR"], r"house price|residential", None),
    (r"Car Registrations|Total Vehicle Sales", ["STS"], r"registration", None),
    (r"Wage Growth", ["lc_lci_r2_q", "earn_mw_cur"], r"labour cost|wage", None),
    (r"Full Time Employment", ["lfsq_eftpt"], r"full-time", r"employ"),
    (r"Productivity", ["namq_10_lp_ulc"], r"productivity", None),
    (r"GDP Deflator", ["namq_10_gdp"], r"deflator", r"gross domestic product|GDP"),
    (r"Changes In Inventories", ["namq_10_gdp"], r"inventor", None),
    (r"Government Spending$", ["namq_10_gdp"], r"general government", r"final consumption"),
    (r"Personal Savings", ["nasq_10_ki"], r"saving", None),
    (r"Import Prices", ["sts_inpi_m"], r"import prices", None),
    (r"Construction Output|Construction Orders", ["sts_copr_m"], r"construction", None),
    (r"Interbank Rate", ["irt_st_m"], r"money market|interbank", None),
    (r"Long Term Unemployment Rate", ["lfsq_ugad", "une_ltu_q"], r"long-term|12 months or over", None),
    (r"Employment Change", ["namq_10_pe"], r"employ", r"percentage change"),
]


def tight(a, b):
    if a is None or b is None:
        return False
    return abs(a - b) <= 0.051 if abs(b) < 100 else abs(a - b) <= 0.001 * abs(b)


def main():
    from ops_report import report
    rows = json.loads((ROOT / "aws/ops/STAGED/ops_10700_econ_rows.json").read_text())
    rows = {i: v for i, v in rows.items() if i.split(":")[1][:2] in B.EUROPE and v.get("tvv") is not None}
    plan = {}
    for i, v in rows.items():
        for rx, srcs, must, also in FAM:
            if re.search(rx, v.get("desc") or "", re.I):
                plan[i] = (srcs, must, also, rx)
                break
    t0 = time.time()
    with report("ops_10704_econ_europe_family_match") as r:
        need = sorted({(s, i.split(":")[1][:2]) for i, (srcs, _, _, _) in plan.items() for s in srcs})
        pool = {}

        def run(job):
            s, c = job
            if s in B.ECB:
                return job, B.ecb_series(s, c)[0]
            return job, B.estat_series(s, B.GEO_ESTAT.get(c, (c,)))

        with ThreadPoolExecutor(max_workers=8) as ex:
            for job, ser in ex.map(run, need):
                pool[job] = ser
        r.kv(rows=len(rows), with_family=len(plan), tables=len(need), series=sum(len(v) for v in pool.values()), fetch_s=int(time.time() - t0))
        res = {}
        for i, v in sorted(rows.items()):
            desc, tvv = v["desc"], v["tvv"]
            if i not in plan:
                res[i] = {"desc": desc, "tvv": tvv, "reason": "no ECB or Eurostat table publishes this measure"}
                continue
            srcs, must, also, rx = plan[i]
            c = i.split(":")[1][:2]
            hows = list(M.wants(desc))
            found, closest = [], None
            for s in srcs:
                for sid, ser in (pool.get((s, c)) or {}).items():
                    t = ser["title"]
                    if not re.search(must, t, re.I) or (also and not re.search(also, t, re.I)):
                        continue
                    pts = sorted(p for p in ser["pts"] if p[0] and re.match(r"^\d{4}-\d{2}-\d{2}$", str(p[0])))
                    if len(pts) < 3 or str(pts[-1][0]) < "2025-01":
                        continue
                    for how in hows:
                        tp = M.transform(pts, how)
                        if not tp:
                            continue
                        for sc in ((1,) if abs(tvv) < 1000 else (1, 1e3, 1e6, 1e9)):
                            for k, (d, val) in enumerate(reversed(tp[-3:])):
                                if tight(val * sc, tvv):
                                    found.append({"tier": "exact" if k == 0 else "lag", "sid": sid, "title": t[:200], "how": how, "scale": sc,
                                                  "date": d, "last": tp[-1][0], "value": round(tp[-1][1] * sc, 4)})
                                    break
                            gap = abs(tp[-1][1] * sc - tvv) / max(abs(tvv), 1e-9)
                            if closest is None or gap < closest["gap"]:
                                closest = {"gap": round(gap, 4), "sid": sid, "title": t[:160], "how": how, "scale": sc, "last": tp[-1][0], "value": round(tp[-1][1] * sc, 4)}
            found.sort(key=lambda z: (z["tier"] == "exact", z["last"]), reverse=True)
            res[i] = {"desc": desc, "tvv": tvv, "family": rx, "found": found[:4], "closest": closest}
        n_ex = sum(1 for v in res.values() if any(f["tier"] == "exact" for f in v.get("found") or []))
        n_lag = sum(1 for v in res.values() if v.get("found") and not any(f["tier"] == "exact" for f in v["found"]))
        r.kv(exact=n_ex, lag_only=n_lag, elapsed_s=int(time.time() - t0))
        for i, v in sorted(res.items()):
            for f in (v.get("found") or [])[:2]:
                r.log("%-5s %-18s %-38s tv %s | %s %s x%s @%s last %s=%s | %s" % (f["tier"], i, v["desc"][:38], v["tvv"], f["sid"][:64], f["how"], f["scale"],
                                                                          f["date"], f["last"], f["value"], f["title"][:100]))
        A.embed(r, "e704", res)
        r.ok("%d rows equal, %d equal an earlier value, of %d (%d with a family)" % (n_ex, n_lag, len(rows), len(plan)))


if __name__ == "__main__":
    main()
