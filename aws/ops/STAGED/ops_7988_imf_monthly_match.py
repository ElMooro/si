"""ops 7988 - read-only probe: which still-blank ECONOMICS: ids are the SAME monthly or quarterly series as an
IMF series JustHodl already reads (symdir's reviewed IMF catalogue: policy, deposit and lending rates,
industrial / manufacturing / retail production, unemployment)?

For each blank ECONOMICS id that TradingView's scanner priced (ops 7985 pack) and ops 7987 did not map,
take the country from TradingView's description and the measure from the code's suffix, look up the
reviewed catalogue key for that country and measure, ask the IMF for its last three observations, and count
the pair only when one of them, rounded to the digits TradingView shows (2 or more), equals TradingView's
value.  Writes nothing anywhere but its report.
"""
from pathlib import Path
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import re
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))

CAT = json.loads((ROOT / "aws/lambdas/justhodl-symdir/source/imf-series.json").read_text())
# suffix -> catalogue key patterns ({c} = ISO3), tried in order
MEASURES = {
    "INTR": ["MFS_IR:{c}.MFS166_RT_PT_A_PT.M", "MFS_IR:{c}.MFS171_RT_PT_A_PT.M"],
    "DIR": ["MFS_IR:{c}.MFS135_RT_PT_A_PT.M", "MFS_IR:{c}.MFS135_RT_PT_A_PT.Q"],
    "LR": ["MFS_IR:{c}.MFS162_RT_PT_A_PT.M"], "BLR": ["MFS_IR:{c}.MFS162_RT_PT_A_PT.M"],
    "INBR": ["MFS_IR:{c}.MMRT_RT_PT_A_PT.M"],
    "IPYY": ["PI:{c}.IND.YOY_PCH_PT.M", "PI:{c}.IND.SA_YOY_PCH_PT.M", "PI:{c}.IND.YOY_PCH_PT.Q"],
    "IPMM": ["PI:{c}.IND.SA_POP_PCH_PT.M", "PI:{c}.IND.POP_PCH_PT.M"],
    "MPRYY": ["PI:{c}.C.YOY_PCH_PT.M", "PI:{c}.C.SA_YOY_PCH_PT.M"],
    "MPRMM": ["PI:{c}.C.SA_POP_PCH_PT.M", "PI:{c}.C.POP_PCH_PT.M"],
    "RSYY": ["PI:{c}.G47.YOY_PCH_PT.M", "PI:{c}.G47.SA_YOY_PCH_PT.M"],
    "RSMM": ["PI:{c}.G47.SA_POP_PCH_PT.M", "PI:{c}.G47.POP_PCH_PT.M"],
    "CONSTO": ["PI:{c}.F.YOY_PCH_PT.M"],
    "MIPYY": ["PI:{c}.B.YOY_PCH_PT.M"],
    "UR": ["LS:{c}.U.PT.M", "LS:{c}.U.PT.Q", "LS:{c}.U.PT.A"],
    "PPIYY": ["PPI:{c}.PPI.YOY_PCH_PT.M"],
}


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def last_obs(key):
    flow, k = key.split(":", 1)
    cfg = CAT["flows"][flow]
    url = "https://api.imf.org/external/sdmx/2.1/data/%s,%s,%s/%s?lastNObservations=3" % (cfg["agency"], flow, cfg["version"], k)
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-IMF/1.0 (+https://justhodl.ai)"})
    for i in range(3):
        try:
            with urllib.request.urlopen(req, timeout=60) as h:
                raw = h.read()
            break
        except Exception:  # noqa: BLE001
            if i == 2:
                return None
            time.sleep(4 * (i + 1))
    out = []
    for node in ET.fromstring(raw).iter():
        if node.tag.rsplit("}", 1)[-1] == "Obs" and node.attrib.get("OBS_VALUE") not in (None, "", "NaN"):
            if node.attrib.get("STATUS") in {"F", "K", "O", "M", "L", "H", "Q", "J", "N", "_U", "X"}:
                continue
            try:
                out.append((node.attrib.get("TIME_PERIOD"), float(node.attrib["OBS_VALUE"])))
            except ValueError:
                continue
    return sorted(out)


def main():
    from ops_report import report
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    M = load("m7986", "aws/ops/STAGED/ops_7986_econ_value_match.py")
    with report("ops_7988_imf_monthly_match") as r:
        tv = M.unpack(ROOT / "aws/ops/reports/latest/ops_7985_free_equivalents_probe.md", "pack")["tv"]
        try:
            mapped = set(M.unpack(ROOT / "aws/ops/reports/latest/ops_7987_alias_map_build_warm.md", "alias")["map"])
        except Exception:  # noqa: BLE001
            mapped = set()
        r.kv(already_mapped=len(mapped))
        wbc = json.loads(M.http(M.WB + "/country?format=json&per_page=400"))
        names = {}
        for c in wbc[1]:
            names[c["name"]] = c["id"]
            names.setdefault(re.sub(r",.*$", "", c["name"]), c["id"])
        names.update(M.ALIASES)
        by_len = sorted(names, key=len, reverse=True)

        def iso3(desc):
            for n in by_len:
                if desc.lower().startswith(n.lower() + " "):
                    return names[n]
            return None

        plan = {}
        for tid, v in tv.items():
            if not tid.startswith("ECONOMICS:") or tid in mapped or not isinstance(v, list) or v[0] is None:
                continue
            bare = tid.split(":", 1)[1]
            suf = bare[2:]
            if suf not in MEASURES:
                continue
            c = iso3(v[1] or "")
            if not c:
                continue
            keys = [p.format(c=c) for p in MEASURES[suf]]
            keys = [k for k in keys if k in CAT["series"]]
            if keys:
                plan[tid] = (keys, float(v[0]), v[1])
        r.kv(planned=len(plan), calls=sum(len(k) for k, _, _ in plan.values()))

        def one(tid):
            keys, tvv, desc = plan[tid]
            seen = []
            for k in keys:
                obs = last_obs(k)
                time.sleep(0.3)
                if not obs:
                    seen.append([k, None])
                    continue
                for per, val in reversed(obs):
                    if M.same(val, tvv):
                        return tid, {"key": k, "period": per, "value": val, "tv": tvv, "desc": desc,
                                     "latest": obs[-1][0]}, None
                seen.append([k, obs[-1]])
            return tid, None, {"tv": tvv, "desc": desc, "seen": seen}

        matches, misses = {}, {}
        with ThreadPoolExecutor(max_workers=4) as ex:
            for tid, hit, miss in ex.map(one, sorted(plan)):
                if hit:
                    matches[tid] = hit
                else:
                    misses[tid] = miss
        per = Counter()
        for tid in plan:
            s = tid.split(":", 1)[1][2:]
            per[(s, tid in matches)] += 1
        r.kv(matched=len(matches), not_matched=len(misses))
        for s in sorted({k[0] for k in per}):
            r.log("%-6s tried %4d matched %4d" % (s, per[(s, True)] + per[(s, False)], per[(s, True)]))
        r.log("matched by flow: %s" % Counter(m["key"].split(":")[0] + ":" + m["key"].split(".")[1] for m in matches.values()).most_common())
        for tid in list(misses)[:30]:
            r.log("miss %s %s" % (tid, json.dumps(misses[tid])[:220]))
        A.embed(r, "imf", {"matches": matches, "misses": misses})
        r.ok("imf monthly match done")


if __name__ == "__main__":
    main()
