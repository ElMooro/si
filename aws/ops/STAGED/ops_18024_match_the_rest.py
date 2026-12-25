#!/usr/bin/env python3
"""ops 18024 - the FRED ids that pages offer and no comparison had covered yet, and the last open ones: FRED's side is asked once,
then the publishers' files are searched for the same numbers or their continuation. Public reads; writes the private working
file data/warm/fred-direct/_match_rest.json.gz and adds the new FRED answers to _fred_now. Prints no keys."""
from pathlib import Path
import gzip
import importlib.util
import json
import re
import sys
import tempfile
import time
import urllib.parse

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts" / "direct_sources"))
import boto3
import match as M


def op(name):
    s = importlib.util.spec_from_file_location(name, ROOT / "aws/ops/STAGED" / (name + ".py"))
    m = importlib.util.module_from_spec(s)
    s.loader.exec_module(m)
    return m


R, B = M.R, "justhodl-dashboard-live"
s3, ssm = boto3.client("s3", region_name="us-east-1"), boto3.client("ssm", region_name="us-east-1")
NOW = "data/warm/fred-direct/_fred_now.json.gz"


def main():
    from ops_report import report
    F, C = op("ops_18002_fred_side_for_matching"), op("ops_18023_match_carried_on")
    with report("ops_18024_match_the_rest") as r:
        say, t0 = r.lines.append, time.time()
        fred = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key=NOW)["Body"].read()))
        m = json.loads((ROOT / "aws/lambdas/justhodl-direct-sources/source/ds_map.json").read_text())
        names = [ln.split("|")[0] for ln in open(ROOT / "scripts/direct_sources/names.txt", encoding="utf-8")]
        key = ssm.get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]
        gone, new = [], []
        for sid in names:
            if sid not in fred:
                v = F.ask(sid, key)
                if v and v != "failed":
                    fred[sid] = v
                    new.append(sid)
                else:
                    gone.append(sid)
                time.sleep(0.6)
        s3.put_object(Bucket=B, Key=NOW, Body=gzip.compress(json.dumps(fred, separators=(",", ":")).encode()), ContentType="application/gzip")
        r.log("%d more FRED series read, %d without an answer: %s; %d s" % (len(new), len(gone), " ".join(gone), time.time() - t0))
        more = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key="data/warm/fred-direct/_match_more.json.gz")["Body"].read()))
        done = {x for x, c in more["equal"].items() if c[0]["eq"] >= 0.98 * c[0]["n"]}
        have = set(m["series"]) | set(m["calc"]) | {s for g in m["refused"] + m["none"] for s in g["ids"]} | done
        left = {k: v for k, v in fred.items() if k not in have and len(v) >= 5}
        d, files = tempfile.mkdtemp(), {}
        O = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.%s?format=csvfile"
        jobs = {k: C.OECD[k] for k in ("oecd:KEI", "oecd:CLI", "oecd:INDSERV", "oecd:MONAGG", "oecd:IMTS", "oecd:REGUN", "oecd:FINMARK", "oecd:CPIY")}
        jobs["oecd:CPIM"] = O % "TPS,DSD_PRICES@DF_PRICES_ALL,1.0/.M+Q.N.CPI.PA._T.N.G1"
        jobs["oecd:CPIX"] = O % "TPS,DSD_PRICES@DF_PRICES_ALL,1.0/USA.M+Q.N.CPI...N."
        jobs["frb:FOR"] = M.FILES["frb:FOR"]
        for i in "NY.GNP.MKTP.CD SP.POP.GROW SI.POV.GINI FP.CPI.TOTL.ZG".split():
            jobs["wb:" + i] = M.WB % i
        for i in "GFDD.DI.06 GFDD.DM.01 GFDD.DM.03 GFDD.SI.02".split():
            jobs["wb:" + i] = M.WB % i + "&source=32"
        jobs["dallas:tm"] = "https://www.dallasfed.org/~/media/documents/research/pce/tmrates.txt"
        r.section("files")
        for k, u in jobs.items():
            try:
                b = C.get(u)
                files[k] = "%s/%s" % (d, k.replace(":", "_"))
                open(files[k], "wb").write(b)
                say("- %s: %d KB" % (k, len(b) // 1000))
            except Exception as e:  # noqa: BLE001
                say("- %s: %r" % (k, e))
            time.sleep(1.5)
        for slug in ("ns-imf-gdp", "ns-imf-money", "imf"):
            for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix="data/library/x/%s/s/" % slug):
                for o in pg.get("Contents", []):
                    k = "lib:%s#%s" % (slug, o["Key"].rsplit("/", 1)[1].split(".")[0])
                    files[k] = "%s/%s" % (d, k.replace(":", "_").replace("#", "_"))
                    s3.download_file(B, o["Key"], files[k])
        say("- library files %d" % sum(k.startswith("lib") for k in files))
        if "dallas:tm" in files:
            say("- tmrates: " + repr(open(files.pop("dallas:tm"), encoding="latin-1").read()[:900]))
        if "frb:FOR" in files:
            nm = {}
            for sid, o in M.read("frb:FOR", files["frb:FOR"], None, nm):
                say("- FOR %s %s %s" % (sid, nm.get(sid), o[-3:]))
            for x in ("TDSP", "MDSP", "CDSP"):
                say("- FRED %s %s" % (x, fred.get(x, [])[-3:]))
        r.section("equal")
        out = M.run(left, files, log=lambda s: None)
        for x, c in sorted(out.items(), key=lambda t: (-t[1][0]["eq"] / t[1][0]["n"], t[0])):
            b = c[0]
            say("|".join(map(str, (x, b["file"], b["id"], b["scale"], b["n"], b["eq"], b["gap"], b["f"][0], b["f"][1], b["d"][0], b["d"][1], ",".join(b["bad"][-1:]), b["name"][:60]))))
        ok = {x for x, c in out.items() if c[0]["eq"] >= 0.98 * c[0]["n"]}
        r.section("carried on")
        by, best = {}, {}
        for x in new:
            c = C.country(x)
            if c and x not in ok and x in left:
                by.setdefault((c, M.freq(left[x])), []).append(x)
        for k in files:
            if k.startswith("oecd"):
                for sid, o in M.read(k, files[k]):
                    c = re.search(r"(?:^|\.)([A-Z]{3}|EA20|EA21|EA19)(?=\.)", sid + ".")
                    c = "EA" if c and c.group(1).startswith("EA") else c and c.group(1)
                    for x in by.get((c, M.freq(o)), ()):
                        z = C.like(left[x], o)
                        if z and z["corr"] > 0.97:
                            best.setdefault(x, []).append((min(z["gap"], z["raw"]), k, sid, z))
        for x in sorted(new):
            if x in left and x not in ok:
                v = sorted(best.get(x, []), key=lambda q: (q[0], q[2]))[:3]
                say("%s|%s %s|%s" % (x, left[x][0][0], left[x][-1][0], " || ".join("%s %s c%s r%s g%s w%s n%s %s..%s" % (k, s, z["corr"], z["ratio"], z["gap"], z["raw"], z["n"], z["d0"][:7], z["d1"][:7]) for _, k, s, z in v)))
        s3.put_object(Bucket=B, Key="data/warm/fred-direct/_match_rest.json.gz", Body=gzip.compress(json.dumps({"equal": out, "like": {x: sorted(v, key=lambda q: q[0])[:6] for x, v in best.items()}}).encode()), ContentType="application/gzip")
        r.section("BEA")
        try:
            bk = ssm.get_parameter(Name="/justhodl/bea-api-key", WithDecryption=True)["Parameter"]["Value"]
            for q in (dict(datasetname="ITA", Indicator="BalCurrAcct", AreaOrCountry="AllCountries", Frequency="QSA", Year="ALL"), dict(datasetname="ITA", Indicator="BalCapAcct", AreaOrCountry="AllCountries", Frequency="QSA", Year="ALL"),
                      dict(datasetname="ITA", Indicator="BalCapAcct", AreaOrCountry="AllCountries", Frequency="QNSA", Year="ALL"), dict(datasetname="IIP", TypeOfInvestment="Net", Component="Pos", Frequency="QNSA", Year="ALL")):
                try:
                    j = json.loads(C.get("https://apps.bea.gov/api/data?" + urllib.parse.urlencode(dict(q, method="GetData", UserID=bk, ResultFormat="JSON"))))["BEAAPI"]["Results"]
                    j = j[0] if isinstance(j, list) else j
                    a = j.get("Data") or j
                    say("- %s: %d rows %s" % (list(q.values())[:2] + [q["Frequency"]], len(a), json.dumps(a[-2:] if isinstance(a, list) else a)[:700]))
                except Exception as e:  # noqa: BLE001
                    say("- %s: %s" % (q["datasetname"], str(e).replace(bk, "[key]")[:200]))
                time.sleep(2)
            for x in ("IEABC", "IEABCP", "IEABCPN", "IIPUSNETIQ", "MSPUS", "QBPBSTAS", "MEDCPIM158SFRBCLE", "PCETRIM12M159SFRBDAL"):
                say("- FRED %s %s .. %s" % (x, fred.get(x, [])[:2], fred.get(x, [])[-3:]))
        except Exception as e:  # noqa: BLE001
            say("- BEA: %s" % type(e).__name__)
        r.log("%d s" % (time.time() - t0))


if __name__ == "__main__":
    main()
