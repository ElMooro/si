#!/usr/bin/env python3
"""ops 19012 - read only: Eurostat, the OECD, Taiwan's statistics office and China's releases beside the last known figures of the empty yearly rows."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import csv
import gzip
import io
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/lambdas/justhodl-tradingview/source"):
    sys.path.insert(0, str(ROOT / p))
NAME, BUCKET = "ops_19012_yearly_rows_official", "justhodl-dashboard-live"
UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}
ES = "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/%s/%s?format=SDMX-CSV&startPeriod=2026-01"
TABLES = {"ip": ("sts_inpr_m", "M.PRD.B-D.CA.PCH_SM."), "ip2": ("sts_inpr_m", "M.PROD.B-D.CA.PCH_SM."), "rs": ("sts_trtu_m", "M.VOL_SLS.G47.CA.PCH_SM."), "rs2": ("sts_trtu_m", "M.TOVV.G47.CA.PCH_SM."),
          "pd": ("sts_inppd_m", "M.PRC_PRR_DOM.B-E36.NSA.PCH_SM."), "pt": ("sts_inpp_m", "M.PRC_PRR.B-E36.NSA.PCH_SM."), "ptc": ("sts_inpp_m", "M.PRC_PRR.C.NSA.PCH_SM."), "pdc": ("sts_inppd_m", "M.PRC_PRR_DOM.C.NSA.PCH_SM."),
          "pn": ("sts_inppnd_m", "M.PRC_PRR_NDOM.B-E36.NSA.PCH_SM.")}
FAM = {"IPYY": ("ip", "ip2"), "RSYY": ("rs", "rs2"), "MPRYY": ("pd", "pt", "pdc", "ptc")}


def get(url, t=60):
    s = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=t) as r:
            return r.read().decode("utf-8", "replace"), round(time.time() - s, 1)
    except Exception as e:
        body = ""
        try:
            body = e.read()[:200].decode("utf-8", "replace")
        except Exception:
            pass
        return "!%s %s %s" % (type(e).__name__, str(e)[:60], body), round(time.time() - s, 1)


def main():
    import boto3
    import yearly_rows as Y
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def doc(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)

    def table(k):
        t, s = get(ES % TABLES[k])
        out = {}
        if not t.startswith("!"):
            for r in csv.DictReader(io.StringIO(t)):
                if r.get("OBS_VALUE"):
                    out.setdefault({"EL": "GR", "UK": "GB"}.get(r["geo"], r["geo"]), {})[r["TIME_PERIOD"]] = float(r["OBS_VALUE"])
        return k, out, s, t[:160]
    with report(NAME) as rep:
        vault = {r["symbol"]: r for r in doc("data/tradingview.json")["symbols"]}
        te = doc("data/te-feed.json").get("prices") or {}
        fam = [s for s in vault if Y.split(s)[1]]
        left = [s for s in fam if vault[s].get("status") != "LIVE"]
        with ThreadPoolExecutor(5) as ex:
            E = {}
            for k, o, s, head in ex.map(table, TABLES):
                E[k] = o
                print("es", k, len(o), s, "" if o else head)
        for s in sorted(fam):
            a2, f = Y.split(s)
            if f not in FAM:
                continue
            o = te.get(s) or {}
            ym = str(o.get("asof"))[:7]
            L = [[k, max(E[k][a2]), E[k][a2][max(E[k][a2])], E[k][a2].get(ym)] for k in FAM[f] if E[k].get(a2)]
            if L:
                print("e", "LEFT" if s in left else "live", s, vault[s].get("value"), str(vault[s].get("asof"))[:10], "| old", o.get("value"), ym, "|", json.dumps(L))
        kei = [f["url"] for k, f in json.loads((ROOT / "aws/lambdas/justhodl-direct-sources/source/ds_map.json").read_text())["files"].items() if k == "oecd:KEI"][0]
        base = kei.split("/data/")[0] + "/data/" + kei.split("/data/")[1].split("/")[0]
        a3 = "+".join(sorted({Y.ISO3[s[:2]] for s in left}))
        t, sec = get(base + "/%s.M+Q.PP+PRVM+TOVM.....GY?startPeriod=2026-01&format=csvfile" % a3, 90)
        K = {}
        if t.startswith("!"):
            print("kei", sec, t, base)
            t, sec = get(base + "/%s.......?startPeriod=2026-05&format=csvfile" % a3, 90)
        for r in csv.DictReader(io.StringIO(t)) if not t.startswith("!") else ():
            if r.get("MEASURE") in ("PP", "PRVM", "TOVM", "PRMNTO", "PI") and r.get("OBS_VALUE") and r.get("TRANSFORMATION") == "GY":
                K.setdefault((r["REF_AREA"], r["MEASURE"], r["FREQ"], r.get("ACTIVITY"), r.get("ADJUSTMENT")), {})[r["TIME_PERIOD"]] = round(float(r["OBS_VALUE"]), 2)
        print("kei", sec, len(t), len(K))
        for k in sorted(K, key=str):
            print("k", k, sorted(K[k].items())[-6:])
        G = {}
        for s in doc("data/warm/natstats/ns-world-gem/series.json.gz")["series"]:
            m = re.fullmatch(r"(IPTOT\w+|RETSALES\w+|DXGSRMRCHNSCD)\.([A-Z]{3})(\.[MQ])?", s["id"])
            if m and s.get("freq") == "M":
                G[(m[1], m[2])] = dict(map(tuple, Y.changes(s["obs"][-40:], "calc")))
        print("gem", len(G), sorted({k[0] for k in G}))
        for s in sorted(left):
            a2, f = Y.split(s)
            o = te.get(s) or {}
            for k, v in G.items():
                if k[1] == Y.ISO3[a2] and v and (f == "IPYY" and k[0].startswith("IPTOT") or f == "RSYY" and k[0].startswith("RET")):
                    x = v.get(str(o.get("asof"))[:7] + "-01")
                    print("g", s, k[0], max(v), round(v[max(v)], 2), "| old", o.get("value"), o.get("asof"), "| then", None if x is None else round(x, 2))
        U = "https://nstatdb.dgbas.gov.tw/dgbasAll/webMain.aspx?sdmx/%s&startTime=%s&endTime=2026%s"
        for f, q in (("A018101010/3..Q.", "2024"), ("A018101010/3.1+2+3+4..Q.", "2024"), ("A018101010/3.1.Q.", "2024"), ("A018101010/3.Q.", "2024"), ("A050104010/1.1+2+3+4..M.", "2025"), ("A050104010/1.1.M.", "2025"), ("A050104010/1..M.", "2025")):
            t, sec = get(U % (f, q, ""), 40)
            try:
                d = json.loads(t)["data"]
                w = [x["id"] for x in d["structure"]["dimensions"]["observation"][0]["values"]]
                print("tw", f, sec, json.dumps([[x["id"], [v["id"] + "=" + str(v["name"]) for v in x["values"]]] for x in d["structure"]["dimensions"]["series"]], ensure_ascii=False)[:500], w[-3:])
                for k, v in list(d["dataSets"][0]["series"].items())[:4]:
                    ob = v["observations"]
                    print("twv", f, k, [[w[int(i)], ob[i]] for i in sorted(ob, key=int)[-4:]] if isinstance(ob, dict) else str(ob)[:200])
            except Exception as e:
                print("tw", f, sec, t[:160].replace("\n", " "), type(e).__name__)

        def tab(i):
            t, _ = get("https://nstatdb.dgbas.gov.tw/dgbasall/webMain.aspx?sdmx/%s/all" % i, 30)
            try:
                return i, json.loads(t)["data"]["structure"]["name"]
            except Exception:
                return i, None
        ids = ["A03%02d01%s" % (n, e) for n in range(1, 10) for e in ("015", "010")] + ["A03%02d02%s" % (n, e) for n in range(1, 10) for e in ("015", "010")] + ["A0504%02d010" % n for n in range(1, 6)] + ["A0505%02d010" % n for n in range(1, 4)] + ["A0601%02d010" % n for n in range(1, 6)] + ["A0801%02d010" % n for n in range(1, 4)] + ["A0812%02d010" % n for n in range(1, 4)]
        with ThreadPoolExecutor(3) as ex:
            print("twt", json.dumps([x for x in ex.map(tab, ids) if x[1]], ensure_ascii=False))
        for want in ("ns-brazil/8880.11709.56734", "ns-brazil/8880.11709.56733", "ns-latin-america/CHL.544.M", "ns-africa/alhlnpg.PCPI_IX-2022.M"):
            slug, i = want.split("/", 1)
            x = next(x for x in doc("data/warm/natstats/%s/series.json.gz" % slug)["series"] if x["id"] == i)
            print("b", want, x["name"], x["unit"], x["obs"][-7:])
        for slug, rx in (("ns-australia", r"PPI.*[Ff]inal"), ("ns-sweden", r"[Rr]etail.*"), ("ns-uk-ons", r"[Pp]roducer|PPI|output price"), ("ns-ireland", r"Retail Sales Index Volume Adjusted, All retail"), ("ns-kosovo", r"[Ii]ndustr.*(production|volume)"),
                         ("ns-israel", r"[Pp]roducer|[Ii]ndustrial"), ("ns-new-zealand", r"[Pp]roducers? price|manufactur"), ("ns-azerbaijan", r"."), ("ns-morocco", r"[Pp]roducer|[Ii]ndustr"), ("ns-qatar", r"[Pp]roducer|[Ii]ndustr"), ("ns-saudi", r"[Pp]roducer|[Ii]ndustrial prod|[Pp]oint"), ("ns-philippines", r"[Vv]olume of [Pp]roduction|VoPI|[Rr]etail"), ("ns-ukraine", r"[Ii]ndustr"), ("ns-russia", r"[Rr]etail|[Ii]ndustr|[Pp]roducer"), ("ns-mongolia", r"[Pp]roducer|[Ii]ndustrial prod"), ("ns-north-macedonia", r"[Rr]etail|[Tt]urnover"), ("ns-armenia", r"producer price|[Rr]etail|Volume of Industrial Production"), ("ns-georgia", r"[Rr]etail|[Pp]roducer|[Ii]ndustr"), ("ns-south-africa", r"."), ("ns-india", r".")):
            S = [x for x in doc("data/warm/natstats/%s/series.json.gz" % slug)["series"] if re.search(rx, x["name"]) and x["obs"] and x["obs"][-1][0] >= "2026-07" and x["freq"] in "MQ"]
            S.sort(key=lambda x: len(x["name"]))
            for x in S[:14]:
                print("c", slug + "/" + x["id"], x["name"][:170], x["freq"], x["obs"][-1], x["obs"][-6:-5])
        rep.kv(left=len(left))
    print("GREEN")


if __name__ == "__main__":
    main()
