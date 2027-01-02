#!/usr/bin/env python3
"""ops 19011 - read only: the shape of Hong Kong's and Taiwan's own tables, and every banked series that equals an empty yearly row's last known figure."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/lambdas/justhodl-tradingview/source"):
    sys.path.insert(0, str(ROOT / p))
NAME, BUCKET = "ops_19011_yearly_rows_leads", "justhodl-dashboard-live"
UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}
WORDS = {"IPYY": r"industr|manufactur|production", "MPRYY": r"produc\w* price|wholesale|factory|ppi|input price|output price|industrial .*price", "PPIYY": r"produc\w* price|wholesale|ppi",
         "RSYY": r"retail|sales|turnover|trade vol|consumption", "IRYY": r"consumer price|cpi|inflation", "GDPYY": r"gdp|gross domestic", "EXPYY": r"export"}


def get(url, t=90):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=t) as r:
            return r.read().decode("utf-8", "replace")
    except Exception as e:
        return "!" + type(e).__name__ + str(e)[:80]


def main():
    import boto3
    import yearly_rows as Y
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    names = json.loads((ROOT / "aws/lambdas/justhodl-unemployment/source/iso3_names.json").read_text())

    def doc(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)

    def hk(i):
        t = get("https://www.censtatd.gov.hk/api/get.php?id=%s&lang=en&full_series=1" % i)
        try:
            d = json.loads(t)
        except ValueError:
            return i, t[:200]
        rows = d["dataSet"]
        dims = {k: sorted({str(r.get(k)) for r in rows})[:14] for k in rows[0] if k not in ("figure", "period", "sd_value")}
        new = sorted({r["period"] for r in rows if r.get("freq") in ("M", "Q", "3")})[-1:]
        return i, d["header"]["title"], len(rows), dims, [r for r in rows if r["period"] in new][:26]
    with report(NAME) as rep:
        with ThreadPoolExecutor(6) as ex:
            for x in ex.map(hk, ("410-50001", "310-31001", "610-65001", "520-62001", "620-67002", "620-67003")):
                print("hk", json.dumps(x, ensure_ascii=False)[:5200])
        for f in ("A018101010", "A050104010", "A030101015"):
            t = get("https://nstatdb.dgbas.gov.tw/dgbasall/webMain.aspx?sdmx/%s/all" % f)
            try:
                d = json.loads(t)["data"]
                st = d["structure"]
                when = [x["id"] for x in st["dimensions"]["observation"][0]["values"]]
                print("tw", f, json.dumps([[x["id"], x.get("name"), [v["id"] + "=" + str(v["name"]) for v in x["values"]][:24]] for x in st["dimensions"]["series"]], ensure_ascii=False)[:1500], when[-3:])
                for k, v in list(d["dataSets"][0]["series"].items())[:14]:
                    o = sorted(((int(i), x) for i, x in v["observations"].items()))[-3:]
                    print("twv", f, k, [[when[i], x] for i, x in o])
            except Exception as e:
                print("tw", f, t[:200], type(e).__name__, str(e)[:80])
        vault = {r["symbol"]: r for r in doc("data/tradingview.json")["symbols"]}
        te = doc("data/te-feed.json").get("prices") or {}
        want = {s: te.get(s) for s, r in vault.items() if Y.split(s)[1] and r.get("status") != "LIVE"}
        print("rows", len(want), "with an old figure", sum(1 for v in want.values() if v))
        slugs = [x["Prefix"].split("/")[-2] for x in s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/natstats/", Delimiter="/").get("CommonPrefixes") or []]
        by, t0 = {}, time.time()
        nm = {a2: str(names.get(a3) or a3) if isinstance(names.get(a3), str) else str((names.get(a3) or [a3])[0]) for a2, a3 in Y.ISO3.items()}
        nm.update(HK="Hong Kong", RU="Russia", KR="Korea", VN="Viet", TR="T.rkiye|Turkey", IR="Iran", CZ="Czech", MK="Macedonia", MD="Moldova", VE="Venezuela", GB="United Kingdom", EG="Egypt", KG="Kyrgyz", XK="Kosovo", MO="Maca[uo]", TW="Taiwan", CN="China", TZ="Tanzania", CI="Ivoire|Ivory")
        need = {s[:2] for s in want}
        for slug in slugs:
            try:
                S = doc("data/warm/natstats/%s/series.json.gz" % slug)["series"]
            except Exception as e:
                print("bank", slug, str(e)[:60])
                continue
            head = slug[3:].split("-")[0]
            for a2 in need:
                own = re.search(nm[a2], slug[3:].replace("-", " "), re.I) or (slug in ("ns-rba", "ns-australia") and a2 == "AU") or (slug == "ns-uk-ons" and a2 == "GB")
                for s in S:
                    if s.get("freq") in ("M", "Q") and s["obs"] and s["obs"][-1][0] >= "2026-07" and (own or s["id"].startswith(Y.ISO3[a2] + ".") or re.search(nm[a2], str(s["name"]).split(":")[0], re.I)):
                        by.setdefault(a2, []).append((slug, s))
        print("banks", len(slugs), {k: len(v) for k, v in by.items()}, round(time.time() - t0), "s")
        for s in sorted(want):
            a2, fam = Y.split(s)
            old, hits, near = want[s], [], []
            ym = str((old or {}).get("asof"))[:7]
            for slug, x in by.get(a2, ()):
                if not re.search(WORDS[fam], str(x["name"]), re.I):
                    continue
                for how in ("asis", "calc"):
                    obs = x["obs"][-44:]
                    ch = dict(map(tuple, Y.changes(obs, how)))
                    if not ch or max(ch) != x["obs"][-1][0]:
                        continue
                    k = ym + "-01" if x["freq"] == "M" else "%s-%02d-01" % (ym[:4], (int(ym[5:7]) - 1) // 3 * 3 + 1) if re.fullmatch(r"\d{4}-\d\d", ym) else None
                    v = ch.get(k) if k else None
                    line = [slug + "/" + x["id"], str(x["name"])[:130], how, max(ch), round(ch[max(ch)], 2), None if v is None else round(v, 2)]
                    if old and v is not None and abs(v - float(old["value"])) <= 0.11:
                        hits.append(line)
                    elif re.search(r"total|general|all |overall|headline|^[^,]{1,80}$", str(x["name"]), re.I) and abs(line[4]) < 60:
                        near.append(line)
            print("m", s, json.dumps([old and [old["value"], old.get("asof")], hits[:7]], ensure_ascii=False)[:1500])
            if not hits and near:
                print("n", s, json.dumps(near[:9], ensure_ascii=False)[:1900])
        rep.kv(rows=len(want))
    print("GREEN")


if __name__ == "__main__":
    main()
