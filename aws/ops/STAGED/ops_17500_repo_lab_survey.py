#!/usr/bin/env python3
"""ops 17500 - read-only: what the repo board, the New York Fed banks and free official sources hold for the repo engine (Khalid
Dec 24 14:44 UTC: "Same for Repo engine enhance it and add as many visuals as needed"). Writes nothing in AWS; official public
figures come back in one packed parcel."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept-Encoding": "gzip"}
Z1 = ("FL892150005 FL712151003 FL762151005 FL752151005 FL512151003 FL542151073 FL672151003 FL642151073 FL662151003 FL732151003 FL262151005 FL892050005 "
      "FL102051003 FL212051003 FL712051005 FL762051005 FL752051005 FL542051075 FL572051005 FL222051043 FL632051000 FL652051003 FL402050005 FL662051003 FL262051005 "
      "FL712151103 FL762150005 FL752150005 FL762050005 FL752050005").split()
FR = "DFF DFEDTAR DFEDTARU DFEDTARL TB3MS DTB3 DTB4WK VIXCLS BAA10Y TEDRATE RPONTSYD RRPONTSYD WLRRAL WORAL GDP NFCI USEPUINDXD".split()
WANT = re.compile(r"^(FNYR-|D_|REPO-(TRIV1|DVP|GCF)_(AR|TV|OV)_|FICC-|MMF-MMF_RP_|MMF-MY_MMF_RP_|NYPD-|DTCC-|GC_SURVEY|RRPONTSY|SRF|IORB$|IOER$|DFEDTAR|DFF$|WRESBAL|WTREGEN|WALCL|WLCFLPCL|SWPT|TEDRATE|WREPOFOR|HAIRCUT-.*median|HAIRCUT-(us-treas|agency-mbs|equit|corporates).*|SOFR)")


def get(url, timeout=60, tries=3, ua=None):
    e = None
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=ua or UA), timeout=timeout) as x:
                b = x.read()
            return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except Exception as ex:  # noqa: BLE001
            e = ex
            time.sleep(2 * (i + 1))
    return ("ERR " + re.sub(r"api_key=\w+", "", repr(e))[:120]).encode()


def main():
    from ops_report import report
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]

    def obj(k):
        try:
            b = s3.get_object(Bucket=B, Key=k)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except Exception as ex:  # noqa: BLE001
            return {"_err": str(ex)[:100]}
    out = {}
    with report("ops_17500_repo_lab_survey") as r:
        board = obj("data/repo.json")
        r.log("board as of %s keys %s" % (board.get("as_of"), list(board)))
        rows, sids = [], {}
        for g in board.get("groups", []):
            r.log("GROUP %s: %d" % (g["name"], len(g["series"])))
            for s in g["series"]:
                rows.append([s.get("id"), s.get("label"), g["name"], s.get("last"), s.get("last_value"), s.get("sid")])
                if WANT.match(s["id"]):
                    sids[s["id"]] = s["sid"]
        out["board"] = rows
        r.log("histories wanted: %d" % len(sids))
        with ThreadPoolExecutor(12) as ex:
            H = dict(zip(sids, ex.map(lambda i: obj("data/repo-history/%s.json" % sids[i]), sids)))
        first = {}
        out["h"] = {}
        for i, h in H.items():
            d, v = h.get("dates") or [], h.get("values") or []
            if d:
                first[i] = (d[0], d[-1], len(d))
                out["h"][i] = [d, [float("%.7g" % x) if isinstance(x, (int, float)) else None for x in v]]
        for i, f in sorted(first.items()):
            r.log("%s %s..%s %d" % ((i,) + f))
        for k in ("data/repo-market.json", "data/settlement-fails.json", "data/treasury-rehypo.json", "data/fed-collateral.json", "data/repo-lending.json"):
            d = obj(k)
            out.setdefault("docs", {})[k] = d if len(json.dumps(d)) < 200000 else {"_big": len(json.dumps(d))}
            r.log("%s %s" % (k, json.dumps(d)[:300]))
        g = obj("data/treasury-buyers/gcf-bank.json")
        out["gcf"] = g.get("days")
        r.log("gcf bank %s %s" % (len(g.get("days") or []), json.dumps((g.get("days") or [])[:1] + (g.get("days") or [])[-1:])))
        for k in ("hist/repo_ops.json.gz", "hist/seclending_ops.json.gz", "seclending-history.json.gz", "rp-reverserepo-history.json.gz", "rp-repo-history.json.gz"):
            d = obj("data/warm/nyfed-markets/" + k)
            r.log("BANK %s %s" % (k, json.dumps(d)[:900]))
        for pre in ("data/warm/nyfed-markets/", "data/warm/nyfed-markets/hist/", "data/warm/boe", "data/warm/snb", "data/warm/boc", "data/warm/bank-of-canada", "data/warm/boj"):
            q = s3.list_objects_v2(Bucket=B, Prefix=pre, Delimiter="/", MaxKeys=60)
            r.log("LIST %s %s | %s" % (pre, [x["Key"][len(pre):] + ":%d" % x["Size"] for x in q.get("Contents", [])][:40], [x["Prefix"] for x in q.get("CommonPrefixes", [])][:30]))

        def fred(sid):
            b = get("https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&api_key=%s" % (sid, key))
            try:
                return [[x["date"], float(x["value"])] for x in json.loads(b)["observations"] if x["value"] not in (".", "")]
            except Exception:  # noqa: BLE001
                return []
        ids = ["BOGZ1%sQ" % z for z in Z1] + FR
        with ThreadPoolExecutor(3) as ex:
            out["fred"] = dict(zip(ids, ex.map(fred, ids)))
        r.log("; ".join("%s %d %s..%s %s" % (k, len(v), v[0][0] if v else "", v[-1][0] if v else "", v[-1][1] if v else "") for k, v in out["fred"].items()))
        b = get("https://api.stlouisfed.org/fred/series/search?file_type=json&search_text=repurchase+agreements&order_by=observation_start&sort_order=asc&limit=60&filter_variable=frequency&filter_value=Weekly&api_key=" + key)
        try:
            r.log("OLD WEEKLY " + "; ".join("%s %s..%s %s" % (x["id"], x["observation_start"], x["observation_end"], x["title"][:70]) for x in json.loads(b)["seriess"]))
        except Exception as ex2:  # noqa: BLE001
            r.log(repr(ex2))
        y = json.loads(get("https://query1.finance.yahoo.com/v8/finance/chart/%5EGSPC?period1=-1325583000&period2=" + str(int(time.time())) + "&interval=1d"))["chart"]["result"][0]
        off = y["meta"].get("gmtoffset") or 0
        out["spx"] = [[time.strftime("%Y-%m-%d", time.gmtime(t + off)), round(c, 2)] for t, c in zip(y["timestamp"], y["indicators"]["quote"][0]["close"]) if c]
        r.log("spx %d %s %s" % (len(out["spx"]), out["spx"][0], out["spx"][-1]))
        api = "https://markets.newyorkfed.org/api"
        P = {"rp_last": api + "/rp/all/all/results/last/6.json", "rrp_det": api + "/rp/reverserepo/all/results/last/2.json", "sec_sum": api + "/seclending/all/results/summary/last/5.json",
             "sec_1999": api + "/seclending/all/results/summary/search.json?startDate=1999-04-01&endDate=1999-12-31", "sec_det": api + "/seclending/all/results/details/latest.json",
             "ny_sec": api + "/rates/secured/all/latest.json", "gcf_csv": "https://cms-prod.dtcc.com/data/gcfindex.csv?v=%d" % (time.time() * 1000),
             "boc": "https://www.bankofcanada.ca/valet/observations/group/CORRA/json?recent=2", "boc2": "https://www.bankofcanada.ca/valet/groups/CORRA/json", "boc3": "https://www.bankofcanada.ca/valet/observations/V39079/json?start_date=1996-01-01&end_date=1996-03-01",
             "snb": "https://data.snb.ch/api/cube/snbgwdzid/data/csv/en?fromDate=2026-12-01", "snb_dim": "https://data.snb.ch/api/cube/snbgwdzid/dimensions/en",
             "jsda": "https://www.jsda.or.jp/shijyo/toukei/tokyorepo/index.html", "boj": "https://www.stat-search.boj.or.jp/api/v1/getMetadata?db=FM01&lang=en&format=json",
             "ofr": "https://data.financialresearch.gov/v1/metadata/query?query=*NCCBR*", "ofr2": "https://data.financialresearch.gov/v1/metadata/datasets", "boe": "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Jan/1996&Dateto=01/Mar/1996&SeriesCodes=IUDGR1W,IUDSOIA,IUDBEDR&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N"}
        with ThreadPoolExecutor(6) as ex:
            for k, b in zip(P, ex.map(get, P.values())):
                r.log("PROBE %s %d | %s" % (k, len(b), re.sub(r"\s+", " ", b[:1500].decode("utf-8", "replace"))))
        raw = gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9)
        r.log("parcel %d bytes" % len(raw))
        t = base64.b64encode(raw).decode()
        r.lines += ["<!-- PARCEL"] + [t[i:i + 200] for i in range(0, len(t), 200)] + ["PARCEL-END -->"]


if __name__ == "__main__":
    main()
