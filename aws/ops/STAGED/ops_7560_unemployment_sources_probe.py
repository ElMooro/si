#!/usr/bin/env python3
"""ops 7560 - read only: every free source the unemployment engine would read, asked once.

Khalid, 2026-12-12: "I want you to create an unemployment engine that tracks unemployment worldwide and put them on a
map and also track unemployment by state and display it and all sort of unemployment data feom fred and european
database in my system and also hong kong, chile, peru, korea"

Asks FRED (national, every state, state claims, the OECD copies), the OECD's own data service (harmonised monthly
rates), Eurostat (une_rt_m), the ILO (monthly and quarterly rates for every country it has), Hong Kong's statistics
department (through data.gov.hk), Peru's central bank (BCRP), and reads the World Bank / IMF unemployment documents the
warehouse already keeps. Reports which answer, how far back, and how fresh; hands back samples as a FILE block. Nothing
is written to the bucket. No key is logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import csv
import gzip
import io
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7560_unemployment_sources_probe"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
STATES = "AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY PR".split()
NATIONAL = ("UNRATE UNRATENSA U1RATE U2RATE U4RATE U5RATE U6RATE UNEMPLOY CLF16OV CIVPART EMRATIO LNS12300060 LNS11300060 ICSA IC4WSA CCSA IURSA "
            "UEMPMEAN UEMPMED UEMPLT5 UEMP5TO14 UEMP15T26 UEMP27OV LNS13025703 LNS14000001 LNS14000002 LNS14000003 LNS14000006 LNS14000009 LNS14032183 "
            "LNS14000012 LNS14000036 LNS14000089 LNS14000091 LNS14000093 LNS14024230 LNS14000060 LNS14027659 LNS14027660 LNS14027689 LNS14027662 LNS13023621 LNS13023653 "
            "LNS13026638 LNS13023705 LNS13023557 LNS13023569 LNS12032194 NROU SAHMREALTIME SAHMCURRENT JTSJOL JTSJOR JTSQUR JTSLDR USREC LNS14049526 LNU04073395 LNU04073413 "
            "LNU04074597 CGBD25O CGMD25O CGAD25O CGDDO").split()
OECD_CC = "AU AT BE CA CL CO CR CZ DK EE FI FR DE GR HU IS IE IL IT JP KR LV LT LU MX NL NZ NO PL PT SK SI ES SE CH TR GB US EZ EU".split()


def get(url, timeout=60, tries=2, data=None, headers=None):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, data=data, headers={"User-Agent": UA, **(headers or {})})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                return r.status, (gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code in (400, 401, 403, 404):
                try:
                    return e.code, e.read()[:2000]
                except Exception:  # noqa: BLE001
                    return e.code, b""
        except Exception as e:  # noqa: BLE001
            last = type(e).__name__ + " " + str(e)[:80]
        time.sleep(3 * (i + 1))
    return None, (last or "no answer").encode()


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":"), default=str).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


def main():
    from ops_report import report
    from managed_secret import managed_secret
    import boto3
    out = {"asked_at": datetime.now(timezone.utc).isoformat()}
    with report(NAME) as r:
        r.heading("ops 7560 - unemployment engine: which free sources answer (read only)")
        key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
        r.log("FRED key present: %s" % bool(key))

        def fred_info(sid):
            st, body = get("https://api.stlouisfed.org/fred/series?" + urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json"}), timeout=30)
            if st != 200:
                return None
            try:
                s = json.loads(body)["seriess"][0]
                return {"t": s.get("title"), "f": s.get("frequency_short"), "s": s.get("observation_start"), "e": s.get("observation_end"), "u": s.get("units_short"), "sa": s.get("seasonal_adjustment_short"), "up": (s.get("last_updated") or "")[:10]}
            except Exception:  # noqa: BLE001
                return None

        r.section("A. FRED national")
        nat = {}
        for sid in NATIONAL:
            nat[sid] = fred_info(sid)
            time.sleep(0.5)
        for sid, v in nat.items():
            r.log("%s %s" % (sid, json.dumps(v)[:220] if v else "MISSING"))
        out["fred_national"] = nat

        r.section("B. FRED states (rate, claims, labour force)")
        st_info = {}
        for s in STATES:
            for sid in ("%sUR" % s, "%sICLAIMS" % s):
                st_info[sid] = fred_info(sid)
                time.sleep(0.45)
        miss = [k for k, v in st_info.items() if not v]
        r.log("states answered %d of %d; missing %s" % (len(st_info) - len(miss), len(st_info), miss))
        for k in ("CAUR", "TXUR", "DCUR", "PRUR", "CAICLAIMS", "PRICLAIMS"):
            r.log("%s %s" % (k, json.dumps(st_info.get(k))[:220]))
        out["fred_states"] = st_info
        # a county / metro probe (one each) to see if the FRED tags answer
        for sid in ("LAUCN060370000000003", "LAUMT064108000000003"):
            r.log("%s %s" % (sid, json.dumps(fred_info(sid))[:200]))

        r.section("C. FRED copies of the OECD harmonised rates")
        oc = {}
        for cc in OECD_CC:
            for sid in ("LRHUTTTT%sM156S" % cc, "LRHU24TT%sM156S" % cc):
                oc[sid] = fred_info(sid)
                time.sleep(0.45)
        for sid, v in oc.items():
            r.log("%s %s" % (sid, ("%s..%s upd %s" % (v["s"], v["e"], v["up"])) if v else "MISSING"))
        out["fred_oecd"] = oc

        r.section("D. OECD data service: harmonised monthly unemployment")
        url = ("https://sdmx.oecd.org/public/rest/data/OECD.SDD.TPS,DSD_LFS@DF_IALFS_UNE_M,1.0/all?startPeriod=2024-01&dimensionAtObservation=AllDimensions&format=csvfilewithlabels")
        st, body = get(url, timeout=120)
        r.log("OECD status %s, %s bytes" % (st, len(body)))
        oecd = {}
        if st == 200:
            rows = list(csv.DictReader(io.StringIO(body.decode("utf-8-sig", "replace"))))
            r.log("rows %d; columns %s" % (len(rows), list(rows[0].keys()) if rows else []))
            for col in (rows[0].keys() if rows else []):
                vals = sorted(set(x[col] for x in rows))
                if len(vals) < 80:
                    r.log("  %s: %s" % (col, vals[:80]))
            oecd["sample"] = rows[:40]
            last = {}
            for x in rows:
                k = x.get("REF_AREA")
                if x.get("TIME_PERIOD", "") > last.get(k, ""):
                    last[k] = x.get("TIME_PERIOD", "")
            r.log("newest month per area: %s" % json.dumps(last))
        else:
            r.log(body[:600].decode("utf-8", "replace"))
        out["oecd"] = oecd

        r.section("E. Eurostat une_rt_m")
        url = ("https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/une_rt_m?format=JSON&lang=EN&s_adj=SA&sex=T&unit=PC_ACT&sinceTimePeriod=2024-01")
        st, body = get(url, timeout=120)
        r.log("Eurostat status %s, %s bytes" % (st, len(body)))
        if st == 200:
            d = json.loads(body)
            dims = d.get("id"), d.get("size")
            r.log("dims %s; updated %s" % (json.dumps(dims), d.get("updated")))
            for dim in ("age", "geo", "time"):
                cat = d["dimension"][dim]["category"]
                r.log("  %s: %s" % (dim, list(cat.get("index", {}).keys())[:60]))
            out["eurostat"] = {"id": d.get("id"), "size": d.get("size"), "updated": d.get("updated"), "geo": d["dimension"]["geo"]["category"]["label"], "n": len(d.get("value", {}))}
        else:
            r.log(body[:600].decode("utf-8", "replace"))

        r.section("F. ILO monthly and quarterly rates")
        for ind in ("UNE_DEAP_SEX_AGE_RT_M", "UNE_DEAP_SEX_AGE_RT_Q", "UNE_2EAP_SEX_AGE_RT_A"):
            url = "https://rplumber.ilo.org/data/indicator/?" + urllib.parse.urlencode({"id": ind, "sex": "SEX_T", "classif1": "AGE_YTHADULT_YGE15", "timefrom": "2023", "type": "code", "format": ".csv"})
            st, body = get(url, timeout=150)
            r.log("%s status %s, %s bytes" % (ind, st, len(body)))
            if st == 200:
                rows = list(csv.DictReader(io.StringIO(body.decode("utf-8-sig", "replace"))))
                cols = list(rows[0].keys()) if rows else []
                newest = {}
                for x in rows:
                    a, t = x.get("ref_area"), x.get("time", "")
                    if t > newest.get(a, ""):
                        newest[a] = t
                r.log("  rows %d; columns %s; areas %d" % (len(rows), cols, len(newest)))
                r.log("  newest: %s" % json.dumps(dict(sorted(newest.items())))[:2500])
                out.setdefault("ilo", {})[ind] = {"cols": cols, "sample": rows[:8], "newest": newest}
            else:
                r.log(body[:400].decode("utf-8", "replace"))

        r.section("G. Hong Kong (data.gov.hk -> Census and Statistics Department)")
        hk = {}
        for pkg in ("hk-censtatd-tablechart-210-06101", "hk-censtatd-tablechart-210-06103"):
            st, body = get("https://data.gov.hk/en-data/api/3/action/package_show?id=" + pkg, timeout=60)
            r.log("%s package_show %s" % (pkg, st))
            if st == 200:
                res = json.loads(body).get("result", {}).get("resources", [])
                for x in res:
                    r.log("  resource %s | %s | %s" % (x.get("name"), x.get("format"), x.get("url")))
                hk[pkg] = [{"name": x.get("name"), "format": x.get("format"), "url": x.get("url")} for x in res]
                eng = [x for x in res if "English" in (x.get("name") or "")] or res
                if eng:
                    st2, b2 = get(eng[0]["url"], timeout=90)
                    r.log("  English resource %s, %s bytes; head: %s" % (st2, len(b2), b2[:1500].decode("utf-8", "replace")))
                    hk[pkg + ":head"] = b2[:60000].decode("utf-8", "replace")
        out["hk"] = hk

        r.section("H. Peru (BCRP)")
        pe = {}
        for n in range(38058, 38072):
            code = "PN%dGM" % n
            st, body = get("https://estadisticas.bcrp.gob.pe/estadisticas/series/api/%s/json/2024-1/2026-12" % code, timeout=45)
            try:
                d = json.loads(body.decode("utf-8", "replace").strip().lstrip("﻿"))
                names = [s.get("name") for s in d.get("config", {}).get("series", [])]
                per = d.get("periods", [])
                pe[code] = {"names": names, "last": per[-3:] if per else []}
                r.log("%s %s %s" % (code, names, per[-2:] if per else "no periods"))
            except Exception as e:  # noqa: BLE001
                r.log("%s status %s unreadable %s %s" % (code, st, type(e).__name__, body[:120]))
            time.sleep(0.4)
        out["peru"] = pe

        r.section("I. Korea and Chile keys and national doors")
        try:
            it = boto3.client("dynamodb", region_name="us-east-1").get_item(TableName="justhodl-api-keys", Key={"key_hash": {"S": "ecos"}}).get("Item")
            r.log("ECOS vault item present: %s" % bool(it))
        except Exception as e:  # noqa: BLE001
            r.log("ECOS vault: %s" % type(e).__name__)
        for p in ("/justhodl/ecos/api-key", "/justhodl/ecos_api", "/justhodl/kosis/api-key", "/justhodl/bcch/user"):
            r.log("SSM %s present: %s" % (p, bool(managed_secret((), (p,)))))
        st, body = get("https://ecos.bok.or.kr/api/StatisticSearch/sample/json/kr/1/10/901Y027/M/202401/202412/I61BC", timeout=45)
        r.log("ECOS sample key: %s %s" % (st, body[:400].decode("utf-8", "replace")))

        r.section("J. what the warehouse already keeps (World Bank / IMF)")
        s3 = boto3.client("s3", region_name="us-east-1")
        wh = {}
        for k in ("data/world-data/wb/SL.UEM.TOTL.ZS.json", "data/world-data/wb/SL.UEM.1524.ZS.json", "data/world-data/wb/SL.UEM.TOTL.NE.ZS.json", "data/world-data/imf/LUR.json"):
            try:
                raw = s3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read()
                d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                wh[k] = {"name": d.get("name"), "updated": d.get("updated"), "periods": [d["periods"][0], d["periods"][-1]], "counts": d.get("counts"), "projection_from": d.get("projection_from")}
                r.log("%s: %s" % (k, json.dumps(wh[k])))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (k, str(e)[:100]))
        try:
            lst = s3.list_objects_v2(Bucket="justhodl-dashboard-live", Prefix="data/world-data/imf/", MaxKeys=100)
            r.log("imf docs: %s" % [o["Key"].split("/")[-1] for o in lst.get("Contents", [])])
        except Exception as e:  # noqa: BLE001
            r.log("imf list: %s" % e)
        out["warehouse"] = wh
        block(r, "unemployment-sources.json.gz", out)
        r.kv(status="GREEN", fred_national=sum(1 for v in nat.values() if v), states=sum(1 for v in st_info.values() if v))


if __name__ == "__main__":
    main()
