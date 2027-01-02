"""ops 15727 - READ-ONLY at every publisher.  How the smaller official publishers answer (one request per address), and what
the African national data sets picked for this task hold (names, dates, how many series).  No key, a pause between questions to
the same service.  Writes working files for this task only (data/natstats/_dev/small2.json, africa.json)."""
import base64
import importlib.util as iu
import json
import pathlib
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
spec = iu.spec_from_file_location("second", ROOT / "aws/ops/STAGED/ops_15726_small_publishers_second_look.py")
P = iu.module_from_spec(spec)
spec.loader.exec_module(P)


def raw(u):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=P.UA), timeout=60) as r:
            b = r.read(6_000_000)
            t = b.decode("utf-8", "replace")
            v = {"s": r.status, "ct": (r.headers.get("Content-Type") or "")[:60], "n": len(b), "u": r.geturl()}
            if b[:2] == b"PK" or b[:4] == b"\xd0\xcf\x11\xe0":
                v["b64"] = base64.b64encode(b).decode()
            else:
                v["h"] = t
            return v
    except Exception as ex:  # noqa: BLE001
        x = ""
        try:
            x = ex.read(300).decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            pass
        return {"s": getattr(ex, "code", None) or type(ex).__name__, "e": (str(ex) + " " + x)[:300]}


def country(sets):
    out = []
    for c, i, n, src, upd in sets:
        t0 = time.time()
        v = P.get("https://%s.opendataforafrica.org/api/2.0/data?datasetId=%s" % (c, i), cap=40_000_000, t=90)
        row = {"c": c, "id": i, "name": n, "src": src, "upd": upd, "s": v["s"], "n": v.get("n")}
        try:
            d = json.loads(v["h"])
            s = d.get("data") or []
            row.update(more=bool(d.get("continuationToken")), series=len(s), freq=sorted({x.get("frequency") or "" for x in s}), first=min((x.get("startDate") or "9" for x in s), default="")[:10], last=max((x.get("endDate") or "" for x in s), default="")[:10])
            dims = [k for k in (s[0] if s else {}) if isinstance(s[0][k], dict)]
            row["dims"] = {k: sorted({str((x.get(k) or {}).get("name")) for x in s})[:60] for k in dims}
            row["one"] = {k: v2 for k, v2 in (s[0] if s else {}).items() if k != "values"}
        except Exception as e:  # noqa: BLE001
            row["err"] = str(e)[:100] + " " + v.get("e", v["h"][:100])
        row["t"] = round(time.time() - t0, 1)
        out.append(row)
        time.sleep(0.8)
    return out


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3")
    urls = json.loads((ROOT / "aws/ops/STAGED/ops_15727_urls.json").read_text())
    sets = json.loads((ROOT / "aws/ops/STAGED/ops_15727_africa_sets.json").read_text())
    by = {}
    for x in sets:
        by.setdefault(x[0], []).append(x)
    with report("ops_15727_small_publisher_formats") as r:
        with ThreadPoolExecutor(30) as ex:
            fa = ex.map(country, by.values())
            out = dict(zip(urls, ex.map(raw, urls.values())))
            s3.put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/small2.json", Body=json.dumps(out).encode(), ContentType="application/json", CacheControl="no-store")
            af = [x for y in fa for x in y]
        s3.put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/africa.json", Body=json.dumps(af).encode(), ContentType="application/json", CacheControl="no-store")
        for k, v in out.items():
            r.log("%-12s %s %s %s" % (k, v["s"], v.get("n", ""), v.get("ct") or v.get("e", "")[:120]))
        good = [x for x in af if x.get("series")]
        r.ok("%d of %d addresses answer; %d of %d African data sets hold series" % (sum(1 for v in out.values() if v["s"] == 200), len(out), len(good), len(af)))


if __name__ == "__main__":
    main()
