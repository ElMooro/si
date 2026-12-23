"""ops 15728 - READ-ONLY at every publisher.  The last answer formats still open for the smaller official publishers (one request
per address) and Mongolia's table list.  Writes one working file for this task only (data/natstats/_dev/small3.json)."""
import base64
import importlib.util as iu
import json
import pathlib
import re
import sys
import time
import urllib.parse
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


def folders(base, path="", depth=0, out=None):
    """every table of a PxWeb service, folder by folder"""
    out = [] if out is None else out
    v = raw(base + urllib.parse.quote(path))
    try:
        rows = json.loads(v["h"])
    except Exception:  # noqa: BLE001
        return out
    for x in rows:
        q = (path + "/" + x["id"]).strip("/")
        if x.get("type") == "l" and depth < 3 and not re.search(r"population|education|health|society|regional|historical|environment$|census", x["id"], re.I):
            time.sleep(0.4)
            folders(base, q, depth + 1, out)
        elif x.get("type") == "t":
            out.append([q, x.get("text"), (x.get("updated") or "")[:10]])
    return out


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3")
    urls = json.loads((ROOT / "aws/ops/STAGED/ops_15728_urls.json").read_text())
    with report("ops_15728_small_publisher_last_formats") as r:
        with ThreadPoolExecutor(30) as ex:
            fm = ex.submit(folders, "https://data.1212.mn/api/v1/en/NSO/")
            out = dict(zip(urls, ex.map(raw, urls.values())))
            out["mn-tables"] = {"s": 200, "h": json.dumps(fm.result(timeout=400))}
        s3.put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/small3.json", Body=json.dumps(out).encode(), ContentType="application/json", CacheControl="no-store")
        for k, v in out.items():
            r.log("%-12s %s %s %s" % (k, v["s"], v.get("n", ""), v.get("ct") or v.get("e", "")[:120]))
        r.ok("%d of %d addresses answer" % (sum(1 for v in out.values() if v["s"] == 200), len(out)))


if __name__ == "__main__":
    main()
