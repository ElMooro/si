"""ops 15726 - READ-ONLY at every publisher.  A second look at the smaller official publishers that answered: whole table
lists and pages, and which request the African national data pages answer with data.  One request per address, no key.
Writes one working file for this task (data/natstats/_dev/small.json)."""
import json
import pathlib
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (compatible; personal research; statistics reader)", "Accept": "*/*", "Accept-Language": "en"}
H = "https://cotedivoire.opendataforafrica.org"
D = "jynwpug"
KN = {"meta": (H + "/api/1.0/meta/dataset/" + D, None), "data-dataset": (H + "/api/1.0/data/dataset/" + D, None), "data": (H + "/api/1.0/data/" + D, None),
      "ts": (H + "/api/1.0/timeseries/" + D, None), "v2": (H + "/api/2.0/data?datasetId=" + D, None), "sdmx": (H + "/api/1.0/sdmx/data/" + D, None),
      "sdmx2": (H + "/api/1.0/sdmx/" + D, None), "details": (H + "/api/1.0/data/details?datasetId=" + D, None),
      "raw": (H + "/api/1.0/data/raw", {"Dataset": D, "Header": [], "Stub": [], "Filter": [], "Frequencies": []}),
      "pivot": (H + "/api/1.0/data/pivot", {"Dataset": D, "Header": [{"DimensionId": "Time", "Members": [], "UiMode": "allData"}], "Stub": [], "Filter": [], "Frequencies": ["M", "Q", "A"]}),
      "robots": (H + "/robots.txt", None), "terms": (H + "/legal/termsofuse", None), "page": (H + "/" + D, None)}


def get(u, body=None, cap=8_000_000, t=60):
    h = dict(UA)
    if body is not None:
        h["Content-Type"] = "application/json"
        body = json.dumps(body).encode()
    try:
        with urllib.request.urlopen(urllib.request.Request(u.replace(" ", "%20"), headers=h, data=body), timeout=t) as r:
            b = r.read(cap)
            return {"s": r.status, "ct": (r.headers.get("Content-Type") or "")[:50], "n": len(b), "u": r.geturl(), "h": b.decode("utf-8", "replace")}
    except Exception as ex:  # noqa: BLE001
        x = ""
        try:
            x = ex.read(400).decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            pass
        return {"s": getattr(ex, "code", None) or type(ex).__name__, "e": (str(ex) + " " + x)[:400], "h": ""}


def main():
    import boto3
    from ops_report import report
    urls = json.loads((ROOT / "aws/ops/STAGED/ops_15726_urls.json").read_text())
    with report("ops_15726_small_publishers_second_look") as r:
        with ThreadPoolExecutor(24) as ex:
            out = dict(zip(urls, ex.map(lambda k: get(urls[k]), urls)))
        kn = {k: get(u, b) for k, (u, b) in KN.items()}
        for k, v in list(out.items()) + [("africa " + k, v) for k, v in kn.items()]:
            r.log("%-18s %s %s %s" % (k, v["s"], v.get("n", ""), v.get("ct") or v.get("e", "")[:120]))
        boto3.client("s3").put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/small.json", Body=json.dumps({"pages": out, "kn": kn}).encode(), ContentType="application/json", CacheControl="no-store")
        r.ok("%d of %d answer" % (sum(1 for v in out.values() if v["s"] == 200), len(out)))


if __name__ == "__main__":
    main()
