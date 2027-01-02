"""ops 10761 (watchlist task, read only): every row of every watchlist document that is read from a stand-in (closest relative, a fund
holding the index, the index without dividends) is counted, with any that lacks the words naming what it stands in for; and the live
page script is checked for the 4.2.0 label (each such row says so on the row, not only on hover). Nothing is written."""
import gzip
import json
import pathlib
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
B = "justhodl-dashboard-live"


def doc(s3, k):
    b = s3.get_object(Bucket=B, Key=k)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def main():
    import boto3
    import jh_pass
    s3 = boto3.client("s3")
    with report("ops_10761_standin_check") as r:
        ix = doc(s3, "data/watch-barometers.json")
        ids = [l["id"] for l in ix.get("lists") or []]
        seen, kinds, nowords, nofrom, examples = set(), {}, [], 0, []

        def one(i):
            try:
                return doc(s3, "data/watch-barometers/l/%s.json" % i)
            except Exception:  # noqa: BLE001
                return {}
        with ThreadPoolExecutor(16) as ex:
            for d in ex.map(one, ids):
                for row in d.get("rows") or []:
                    if row.get("how") not in ("near", "fund", "px") or row["s"] in seen:
                        continue
                    seen.add(row["s"])
                    kinds[row["how"]] = kinds.get(row["how"], 0) + 1
                    if not str(row.get("by") or "").strip():
                        nowords.append(row["s"])
                    if not row.get("from"):
                        nofrom += 1
                    if len(examples) < 8:
                        examples.append("%s -> %s" % (row["s"], row.get("by")))
        r.kv(lists=len(ids), standin_tickers=len(seen), without_words=len(nowords), without_single_source=nofrom, **kinds)
        r.log("examples %s" % examples)
        r.log("without words %s" % nowords[:40])
        u = "https://justhodl.ai/jh-barometers.js"
        h = {"User-Agent": "JustHodl check"}
        h.update(jh_pass.headers(u))
        try:
            js = urllib.request.urlopen(urllib.request.Request(u, headers=h), timeout=60).read().decode("utf-8", "replace")
            r.kv(page_4_2_0="jh-barometers.js 4.2.0" in js, label_helper="function si(r)" in js)
        except Exception as e:  # noqa: BLE001
            r.log("page read failed %r" % e)
        r.ok("done")


if __name__ == "__main__":
    main()
