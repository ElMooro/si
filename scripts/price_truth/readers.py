"""Lab only: the documents of the engines that read the price stores: copies before, reruns in order, and what changed (sealed)."""
import base64
import json
import sys
import time
import zlib
from concurrent.futures import ThreadPoolExecutor

import run as R

DOCS = ["risk-engine", "sell-rules", "sell-signals", "stat-arb", "portfolio-builder", "risk-reward", "quant-tools", "asset-picker", "best-trades", "combined-score", "pick-models", "regime-board",
        "decision-desk", "investor-styles", "moves", "rotation-dashboard", "live-scorecard", "tool-verdicts", "debt-due", "value-bands", "portfolio-engine", "where-to-hide", "proven-portfolio"]


def of(name):
    ks = ["data/%s.json" % name, "data/%s-history.json" % name]
    for p in R.s3().get_paginator("list_objects_v2").paginate(Bucket=R.BUCKET, Prefix="data/%s/" % name, PaginationConfig={"MaxItems": 1500}):
        ks += [o["Key"] for o in p.get("Contents", [])]
    return ks


def snap(label):
    def cp(k):
        try:
            R.s3().copy_object(Bucket=R.PRIVATE, Key="backups/price-truth-readers-%s/%s" % (label, k), CopySource={"Bucket": R.BUCKET, "Key": k})
            return 1
        except Exception:  # noqa: BLE001
            return 0
    for n in DOCS:
        ks = of(n)
        with ThreadPoolExecutor(32) as ex:
            print("%-20s copied %d of %d" % (n, sum(ex.map(cp, ks)), len(ks)), flush=True)


def stamp(k):
    try:
        return R.s3().head_object(Bucket=R.BUCKET, Key=k)["LastModified"].timestamp()
    except Exception:  # noqa: BLE001
        return 0


def start(names, wait=1500):
    """names started together ("a,b"), one group after another; an engine is done when its main document is written again"""
    import boto3
    lam = boto3.client("lambda", region_name="us-east-1")
    for group in names:
        t0 = time.time()
        g = [x.split("=", 1) for x in group.split(",")]
        for n, *p in g:
            lam.invoke(FunctionName="justhodl-" + n, InvocationType="Event", Payload=(p[0] if p else "{}").replace("'", '"').encode())
        left = {n for n, *_ in g}
        while left and time.time() - t0 < wait:
            time.sleep(8)
            for n in sorted(left):
                if stamp("data/%s.json" % {"portfolio": "portfolio-engine"}.get(n, n)) > t0:
                    left.discard(n)
                    print("%-20s published after %d s" % (n, time.time() - t0), flush=True)
        if left:
            print("NOT published in time:", sorted(left), flush=True)


def fetch(label, keys):
    """old and new of some documents, sealed"""
    out = {}
    for k in keys:
        for side, b, kk in (("old", R.PRIVATE, "backups/price-truth-readers-%s/%s" % (label, k)), ("new", R.BUCKET, k)):
            try:
                x = R.s3().get_object(Bucket=b, Key=kk)["Body"].read()
                import gzip
                out.setdefault(k, {})[side] = json.loads(gzip.decompress(x) if x[:2] == b"\x1f\x8b" else x)
            except Exception as e:  # noqa: BLE001
                out.setdefault(k, {})[side] = {"error": type(e).__name__}
        print(k, {s: len(json.dumps(v)) for s, v in out[k].items()}, flush=True)
    print(R.seal(base64.b64encode(zlib.compress(json.dumps(out).encode(), 9)).decode(), R.CERT))


if __name__ == "__main__":
    a = sys.argv[1:]
    {"snap": lambda: snap(a[1]), "start": lambda: start(a[1:]), "fetch": lambda: fetch(a[1], a[2:])}[a[0]]()
