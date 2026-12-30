#!/usr/bin/env python3
"""The Season test (engine justhodl-season).  study: the wide table of rules, printed.  record: data/season/record.json.  Sums only."""
import gzip
import json
import pathlib
import sys
import time

import boto3
import numpy as np

sys.path[:0] = [str(pathlib.Path(__file__).resolve().parent), str(pathlib.Path(__file__).resolve().parents[2] / "aws" / "lambdas" / "justhodl-season" / "source")]
import walk as W  # noqa: E402

BUCKET = "justhodl-dashboard-live"
s3 = boto3.client("s3", region_name="us-east-1")


def get(key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def load(log):
    t0 = time.time()
    tick = get("sharadar-bank/tickers.json.gz")
    ix = {c: i for i, c in enumerate(tick["columns"])}
    stock = {x[ix["ticker"]] for x in tick["rows"] if x[ix["table"]] == "SEP" and x[ix["category"]] in W.KEEP}
    fund = {x[ix["ticker"]] for x in tick["rows"] if x[ix["table"]] == "SFP" and "ETF" in str(x[ix["category"]]) and not W.GEARED.search(str(x[ix["name"]]))}
    sep, sfp, cap = (get("sharadar-bank/m/%s.json.gz" % k)["t"] for k in ("sep", "sfp", "mcap"))
    spy = sfp["SPY"]
    ks = sorted(spy)
    today = time.strftime("%Y-%m")
    months = [m for m in W.months_between("1997-12", ks[-1]) if m < today]        # finished months only
    sp = {b: spy[b][1] / spy[a][1] - 1 for a, b in zip(ks, ks[1:])}
    at = {m: i for i, m in enumerate(months)}
    names = sorted(t for t in sep if t in stock)
    R, _ = W.matrix(sep, names, months)
    big = np.full(R.shape, -1.0)
    for i, t in enumerate(names):
        for m, v in (cap.get(t) or {}).items():
            if m in at and v and v[1]:
                big[i, at[m]] = v[1]
    member = np.zeros(R.shape, bool)
    for j in range(R.shape[1]):
        top = np.argsort(-big[:, j])[:W.LARGEST]
        member[top[big[top, j] > 0], j] = True
    fn = sorted(t for t in sfp if t in fund)
    FR, FV = W.matrix(sfp, fn, months)
    log("stocks %d, funds %d, months %d to %s, middle of the funds' volume field %.0f, %.0f s" % (len(names), len(fn), len(months), months[-1], np.nanmedian(FV[:, -1]), time.time() - t0))
    return months, sp, (R, member), (FR, FV >= W.FUND_DV)


def study(log=print):
    months, sp, S, F = load(log)
    for label, (M, mem) in (("STOCKS", S), ("FUNDS", F)):
        out, field = W.walk(M, mem, sp, months, "2008-01")
        for a, b in (("2008-01", "2016-12"), ("2017-01", "9999")):
            log("== %s %s to %s" % (label, a, b))
            for x in W.table(out, field, a, b):
                log(" ".join("%s=%s" % (k, v) for k, v in x.items()))


if __name__ == "__main__":
    study() if sys.argv[1:] == ["study"] else sys.exit("the record comes with the rule")
