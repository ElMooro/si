#!/usr/bin/env python3
"""The Season test (engine justhodl-season).  study: the wide table of rules, printed.  record: data/season/record.json, sums only.
engine: the engine itself, run from the repository."""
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


VERDICTS = ("held_up", "once_up", "none", "once_down", "held_down")
COST = 0.002                    # a monthly change of the whole list: a tenth of a percent to buy, the same to sell


def verdict_rules(rule):
    a, b = rule
    up, down = (lambda f: (np.minimum(f["t1"], f["t2"]) >= b) & (f["t"] >= a)), (lambda f: (np.maximum(f["t1"], f["t2"]) <= -b) & (f["t"] <= -a))
    return (("held_up", up), ("once_up", lambda f: (f["t"] >= 2) & ~up(f)), ("none", lambda f: (np.abs(f["t"]) < 2) & ~up(f) & ~down(f)),
            ("once_down", lambda f: (f["t"] <= -2) & ~down(f)), ("held_down", down))


def line(series):
    """{per year, worst fall} of a list of monthly returns"""
    v = np.cumprod(1 + np.array(series))
    top = np.maximum.accumulate(np.concatenate([[1.0], v]))[1:]
    return {"year": round(100 * (float(v[-1]) ** (12 / len(series)) - 1), 1), "worst": round(100 * float((v / top - 1).min()), 0), "months": len(series)}


def books(out, field, sp, start):
    """buying every season that held up for its month, equal parts, after costs; a month with fewer than five names is spent in the S&P 500"""
    got = {k: {m: x for m, *x in out[k]} for k in ("held_up", "held_down")}
    rows = [(m, x) for m, *x in field if m >= start and m in sp]
    def of(k):  # noqa: E306
        return [got[k][m][1] - COST if m in got[k] and got[k][m][0] >= 5 else sp[m] for m, _ in rows]
    return {"held_up": line(of("held_up")), "held_down": line(of("held_down")), "all": line([x[1] for _, x in rows]), "sp": line([sp[m] for m, _ in rows])}


def years(out, field):
    F = {}
    for m, n, avg, *_ in field:
        F.setdefault(m[:4], []).append(avg)
    rows = []
    for y in sorted(F):
        r = [int(y), round(100 * float(np.mean(F[y])), 2)]
        for k in ("held_up", "held_down"):
            v = [x for x in out[k] if x[0][:4] == y]
            n = sum(x[1] for x in v)
            r += [round(100 * sum(x[1] * x[3] for x in v) / n, 2) if n else None, n]
        rows.append(r)
    return rows


def luck(rule, tries=200, seed=20261230):
    """today's own list again and again with each year's months dealt out at random (the same deal for every name, so what moves
    together stays together): how many seasons would hold up by chance"""
    import sn_build as B
    rows = {}
    try:
        mended = get("season-bank/v1/mend.json.gz")
    except s3.exceptions.NoSuchKey:
        mended = {"t": {}, "out": []}
    for n in range(B.SHARDS):
        for t, b in get("season-bank/v1/b/%02d.json.gz" % n)["t"].items():
            if b.get("r") and t not in mended["out"]:
                rows[t] = B.returns(B.mended(b, mended["t"].get(t)))
    first, last = min(min(r) for r in rows.values()) // 12, max(max(r) for r in rows.values()) // 12
    X = np.full((len(rows), last - first + 1, 12), np.nan)
    for i, r in enumerate(rows.values()):
        for k, v in r.items():
            X[i, k // 12 - first, k % 12] = v
    usual = np.nanmean(X.reshape(len(rows), -1), axis=1)
    D = X - usual[:, None, None]
    rng = np.random.default_rng(seed)

    def count(D):
        ok = ~np.isnan(D)
        n = ok.sum(1)
        rank = np.cumsum(ok, axis=1)                                   # 1 = the oldest year
        early = ok & (rank <= (n - n // 2)[:, None, :])
        Z = np.where(ok, D, 0.0)
        def ts(mask):  # noqa: E306
            k = mask.sum(1)
            with np.errstate(all="ignore"):
                m = (Z * mask).sum(1) / k
                sd = np.sqrt(((Z - m[:, None, :]) ** 2 * mask).sum(1) / (k - 1))
                return m / (sd / np.sqrt(k))
        f = {"t": ts(ok), "t1": ts(early), "t2": ts(ok & ~early)}
        use = n >= W.MIN_YEARS
        with np.errstate(all="ignore"):
            return {k: int((r(f) & use).sum()) for k, r in verdict_rules(rule)}, int(use.sum())
    real, cells = count(D)
    dealt = {k: [] for k in VERDICTS}
    order = np.arange(12)
    # a year that a name lacks in part keeps its holes in other months: only whole years are dealt, the running and the first year stay
    for _ in range(tries):
        P = D.copy()
        for y in range(D.shape[1]):
            whole = ~np.isnan(D[:, y]).any(1)
            P[whole, y] = D[whole, y][:, rng.permutation(order)]
        c, _n = count(P)
        for k in VERDICTS:
            dealt[k].append(c[k])
    return {"names": len(rows), "seasons": cells, "tries": tries, "kinds": {k: {"found": real[k], "by_luck": int(np.median(dealt[k])), "luck_high": int(np.quantile(dealt[k], 0.95))} for k in VERDICTS}}


def record(log=print):
    import sn_build as B
    months, sp, S, F = load(log)
    rules, doc = verdict_rules(B.RULE), {"engine": "justhodl-season", "version": "1.0.0", "made_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "rule": {"t": B.RULE[0], "half": B.RULE[1], "years": W.MIN_YEARS},
                                         "chosen_on": "2008-2016", "checked_on": "2017 on", "to": months[-1], "source": "Sharadar month ends with dividends, failed companies included (personal licence): sums only"}
    for key, (M, mem) in (("stocks", S), ("funds", F)):
        out, field = W.walk(M, mem, sp, months, "2008-01", rules)
        doc[key] = {"periods": [dict(name=n, rows=W.table(out, field, a, b)) for n, a, b in (("2008 to 2016", "2008-01", "2016-12"), ("2017 on", "2017-01", "9999"), ("whole", "2008-01", "9999"))],
                    "years": years(out, field), "books": {n: books(out, field, sp, a) for n, a in (("2008 on", "2008-01"), ("2017 on", "2017-01"))}}
    doc["luck"] = luck(B.RULE)
    log(json.dumps(doc))
    s3.put_object(Bucket=BUCKET, Key="data/season/record.json", Body=json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), ContentType="application/json", CacheControl="max-age=3600")


def mend():
    sys.path.insert(1, str(pathlib.Path(__file__).resolve().parents[2] / "aws" / "shared"))
    import mend as M
    M.main()


def engine(log=print):
    """the engine's own daily run from the repository, for a first filling or when its histories must be read again"""
    sys.path.insert(1, str(pathlib.Path(__file__).resolve().parents[2] / "aws" / "shared"))
    import lambda_function as L
    for _ in range(3):
        out = L.run({}, None, log)
        log(json.dumps(out))
        if out.get("published"):
            return


if __name__ == "__main__":
    {"study": study, "engine": engine, "mend": mend}.get((sys.argv[1:] or [""])[0], record)()
