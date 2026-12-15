"""ops 8060 - READ-ONLY: what ETF holdings the warehouse and the site already carry, how fresh, and where the gaps are.
Reads data/etf-universe*, the two issuer holdings banks, FMP's holdings file and the SEC N-PORT manifest. Writes nothing."""
from collections import Counter
from datetime import datetime, timezone
import gzip
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def get(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if b[:2] == b"\x1f\x8b":
            b = gzip.decompress(b)
        return json.loads(b)

    def head(key):
        try:
            o = s3.head_object(Bucket=BUCKET, Key=key)
            return o["ContentLength"], o["LastModified"].isoformat()
        except Exception as e:  # noqa: BLE001
            return None, type(e).__name__

    def listing(prefix, limit=200000):
        out, tok = [], None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000}
            if tok:
                kw["ContinuationToken"] = tok
            r_ = s3.list_objects_v2(**kw)
            out += [(o["Key"], o["Size"], o["LastModified"]) for o in r_.get("Contents", [])]
            tok = r_.get("NextContinuationToken")
            if not tok or len(out) >= limit:
                return out

    with report("ops_8060_etf_holdings_audit") as r:
        now = datetime.now(timezone.utc)
        hd = get("data/etf-universe.json")
        r.log("universe headline generated %s as_of %s" % (hd.get("generated_at"), hd.get("as_of")))
        src = hd.get("sources") or {}
        r.log("holdings by source %s" % json.dumps(src.get("holdings")))
        r.log("funds by source %s" % json.dumps(src.get("funds")))
        fd = get("data/etf-universe/funds.json")
        cols = fd["columns"]
        rows = [dict(zip(cols, x)) for x in fd["rows"]]
        r.log("funds.json columns %s, %d rows" % (cols, len(rows)))
        cur = [x for x in rows if x.get("current")]
        withh = [x for x in cur if (x.get("n_hold") or 0) > 0]
        r.log("current funds %d, with holdings %d ($%.2ftn of $%.2ftn)" % (len(cur), len(withh), sum(x["aum"] or 0 for x in withh) / 1e12, sum(x["aum"] or 0 for x in cur) / 1e12))
        noh = sorted([x for x in cur if not x.get("n_hold")], key=lambda x: -(x["aum"] or 0))
        r.log("largest current funds with NO holdings: %s" % [(x["t"], round((x["aum"] or 0) / 1e9, 2), x.get("issuer"), x.get("cls")) for x in noh[:40]])
        r.log("active flag counts %s" % Counter(str(x.get("active")) for x in cur).most_common())
        r.log("cls counts %s" % Counter(str(x.get("cls")) for x in cur).most_common(12))
        r.log("n_hold distribution: >100: %d, >500: %d, >1000: %d, >3000: %d" % tuple(sum(1 for x in withh if x["n_hold"] > k) for k in (100, 500, 1000, 3000)))
        # sample fund documents
        srcs, asofs, chg = Counter(), Counter(), Counter()
        for t in ["SPY", "IVV", "VOO", "QQQ", "VTI", "ARKK", "XLK", "SMH", "AGG", "JEPI", "SCHD", "DGRW", "IWM", "EEM", "TLT"]:
            try:
                d = get("data/etf-universe/f/%s.json" % t)
            except Exception as e:  # noqa: BLE001
                r.log("%s: no f/ doc (%s)" % (t, type(e).__name__))
                continue
            h = d.get("holdings") or {}
            c = d.get("changes") or {}
            r.log("%s: keys %s | holdings as_of %s source %s n %s shown %d | mix %s | changes since %s n %s first %s" % (
                t, sorted(d.keys()), h.get("as_of"), h.get("source"), h.get("n"), len(h.get("rows") or []), d.get("mix"), c.get("since"), c.get("n"), (c.get("lines") or [None])[:2]))
            if t == "SPY":
                r.log("SPY first rows %s" % (h.get("rows") or [])[:3])
        # every fund doc's holdings source and age (sampled across the whole list, largest first)
        for x in sorted(withh, key=lambda x: -(x["aum"] or 0))[:600]:
            try:
                d = get("data/etf-universe/f/%s.json" % x["t"])
            except Exception:  # noqa: BLE001
                continue
            h = d.get("holdings") or {}
            srcs[h.get("source")] += 1
            a = h.get("as_of")
            try:
                age = (now.date() - datetime.fromisoformat(str(a)[:10]).date()).days
                asofs["<=3d" if age <= 3 else "<=10d" if age <= 10 else "<=35d" if age <= 35 else "<=95d" if age <= 95 else ">95d"] += 1
            except Exception:  # noqa: BLE001
                asofs["none"] += 1
            chg["has changes" if d.get("changes") else "no changes"] += 1
        r.log("600 largest funds: holdings source %s" % srcs.most_common())
        r.log("600 largest funds: holdings age %s" % asofs.most_common())
        r.log("600 largest funds: %s" % chg.most_common())
        try:
            s = get("data/etf-universe/s/NVDA.json")
            r.log("s/NVDA keys %s n_funds %s rows %d first %s" % (sorted(s.keys()), s.get("n_funds"), len(s.get("funds") or []), (s.get("funds") or [])[:2]))
        except Exception as e:  # noqa: BLE001
            r.log("s/NVDA missing %s" % e)
        # banks
        for p in ("data/warm/etf-bank/holdings/", "data/warm/etf-issuers/holdings/"):
            ls = listing(p)
            newest = max((o[2] for o in ls), default=None)
            r.log("%s: %d files, %.1f MB, newest %s" % (p, len(ls), sum(o[1] for o in ls) / 1e6, newest))
        try:
            one = get("data/warm/etf-bank/holdings/IVV.json.gz")
            r.log("etf-bank IVV keys %s as_of %s rows %d first %s prev keys %s" % (sorted(one.keys()), one.get("as_of"), len(one.get("rows") or []), (one.get("rows") or [])[:1], sorted((one.get("prev") or {}).keys())))
        except Exception as e:  # noqa: BLE001
            r.log("etf-bank IVV %s" % e)
        ls = listing("data/warm/fmp-bank/etf-holder-bulk/")
        r.log("fmp etf-holder-bulk: %d files, newest %s; keys %s" % (len(ls), max((o[2] for o in ls), default=None), [o[0] for o in ls[:6]]))
        for k in ("data/warm/etf-universe/_state/state.json.gz", "data/warm/etf-universe/profiles.json.gz", "data/fund-owners.json", "data/fund-owners/funds.json", "data/smart-money-footprints/etfs.json"):
            r.log("%s %s" % (k, head(k)))
        try:
            m = get("data/warm/sec-datasets/manifest.json")
            np_ = ((m.get("sets") or {}).get("nport") or {}).get("files") or {}
            items = np_.items() if isinstance(np_, dict) else enumerate(np_)
            r.log("N-PORT files in bank: %d; sample %s" % (len(np_), [(k, (v or {}).get("size") if isinstance(v, dict) else v) for k, v in list(items)[:40]]))
            derived = listing("data/warm/sec-datasets/derived/nport/")
            r.log("N-PORT derived quarters %s" % sorted({o[0].split("/")[4] for o in derived if len(o[0].split("/")) > 5}))
        except Exception as e:  # noqa: BLE001
            r.log("sec manifest %s" % e)
        try:
            fo = get("data/fund-owners/funds.json")
            r.log("fund-owners funds.json keys %s columns %s rows %d" % (sorted(fo.keys()), fo.get("columns"), len(fo.get("rows") or [])))
        except Exception as e:  # noqa: BLE001
            r.log("fund-owners funds %s" % e)
        r.ok("audit read")


if __name__ == "__main__":
    main()
