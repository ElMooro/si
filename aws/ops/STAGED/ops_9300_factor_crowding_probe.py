#!/usr/bin/env python3
"""ops 9300 - read-only probe for the factor risk model and the hedge fund crowding board.

Khalid, 2026-12-17 05:06 UTC: "I like these build all of them" (items 1 and 6: a Barra-style factor risk model and
a hedge fund crowding board). Before the two engines are written: what the factor book matrix holds, the shape and
depth of the per-ticker price files and the day files, the 13F documents (managers, one manager page, quarters kept,
raw SEC windows), the borrow bank's fields (names and counts only, never rows), FINRA short interest, and whether
Ken French's daily factor files answer from a runner. Prints no key and no link with a key.
"""
from pathlib import Path
import gzip, io, json, sys, urllib.request, zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_9300_factor_crowding_probe"
BUCKET = "justhodl-dashboard-live"
UA = {"User-Agent": "JustHodl.ai research (personal, non-commercial)"}
KF = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/"
KF_FILES = ["F-F_Research_Data_5_Factors_2x3_daily_CSV.zip", "F-F_Momentum_Factor_daily_CSV.zip",
            "Portfolios_Formed_on_VAR_Daily_CSV.zip", "Portfolios_Formed_on_BETA_CSV.zip",
            "12_Industry_Portfolios_daily_CSV.zip", "F-F_Research_Data_Factors_daily_CSV.zip"]


def get(s3, key):
    try:
        body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        return None, type(e).__name__
    try:
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body), len(body)
    except Exception as e:  # noqa: BLE001
        return None, "not json %s" % type(e).__name__


def shape(v, depth=0):
    if isinstance(v, dict):
        if depth >= 2:
            return "dict[%d]" % len(v)
        return "{" + ", ".join("%s:%s" % (k, shape(x, depth + 1)) for k, x in list(v.items())[:18]) + (" ..+%d" % (len(v) - 18) if len(v) > 18 else "") + "}"
    if isinstance(v, list):
        return "list[%d]%s" % (len(v), (" of " + shape(v[0], depth + 1)) if v and depth < 2 else "")
    s = str(v)
    return type(v).__name__ + "=" + s[:30]


def listing(s3, prefix, n=40, delim="/"):
    try:
        resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, Delimiter=delim, MaxKeys=1000)
        dirs = [p["Prefix"] for p in resp.get("CommonPrefixes", [])]
        keys = [(o["Key"], o["Size"], o["LastModified"].isoformat()[:16]) for o in resp.get("Contents", [])]
        return dirs, keys, resp.get("IsTruncated")
    except Exception as e:  # noqa: BLE001
        return [], [("error " + type(e).__name__, 0, "")], False


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 9300 - factor model + crowding sources")

        r.section("Factor book")
        d, k, t = listing(s3, "data/warm/factor-book/")
        r.log("dirs %s keys %s" % (d, k[:10]))
        d, k, t = listing(s3, "data/warm/factor-book/matrix/")
        r.log("matrix dirs %s keys %s" % (d, k[:10]))
        idx, sz = get(s3, "data/warm/factor-book/matrix/index.json.gz")
        if isinstance(idx, dict):
            r.log("index %s size=%s" % (shape(idx), sz))
            r.log("columns: %s" % idx.get("columns"))
        core, sz = get(s3, "data/warm/factor-book/matrix/core.json.gz")
        r.log("core %s size=%s" % (shape(core), sz))
        if isinstance(core, dict):
            for kk in ("columns", "fields", "cols"):
                if kk in core:
                    r.log("core.%s = %s" % (kk, core[kk]))
        d, k, t = listing(s3, "data/warm/factor-book/matrix/cols/")
        r.log("cols (%d, truncated=%s): %s" % (len(k), t, [x[0].split("/")[-1].replace(".json.gz", "") for x in k]))
        one, sz = get(s3, "data/warm/factor-book/symbols/AAPL.json.gz")
        r.log("symbols/AAPL %s size=%s" % (shape(one), sz))

        r.section("Prices: per-ticker files and day files")
        for sym in ["AAPL", "NVDA", "SPY", "BRK.B", "BRK-B"]:
            doc, sz = get(s3, "data/warm/polygon-full/eod/%s.json.gz" % sym)
            r.log("eod/%s %s size=%s" % (sym, shape(doc), sz))
            if isinstance(doc, dict):
                for kk, v in doc.items():
                    if isinstance(v, list) and v:
                        r.log("  %s first %s last %s" % (kk, v[:2], v[-2:]))
        d, k, t = listing(s3, "data/warm/polygon-full/grouped/")
        r.log("grouped years %s" % d)
        if d:
            d2, k2, t2 = listing(s3, d[0])
            r.log("first year %s: %d files first %s" % (d[0], len(k2), k2[:2]))
            d3, k3, t3 = listing(s3, d[-1])
            r.log("last year %s: %d files last %s" % (d[-1], len(k3), k3[-2:]))
            if k3:
                g, sz = get(s3, k3[-1][0])
                r.log("one day file %s size=%s" % (shape(g), sz))
        d, k, t = listing(s3, "data/warm/polygon-bank/splits/")
        r.log("splits keys %d first %s last %s" % (len(k), k[:1], k[-1:]))
        if k:
            sp, sz = get(s3, k[-1][0])
            r.log("one splits file %s" % shape(sp))
        d, k, t = listing(s3, "data/warm/fmp-bank/eod-bulk/")
        r.log("fmp eod-bulk years %s" % d)

        r.section("Fundamentals bank")
        doc, sz = get(s3, "data/fundamentals-history.json")
        r.log("index %s" % shape(doc))
        pan, sz = get(s3, "data/warm/fundamentals-history/panel.json.gz")
        if isinstance(pan, dict):
            tk = pan.get("tickers") or {}
            r.log("panel top %s; tickers %d size=%s" % ([x for x in pan if x != "tickers"], len(tk), sz))
            if "AAPL" in tk:
                r.log("panel AAPL %s" % shape(tk["AAPL"]))
        d, k, t = listing(s3, "data/warm/sec-ratios/")
        r.log("sec-ratios %s %s" % (d, k[:5]))

        r.section("13F documents")
        head, sz = get(s3, "data/institutions.json")
        if isinstance(head, dict):
            r.log("institutions.json %s" % shape(head))
            r.log("quarters %s" % json.dumps(head.get("quarters"))[:1500])
        man, sz = get(s3, "data/institutions/managers.json")
        rows = man.get("rows") if isinstance(man, dict) else man
        r.log("managers.json %s size=%s" % (shape(man), sz))
        if isinstance(rows, list):
            r.log("first rows %s" % json.dumps(rows[:3])[:1500])
            want = ["CITADEL", "MILLENNIUM", "BRIDGEWATER", "RENAISSANCE", "TWO SIGMA", "D. E. SHAW", "DE SHAW", "POINT72", "TIGER GLOBAL", "COATUE", "VIKING", "LONE PINE", "ELLIOTT", "PERSHING", "BALYASNY", "SCHONFELD", "MARSHALL WACE", "AQR", "JANE STREET", "SUSQUEHANNA"]
            for w in want:
                hit = [m for m in rows if w in str(m.get("name", "")).upper()][:3]
                r.log("%s -> %s" % (w, [(m.get("cik"), m.get("name"), m.get("value")) for m in hit]))
            cik = next((m.get("cik") for m in rows if "TIGER GLOBAL" in str(m.get("name", "")).upper()), None)
            if cik:
                md, sz = get(s3, "data/institutions/m/%s.json" % cik)
                r.log("m/%s %s" % (cik, shape(md)))
                if isinstance(md, dict):
                    for kk, v in md.items():
                        if isinstance(v, list) and v:
                            r.log("  %s[0] = %s" % (kk, json.dumps(v[0])[:400]))
        td, sz = get(s3, "data/institutions/t/AAPL.json")
        r.log("t/AAPL %s" % shape(td))
        if isinstance(td, dict):
            for kk, v in td.items():
                if isinstance(v, list) and v:
                    r.log("  %s[0] = %s" % (kk, json.dumps(v[0])[:300]))
        d, k, t = listing(s3, "data/warm/institutions/periods/")
        r.log("periods %s" % [x[0].split("/")[-1] for x in k])
        if k:
            p, sz = get(s3, k[-1][0])
            r.log("one period %s" % shape(p))
            if isinstance(p, dict):
                for kk, v in p.items():
                    if isinstance(v, dict) and v:
                        first = next(iter(v.items()))
                        r.log("  %s first %s" % (kk, json.dumps(first)[:300]))
        d, k, t = listing(s3, "sec-datasets/raw/form13f/")
        r.log("raw form13f: %d keys first %s last %s" % (len(k), [x[0].split("/")[-1] for x in k[:3]], [x[0].split("/")[-1] for x in k[-3:]]))
        d, k, t = listing(s3, "sec-datasets/harvest13f/")
        r.log("harvest13f: %d keys %s" % (len(k), [x[0].split("/")[-1] for x in k[:6]]))
        man2, sz = get(s3, "data/warm/sec-datasets/manifest.json")
        r.log("sec manifest %s" % shape(man2))
        book, sz = get(s3, "data/13f-book.json")
        r.log("13f-book %s" % shape(book))

        r.section("Short side")
        try:
            import borrow_read
            bk = borrow_read.load(s3)
            r.log("borrow ok=%s keys=%s" % (bk.get("ok"), [x for x in bk if x != "rows"]))
            rows = bk.get("rows") or bk.get("table") or {}
            r.log("borrow tickers %d as_of %s" % (len(rows), bk.get("as_of") or bk.get("day")))
        except Exception as e:  # noqa: BLE001
            r.log("borrow read error %s" % type(e).__name__)
        for key in ["data/short-interest.json", "data/finra-short-interest.json", "data/short-squeeze.json"]:
            doc, sz = get(s3, key)
            r.log("%s %s" % (key, shape(doc)))

        r.section("Existing factor documents")
        for key in ["data/factor-returns.json", "data/factor-risk.json", "data/factor-decomposition.json", "data/factor-data-cache.json", "data/factor-regime.json"]:
            doc, sz = get(s3, key)
            r.log("%s size=%s %s" % (key, sz, shape(doc)))

        r.section("Ken French daily files from a runner")
        for f in KF_FILES:
            try:
                with urllib.request.urlopen(urllib.request.Request(KF + f, headers=UA), timeout=60) as resp:
                    body = resp.read()
                zf = zipfile.ZipFile(io.BytesIO(body))
                name = zf.namelist()[0]
                text = zf.read(name).decode("latin-1").splitlines()
                rows = [l for l in text if l[:8].strip().isdigit()]
                r.log("%s ok %d bytes %s lines=%d first=%s last=%s" % (f, len(body), name, len(rows), rows[:1], rows[-1:]))
                hdr = [l for l in text[:30] if "," in l][:2]
                r.log("  header %s" % hdr)
            except Exception as e:  # noqa: BLE001
                r.log("%s error %s %s" % (f, type(e).__name__, str(e)[:80]))

        r.section("Lists")
        for key in ["data/stock-order.json", "data/market-map.json"]:
            doc, sz = get(s3, key)
            r.log("%s %s" % (key, shape(doc)))
        r.ok("probe done")


if __name__ == "__main__":
    main()
