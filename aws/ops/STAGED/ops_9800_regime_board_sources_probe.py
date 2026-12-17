#!/usr/bin/env python3
"""ops 9800 - read-only probe for the regime board (rank the best assets for today's rates, inflation, liquidity,
risk and carry regime, tested against every similar month since 1996).

Khalid, 2026-12-17 05:34 UTC: "my system would scan and analysis the entire regime from inflation to liquidity to risk
to carry trade and give me best opportunities ... ranks by risk and how much to expect from that position and how long
it expect you to hold it for. It shoudl run against history before presenting it".

Before the engine is written: what the private price banks already hold (asset-returns-bank, risk-engine-bank) and
how deep, how far back FMP serves long-lived mutual funds that cover the years before the ETFs listed, whether the
FRED series for each regime pillar answer (and their first-release values), Kenneth French's industry file, and which
of the desks' documents exist today. Prints no key and no link with a key.
"""
from pathlib import Path
import gzip, io, json, sys, time, urllib.parse, urllib.request, zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_9800_regime_board_sources_probe"
BUCKET = "justhodl-dashboard-live"
UA = {"User-Agent": "JustHodl-RegimeBoard/probe", "Accept": "application/json"}


def get(s3, key):
    try:
        o = s3.get_object(Bucket=BUCKET, Key=key)
        body = o["Body"].read()
    except Exception as e:  # noqa: BLE001
        return None, type(e).__name__, None
    try:
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body), len(body), o["LastModified"].isoformat()[:16]
    except Exception as e:  # noqa: BLE001
        return None, "not json %s" % type(e).__name__, None


def shape(v, depth=0):
    if isinstance(v, dict):
        if depth >= 2:
            return "dict[%d]" % len(v)
        return "{" + ", ".join("%s:%s" % (k, shape(x, depth + 1)) for k, x in list(v.items())[:24]) + (" ..+%d" % (len(v) - 24) if len(v) > 24 else "") + "}"
    if isinstance(v, list):
        return "list[%d]%s" % (len(v), (" of " + shape(v[0], depth + 1)) if v and depth < 2 else "")
    return type(v).__name__ + "=" + str(v)[:40]


def count(s3, prefix):
    n, tok, first, last = 0, None, None, None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000}
        if tok:
            kw["ContinuationToken"] = tok
        resp = s3.list_objects_v2(**kw)
        for o in resp.get("Contents", []):
            n += 1
            first = first or o["Key"]
            last = o["Key"]
        if not resp.get("IsTruncated"):
            return n, first, last
        tok = resp.get("NextContinuationToken")


def http(url, timeout=60, raw=False):
    req = urllib.request.Request(url, headers=UA)
    t = time.time()
    with urllib.request.urlopen(req, timeout=timeout) as r:
        body = r.read()
        return (body if raw else json.loads(body)), round(time.time() - t, 2)


def rows_info(doc):
    rows = (doc or {}).get("rows") or []
    if not rows:
        return "no rows (keys %s)" % list((doc or {}).keys())[:10]
    return "%d rows %s..%s first %s keys %s" % (len(rows), rows[0][0] if isinstance(rows[0], list) else rows[0],
                                               rows[-1][0] if isinstance(rows[-1], list) else rows[-1], json.dumps(rows[0])[:80],
                                               [k for k in doc.keys() if k != "rows"][:10])


def main():
    import boto3
    from ops_report import report
    from managed_secret import managed_secret
    s3 = boto3.client("s3", region_name="us-east-1")
    fmp = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    fred = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))

    with report(NAME) as r:
        r.heading("ops 9800 - regime board sources")
        r.log("fmp key %s, fred key %s" % (bool(fmp), bool(fred)))

        r.section("Private price banks")
        for pre in ["asset-returns-bank/", "risk-engine-bank/v1/", "regime-board-bank/"]:
            try:
                r.log("%s: %s keys, first %s last %s" % ((pre,) + count(s3, pre)))
            except Exception as e:  # noqa: BLE001
                r.warn("%s %s" % (pre, type(e).__name__))
        for key in ["asset-returns-bank/SPY.json.gz", "asset-returns-bank/GCUSD.json.gz", "asset-returns-bank/GLD.json.gz",
                    "asset-returns-bank/DX-Y.NYB.json.gz", "asset-returns-bank/BTCUSD.json.gz", "asset-returns-bank/TLT.json.gz",
                    "asset-returns-bank/%5EGSPC.json.gz", "asset-returns-bank/CLUSD.json.gz", "asset-returns-bank/XLK.json.gz",
                    "risk-engine-bank/v1/SPY.json.gz", "risk-engine-bank/v1/AAPL.json.gz", "risk-engine-bank/v1/TLT.json.gz",
                    "risk-engine-bank/v1/XLK.json.gz", "risk-engine-bank/v1/BTCUSD.json.gz"]:
            doc, sz, lm = get(s3, key)
            r.log("%s size=%s at %s: %s" % (key, sz, lm, rows_info(doc) if isinstance(doc, dict) else shape(doc)))
        doc, sz, lm = get(s3, "data/risk-engine.json")
        r.log("data/risk-engine.json size=%s at %s %s" % (sz, lm, shape(doc)))
        if isinstance(doc, dict):
            for k, v in doc.items():
                if isinstance(v, list) and v:
                    r.log("   %s: %d first %s" % (k, len(v), json.dumps(v[0])[:300]))
        doc, sz, lm = get(s3, "data/risk-engine/_state.json")
        r.log("risk-engine state size=%s at %s %s" % (sz, lm, json.dumps(doc)[:600] if doc else None))
        doc, sz, lm = get(s3, "data/asset-returns/history.json")
        r.log("asset-returns history size=%s at %s %s" % (sz, lm, shape(doc)))

        r.section("FMP long-lived mutual funds and indexes (dividend-adjusted, 1990 onward)")
        for sym in ["VUSTX", "VFITX", "VFISX", "VWEHX", "VWESX", "VFICX", "VIPSX", "VEIEX", "VGTSX", "VGSIX", "NAESX", "VFINX",
                    "PCRIX", "VGPMX", "FSPTX", "FSENX", "FSUTX", "VTMGX", "FDIVX", "^SPGSCI", "GCUSD", "DX-Y.NYB", "^GSPC", "USDJPY"]:
            for a, b in [("1990-01-01", "2001-12-31")]:
                try:
                    q = urllib.parse.urlencode({"symbol": sym, "from": a, "to": b, "apikey": fmp})
                    rows, sec = http("https://financialmodelingprep.com/stable/historical-price-eod/dividend-adjusted?" + q)
                    kind = "adj"
                    if not rows:
                        rows, sec = http("https://financialmodelingprep.com/stable/historical-price-eod/light?" + q)
                        kind = "light"
                    ds = sorted(x.get("date") for x in rows) if isinstance(rows, list) else []
                    r.log("%s %s: %d rows %s..%s %ss" % (sym, kind, len(ds), ds[0] if ds else None, ds[-1] if ds else None, sec))
                except Exception as e:  # noqa: BLE001
                    r.warn("%s failed %s" % (sym, type(e).__name__))

        r.section("FRED pillars (latest and first observation)")
        series = ["FEDFUNDS", "DFF", "GS10", "GS2", "TB3MS", "T10Y3M", "T10Y2Y", "CPIAUCSL", "CPILFESL", "PCEPILFE", "T5YIE", "T10YIE",
                  "M2SL", "WALCL", "WTREGEN", "RRPONTSYD", "NFCI", "ANFCI", "STLFSI4", "BAA10YM", "BAMLH0A0HYM2", "BAMLC0A0CM", "VIXCLS",
                  "DTWEXBGS", "TWEXMMTH", "EXJPUS", "IR3TIB01JPM156N", "IRLTLT01JPM156N", "IR3TIB01DEM156N", "UNRATE", "INDPRO",
                  "SAHMREALTIME", "DCOILWTICO", "PPIACO", "TOTBKCR", "BUSLOANS", "DRTSCILM", "CFNAI", "USREC"]
        for sid in series:
            try:
                q = urllib.parse.urlencode({"series_id": sid, "api_key": fred, "file_type": "json", "observation_start": "1985-01-01"})
                doc, sec = http("https://api.stlouisfed.org/fred/series/observations?" + q)
                obs = [o for o in doc.get("observations") or [] if o.get("value") not in (".", None)]
                r.log("%s: %d obs %s=%s .. %s=%s %ss" % (sid, len(obs), obs[0]["date"] if obs else None, obs[0]["value"] if obs else None,
                                                      obs[-1]["date"] if obs else None, obs[-1]["value"] if obs else None, sec))
            except Exception as e:  # noqa: BLE001
                r.warn("%s failed %s" % (sid, str(e)[:80]))
        for sid in ["CPIAUCSL", "UNRATE", "M2SL", "INDPRO"]:
            try:
                q = urllib.parse.urlencode({"series_id": sid, "api_key": fred, "file_type": "json", "observation_start": "1994-01-01",
                                            "output_type": 4, "realtime_start": "1776-07-04", "realtime_end": "9999-12-31"})
                doc, sec = http("https://api.stlouisfed.org/fred/series/observations?" + q)
                obs = doc.get("observations") or []
                r.log("%s first-release: %d obs first %s last %s %ss" % (sid, len(obs), json.dumps(obs[0])[:140] if obs else None,
                                                                        json.dumps(obs[-1])[:140] if obs else None, sec))
            except Exception as e:  # noqa: BLE001
                r.warn("%s first release failed %s" % (sid, str(e)[:80]))

        r.section("Kenneth French 12 industries (monthly)")
        try:
            body, sec = http("https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/12_Industry_Portfolios_CSV.zip", raw=True)
            z = zipfile.ZipFile(io.BytesIO(body))
            name = z.namelist()[0]
            text = z.read(name).decode("latin-1").splitlines()
            r.log("%s %d lines %ss; head %s" % (name, len(text), sec, [t[:120] for t in text[:14]]))
            months = [t for t in text if t[:6].strip().isdigit() and len(t.split(",")[0].strip()) == 6]
            r.log("monthly rows (all blocks) %d; first %s; one late row %s" % (len(months), months[0][:100] if months else None,
                                                                              [m[:100] for m in months if m.startswith("2026")][:2]))
        except Exception as e:  # noqa: BLE001
            r.warn("french failed %s" % str(e)[:100])

        r.section("Desk documents today")
        for key in ["data/macro-regime.json", "data/global-business-cycle.json", "data/plumbing-gauges.json", "data/regime-map.json",
                    "data/canary-warroom.json", "data/cot-desk.json", "data/global-flow-desk.json", "data/equity-risk-premium.json",
                    "data/dollar-desk.json", "data/bond-warroom.json", "data/repo.json", "data/carry-surface.json", "data/risk-regime.json",
                    "data/global-liquidity.json", "data/return-outlook.json", "data/yen-carry.json", "data/carry-trade.json",
                    "data/asset-returns.json", "data/historical-analogs.json", "data/regime-playbook.json", "data/cycle-features.json",
                    "data/global-cycle.json", "data/liquidity-pulse.json", "data/financial-conditions.json", "data/move-index.json",
                    "data/usd-funding.json", "data/factor-model.json", "data/gamma-vol.json", "data/systematic-flows.json",
                    "data/asset-picker.json", "data/opportunity-finder.json", "data/portfolio-builder.json", "data/risk-reward.json"]:
            doc, sz, lm = get(s3, key)
            r.log("%s size=%s at %s %s" % (key, sz, lm, shape(doc) if doc is not None else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
