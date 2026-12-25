""" - retest valuation bands and debt due on S&P 500 members as they were (Khalid's private Sharadar bank: the
change list, month-end closes and market values of companies that later left). Runs each engine's own handler with
its FMP membership, asset-picker prices and values swapped for Sharadar's; fundamentals stay the SEC filings history.
Nothing is written (put() is captured); prints aggregate records and coverage only (licensed rows never leave)."""
from pathlib import Path
import importlib.util
import json
import sys
import types
import urllib.parse

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
import sharadar_bank as SB  # noqa: E402

ms = types.ModuleType("managed_secret")
ms.managed_secret = lambda *a, **k: "unused"
sys.modules["managed_secret"] = ms


def me(k):
    y, m = int(k[:4]), int(k[5:7])
    import calendar
    return "%04d-%02d-%02d" % (y, m, calendar.monthrange(y, m)[1])


def norm(t):
    return (t or "").strip().upper().replace(".", "-")


def load_engine(name):
    src = ROOT / "aws" / "lambdas" / name / "source"
    for k in [k for k in list(sys.modules) if k in ("lambda_function", "vb_build", "dd_build")]:
        del sys.modules[k]
    sys.path.insert(0, str(src))
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), src / "lambda_function.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    sys.path.remove(str(src))
    return mod


with report("ops_15031_bands_debt_survivor_free") as r:
    s3 = SB.s3c()
    sp = SB.get_json(s3, "sharadar-bank/sp500.json", {}) or {}
    now, changes = sp.get("current") or [], sp.get("changes") or []
    mp = (SB.get_json(s3, "sharadar-bank/m/sep.json.gz", {}) or {}).get("t") or {}
    mc = (SB.get_json(s3, "sharadar-bank/m/mcap.json.gz", {}) or {}).get("t") or {}
    tk = SB.get_json(s3, "sharadar-bank/tickers.json.gz", {}) or {}
    ix = {c: i for i, c in enumerate(tk.get("columns") or [])}
    sect = {}
    for row in tk.get("rows") or []:
        if row[ix["table"]] in ("SF1", "SEP") and row[ix["ticker"]] and row[ix["sector"]]:
            sect.setdefault(norm(row[ix["ticker"]]), row[ix["sector"]])
    names = set(now) | {c[2] for c in changes if c and len(c) > 2 and c[0] >= "2005-01-01"}
    px = {norm(t): {me(k): v[1] for k, v in (mp.get(t) or {}).items() if v and v[1]} for t in names}
    cap = {norm(t): {me(k): v[1] * 1e6 for k, v in (mc.get(t) or {}).items() if v and v[1]} for t in names}
    r.log("sharadar: %d now, %d changes, %d names since 2005, %d with prices" % (len(now), len(changes), len(names), sum(1 for t in px if px[t])))
    cons = [{"symbol": t, "name": t, "sector": sect.get(norm(t))} for t in now]
    chg = [{"date": c[0], "addedTicker": c[2] if c[1] == "added" else None, "removedTicker": c[2] if c[1] == "removed" else None}
           for c in changes if c and len(c) > 2]
    if len(cons) < 480 or len(chg) < 500:
        r.fail("Sharadar S&P list missing")
        sys.exit(1)
    fails = []
    for name, doc_key, sector_key in (("justhodl-value-bands", "data/value-bands.json", "earnings-season-bank/sectors.json.gz"),
                                      ("justhodl-debt-due", "data/debt-due.json", "earnings-season-bank/sectors.json.gz")):
        mod = load_engine(name)
        orig_http, orig_load = mod.http_json, mod.load
        captured, fh_seen = {}, set()

        def http(url, _o=orig_http):
            if "historical-sp500-constituent" in url:
                return chg
            if "sp500-constituent" in url:
                return cons
            return _o(url)

        def load(client, key, _o=orig_load):
            if key.startswith("asset-picker-bank/pm/"):
                t = urllib.parse.unquote(key.split("/")[2].replace(".json.gz", ""))
                p = px.get(norm(t))
                return {"m": [[d, v] for d, v in sorted(p.items())]} if p else None
            if key.startswith("asset-picker-bank/mc/"):
                t = urllib.parse.unquote(key.split("/")[2].replace(".json.gz", ""))
                c = cap.get(norm(t))
                return {"m": [[d, v] for d, v in sorted(c.items())]} if c else None
            got = _o(client, key)
            if key == sector_key:
                base = (got or {}).get("sectors") if isinstance((got or {}).get("sectors"), dict) else (got or {})
                merged = dict(sect)
                merged.update({k: v for k, v in (base or {}).items() if isinstance(v, str)})
                return {"sectors": merged}
            if key.startswith("data/warm/fundamentals-history/t/") and got:
                fh_seen.add(urllib.parse.unquote(key.split("/")[-1].replace(".json.gz", "")))
            return got
        mod.http_json, mod.load = http, load
        mod.put = lambda client, key, obj, _c=captured: _c.__setitem__(key, obj)
        try:
            out = mod.lambda_handler({}, None)
            r.log("%s: %s" % (name, json.dumps(out)[:400]))
        except Exception as e:  # noqa: BLE001
            fails.append("%s: %s" % (name, str(e)[:200]))
            r.warn(fails[-1])
            continue
        doc = captured.get(doc_key) or {}
        live = SB.get_json(s3, doc_key, {}) or {}
        at = mod.membership([c["symbol"] for c in cons], chg) if hasattr(mod, "membership") else None
        if at:
            cov = {}
            for y in range(2010, 2027):
                d = "%d-06-30" % y
                mem = {norm(t) for t in at(d)}
                cov[y] = (len(mem), sum(1 for t in mem if t in fh_seen), sum(1 for t in mem if px.get(t)))
            r.log("COVERAGE %s mid-year: members / with SEC filings history / with prices  %s" % (
                name, "  ".join("%d %d/%d/%d" % (y, *v) for y, v in cov.items())))
        for k, v in (doc.get("record") or {}).items():
            if isinstance(v, dict) and v.get("verdict"):
                old = (live.get("record") or {}).get(k) or {}
                r.log("RECORD %s %s: %s | %s || live: %s | %s" % (name, k, v.get("verdict"), v.get("words"), old.get("verdict"), old.get("words")))
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("retest done")
