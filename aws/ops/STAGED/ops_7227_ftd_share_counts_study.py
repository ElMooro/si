#!/usr/bin/env python3
"""ops 7227 - read only, re-runnable: are the share counts behind "share of shares outstanding" right?

The second dry run (ops 7224) leads that board with GP 45.7%, GMEX 45.0%, POAS 40.0%, SMTK 36.8% - under the half
that sets a count aside, and still more than a real fail balance usually is. Before the desk is shown, this op reads
for the leaders of that board, the threshold-like list and the counts set aside:

  * the shelf's kept count: weighted and class counts, the day it is as of, where it came from, a newer count held
  * every split of the ticker the two banks know since May
  * the fail balance and the SEC's price on the last dates, and the exchange closes around them

Nothing is written; no key is read.
"""
from pathlib import Path
import gzip
import importlib.util
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SRC = ROOT / "aws" / "lambdas" / "justhodl-fails-to-deliver" / "source"
SHELF_SRC = ROOT / "aws" / "lambdas" / "justhodl-reference-shelf" / "source"
NAME = "ops_7227_ftd_share_counts_study"
BUCKET = "justhodl-dashboard-live"
STATE = "data/warm/massive-standin/_index/reference-state.json.gz"
MASK = re.compile(r"[\w.+-]+\x40[\w.-]+|(?:api_?key|token|auth)=[^&\s\"']+|Bearer\s+\S+|\b[A-Za-z0-9_\-]{28,}\b|\b\d{12}\b")


def clean(text):
    return MASK.sub("[masked]", str(text))


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40, retries={"max_attempts": 4, "mode": "standard"}))

    def doc(key):
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        except Exception:  # noqa: BLE001
            return None
        try:
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except Exception:  # noqa: BLE001
            return None

    with report(NAME) as r:
        r.heading("ops 7227 - the share counts behind the fails-to-deliver desk's share of shares outstanding (read only)")
        sys.path.insert(0, str(SRC))
        B = load("ftd_build", SRC / "ftd_build.py")
        L = load("ftd_engine", SRC / "lambda_function.py")

        class ReadOnly:
            def get_object(self, **kw):
                return s3.get_object(**kw)

            def list_objects_v2(self, **kw):
                return s3.list_objects_v2(**kw)

            def put_object(self, **kw):
                raise AssertionError("nothing is written")
        L.s3 = ReadOnly()
        L.print = lambda *a, **k: None
        kept, encode = {}, L._encode

        def keep(value):
            if isinstance(value, dict):
                if value.get("boards"):
                    kept["desk"] = value
                elif value.get("cols"):
                    kept["table"] = value
                elif "symbols" in value and "dates" in value and len(value) == 3:
                    kept.setdefault("history", {}).update(value["symbols"])
                    kept["dates"] = value["dates"]
            return encode(value)
        L._encode = keep
        L.lambda_handler({"dry_run": True}, None)
        desk, table, hist = kept["desk"], kept["table"], kept.get("history") or {}
        cols = table["cols"]
        rows = {x[0]: dict(zip(cols, x)) for x in table["rows"]}
        as_of = desk["as_of"]

        r.section("A. the shelf's state")
        state = doc(STATE) or {}
        shares = state.get("shares") or {}
        r.log("state fields: %s; counts kept for %s tickers" % (sorted(k for k in state if k != "shares")[:14], format(len(shares), ",")))
        r.log("top-level values: %s" % clean({k: v for k, v in state.items() if not isinstance(v, (dict, list))}))
        by_source, ages, held = {}, {}, 0
        for t, e in shares.items():
            if not isinstance(e, dict):
                continue
            by_source[e.get("s")] = by_source.get(e.get("s"), 0) + 1
            ages[str(e.get("d"))[:7]] = ages.get(str(e.get("d"))[:7], 0) + 1
            held += bool(e.get("held"))
        r.log("by source: %s; with a newer count held back: %s" % (by_source, format(held, ",")))
        r.log("as-of month of the kept count: %s" % "; ".join("%s %s" % (k, v) for k, v in sorted(ages.items())[-14:]))

        r.section("B. splits the banks know since May")
        RS = load("rs_build", SHELF_SRC / "rs_build.py")
        names = RS.months("2026-05-01", "2026-12-31")
        mass = [RS.rows_of(doc("data/warm/polygon-bank/splits/%s.json.gz" % m)) for m in names]
        fmp = [RS.rows_of(doc("data/warm/fmp/splits-calendar/%s.json.gz" % m)) for m in names]
        r.log("split rows by month, polygon-bank / fmp: %s" % "; ".join("%s %d/%d" % (m, len(a), len(b)) for m, a, b in zip(names, mass, fmp)))
        splits = RS.splits_of(mass, fmp)
        after = {t: [x for x in v if x[0] > as_of] for t, v in splits.items()}
        after = {t: v for t, v in after.items() if v}
        r.log("tickers with a split since May: %s; with one AFTER the latest settlement date %s: %s" % (format(len(splits), ","), as_of, format(len(after), ",")))
        on_list_after = sorted(t for t in after if rows.get(t, {}).get("sh"))
        r.log("of those, on the fails list on %s: %d: %s" % (as_of, len(on_list_after), "; ".join("%s %s" % (t, ["%s %g:%g" % x for x in after[t]]) for t in on_list_after[:40])))

        r.section("C. the names")
        sessions = (desk.get("warehouse") or {}).get("volume_sessions") or []
        closes = {}
        for day in sessions[-3:]:
            g = doc("data/warm/polygon-full/grouped/%s/%s.json.gz" % (day[:4], day)) or {}
            for row in (g.get("results") or g.get("rows") or (g if isinstance(g, list) else [])):
                if isinstance(row, dict) and row.get("T"):
                    closes.setdefault(row["T"], {})[day] = row.get("c")
        r.log("closes read for sessions %s" % sessions[-3:])

        def tell(t):
            row, e = rows.get(t) or {}, shares.get(t) if isinstance(shares.get(t), dict) else {}
            h = hist.get(t) or {}
            tail = list(zip((h.get("d") or [])[-4:], (h.get("sh") or [])[-4:], (h.get("px") or [])[-4:]))
            dates = kept.get("dates") or []
            last = "; ".join("%s %s at %s" % (dates[d] if isinstance(d, int) and d < len(dates) else d, format(s, ","), p) for d, s, p in tail)
            count = e.get("w") or e.get("c")
            return clean("%-6s %-9s bal %s (%s of count %s) | count as of %s from %s%s%s | splits since May %s | last balances: %s | closes %s | %s" % (
                t, row.get("k"), format(row.get("sh") or 0, ","), ("%.1f%%" % (100.0 * (row.get("sh") or 0) / count)) if count else "-", format(int(count), ",") if count else "-",
                e.get("d"), e.get("s"), " ok" if e.get("ok") else "", (" HELD %s (%s)" % (format(int(e["held"][0]), ","), e["held"][1])) if e.get("held") else "",
                ["%s %g:%g" % x for x in splits.get(t, [])] or "none", last, closes.get(t) or "-", str(row.get("n"))[:28]))

        r.log("-- the board's leaders (largest against shares outstanding)")
        for x in desk["boards"]["largest_of_shares_out"][:22]:
            r.log("   " + tell(x["s"]))
        r.log("-- threshold-like")
        for x in desk["boards"]["threshold_like"]:
            r.log("   " + tell(x["s"]))
        r.log("-- counts set aside (a balance above half the count)")
        aside = []
        for t, row in rows.items():
            e = shares.get(t) if isinstance(shares.get(t), dict) else None
            count = (e or {}).get("w") or (e or {}).get("c")
            if count and row.get("so") is None and (row.get("sh") or 0) > 0:
                aside.append((row["sh"] / count, t))
        for _, t in sorted(aside, reverse=True)[:25]:
            r.log("   " + tell(t))
        r.log("set aside in all (on the list): %d" % len(aside))

        r.section("D. how the board would read under other rules")
        def board(fn, label):
            out = []
            for t, row in rows.items():
                e = shares.get(t) if isinstance(shares.get(t), dict) else None
                if not e or not (row.get("sh") or 0) >= B.THRESHOLD_SHARES:
                    continue
                count = fn(t, e)
                if count:
                    out.append((100.0 * row["sh"] / count, t))
            out.sort(reverse=True)
            r.log("%-58s %4d rows; above 50%%: %3d, 20-50%%: %3d, 5-20%%: %3d | top: %s" % (label, len(out), sum(1 for p, _ in out if p > 50), sum(1 for p, _ in out if 20 < p <= 50),
                  sum(1 for p, _ in out if 5 < p <= 20), "; ".join("%s %.1f%%" % (t, p) for p, t in out[:12])))

        def kept_count(t, e):
            return e.get("w") or e.get("c")

        def unsplit(t, e):                                # the count as it stood on the settlement date
            c = kept_count(t, e)
            return c / RS.factor(splits.get(t), as_of, "2026-12-31") if c else None

        def larger_of_held(t, e):
            c = unsplit(t, e)
            if c and e.get("held"):
                c = max(c, e["held"][0] / RS.factor(splits.get(t), as_of, "2026-12-31"))
            return c

        def fresh_only(t, e):
            return larger_of_held(t, e) if str(e.get("d")) >= "2026-08-01" else None

        board(kept_count, "the kept count as it is")
        board(unsplit, "the count taken back before splits after the date")
        board(larger_of_held, "... and the larger of the kept and the held count")
        board(fresh_only, "... and only counts as of August or later")
        r.kv(as_of=as_of, counts=len(shares), set_aside=len(aside), splits_after=len(after))


if __name__ == "__main__":
    main()
