#!/usr/bin/env python3
"""ops 7224 - DRY RUN of the new justhodl-fails-to-deliver engine on the real kept records. Re-runnable.

Khalid, 2026-12-03: "the fails to deliver should have its own engine and its own tab easily accessible on chart.html".

The engine's code is loaded from the repository and run here with {"dry_run": true}: it reads the SEC's
Fails-to-Deliver records the warehouse keeps (summary + 256 record files) and what the warehouse knows of each
ticker, builds the desk, the table and the history files in memory, and writes nothing. Reported: what it read and
how long it took, the latest date's headline, the leaders of every board, the documents' sizes, and checks of the
arithmetic against a second, independent count made here straight from the record files.

Nothing is written; nothing is invoked; no provider is asked. Rows shown are the SEC's own public figures.
"""
from pathlib import Path
import importlib.util
import io
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7224_fails_to_deliver_dry_run"
BUCKET = "justhodl-dashboard-live"
SRC = ROOT / "aws" / "lambdas" / "justhodl-fails-to-deliver" / "source"


class ReadOnly:
    """The real bucket for reads; any write stops the run."""

    def __init__(self, real):
        self.real, self.gets = real, 0

    def get_object(self, **kw):
        self.gets += 1
        return self.real.get_object(**kw)

    def list_objects_v2(self, **kw):
        return self.real.list_objects_v2(**kw)

    def put_object(self, **kw):
        raise AssertionError("a dry run writes nothing: %s" % kw.get("Key"))


def money(v):
    return "-" if v is None else "$%sM" % format(round(v / 1e6, 1), ",")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    real = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40, retries={"max_attempts": 4, "mode": "standard"}))
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)

        r.heading("ops 7224 - the fails-to-deliver engine on the real kept records (dry run, nothing written)")
        sys.path.insert(0, str(SRC))
        spec = importlib.util.spec_from_file_location("ftd_engine", str(SRC / "lambda_function.py"))
        L = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(L)
        db = ReadOnly(real)
        L.s3 = db
        lines = []
        L.print = lambda *a, **k: lines.append(" ".join(str(x) for x in a))
        # the engine's own documents are built inside the handler; keep them by catching the encoder's output
        kept = {}
        encode = L._encode

        def keep(value):
            raw = encode(value)
            if isinstance(value, dict):
                if value.get("boards"):
                    kept["desk"] = value
                elif value.get("cols"):
                    kept["table"] = value
                elif "symbols" in value and "dates" in value and len(value) == 3:
                    kept.setdefault("history", []).append(value)
            return raw
        L._encode = keep

        r.section("A. the run")
        t0 = time.time()
        out = L.lambda_handler({"dry_run": True}, None)
        took = time.time() - t0
        r.log("ran %.1f s (records read in %s s); %d objects read; wrote nothing" % (took, out.get("read_s"), db.gets))
        r.log("read: %d record files, %s records, %s observations, %s symbols; latest settlement date %s of %d dates" % (
            out["files_read"], format(out["records"], ","), format(out["observations"], ","), format(out["symbols"], ","), out["as_of"], out["dates"]))
        r.log("documents: desk %s B, table %s B (%s rows), history %d files %s B in all" % (
            format(out["desk_bytes"], ","), format(out["table_bytes"], ","), format(out["rows"], ","), out["history_files"], format(out["history_bytes"], ",")))
        desk, table = kept.get("desk") or {}, kept.get("table") or {}
        wh = desk.get("warehouse") or {}
        r.log("warehouse: class known for %s symbols, share count for %s, volume for %s (sessions %s .. %s, %d); missing: %s" % (
            format(wh.get("classes", 0), ","), format(wh.get("share_counts", 0), ","), format(wh.get("volume", 0), ","),
            (wh.get("volume_sessions") or ["-"])[0], (wh.get("volume_sessions") or ["-"])[-1], len(wh.get("volume_sessions") or []), wh.get("missing") or "nothing"))
        check(out.get("ok") and took < 240, "the run completes well inside the function's 300 s (%.0f s here)" % took)
        check(out["desk_bytes"] < 1_500_000 and out["table_bytes"] < 6_000_000, "the desk and the table are light enough for a page (%s B, %s B)" % (format(out["desk_bytes"], ","), format(out["table_bytes"], ",")))
        sizes = sorted(len(json.dumps(h, separators=(",", ":"))) for h in kept.get("history") or [])
        if sizes:
            r.log("a history file: smallest %s B, median %s B, largest %s B" % (format(sizes[0], ","), format(sizes[len(sizes) // 2], ","), format(sizes[-1], ",")))
            check(sizes[-1] < 1_500_000, "the largest history file is a light read (%s B)" % format(sizes[-1], ","))

        r.log("share counts: brought by the shelf to %s; split months read %s; taken back before a later split for %s symbols; the larger of two readings used for %s" % (
            wh.get("share_counts_through"), wh.get("split_months_read"), wh.get("counts_taken_back_before_a_split"), wh.get("larger_of_two_readings_used")))
        r.section("B. the latest date")
        h = desk.get("headline") or {}
        r.log("%s: %s securities, %s shares, %s at the SEC's previous-day price (%d with no price); the date before %s (%s%%); twenty-date average %s (%s%%); rank in the window %s of %s" % (
            desk.get("as_of"), format(h.get("securities", 0), ","), format(h.get("shares", 0), ","), money(h.get("usd")), h.get("no_price", 0), money(h.get("usd_before")),
            h.get("usd_change_pct"), money(h.get("usd_avg_20")), h.get("usd_vs_avg_20_pct"), h.get("usd_rank_in_window"), h.get("window_dates")))
        r.log("by class: %s" % "; ".join("%s %s in %s securities" % (k, money(v["usd"]), format(v["securities"], ",")) for k, v in sorted((h.get("by_class") or {}).items(), key=lambda t: -t[1]["usd"])))
        r.log("new on the list %s, cleared %s, standing %d+ days with 10,000+ shares %s, threshold-like %s; share count known for %s, volume for %s" % (
            h.get("new_on_the_list"), h.get("cleared"), (desk.get("rules") or {}).get("standing_days", 0), h.get("standing"), h.get("threshold_like"), h.get("with_share_count"), h.get("with_volume")))
        r.log("share counts set aside (a balance above half the count on its date): %s" % h.get("share_count_set_aside"))
        tot = desk.get("totals") or {}
        dates = desk.get("dates") or []
        r.log("dollars by date, last ten: %s" % "; ".join("%s %s" % (d[5:], money(v)) for d, v in list(zip(dates, tot.get("usd") or []))[-10:]))
        src = desk.get("source") or {}
        r.log("prices set aside as misprints: %s: %s" % (src.get("prices_set_aside"), "; ".join("%s %s reported at %s" % (x["s"], x["date"], x["reported_price"]) for x in (src.get("prices_set_aside_list") or [])[:8])))
        for m, found in sorted((tot.get("off_scale") or {}).items()):
            for x in found:
                r.log("off the scale in %s: %s at %s; the largest: %s" % (m, dates[x["at"]], money(x["value"]) if m == "usd" else format(int(x["value"]), ","),
                      "; ".join("%s %s" % (w[0], money(w[1]) if m == "usd" else format(int(w[1]), ",")) for w in x["largest"])))

        r.section("C. the boards' leaders")
        label = {"largest_usd": "largest in dollars", "largest_stocks_usd": "largest stocks", "largest_funds_usd": "largest funds", "largest_of_shares_out": "largest against shares outstanding",
                 "largest_days_of_volume": "largest against a day's volume", "rises_usd": "largest rises", "new_on_the_list": "new on the list", "threshold_like": "threshold-like",
                 "standing": "longest standing with size", "cleared": "cleared"}
        for key, rows in (desk.get("boards") or {}).items():
            def one(x):
                extra = ("%.2f%% of shares out" % x["pso"]) if key in ("largest_of_shares_out", "threshold_like") and x.get("pso") is not None else (
                    "%.1f days of volume" % x["dov"] if key == "largest_days_of_volume" else ("+%s" % money(x.get("chg_usd")) if key == "rises_usd" else (
                        "%d days" % x["run"] if key in ("standing",) else ("was %s sh" % format(x["psh"], ",") if key == "cleared" else money(x.get("usd"))))))
                return "%s %s" % (x["s"], extra)
            r.log("%-34s (%d rows): %s" % (label.get(key, key), len(rows), "; ".join(one(x) for x in rows[:9])))
        names = [x for x in (desk.get("boards") or {}).get("largest_stocks_usd", [])[:5]]
        for x in names:
            r.log("    %s  %s  %s  %s sh at %s = %s; before %s; %d days in a row, %d of %d dates; peak %s on %s; %s of shares out; %s days of volume" % (
                x["s"], x["n"][:34], x["k"], format(x["sh"], ","), x["px"], money(x["usd"]), format(x["psh"], ","), x["run"], x["days"], len(dates),
                format(x["mx"], ","), dates[x["mxd"]] if dates else "-", ("%.3f%%" % x["pso"]) if x.get("pso") is not None else "-", x.get("dov", "-")))

        r.section("D. the arithmetic against a second count made here from the record files")
        summary = json.loads(real.get_object(Bucket=BUCKET, Key="data/squeeze-fuel.json")["Body"].read())
        fields = summary["point_fields"]
        ix = {f: fields.index(f) for f in ("settlement_date", "reported_symbol", "fail_balance_shares", "reported_previous_day_price")}
        last = summary["dates"][-1]

        def load(ref):
            return json.loads(real.get_object(Bucket=BUCKET, Key=ref["key"])["Body"].read()).get("records") or {}
        syms, shares, usd, per = set(), 0.0, 0.0, {}
        with ThreadPoolExecutor(16) as pool:
            for recs in pool.map(load, summary["record_shards"].values()):
                for rec in recs.values():
                    for p in rec.get("observations") or []:
                        if p[ix["settlement_date"]] != last or not p[ix["reported_symbol"]]:
                            continue
                        n = float(p[ix["fail_balance_shares"]])
                        s = p[ix["reported_symbol"]].strip().upper()
                        if n > 0:
                            syms.add(s)
                        shares += n
                        per[s] = per.get(s, 0.0) + n
                        try:
                            usd += n * float(p[ix["reported_previous_day_price"]])
                        except (TypeError, ValueError):
                            pass
        check(h.get("securities") == len(syms), "securities on %s: the desk %s, the second count %s" % (last, format(h.get("securities", 0), ","), format(len(syms), ",")))
        check(h.get("shares") == int(round(shares)), "shares: the desk %s, the second count %s" % (format(h.get("shares", 0), ","), format(int(round(shares)), ",")))
        gap = abs((h.get("usd") or 0) - usd)
        check(gap <= max(1.0, 0.002 * usd), "dollars: the desk %s, the second count %s (a symbol with one unpriced record on the date carries no dollar figure on the desk)" % (money(h.get("usd")), money(usd)))
        cols = table.get("cols") or []
        rows = table.get("rows") or []
        at = {c: i for i, c in enumerate(cols)}
        wrong = [x[at["s"]] for x in rows if x[at["sh"]] and int(round(per.get(x[at["s"]], 0))) != x[at["sh"]]]
        check(not wrong and len(rows) == out["rows"], "every table row's balance equals the second count (%d rows; differing: %s)" % (len(rows), wrong[:5] or "none"))
        on = [x for x in rows if x[at["sh"]] > 0]
        check(len(on) == len(syms), "the table lists every symbol on the list (%d) and %d just off it" % (len(on), len(rows) - len(on)))
        check(all(x[at["run"]] >= 1 for x in on) and all(x[at["run"]] == 0 for x in rows if not x[at["sh"]]), "a symbol on the list stands at least one day; one off it stands none")
        check(all(x[at["usd"]] is None or abs(x[at["usd"]] - x[at["sh"]] * x[at["px"]]) <= max(0.02, 1e-6 * x[at["usd"]]) or x[at["recs"]] > 1 for x in on if x[at["px"]] is not None),
              "dollars = shares x the SEC's price on every single-record row")
        text = json.dumps(desk) + json.dumps(table)
        cusips = [i["cusip"] for i in summary.get("issues", [])[:400]]
        check(not any(c in text for c in cusips), "no reported CUSIP is copied into the desk or the table (400 looked for)")
        for flag in ("calls_eligible", "sizing_eligible", "forecast_qualified"):
            check(desk.get(flag) is False, "%s is false" % flag)
        for line in lines[-2:]:
            r.log("  engine: " + line[:500])
        r.kv(seconds=round(took, 1), symbols=out["symbols"], rows=out["rows"], as_of=out["as_of"], usd_millions=round((h.get("usd") or 0) / 1e6, 1), problems=len(fails))
        if not fails:
            r.ok("dry run clean: the desk can be built from the kept records in %.0f s; nothing was written" % took)


if __name__ == "__main__":
    main()
