"""ops 7025 - DRY RUN of the five COT changes Khalid left to judgement (2026-11-28). Re-runnable.
Nothing is written to the bucket, no function is invoked, no schedule is touched, nothing is sent.

The engines' own code runs on the runner. Every read falls through to the live warehouse; every write lands in a
folder on the runner and nowhere else.

  1. The bank 2.1.0 (justhodl-cftc-full-datasets): the three combined (futures-and-options) reports are pulled from
     the CFTC beside the three futures-only reports already held, and the index of markets is built.
  2. The four engines that asked the CFTC (or a vendor's copy) for positions, now reading that bank - the positioning
     agent, the deep view on the agent's cache, the COT tracker, the COT feed, the crypto COT engine: each is run and
     its result compared, figure for figure, with the document it has live now (same report week).
  3. The COT desk engine 3.1.0 (justhodl-cot-extremes-scanner), in a child process: the holiday-aware currency rule,
     a price for every leader (a named stand-in where the warehouse has no price of the market's own), marks on
     "what followed" windows that hold a roll, and that nothing else moved.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import hashlib
import importlib.util
import io
import json
import re
import resource
import subprocess
import sys
import tempfile
import time
import types

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7025_cot_five_changes_dry_run"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
LAMBDAS, SHARED = ROOT / "aws" / "lambdas", ROOT / "aws" / "shared"
BANK_SRC = LAMBDAS / "justhodl-cftc-full-datasets" / "source"
DESK_SRC = LAMBDAS / "justhodl-cot-extremes-scanner" / "source"
NEW_PRICED = ("33874A", "244042", "244041", "240743", "043607", "020604", "134741", "134742", "001602")
SHEETS = ("13874A", "088691", "067651", "023651", "020604", "001602", "244041", "134741", "240743", "33874A")
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def peak_mb():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


class Overlay:
    """The live warehouse to read, a folder to write: a put lands in the folder and nowhere else; a get reads the folder first."""

    def __init__(self, root, real):
        self.root, self.real, self.puts, self.live_reads = Path(root), real, [], 0

    def path(self, key):
        return self.root / key

    def get_object(self, Bucket, Key, **kw):
        p = self.path(Key)
        if p.exists():
            return {"Body": io.BytesIO(p.read_bytes())}
        self.live_reads += 1
        return self.real.get_object(Bucket=LIVE, Key=Key)

    def put_object(self, Bucket, Key, Body, **kw):
        p = self.path(Key)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(Body if isinstance(Body, bytes) else Body.encode())
        self.puts.append(Key)

    def read(self, key):
        return json.loads(self.get_object(LIVE, key)["Body"].read())


def load(name, path, s3, extra=()):
    """One engine's module imported with the overlay as its bucket; its key reader and vendor shims are stand-ins."""
    keys = ("boto3", "managed_secret", "polygon_bankfirst", "fmp_bankfirst", "cot_universe")
    saved = {k: sys.modules.get(k) for k in keys}
    saved_path = list(sys.path)
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: s3)
    sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "")
    sys.modules["polygon_bankfirst"] = types.SimpleNamespace(install=lambda: None)
    sys.modules["fmp_bankfirst"] = types.SimpleNamespace(install=lambda: None)
    sys.modules.pop("cot_universe", None)
    sys.path[:0] = [str(SHARED)] + [str(p) for p in extra]
    try:
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        sys.path[:] = saved_path
        for key, value in saved.items():
            if value is None:
                sys.modules.pop(key, None)
            else:
                sys.modules[key] = value
    return module


def differences(a, b, path="", out=None, limit=8):
    """Where two documents differ, as short paths."""
    out = [] if out is None else out
    if len(out) >= limit:
        return out
    if isinstance(a, dict) and isinstance(b, dict):
        for k in sorted(set(a) | set(b)):
            if k not in a or k not in b:
                out.append("%s.%s only in the %s" % (path, k, "new" if k in a else "live"))
            else:
                differences(a[k], b[k], path + "." + str(k), out, limit)
    elif isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            out.append("%s: %d items against %d" % (path, len(a), len(b)))
        else:
            for i, (x, y) in enumerate(zip(a, b)):
                differences(x, y, "%s[%d]" % (path, i), out, limit)
    elif a != b and not (isinstance(a, float) and isinstance(b, float) and abs(a - b) < 1e-9):
        out.append("%s: %r against %r" % (path, a, b))
    return out


# ----------------------------------------------------------------------------------------------- stage 3 (child)
def stage3(folder_path, out_path):
    import boto3
    sys.path.insert(0, str(DESK_SRC))
    import cot_markets as K
    import lambda_function as L
    lines, fixtures, fails = [], {}, []

    def say(text):
        lines.append(clean(text))

    def check(ok, text):
        lines.append(("OK   " if ok else "FAIL ") + clean(text))
        if not ok:
            fails.append(text)
    real = boto3.client("s3", region_name=REGION)
    s3 = Overlay(folder_path, real)
    L.s3 = s3
    sent = []
    L.send_telegram = lambda text: sent.append(text) or False

    def live(key):
        return json.loads(real.get_object(Bucket=LIVE, Key=key)["Body"].read())
    live_desk, live_v2 = live("data/cot-desk.json"), live("cot/extremes/current.json")
    before = len(s3.puts)
    t0 = time.time()
    out = json.loads(L.lambda_handler({"mode": "audit_refresh"}, None)["body"])
    say("whole run of %s %s, writes caught in the folder: %.1f s, peak memory %.0f MB, %d writes; bank %s; notification %s" % (
        L.ENGINE, L.VERSION, time.time() - t0, peak_mb(), len(s3.puts) - before, out["bank"], out["notification_status"]))
    check(out["desk_status"] == "PUBLISHED" and out["bank"] == "LOADED" and sent == [], "the run published into the folder and sent nothing")
    v2, desk = s3.read("cot/extremes/current.json"), s3.read("data/cot-desk.json")
    today = datetime.now(timezone.utc).date()

    # -- the currency rule
    rows = v2["contracts"]
    by_status, was = {}, {}
    for row in rows:
        by_status[row["status"]] = by_status.get(row["status"], 0) + 1
    for row in live_v2["contracts"]:
        was[row["status"]] = was.get(row["status"], 0) + 1
    age = sorted({row.get("report_age_days") for row in rows if row.get("report_age_days") is not None})
    due = sorted({row.get("next_report_due") for row in rows if row.get("next_report_due")})
    say("the first publication: statuses now %s (live at the moment: %s); report age %s days; next report due %s; a rank stands for %s days" % (
        by_status, was, age, due, sorted({row.get("current_for_days") for row in rows if row.get("current_for_days")})))
    report_date = desk["report_date"]
    import cot_calendar as C
    from datetime import date
    limit = C.current_limit_days(date.fromisoformat(report_date))
    should_rank = (today - date.fromisoformat(report_date)).days <= limit
    check((by_status.get("ok", 0) >= 30) == should_rank, "report %s is %d days old and current for %d: %d of %d contracts are ranked%s" % (
        report_date, (today - date.fromisoformat(report_date)).days, limit, by_status.get("ok", 0), len(rows), "" if should_rank else " (past its due date: withheld, as the rule says)"))
    ext = [(row["contract"], row["percentile"], row["extreme"]) for row in rows if row.get("extreme")]
    say("   extremes in it: %s" % ext)
    say("   clusters: %s; a run that was not an audit refresh would report: %s" % (
        [(a["category"], a["direction"], a["contracts"]) for a in v2["cluster_alerts"]],
        "nothing to send" if not v2["cluster_alerts"] else ("NOT_SENT_REPORT_NO_LONGER_NEW" if (today - date.fromisoformat(report_date)).days > 10 else "sent once")))
    nxt = desk.get("next_report") or {}
    say("the desk: positions of %s, published %s%s; next report: positions of %s, due %s%s; current for %s days" % (
        report_date, desk.get("normally_published"), " (moved by %s)" % desk["published_moved_by"] if desk.get("published_moved_by") else "", nxt.get("positions_of"),
        nxt.get("due"), " (moved by %s)" % ", ".join(nxt["moved_by"]) if nxt.get("moved_by") else "", nxt.get("current_for_days")))
    check(nxt.get("due") == C.next_report(date.fromisoformat(report_date))["due"].isoformat() and desk["version"] == L.VERSION, "the desk document carries the engine's own calendar")

    # -- prices
    markets = {m["code"]: m for m in desk["markets"]}
    leaders = [m for m in desk["markets"] if m["core"]]
    was_priced = sum(1 for m in live_desk["markets"] if m["core"] and m.get("px"))
    say("leaders with a price: %d of %d (live at the moment: %d); with what followed: %d (live: %d)" % (
        sum(1 for m in leaders if m.get("px")), len(leaders), was_priced, sum(1 for m in leaders if m.get("study")), sum(1 for m in live_desk["markets"] if m["core"] and m.get("study"))))
    check(all(m.get("px") for m in leaders), "every leader has a price")
    for code in NEW_PRICED:
        m = markets.get(code)
        if not m or not m.get("px"):
            check(False, "%s has no price" % code)
            continue
        px = m["px"]
        say("   %-4s %-22s price: %s [%s]%s | last %s (%s), at the report %s, 13 weeks %s%% | dollars: %s | what followed: %s" % (
            m["t"], m["name"][:22], px["label"], px.get("what"), " STAND-IN" if px.get("stand") else "", px["last"], px["last_date"], px["at_report"], px.get("chg13w"),
            ("%s each, %s" % (m["usd"]["each"], m["usd"]["basis"])) if m.get("usd") else "none",
            {k: (v["high"]["episodes"], v["low"]["episodes"]) for k, v in (m.get("study") or {}).items()} or "too short a record"))
    stand = sorted(m["t"] for m in leaders if (m.get("px") or {}).get("stand"))
    check(stand == ["MFS", "MME", "SR1", "SR3", "TN", "UB", "ZW"], "the stand-ins are named: %s" % stand)
    priced_by_stand = [m["t"] for m in leaders if (m.get("px") or {}).get("stand") and m.get("usd") and m["usd"].get("basis") != "face value"]
    check(not priced_by_stand, "no dollar figure is taken from a stand-in price (%s)" % (priced_by_stand or "none"))
    kinds = {}
    for m in leaders:
        kinds[(m.get("px") or {}).get("what")] = kinds.get((m.get("px") or {}).get("what"), 0) + 1
    say("   what the prices are: %s" % kinds)

    # -- the roll
    markets_by_t = {m["t"]: m for m in leaders}
    marked = []
    for code, m in markets.items():
        if not m["core"]:
            continue
        doc = s3.read("data/cot-desk/%s.json" % m["id"])
        for role, study in (doc.get("study") or {}).items():
            eps = [(e["date"], side, e["jump"]) for side in ("high", "low") for e in study[side]["list"] if e.get("jump")]
            if eps:
                marked.append((m["t"], role, len(eps), eps[:3], {h: study[side]["after"][h].get("jump") for side in ("high",) for h in ("4", "13", "26")}))
    say("what followed: %d leader studies hold a window with a one-day move over 25%%" % len(marked))
    for t, role, n, eps, counts in marked[:14]:
        say("   %-4s %-4s %d cases marked, e.g. %s" % (t, role, n, eps))
    check(any(t == "CL" for t, *_ in marked) and all(markets_by_t[t]["px"].get("what") == "future" for t, *_ in marked),
          "crude oil's dislocations are marked, and only nearest-contract futures prices carry marks (a cash index or a coin has no roll)")

    # -- nothing else moved
    def strip(row):
        row = json.loads(json.dumps(row))
        if row.get("px"):
            row["px"].pop("what", None)
            row["px"].pop("stand", None)
        for study in (row.get("study") or {}).values():
            for part in [study["base"]] + [study[s]["after"] for s in ("high", "low")]:
                for h in part.values():
                    h.pop("jump", None)
        return row
    def positions(row):
        """A row without its price block and what is counted from prices: the CFTC's side of it. A market given a
        price here can have dollar figures for the first time (the S&P MidCap 400: its index times 100), so those are set aside for it."""
        row = json.loads(json.dumps(row))
        row.pop("px", None)
        row.pop("study", None)
        if row.get("code") in NEW_PRICED:
            row.pop("usd", None)
            for g in (row.get("g") or {}).values():
                g.pop("usd", None)
        return row
    live_rows = {m["code"]: m for m in live_desk["markets"]}
    others = [code for code in markets if code not in NEW_PRICED]
    same_pos = [code for code in markets if positions(markets[code]) == positions(live_rows.get(code) or {})]
    diffs = [(code, differences(positions(markets[code]), positions(live_rows.get(code) or {}), limit=3)) for code in markets if code not in same_pos]
    check(len(same_pos) == len(markets), "every market's positioning - groups, ranks, changes, dollars - equals the live document's: %d of %d%s" % (
        len(same_pos), len(markets), "" if not diffs else " | differ: %s" % diffs[:4]))
    newly = [markets[c]["t"] for c in NEW_PRICED if markets[c].get("usd") and not (live_rows.get(c) or {}).get("usd")]
    say("   dollar figures for the first time: %s" % (newly or "none"))
    steady = [code for code in others if markets[code].get("px") and (live_rows.get(code) or {}).get("px")
              and (markets[code]["px"]["last"], markets[code]["px"]["last_date"]) == (live_rows[code]["px"]["last"], live_rows[code]["px"]["last_date"])]
    moved = [code for code in others if markets[code].get("px") and code not in steady]
    same = [code for code in steady if strip(markets[code]) == live_rows.get(code)]
    diffs = [(code, differences(strip(markets[code]), live_rows.get(code) or {}, limit=3)) for code in steady if code not in same]
    say("prices: the warehouse has a newer close than the live document used for %d markets (the price bank ran since); for the %d whose last close is the same, the whole row equals the live one in %d%s" % (
        len(moved), len(steady), len(same), "" if not diffs else " | differ: %s" % diffs[:4]))
    check(len(same) == len(steady), "where the banked price did not change, price block and what followed are the same figures as live, the new fields set aside")
    gold = s3.read("data/cot-desk/088691.json")
    live_gold = json.loads(real.get_object(Bucket=LIVE, Key="data/cot-desk/088691.json")["Body"].read())
    for part in (gold.get("px") or {}, ):
        part.pop("what", None)
        part.pop("stand", None)
    gd = differences(gold, live_gold, limit=4)
    rewritten = [k for k in s3.puts if k.startswith("data/cot-desk/") and k.endswith(".json") and not k.endswith("state.json")]
    ids = {m["id"] for m in leaders}
    say("market documents rewritten: %d of %d - the leaders, whose price block now says what the price is; the other %d keep theirs to the byte" % (len(rewritten), len(markets), len(markets) - len(rewritten)))
    check({k[len("data/cot-desk/"):-5] for k in rewritten} <= ids, "no market without a price had its document rewritten")
    check(not gd, "gold's own document equals the live one, the new field set aside%s" % ("" if not gd else ": %s" % gd))
    say("the desk document: %.2f MB (%.0f KB gzipped); live %.2f MB" % (len(json.dumps(desk)) / 1e6, len(gzip.compress(json.dumps(desk).encode())) / 1024, len(json.dumps(live_desk)) / 1e6))

    fixtures["data/cot-desk.json"] = desk
    fixtures["cot/extremes/current.json"] = {k: v for k, v in v2.items() if k != "histories"}
    for code in SHEETS:
        if code in markets:
            fixtures["data/cot-desk/%s.json" % markets[code]["id"]] = s3.read("data/cot-desk/%s.json" % markets[code]["id"])
    Path(out_path).write_text(json.dumps({"lines": lines, "fails": fails, "fixtures": fixtures}))


def main():
    import boto3
    from ops_report import report
    now = datetime.now(timezone.utc)
    real = boto3.client("s3", region_name=REGION)
    with report(NAME) as r:
        fails = []

        def say(text):
            r.log(clean(text)[:1600])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1600])
            if not ok:
                fails.append(text)
            return ok

        def live(key):
            return json.loads(real.get_object(Bucket=LIVE, Key=key)["Body"].read())
        r.heading("7025 - dry run of the five COT changes, the engines' own code on the runner, %s" % now.isoformat(timespec="minutes"))
        work = tempfile.mkdtemp(prefix="cot-five-")
        s3 = Overlay(work, real)

        # ------------------------------------------------------------------ 1
        r.section("1. The bank 2.1.0: the combined reports and the index of markets")
        sys.path.insert(0, str(BANK_SRC))
        import cftc_bank as B
        was = live(B.MANIFEST_KEY)
        say("live bank: version %s, phase %s, reports %s, newest report %s" % (was.get("version"), was.get("phase"), sorted(was["reports"]), was.get("newest_report")))
        out, runs = None, 0
        while runs < 4:
            runs += 1
            t0 = time.time()
            out = B.run(s3, LIVE, now, {}, None, log=lambda *_: None, budget=825)
            say("run %d (the engine's own allowance, 825 s): %.0f s, peak memory %.0f MB; %s" % (runs, time.time() - t0, peak_mb(), json.dumps({k: v for k, v in out.items() if k != "held"})))
            if out["phase"] == "STEADY" and not out["failed"] and not out["markets_index"]["years_pending"]:
                break
        manifest = s3.read(B.MANIFEST_KEY)
        index = s3.read(B.MARKETS_KEY)
        year_puts = [k for k in s3.puts if k.endswith(".csv.gz")]
        old_puts = [k for k in year_puts if "_combined/" not in k]
        say("held after it: %s" % json.dumps({k: {"years": v["years"], "rows": v["rows"], "first": v["first_report"], "newest": v["newest_report"]} for k, v in out["held"].items()}))
        gz = sum(e["gz_bytes"] for rep in manifest["reports"].values() for e in rep["years"].values())
        say("the bank will be %d year files, %.1f MB gzipped, %d rows; written by this run: %d year files (%d of them futures-only: %s), the manifest, the index (%.0f KB)" % (
            sum(len(rep["years"]) for rep in manifest["reports"].values()), gz / 1e6, sum(rep["rows"] for rep in manifest["reports"].values()), len(year_puts), len(old_puts),
            old_puts[:4], len(json.dumps(index)) / 1024))
        check(out["phase"] == "STEADY" and not out["failed"] and manifest["reports_agree_on_newest"] and all(
            e["rows"] == e["source_count"] for rep in manifest["reports"].values() for e in rep["years"].values()),
            "the bank is whole after %d run%s: six reports, %d years missing, every year equal to the CFTC's own count, all six agree on the newest week (%s)" % (
                runs, "" if runs == 1 else "s", out["years_missing"], out["newest_report"]))
        check(out["markets_index"]["years_pending"] == 0 and out["markets_index"]["years_indexed"] == sum(len(rep["years"]) for rep in manifest["reports"].values()),
              "the index of markets covers every year held: %s" % json.dumps(out["markets_index"]))
        gone = {rep: index["reports"][rep].get("132741") for rep in ("tff", "legacy", "tff_combined", "legacy_combined")}
        say("   a market long gone (three-month Eurodollars, 132741): %s" % gone)
        s3.puts.clear()
        t0 = time.time()
        quiet = B.run(s3, LIVE, now, {}, None, log=lambda *_: None, budget=600)
        say("a run on a quiet day after it: %.0f s; planned %d, pulled %d, unchanged %d, failed %d; writes %s" % (time.time() - t0, quiet["planned"], quiet["pulled"], quiet["unchanged"], len(quiet["failed"]), s3.puts))
        check(quiet["pulled"] == 0 and s3.puts == [B.MANIFEST_KEY], "a quiet day writes the manifest and nothing else")

        # ------------------------------------------------------------------ 2
        r.section("2. The engines that asked the CFTC, on the bank")
        # -- the positioning agent
        try:
            live_cache = live("data/cftc-all-cache.json")
            agent = load("agent_dry", LAMBDAS / "cftc-futures-positioning-agent" / "source" / "lambda_function.py", s3)
            import contextlib
            t0 = time.time()
            with contextlib.redirect_stdout(io.StringIO()):
                data = agent.fetch_cftc_cot_data()
            took = time.time() - t0
            new_j, old = json.loads(json.dumps(data)), live_cache.get("data") or {}
            equal = [k for k in new_j if new_j[k] == old.get(k)]
            diffs = {k: differences(new_j[k], old.get(k) or {}, limit=3) for k in new_j if new_j[k] != old.get(k)}
            say("positioning agent: %d contracts in %.1f s (it took 42 to 69 s asking the CFTC); live cache of %s has %d; equal to it: %d%s" % (
                len(data), took, live_cache.get("cached_at"), len(old), len(equal), "" if not diffs else " | differ: %s" % json.dumps(diffs)[:900]))
            check(len(data) == 29 and len(equal) == 29, "the agent's 29 contracts from the bank equal its live cache, every week and every figure")
            with contextlib.redirect_stdout(io.StringIO()):
                res = json.loads(agent.lambda_handler({"source": "aws.events", "detail-type": "Scheduled Event"}, None)["body"])
            check(res.get("refreshed") is True and "data/cftc-all-cache.json" in s3.puts, "its daily rule rebuilds the cache (into the folder here): %s" % res)
        except Exception as e:
            check(False, "positioning agent: %s %s" % (type(e).__name__, str(e)[:200]))
        # -- the deep view on that cache
        try:
            deep = load("deep_dry", LAMBDAS / "justhodl-cftc-deep-view" / "source" / "lambda_function.py", s3)
            deep.s3 = s3
            import contextlib
            with contextlib.redirect_stdout(io.StringIO()):
                deep.lambda_handler({}, None)
            new_doc, old_doc = s3.read("data/cftc-deep-view.json"), live("data/cftc-deep-view.json")
            for doc in (new_doc, old_doc):
                for k in ("generated_at", "duration_seconds"):
                    doc.pop(k, None)
            d = differences(new_doc, old_doc, limit=5)
            statuses = {}
            for a in new_doc.get("all_contract_analyses") or []:
                statuses[a.get("status")] = statuses.get(a.get("status"), 0) + 1
            check(not d, "the deep view on the agent's bank-built cache equals its live document%s" % ("" if not d else ": %s" % d))
            say("   its contracts by status: %s - it has never had the twelve weeks its z-scores need (the cache holds eight); left as it is, see the report" % statuses)
        except Exception as e:
            check(False, "deep view: %s %s" % (type(e).__name__, str(e)[:200]))
        # -- the tracker
        try:
            src = LAMBDAS / "justhodl-cot-tracker" / "source"
            tracker = load("tracker_dry", src / "lambda_function.py", s3, extra=[src])
            old_doc = live("screener/cot-latest.json")
            t0 = time.time()
            reports = tracker.bank_reports(old_doc["date_window"]["from"])
            by_symbol = {}
            for rec in reports:
                by_symbol.setdefault(rec["symbol"], []).append(rec)
            new_c = {}
            for sym, recs in by_symbol.items():
                recs = [x for x in recs if x["date"] <= old_doc["latest_report_date"]]
                c = tracker.process_contract(sym, recs[0]["name"], recs[0]["sector"], recs) if recs else None
                if c:
                    new_c[sym] = json.loads(json.dumps(c))
            old_c = {c["symbol"]: c for c in old_doc["contracts"]}
            equal = [s for s in new_c if new_c[s] == old_c.get(s)]
            diffs = {s: differences(new_c[s], old_c.get(s) or {}, limit=3) for s in new_c if new_c[s] != old_c.get(s)}
            say("COT tracker: %d contracts over the live document's own window (from %s) in %.1f s; live has %d; equal: %d%s%s" % (
                len(new_c), old_doc["date_window"]["from"], time.time() - t0, len(old_c), len(equal), "" if not diffs else " | differ: %s" % json.dumps(diffs)[:900],
                "" if set(new_c) == set(old_c) else " | only new %s, only live %s" % (sorted(set(new_c) - set(old_c)), sorted(set(old_c) - set(new_c)))))
            settled = True
            if diffs:
                import ssl
                import urllib.request
                codes = {u[0]: u[1] for u in tracker.UNIVERSE}
                for sym in list(diffs)[:3]:
                    new_h = {h["date"]: h for h in new_c[sym]["history"]}
                    old_h = {h["date"]: h for h in (old_c.get(sym) or {}).get("history") or []}
                    days = [d for d in sorted(new_h) if new_h[d] != old_h.get(d)][:2]
                    for day in days:
                        url = ("https://publicreporting.cftc.gov/resource/6dca-aqww.json?cftc_contract_market_code=%s&$where=report_date_as_yyyy_mm_dd%%20=%%20%%27%sT00:00:00.000%%27&$limit=5" % (codes[sym], day))
                        req = urllib.request.Request(url, headers={"User-Agent": B.AGENT, "Accept-Encoding": "identity"})
                        with urllib.request.build_opener(B.NoRedirect(), urllib.request.HTTPSHandler(context=ssl.create_default_context())).open(req, timeout=60) as resp:
                            rows = json.loads(resp.read(400000))
                        mine = [x for x in reports if x["symbol"] == sym and x["date"] == day]
                        cf = rows[0] if rows else {}
                        agree = bool(rows) and len(rows) == 1 and mine and int(float(cf.get("open_interest_all", -1))) == mine[0]["openInterestAll"] \
                            and int(float(cf.get("noncomm_positions_long_all", -1))) == mine[0]["noncommPositionsLongAll"] \
                            and int(float(cf.get("noncomm_positions_short_all", -1))) == mine[0]["noncommPositionsShortAll"]
                        settled = settled and agree
                        say("   %s, week of %s: the bank has longs %s shorts %s of %s open; the vendor's copy made %s%% long, %s%% short; the CFTC itself today: longs %s shorts %s of %s - %s" % (
                            sym, day, mine[0]["noncommPositionsLongAll"] if mine else None, mine[0]["noncommPositionsShortAll"] if mine else None, mine[0]["openInterestAll"] if mine else None,
                            (old_h.get(day) or {}).get("long_pct"), (old_h.get(day) or {}).get("short_pct"), cf.get("noncomm_positions_long_all"), cf.get("noncomm_positions_short_all"),
                            cf.get("open_interest_all"), "the bank is the CFTC's row" if agree else "NOT SETTLED"))
            check(len(new_c) == len(old_c) and len(equal) >= len(old_c) - 2 and settled,
                  "the tracker's contracts from the bank equal the ones built from the vendor's copy in %d of %d; where a week differs the CFTC's own row is the bank's" % (len(equal), len(old_c)))
            import contextlib
            with contextlib.redirect_stdout(io.StringIO()):
                res = tracker.lambda_handler({}, None)
            body = json.loads(res["body"])
            check(res["statusCode"] == 200 and "screener/cot-latest.json" in s3.puts, "its handler runs whole on the bank: %s" % body)
        except Exception as e:
            check(False, "COT tracker: %s %s" % (type(e).__name__, str(e)[:200]))
        # -- the feed
        try:
            feed = load("feed_dry", LAMBDAS / "justhodl-cot-feed" / "source" / "lambda_function.py", s3)
            old_doc = live("data/cot-feed.json")
            t0 = time.time()
            import contextlib
            with contextlib.redirect_stdout(io.StringIO()):
                res = feed.lambda_handler({}, None)
            new_doc = s3.read("data/cot-feed.json")
            np_, op_ = new_doc["prices"], old_doc["prices"]
            equal = [k for k in np_ if np_[k] == op_.get(k)]
            diffs = {k: (np_.get(k), op_.get(k)) for k in sorted(set(np_) | set(op_)) if np_.get(k) != op_.get(k)}
            say("COT feed: %s in %.1f s (it took %s s asking the CFTC); live resolved %s; equal series: %d; misses %d against %d%s" % (
                res, time.time() - t0, old_doc.get("elapsed_s"), old_doc.get("resolved"), len(equal), len(new_doc["misses"]), len(old_doc["misses"]),
                "" if not diffs else " | differ: %s" % json.dumps(dict(list(diffs.items())[:6]))[:900]))
            by_date = {}
            for v in np_.values():
                by_date[v["asof"]] = by_date.get(v["asof"], 0) + 1
            say("   series by report date: %s" % by_date)
            check(len(equal) == len(op_) == len(np_) and sorted(map(tuple, new_doc["misses"])) == sorted(map(tuple, old_doc["misses"])),
                  "every series the feed resolves from the bank equals the live one - value, column, data set and date - and it misses the same ones")
        except Exception as e:
            check(False, "COT feed: %s %s" % (type(e).__name__, str(e)[:200]))
        # -- crypto
        try:
            crypto = load("crypto_dry", LAMBDAS / "justhodl-crypto-cot" / "source" / "lambda_function.py", s3)
            old_doc = live("data/crypto-cot.json")
            t0 = time.time()
            res = crypto.lambda_handler({}, None)
            new_doc = s3.read("data/crypto-cot.json")
            d = differences({k: new_doc.get(k) for k in ("btc", "eth", "interpretation")}, {k: old_doc.get(k) for k in ("btc", "eth", "interpretation")}, limit=6)
            say("crypto COT: status %s in %.1f s; Bitcoin report %s, asset managers %s (%s percentile of 160 weeks), leveraged funds %s" % (
                res["statusCode"], time.time() - t0, new_doc["btc"].get("report_date"), new_doc["btc"]["asset_mgr"]["net"], new_doc["btc"]["asset_mgr"]["net_pctile_3y"],
                new_doc["btc"]["lev_funds"]["net"]))
            check(not d, "Bitcoin and Ether from the bank equal the live document%s" % ("" if not d else ": %s" % d))
        except Exception as e:
            check(False, "crypto COT: %s %s" % (type(e).__name__, str(e)[:200]))
        say("live warehouse reads so far: %d; writes outside the folder: none (the bucket client the engines hold cannot write)" % s3.live_reads)

        # ------------------------------------------------------------------ 3
        r.section("3. The COT desk engine 3.1.0 (child process)")
        out_path = Path(work) / "_stage3.json"
        proc = subprocess.run([sys.executable, __file__, "--stage3", work, str(out_path)], capture_output=True, text=True, timeout=1500)
        if proc.returncode != 0 or not out_path.exists():
            check(False, "the desk engine's process ended with %s: %s" % (proc.returncode, clean(proc.stderr[-900:])))
        else:
            res = json.loads(out_path.read_text())
            for line in res["lines"]:
                if line.startswith("OK   "):
                    r.ok(line[5:][:1600])
                elif line.startswith("FAIL "):
                    r.fail(line[5:][:1600])
                    fails.append(line)
                else:
                    r.log(line[:1600])
            for key, doc in res["fixtures"].items():
                raw = base64.b64encode(gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), 9)).decode()
                r.lines.append("<!-- FIXTURE %s %d bytes" % (key, len(raw)))
                for i in range(0, len(raw), 4000):
                    r.lines.append(raw[i:i + 4000])
                r.lines.append("FIXTURE-END -->")
        r.kv(failed_checks=len(fails), dry_run=True)
        if fails:
            r.fail("%d checks failed" % len(fails))
        else:
            r.ok("DRY RUN CLEAN: the bank, the four readers and the desk engine do what was intended; nothing was written, invoked or sent")


if __name__ == "__main__":
    if len(sys.argv) >= 4 and sys.argv[1] == "--stage3":
        stage3(sys.argv[2], sys.argv[3])
    else:
        main()
