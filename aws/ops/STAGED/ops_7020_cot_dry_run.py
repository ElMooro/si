"""ops 7020 - DRY RUN of the COT rebuild on the runner.  Nothing is written to the warehouse, nothing is invoked,
nothing is sent.

Khalid, 2026-11-28: "improve this engine: https://justhodl.ai/cot-extremes.html add whatever data and readings that
would improve it exponentially and also add a lot of visuals".

The engines' own code is run here against the real CFTC and the real warehouse, with every write caught in a folder on
the runner:
  1. The bank (justhodl-cftc-full-datasets 2.0.0, cftc_bank.py): all 83 year-files of the three futures-only reports
     pulled from the CFTC, each checked against the CFTC's own count.  Time, sizes, peak memory.
  2. The desk engine (justhodl-cot-extremes-scanner 3.0.0), in a process of its own so its memory is its own: the bank
     read back as a panel, banked prices read from the live warehouse (read-only), a dry run of the handler, then a
     whole run with writes caught.
  3. Checks: the v2 publication from the warehouse equals the live one (same weeks, same figures, the live run's own
     day); every leader's contract size against the CFTC's words and its price against sense; readings printed for
     the leaders; the dollar bet by leg; what followed; sizes of every document.
  4. FIXTURE blocks: the desk document and a few market documents, cut from this run, for the page's tests.
"""
from datetime import date, datetime, timezone
from pathlib import Path
import base64
import gzip
import io
import json
import os
import re
import resource
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7020_cot_dry_run"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
BANK_SRC = ROOT / "aws" / "lambdas" / "justhodl-cftc-full-datasets" / "source"
DESK_SRC = ROOT / "aws" / "lambdas" / "justhodl-cot-extremes-scanner" / "source"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
SHEETS = ("13874A", "088691", "067651", "099741", "043602", "133741", "023651", "0643DF", "098662", "002602")


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def peak_mb():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


class Folder:
    """An S3 stand-in over a folder: every put lands here and nowhere else."""

    def __init__(self, root):
        self.root, self.puts = Path(root), []

    def path(self, key):
        return self.root / key

    def has(self, key):
        return self.path(key).exists()

    def get_object(self, Bucket, Key):
        p = self.path(Key)
        if not p.exists():
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(p.read_bytes())}

    def put_object(self, Bucket, Key, Body, **kw):
        p = self.path(Key)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(Body if isinstance(Body, bytes) else Body.encode())
        self.puts.append(Key)


class Hybrid:
    """Reads the folder first, then the live warehouse; writes only to the folder."""

    def __init__(self, folder, real):
        self.folder, self.real, self.live_reads = folder, real, 0

    def get_object(self, Bucket, Key, **kw):
        if self.folder.has(Key) or Key.startswith(("data/warm/cftc/history/", "data/cot-desk")):
            return self.folder.get_object(Bucket, Key)
        self.live_reads += 1
        return self.real.get_object(Bucket=Bucket, Key=Key)

    def put_object(self, **kw):
        return self.folder.put_object(**kw)


# ----------------------------------------------------------------------------------------------- stage 2 (child)
def stage2(folder_path, out_path):
    import boto3
    sys.path.insert(0, str(DESK_SRC))
    import cot_data
    import cot_markets as K
    import cot_warehouse as W
    import lambda_function as L
    lines, fixtures, fails = [], {}, []

    def say(text):
        lines.append(clean(text))

    def check(ok, text):
        lines.append(("OK   " if ok else "FAIL ") + clean(text))
        if not ok:
            fails.append(text)
    real = boto3.client("s3", region_name=REGION)
    folder = Folder(folder_path)
    hybrid = Hybrid(folder, real)
    L.s3 = hybrid
    sent = []
    L.send_telegram = lambda text: sent.append(text) or False

    live = json.loads(real.get_object(Bucket=LIVE, Key="cot/extremes/current.json")["Body"].read())
    t0 = time.time()
    out = json.loads(L.lambda_handler({"dry_run": True}, None)["body"])
    dry_s = time.time() - t0
    say("dry run of the handler: %.1f s, peak memory %.0f MB; bank %s; v2 %s; desk %s" % (dry_s, peak_mb(), out["bank"], json.dumps(out["summary"]), json.dumps(out["desk"])))
    check(folder.puts == [] and sent == [], "the dry run wrote nothing (%d writes) and sent nothing (%d)" % (len(folder.puts), len(sent)))
    check(out["bank"] == "LOADED" and out["desk_status"] == "DRY_RUN_NOTHING_WRITTEN", "the bank was read whole and the desk was built")

    t0 = time.time()
    out = json.loads(L.lambda_handler({"mode": "audit_refresh"}, None)["body"])
    run_s = time.time() - t0
    say("whole run, writes caught in the folder: %.1f s, peak memory %.0f MB; %d writes; live warehouse read %d times (prices, the universe list, nothing else)" % (
        run_s, peak_mb(), len(folder.puts), hybrid.live_reads))
    check(out["desk_status"] == "PUBLISHED" and sent == [], "the whole run published the desk into the folder and sent nothing")
    v2 = json.loads(folder.path("cot/extremes/current.json").read_bytes())
    desk = json.loads(folder.path("data/cot-desk.json").read_bytes())

    # ---- v2 from the warehouse against the live publication, on the live run's own day
    lines.append("## v2 from the warehouse against the live publication")
    live_day = datetime.fromisoformat(live["generated_at"]).date()
    live_rows = {r["contract"]: r for r in live["contracts"]}
    universe, _ = L.load_universe()
    same = differ = 0
    for contract, info in universe.items():
        mine_doc, live_doc, live_row = v2["histories"].get(contract) or {}, (live.get("histories") or {}).get(contract) or {}, live_rows.get(contract)
        if not live_row:
            say("  %s: not in the live publication" % contract)
            continue
        mine_hist = {h["date"]: h for h in mine_doc.get("history") or []}
        live_hist = {h["date"]: h for h in live_doc.get("history") or []}
        common = sorted(set(mine_hist) & set(live_hist))
        hist_same = all(mine_hist[d] == live_hist[d] for d in common)
        only = sorted(set(mine_hist) ^ set(live_hist))
        as_live = dict(mine_doc, history=[mine_hist[d] for d in sorted(mine_hist) if d in live_hist])
        redo = cot_data.summarize(contract, info, as_live, live_day)
        keys = ("status", "report_type", "report_date", "percentile", "extreme", "spec_net", "open_int", "current_ratio", "trend_4w", "trend_baseline_date", "n_prior_observations", "n_weeks_history")
        diffs = {k: (redo.get(k), live_row.get(k)) for k in keys if redo.get(k) != live_row.get(k)}
        if hist_same and not diffs and mine_doc.get("report_type") == live_doc.get("report_type"):
            same += 1
        else:
            differ += 1
            say("  DIFFERS %s: weeks in common %d, same %s, weeks in one only %s, report %s / %s, figures %s" % (
                contract, len(common), hist_same, only[:4], mine_doc.get("report_type"), live_doc.get("report_type"), json.dumps(diffs)[:400]))
    check(differ == 0 and same >= 30, "v2: %d contracts equal the live publication week for week and figure for figure (on the live run's day, %s); %d differ" % (same, live_day, differ))
    say("v2 today: statuses %s; report dates %s (a report is ranked for 10 days; the newest is %s)" % (
        json.dumps({s: sum(1 for r in v2["contracts"] if r["status"] == s) for s in sorted({r["status"] for r in v2["contracts"]})}),
        sorted({r.get("report_date") for r in v2["contracts"] if r.get("report_date")})[-2:], desk["report_date"]))

    # ---- the desk
    lines.append("## The desk")
    rows = desk["markets"]
    say("report %s (%d days old), normally published %s, prices as of %s; %d markets, %d leaders, %d with a price; classes %s" % (
        desk["report_date"], desk["report_age_days"], desk["normally_published"], desk["prices_as_of"], len(rows), sum(1 for m in rows if m["core"]),
        sum(1 for m in rows if m["px"]), " ".join("%s:%d/%d" % (c["key"], c["leaders"], c["n"]) for c in desk["classes"])))
    say("bank as read: %s" % json.dumps(desk["bank"]))
    say("summary: %s" % json.dumps(desk["summary"]))
    core = [m for m in rows if m["core"]]
    check(len(core) == len(K.CORE), "every leader is in this week's report (%d of %d)%s" % (len(core), len(K.CORE), "" if len(core) == len(K.CORE) else " missing: %s" % sorted(set(K.CORE) - {m["code"] for m in core})))
    bad_units = [m["t"] for m in core if K.units_agree(K.CORE[m["code"]]["units"], m["units"]) is not True]
    check(not bad_units, "every leader's contract size is in the CFTC's own words for it%s" % ("" if not bad_units else ": NOT %s" % bad_units))
    unpriced = [m["t"] for m in core if K.CORE[m["code"]]["px"] and not m["px"]]
    check(not unpriced, "every leader that should have a banked price has one%s" % ("" if not unpriced else ": NOT %s" % unpriced))
    say("%-4s %-21s %9s %9s %7s | rank 1y 3y 5y 10y all | hedge funds: net, 3y | price at report, now, since | $ a contract | specs' $ net" % ("", "", "open int", "spec net", "% of OI"))
    for m in core:
        nc = m["g"].get("nc") or {}
        role = K.role_group("fast", m["detail"])
        fast = m["g"].get(role[1]) if role else None
        p = nc.get("p") or {}
        px = m["px"] or {}
        say("%-4s %-21s %9s %9s %7s | %5s %5s %5s %5s %5s | %9s %5s | %11s %11s %6s | %11s | %14s" % (
            m["t"], m["name"][:21], m["oi"], nc.get("net"), nc.get("pct"), p.get("1y"), p.get("3y"), p.get("5y"), p.get("10y"), p.get("all"),
            (fast or {}).get("net"), ((fast or {}).get("p") or {}).get("3y"), px.get("at_report"), px.get("last"), px.get("since_report_pct"),
            (m["usd"] or {}).get("each"), nc.get("usd")))
    stale_px = [(m["t"], m["px"]["last_date"]) for m in core if m["px"] and (date.fromisoformat(desk["prices_as_of"]) - date.fromisoformat(m["px"]["last_date"])).days > 4]
    check(not stale_px, "every banked price is within four days of the newest%s" % ("" if not stale_px else ": NOT %s" % stale_px))
    no_at = [m["t"] for m in core if m["px"] and not m["px"]["at_report"]]
    check(not no_at, "every priced leader has a close on the report date%s" % ("" if not no_at else ": NOT %s" % no_at))
    for m in core:
        nc = m["g"].get("nc")
        if not nc:
            fails.append("no large-speculator reading for %s" % m["t"])
    es = next(m for m in core if m["t"] == "ES")
    say("ES whole row: %s" % json.dumps({k: v for k, v in es.items() if k != "spark"})[:5000])
    say("ES sparks: %s" % json.dumps(es["spark"])[:600])
    pjm = next((m for m in rows if m["code"] == "0643DF"), None)
    say("a market that is not a leader (PJM): %s" % json.dumps({k: v for k, v in (pjm or {}).items() if k != "spark"})[:1800])
    ranked = {w: sum(1 for m in rows if ((m["g"].get("nc") or {}).get("p") or {}).get(w) is not None) for w in ("1y", "3y", "5y", "10y", "all")}
    say("markets with a large-speculator rank, by window: %s of %d" % (json.dumps(ranked), len(rows)))
    say("markets by years of history: %s" % json.dumps({b: sum(1 for m in rows if lo <= m["weeks"] < hi) for b, lo, hi in (("under 1", 0, 52), ("1-3", 52, 156), ("3-10", 156, 520), ("10-20", 520, 1040), ("20+", 1040, 99999))}))
    say("markets whose detailed report is a week behind: %s; rows dropped as a second copy of a week: %s" % (
        [m["code"] for m in rows if m.get("detail_as_of")], {m["code"]: m["repeats"] for m in rows if m.get("repeats")}))
    flips = [(m["t"] or m["code"], g, r["flip"]["to"]) for m in core for g, r in m["g"].items() if r.get("flip") and r["flip"]["now"]]
    say("flipped this week (leaders, any group): %s" % flips)
    big = sorted(((abs((m["g"].get("nc") or {}).get("flow_z") or 0), m["t"], (m["g"].get("nc") or {}).get("flow_z"), (m["g"].get("nc") or {}).get("d1")) for m in core), reverse=True)[:8]
    say("most unusual weekly moves by large speculators (z of the move against three years of weekly moves): %s" % [(t, z, d) for _, t, z, d in big])
    regimes = {}
    for m in core:
        if m["px"]:
            regimes.setdefault(m["px"]["regime_1w"], []).append(m["t"])
    say("price beside open interest in the report week: %s" % json.dumps(regimes))
    bet = desk["dollar"]
    say("the dollar bet: available %s, legs %s, left out %s, %d weeks from %s" % (bet.get("available"), bet.get("legs"), bet.get("left_out"), len(bet.get("dates") or []), (bet.get("dates") or [None])[0]))
    if bet.get("available"):
        for role in ("spec", "fast"):
            now = bet.get(role + "_now")
            say("  %s: %s" % (role, json.dumps(now)[:900]))
        tail = list(zip(bet["dates"][-6:], bet["spec"][-6:], bet["fast"][-6:]))
        say("  last six weeks (billions of dollars; above zero = long the dollar): %s" % tail)
        check(bet["spec_now"] is not None and abs(bet["spec_now"]["usd"]) < 150e9, "the dollar bet is a sane size (%s billion)" % (round(bet["spec_now"]["usd"] / 1e9, 2) if bet.get("spec_now") else None))
    for t in ("ES", "GC", "CL", "6E", "ZN", "BTC", "NG"):
        m = next((x for x in core if x["t"] == t), None)
        if m and m["study"]:
            for role, st in m["study"].items():
                say("what followed %s %s (from %s, %d weeks): high %d weeks / %d episodes -> 13w %s | low %d / %d -> 13w %s | every week 13w %s" % (
                    t, role, st["from"], st["weeks"], st["high"]["weeks"], st["high"]["episodes"], json.dumps(st["high"]["after"]["13"]),
                    st["low"]["weeks"], st["low"]["episodes"], json.dumps(st["low"]["after"]["13"]), json.dumps(st["base"]["13"])))
    studied = sum(1 for m in core if m["study"])
    check(studied >= 40, "what followed is counted for %d leaders" % studied)

    # ---- sizes
    lines.append("## Documents")
    sizes = {k: folder.path(k).stat().st_size for k in folder.puts if folder.has(k)}
    mk = {k: v for k, v in sizes.items() if k.startswith("data/cot-desk/") and not k.endswith("state.json")}
    say("desk document %.2f MB (%.0f KB gzipped); v2 document %.2f MB; %d market documents, %.1f MB in all, largest %.0f KB (%s), median %.0f KB; state %.0f KB" % (
        sizes["data/cot-desk.json"] / 1e6, len(gzip.compress(folder.path("data/cot-desk.json").read_bytes())) / 1e3, sizes["cot/extremes/current.json"] / 1e6,
        len(mk), sum(mk.values()) / 1e6, max(mk.values()) / 1e3, max(mk, key=mk.get), sorted(mk.values())[len(mk) // 2] / 1e3, sizes.get("data/cot-desk/state.json", 0) / 1e3))
    check(len(mk) == len(rows), "one document per market (%d for %d markets)" % (len(mk), len(rows)))
    folder.puts.clear()
    again = json.loads(L.lambda_handler({"mode": "audit_refresh"}, None)["body"])
    check(again["desk"]["market_documents_written"] == 0, "a second run of the same report rewrites no market document (%d written)" % again["desk"]["market_documents_written"])
    doc = json.loads(folder.path("data/cot-desk/13874A.json").read_bytes())
    say("ES's own document: legacy %d weeks from %s, groups %s; detail %s %d weeks from %s, groups %s; price %s, %d weekly closes (%d blank); study roles %s" % (
        len(doc["legacy"]["dates"]), doc["legacy"]["dates"][0], list(doc["legacy"]["g"]), doc["detail"]["report"], len(doc["detail"]["dates"]), doc["detail"]["dates"][0],
        list(doc["detail"]["g"]), doc["px"]["sym"], len(doc["px"]["weekly"]), sum(1 for c in doc["px"]["weekly"] if c is None), list(doc["study"] or {})))
    fixtures["desk"] = desk
    fixtures["v2"] = dict(v2, histories={k: v for k, v in v2["histories"].items() if k in ("ES", "GC")})
    fixtures["markets"] = {mid: json.loads(folder.path("data/cot-desk/%s.json" % mid).read_bytes()) for mid in SHEETS if folder.has("data/cot-desk/%s.json" % mid)}
    lines.append("peak memory of the desk engine's process: %.0f MB" % peak_mb())
    Path(out_path).write_text(json.dumps({"lines": lines, "fails": fails, "fixtures": {k: base64.b64encode(gzip.compress(json.dumps(v, separators=(",", ":")).encode(), 9)).decode() for k, v in fixtures.items()}}))


# ---------------------------------------------------------------------------------------------- stage 1 (parent)
def main():
    from ops_report import report
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text):
            r.log(clean(text))
        r.heading("7020 - dry run: the CFTC bank and the COT desk, the engines' own code on the runner, %s" % now.isoformat(timespec="minutes"))
        work = tempfile.mkdtemp(prefix="cot-dry-")
        folder = Folder(work)

        r.section("1. The bank: every year of the three reports, from the CFTC")
        sys.path.insert(0, str(BANK_SRC))
        import cftc_bank as B
        t0 = time.time()
        out = B.run(folder, LIVE, now, {}, None, log=lambda *_: None, budget=825)
        say("first run (the engine's own time allowance, 825 s): %.0f s, peak memory %.0f MB; %s" % (time.time() - t0, peak_mb(), json.dumps({k: v for k, v in out.items() if k != "held"})))
        runs = 1
        while (out["phase"] != "STEADY" or out["failed"]) and runs < 3:
            runs += 1
            t0 = time.time()
            out = B.run(folder, LIVE, now, {}, None, log=lambda *_: None, budget=825)
            say("run %d (what the next day's run would do): %.0f s; %s" % (runs, time.time() - t0, json.dumps({k: v for k, v in out.items() if k != "held"})))
        say("held: %s" % json.dumps(out["held"]))
        manifest = json.loads(folder.path(B.MANIFEST_KEY).read_bytes())
        gz = sum(e["gz_bytes"] for rep in manifest["reports"].values() for e in rep["years"].values())
        raw = sum(e["bytes"] for rep in manifest["reports"].values() for e in rep["years"].values())
        say("in the warehouse this will be %d files, %.1f MB gzipped (%.0f MB of CSV), %d rows; every year equals the CFTC's own count: %s" % (
            sum(len(rep["years"]) for rep in manifest["reports"].values()), gz / 1e6, raw / 1e6, sum(rep["rows"] for rep in manifest["reports"].values()),
            all(e["rows"] == e["source_count"] for rep in manifest["reports"].values() for e in rep["years"].values())))
        bank_ok = out["phase"] == "STEADY" and not out["failed"] and manifest["reports_agree_on_newest"]
        (r.ok if bank_ok else r.fail)("the bank is whole after %d run%s: phase %s, %d years missing, %d failed, the three reports agree on the newest week (%s): %s" % (
            runs, "" if runs == 1 else "s", out["phase"], out["years_missing"], len(out["failed"]), out["newest_report"], manifest["reports_agree_on_newest"]))
        folder.puts.clear()
        t0 = time.time()
        out2 = B.run(folder, LIVE, now, {}, None, log=lambda *_: None, budget=600)
        say("a run on a quiet day: %.0f s; planned %d, pulled %d, unchanged %d, failed %d; writes %s" % (time.time() - t0, out2["planned"], out2["pulled"], out2["unchanged"], len(out2["failed"]), folder.puts))
        quiet_ok = out2["pulled"] == 0 and folder.puts == [B.MANIFEST_KEY]
        (r.ok if quiet_ok else r.fail)("a quiet day writes the manifest and nothing else")
        bank_ok = bank_ok and quiet_ok

        r.section("2 and 3. The desk engine, in its own process")
        out_path = os.path.join(work, "stage2.json")
        proc = subprocess.run([sys.executable, __file__, "--stage2", work, out_path], capture_output=True, text=True, timeout=1500)
        if proc.returncode != 0 or not os.path.exists(out_path):
            tail = clean((proc.stderr or "")[-3000:])
            r.fail("the desk engine's process ended %d" % proc.returncode)
            for line in tail.splitlines()[-25:]:
                r.log("  " + line)
            raise SystemExit(1)
        res = json.loads(Path(out_path).read_text())
        for line in res["lines"]:
            if line.startswith("## "):
                r.section(line[3:])
            elif line.startswith("OK   "):
                r.ok(line[5:])
            elif line.startswith("FAIL "):
                r.fail(line[5:])
            else:
                r.log(line)
        for name, blob in res["fixtures"].items():
            r.lines.append("<!-- FIXTURE %s %d bytes" % (name, len(blob)))
            for i in range(0, len(blob), 3000):
                r.lines.append(blob[i:i + 3000])
            r.lines.append("FIXTURE-END -->")
        fails = len(res["fails"]) + (0 if bank_ok else 1)
        r.kv(failed_checks=fails)
        if fails:
            r.fail("DRY RUN: %d checks failed - nothing goes live until they pass" % fails)
            raise SystemExit(1)
        r.ok("DRY RUN clean: nothing was written to the warehouse, nothing was invoked, nothing was sent")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--stage2":
        stage2(sys.argv[2], sys.argv[3])
    else:
        main()
