"""ops 10500 - first run and live proof of justhodl-beta-leaders 1.0.0 and the chart pane "Beta vs leaders" (Khalid,
2026-12-18: "Build me another indicator that measure betas running while leaders going sideways. Test it against
history for accuracy.").

  1. waits for the deploy; sets the engine's async retries to 0 (a failed run waits for the next day); adds the new
     daily schedule to the bucket copy of config/schedule-manifest.json (backup to the private bucket first; nothing
     else in it changes).
  2. runs the engine (asynchronous invoke, polled in S3) and reads back data/beta-leaders.json and
     data/beta-leaders/series.json: coverage, today's reading, the tested record before and after 2010, recent signals.
  3. chart.html in a real browser (desktop 1440 and phone 390): Indicators menu lists "Beta vs leaders" inside CORE SIX,
     a real press turns the pane on, it draws with a readout and the tested record on hover; S&P 500 first, then NVDA
     daily and SPY hourly (prior session's reading). Screenshots in the report (SHOT blocks). The proof browser's own
     saved layout is the only thing on the site that changes.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_10500_beta_leaders_first_run"
BASE = "https://justhodl.ai"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-beta-leaders", "justhodl-beta-leaders-daily"
DOC, SER = "data/beta-leaders.json", "data/beta-leaders/series.json"
PUSHED = datetime(2026, 12, 18, 5, 0, 0, tzinfo=timezone.utc)
T0 = time.time()

PANE = """() => { const p = document.querySelector(".osc[data-oid='xbeta']"); if (!p) return null;
  const h = p.querySelector('.osc-host'), v = p.querySelector('.osc-v');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0,
          vh: v ? Math.round(v.getBoundingClientRect().height) : 0, canvas: p.querySelectorAll('canvas').length,
          state: window.JHBetaLead ? window.JHBetaLead.state() : null}; }"""
MENU = """() => { const m = document.getElementById('menu'); if (!m) return null;
  const kids = [].slice.call(m.children); const lab = kids.findIndex(x => (x.textContent || '').trim() === 'CORE SIX');
  const row = m.querySelector("[data-tog='xbeta']"), all = m.querySelector('[data-six-all]');
  const ri = row ? kids.indexOf(row.closest('#menu > *') || row) : -1, ai = all ? kids.indexOf(all) : -1;
  return {lab: [].map.call(m.querySelectorAll('.lab'), x => x.textContent), row: row ? row.textContent.trim() : null,
          inSix: lab >= 0 && ri > lab && (ai < 0 || ri < ai)}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.JHBetaLead && window.jhToggleIndicator)") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    import boto3
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    r.section("1. deploy and schedule")
    ready = False
    while time.time() - T0 < 40 * 60:
        try:
            cfg = lam.get_function(FunctionName=FN)["Configuration"]
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                r.log("deployed %s, %s MB, %s s" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
                ready = True
                break
        except lam.exceptions.ResourceNotFoundException:
            pass
        time.sleep(30)
    if not check(ready, "the engine is deployed"):
        sys.exit(1)
    try:
        lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
        r.ok("async retries 0")
    except Exception as e:  # noqa: BLE001
        r.warn("retries not set: %s" % str(e)[:120])
    try:
        sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
        check(sch.get("State") == "ENABLED", "schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
    except Exception as e:  # noqa: BLE001
        r.warn("schedule not read: %s" % str(e)[:100])
    try:
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        if SCHED in {x.get("name") for x in m.get("schedules") or []}:
            r.ok("bucket schedule manifest already lists %s" % SCHED)
        else:
            s3.put_object(Bucket=PRIV, Key="backups/beta-leaders-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/beta-leaders-%s/ in the private bucket)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

    r.section("2. first run")
    logs = boto3.client("logs", region_name="us-east-1")
    doc = ser = None
    for attempt in (1, 2):
        t1 = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        while time.time() - t1 < 12 * 60:
            try:
                if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                    time.sleep(5)
                    doc = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                    ser = json.loads(s3.get_object(Bucket=BUCKET, Key=SER)["Body"].read())
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
            for e in ev[-30:]:
                msg = e["message"].strip()
                if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                    r.log("run %d log: %s" % (attempt, msg[:600]))
        except Exception as e:  # noqa: BLE001
            r.log("logs not read: %s" % str(e)[:80])
        if doc:
            break
    if not check(bool(doc and ser), "the engine wrote %s and %s" % (DOC, SER)):
        sys.exit(1)
    cov = doc.get("coverage") or {}
    r.log("as of %s, %s s; %s of %s symbols; from bank %s; notes %s" % (doc.get("as_of"), doc.get("elapsed_seconds"), cov.get("symbols"), cov.get("of"),
                                                                      cov.get("from_bank"), json.dumps(cov.get("notes"))[:1200]))
    r.log("reading: %s" % json.dumps(doc.get("reading")))
    r.log("verdict: %s" % doc.get("verdict"))
    for k in ("train", "test", "all"):
        r.log("record %s: %s" % (k, json.dumps(ser.get("record", {}).get(k))))
    r.log("last 12 signals: %s" % [e["d"] for e in doc.get("events", [])][-12:])
    r.log("high beta now: %s" % json.dumps(doc.get("high_beta_now", [])[:12]))
    r.log("series rows %d from %s to %s, %d KB" % (len(ser["d"]), ser["d"][0], ser["d"][-1], len(json.dumps(ser)) // 1000))
    check((cov.get("symbols") or 0) >= 58, "at least 58 of 64 symbols fetched (%s)" % cov.get("symbols"))
    check(ser["d"][0] <= "1996-01-02" and ser["d"][-1] >= "2026-12-10", "series runs from before 1996 to this week")
    rec = ser.get("record") or {}
    check((rec.get("train") or {}).get("n", 0) >= 20 and (rec.get("test") or {}).get("n", 0) >= 6, "signals in both periods (%s / %s)" % (
        (rec.get("train") or {}).get("n"), (rec.get("test") or {}).get("n")))
    check(doc.get("reading", {}).get("signal") in ("OFF", "ON", "SIGNAL"), "reading has a state")

    r.section("3. chart.html in a real browser")
    live = False
    for _ in range(60):
        try:
            if 'VERSION="1.0.0"' in p8040.get("/jh-chart-betalead.js") and 'else if(o.k==="blead"){' in p8040.get("/jh-chart-engine.js") \
                    and "jh-chart-betalead.js" in p8040.get("/chart.html"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-chart-betalead.js and the engine with the xbeta pane"):
        sys.exit(1)
    readings = {}
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            r.section(name)
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            views = [("^GSPC", "")] if phone else [("^GSPC", ""), ("NVDA", ""), ("SPY", "&tf=1h")]
            for k, (sym, tf) in enumerate(views):
                ok = False
                for _ in range(3):
                    ok = wait(page, "%s/chart.html?s=%s%s&nocache=%d" % (BASE, sym.replace("^", "%5E"), tf, time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(15000)
                if not ok:
                    fails.append("%s %s%s: chart did not load bars" % (name, sym, tf))
                    continue
                if k == 0:
                    safe_eval(page, "() => window.jhToggleIndicator('xbeta', false)")
                    page.wait_for_timeout(800)
                    how = "script"
                    try:
                        if not phone:
                            page.mouse.move(720, 60)
                            page.wait_for_timeout(300)
                            page.mouse.move(720, 2)
                            page.wait_for_timeout(900)
                        (page.tap if phone else page.click)("#btn-ind", timeout=8000)
                        page.wait_for_timeout(900)
                        menu = safe_eval(page, MENU) or {}
                        r.log("%s menu: %s" % (name, json.dumps(menu)))
                        check(bool(menu.get("row")) and menu.get("inSix"), "%s: Beta vs leaders sits in the CORE SIX block (%s)" % (name, menu.get("row")))
                        page.evaluate("() => document.querySelector(\"#menu [data-tog='xbeta']\").scrollIntoView({block:'center'})")
                        shots["%s-menu" % name] = page.screenshot(type="jpeg", quality=60)
                        (page.tap if phone else page.click)("#menu [data-tog='xbeta']", timeout=8000)
                        how = "pressed"
                    except Exception as e:  # noqa: BLE001
                        r.log("%s real press failed (%s); turning on by script" % (name, str(e).replace("\n", " | ")[:500]))
                        fails.append("%s: real press on the menu row failed" % name)
                    r.kv(**{"%s_turn_on" % name: how})
                    page.wait_for_timeout(1500)
                    safe_eval(page, "() => { const m = document.getElementById('menu'); if (m && m.classList.contains('on')) { const b = document.getElementById('btn-ind'); if (b) b.click(); } return 1; }")
                if not safe_eval(page, "() => window.jhIndicatorOn('xbeta')"):
                    safe_eval(page, "() => window.jhToggleIndicator('xbeta', true)")
                    if k == 0:
                        fails.append("%s: the press left the pane off" % name)
                p = None
                for _ in range(40):
                    p = safe_eval(page, PANE)
                    if p and p.get("read") and "loading" not in p["read"]:
                        break
                    page.wait_for_timeout(1000)
                r.log("%s %s%s pane: %s" % (name, sym, tf, json.dumps(p)[:1500]))
                readings.setdefault(sym + tf, p)
                bad = (not p) or (not (p.get("read") or "").startswith("Beta run")) or any(w in p.get("read", "") for w in ("could not", "NaN", "undefined"))
                if p and phone and p.get("vh", 0) > 30:
                    bad = True
                if p and not phone and "Rule set on 1996-2010" not in p.get("tip", ""):
                    bad = True
                if bad or not p or p.get("canvas", 0) < 1 or p.get("h", 0) < 30:
                    fails.append("%s %s%s: %s" % (name, sym, tf, json.dumps(p)[:300]))
                else:
                    r.ok("%s %s%s: %s" % (name, sym, tf, p["read"]))
                if k == 0 or tf:
                    page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='xbeta']\"); if (p) p.scrollIntoView({block:'end'}); }")
                    page.wait_for_timeout(600)
                    shots["%s-%s%s" % (name, sym.replace("^", "").lower(), tf.replace("&tf=", "-"))] = page.screenshot(type="jpeg", quality=60)
            r.kv(page_errors=errs[:6])
            if [e for e in errs if "BetaLead" in e or "beta" in e.lower()]:
                fails.append("%s: page errors from the pane %s" % (name, errs[:3]))
            safe_eval(page, "() => window.jhToggleIndicator('xbeta', false)")
            ctx.close()
        br.close()

    r.section("records on hover (S&P 500)")
    r.log(((readings.get("^GSPC") or {}).get("tip") or "").replace("\n", " | ")[:1500])
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("beta vs leaders: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("beta vs leaders live: engine ran, pane draws on chart.html desktop and phone with its tested record")
