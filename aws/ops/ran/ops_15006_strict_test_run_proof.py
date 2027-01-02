"""ops 15006 - strict test live (Khalid, 2026-12-23 03:36 UTC: "Keep working in improving my system and adding features to it to get
it exactly how would hedge funds and institutional investors want it").

  1. runs justhodl-pick-models, -theme-heat, -combined-score and -regime-board once (async; each now writes a strict record: trading
     costs from the names replaced each month, survivor label, unseen-years t and the luck bar), waits until each document carries it,
     then runs justhodl-tool-verdicts and reads its strict summary.
  2. in a real browser (desktop 1440, phone 390) on proven-tools.html: the Strict test section draws its headline, six tiles and the
     table strongest first, chips sit beside verdicts in the Proven and Cuts risk lists; pick-models.html and theme-heat.html still draw.
     Screenshots in SHOT blocks.
Each engine rewrites only its own documents; nothing else is changed.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_15006_strict_test_run_proof"
BASE = "https://justhodl.ai"
BUCKET = "justhodl-dashboard-live"


def s3json(s3, key):
    import gzip
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def has_strict(fn, doc):
    if fn == "justhodl-pick-models":
        ms = doc.get("models") or []
        return bool(ms) and sum(1 for m in ms if (m.get("record") or {}).get("strict")) >= len(ms) - 2
    if fn == "justhodl-theme-heat":
        return bool((doc.get("record") or {}).get("strict", {}).get("fund_only"))
    if fn == "justhodl-combined-score":
        return bool((doc.get("record") or {}).get("strict", {}).get("verdict"))
    if fn == "justhodl-regime-board":
        t = doc.get("test") or {}
        return bool(t) and all((v or {}).get("strict") for v in t.values() if isinstance(v, dict) and "ic" in v)
    return False


def short(st):
    if not isinstance(st, dict):
        return str(st)[:200]
    if st.get("error"):
        return "error " + st["error"]
    l = st.get("late") or {}
    w = st.get("whole") or {}
    return "%s | %s | 2011+ net %s vs %s t %s cost %s turnover %s | whole t %s | cuts_risk %s" % (
        st.get("verdict"), st.get("survivor"), l.get("net_ann"), l.get("base_ann"), l.get("t"), l.get("cost_ann"), l.get("turnover_m"),
        w.get("t"), st.get("cuts_risk"))


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    ENG = {"justhodl-pick-models": "data/pick-models.json", "justhodl-theme-heat": "data/theme-heat.json",
           "justhodl-combined-score": "data/combined-score.json", "justhodl-regime-board": "data/regime-board.json"}
    r.section("1. code and runs")
    want_sha = {}
    for fn in list(ENG) + ["justhodl-tool-verdicts"]:
        c = lam.get_function_configuration(FunctionName=fn)
        r.kv(**{fn.replace("justhodl-", ""): "code %s %s" % (c["LastModified"], c["CodeSha256"][:10])})
    # the push deploy lane must have written the strict code first (its LastModified after the strict commit, Dec 23 ~04:05 UTC)
    for _ in range(40):
        ok = all(lam.get_function_configuration(FunctionName=fn)["LastModified"] >= "2026-12-23T04:00" for fn in list(ENG) + ["justhodl-tool-verdicts"])
        if ok:
            break
        time.sleep(30)
    check(ok, "all five engines carry code deployed after the strict commit")
    started = {}
    for fn in ENG:
        lam.invoke(FunctionName=fn, InvocationType="Event", Payload=b"{}")
        started[fn] = time.time()
    done = {}
    deadline = time.time() + 1200
    while time.time() < deadline and len(done) < len(ENG):
        time.sleep(20)
        for fn, key in ENG.items():
            if fn in done:
                continue
            try:
                head = s3.head_object(Bucket=BUCKET, Key=key)
                if head["LastModified"].timestamp() < started[fn] - 5:
                    continue
                doc = s3json(s3, key)
            except Exception:  # noqa: BLE001
                continue
            if has_strict(fn, doc):
                done[fn] = (doc, time.time() - started[fn])
    for fn in ENG:
        check(fn in done, "%s published a strict record%s" % (fn, " in %.0f s" % done[fn][1] if fn in done else ""))

    r.section("2. strict records")
    if "justhodl-pick-models" in done:
        for m in done["justhodl-pick-models"][0].get("models") or []:
            r.kv(**{"pm_" + m["id"]: "%s -> %s" % (m.get("verdict"), short((m.get("record") or {}).get("strict")))})
    if "justhodl-theme-heat" in done:
        s = done["justhodl-theme-heat"][0]["record"]["strict"]
        r.kv(theme_published=short(s.get("published")), theme_fund_only=short(s.get("fund_only")))
    if "justhodl-combined-score" in done:
        r.kv(score=short(done["justhodl-combined-score"][0]["record"]["strict"]))
    if "justhodl-regime-board" in done:
        for g, v in (done["justhodl-regime-board"][0].get("test") or {}).items():
            if isinstance(v, dict) and "strict" in v:
                r.kv(**{"rb_" + g: short(v["strict"])})
    out = lam.invoke(FunctionName="justhodl-tool-verdicts", Payload=b"{}")
    r.log("tool-verdicts: %s" % out["Payload"].read().decode()[:600])
    tv = s3json(s3, "data/tool-verdicts.json")
    st = tv.get("strict") or {}
    r.kv(headline=st.get("headline"), counts=json.dumps(st.get("counts")), luck=json.dumps(st.get("luck")))
    rows = [t for t in tv.get("tools") or [] if t.get("strict") and t["strict"]["v"] not in ("no_trades", "not_checked")]
    for t in rows:
        r.kv(**{t["id"]: "%s -> %s | %s" % (t["verdict"], t["strict"]["v"], (t["strict"].get("words") or "")[:220])})
    check(bool(st.get("headline")) and len(rows) >= 12, "tool verdicts carry the strict summary (%d tools re-run)" % len(rows))
    for tid in ("theme", "score", "rb_assets", "pm_bond_mom"):
        t = next((x for x in tv.get("tools") or [] if x["id"] == tid), None)
        check(bool(t) and t.get("strict", {}).get("v") not in (None, "not_checked"), "%s has its strict result: %s" % (tid, (t or {}).get("strict", {}).get("v")))

    r.section("3. live pages")
    want = (ROOT / "jh-proven-tools.js").read_text()[-300:]
    live = False
    for _ in range(80):
        try:
            if want in p8040.get("/jh-proven-tools.js?x=%d" % time.time()) and 'id="pt-strict"' in p8040.get("/proven-tools.html?x=%d" % time.time()):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    check(live, "justhodl.ai serves the new proven-tools page and script")
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            page.goto("%s/proven-tools.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(80):
                if safe_eval(page, "() => document.querySelectorAll('#pt-strict tr[data-st]').length"):
                    break
                page.wait_for_timeout(500)
            page.wait_for_timeout(1200)
            info = safe_eval(page, """() => {
                const b = document.getElementById('pt-strict'), rows = b ? [].map.call(b.querySelectorAll('tr[data-st]'), x => x.getAttribute('data-st')) : [];
                const h = document.getElementById('pt-shead');
                return {head: h ? h.textContent : '', rows: rows.length, order: rows.slice(0, 12), tiles: b ? b.querySelectorAll('.pt-stile').length : 0,
                  tileText: b ? [].map.call(b.querySelectorAll('.pt-stile'), x => x.innerText.replace(/\\s+/g, ' ')).join(' | ') : '',
                  chips: document.querySelectorAll('#pt-proven .pt-st, #pt-risk .pt-st').length, first: b && b.querySelector('tr[data-st] .nm a') ? b.querySelector('tr[data-st] .nm a').textContent : '',
                  nan: b ? /NaN|undefined/.test(b.textContent) : true, wide: document.documentElement.scrollWidth > window.innerWidth + 4,
                  sections: [].map.call(document.querySelectorAll('section[data-jh-sec]'), x => x.id).join(',')};
            }""") or {}
            r.log("%s: %s" % (name, json.dumps(info)[:3000]))
            ordr = ["pass", "after_costs", "still_risk", "weak", "fails", "risk_gone"]
            o = [ordr.index(x) for x in info.get("order") or [] if x in ordr]
            check(info.get("tiles") == 6 and info.get("rows", 0) >= 12 and "by luck alone" in (info.get("head") or "") and o == sorted(o)
                  and info.get("chips", 0) >= 5 and not info.get("nan"), "%s: strict section (%s rows, first %s), chips beside verdicts" % (name, info.get("rows"), info.get("first")))
            check(not info.get("wide"), "%s: page fits the screen width" % name)
            for sec in ("s-strict", "s-proven", "s-risk"):
                page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); }", sec)
                page.wait_for_timeout(400)
                shots["%s-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=62)
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            for path, sel in (("/pick-models.html", "() => document.body.getAttribute('data-pm-ready')"),
                              ("/theme-heat.html", "() => document.body.getAttribute('data-th-ready') || (document.documentElement.getAttribute('data-th-ready'))")):
                page.goto("%s%s?nocache=%d" % (BASE, path, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                v = None
                for _ in range(60):
                    v = safe_eval(page, sel)
                    if v:
                        break
                    page.wait_for_timeout(1000)
                check(bool(v), "%s: %s still draws (%s)" % (name, path, v))
            ctx.close()
        br.close()
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("strict test: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("strict test live: four engines, tool verdicts, proven tools on desktop and phone")
