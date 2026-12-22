"""ops 15003 - recheck (ops 15001 wrote the bare source folders, which miss the shared modules the deploy lane packs, so the
run could not read its keys; the deploy lane has since written the full package). No code is written here.

hedge fund tools batch 4 (Khalid, 2026-12-22 00:41 UTC: "Do deep research and add any tools taht hedge funds and
institutional investors use that arent in my system yet").

  1. writes the repo's justhodl-pick-models 1.2.0 and justhodl-tool-verdicts sources straight to their Lambdas (only the source
     folders, same handler; the push deploy lane writes the same code later), then runs pick-models (async, polls _state.json)
     and tool-verdicts.
  2. reads data/pick-models.json: the nine new stock models with records, the default-risk warning and today's flags, the list of
     tools tested and left out; data/tool-verdicts.json: the new lines and their verdicts.
  3. in a real browser (desktop 1440, phone 390): pick-models.html draws the default-risk warning (S&P 500 first), the new
     scorecard rows and columns, the tested-and-left-out list; proven-tools.html lists the new tools. Screenshots in SHOT blocks.
Changes only the two functions' code and the documents they write.
"""
from pathlib import Path
import base64
import importlib.util
import io
import json
import sys
import time
import zipfile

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

NAME = "ops_15003_hf_tools4_run_proof"
BASE = "https://justhodl.ai"
BUCKET = "justhodl-dashboard-live"
NEW = ["dd", "lowvol", "lowcorr", "lowdbeta", "lowivol", "season", "annprem", "gpa", "strev"]


def _unused_zip_source(fn):
    src = ROOT / "aws" / "lambdas" / fn / "source"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for p in sorted(src.rglob("*")):
            if p.is_file() and "__pycache__" not in p.parts:
                z.write(p, p.relative_to(src).as_posix())
    return buf.getvalue()


def s3json(s3, key):
    import gzip
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    r.section("1. code and runs")
    for fn in ("justhodl-pick-models", "justhodl-tool-verdicts"):
        c = lam.get_function_configuration(FunctionName=fn)
        r.kv(**{fn.replace("justhodl-", ""): "code %s %s" % (c["LastModified"], c["CodeSha256"][:10])})
    t0 = time.time()
    try:
        cur = s3json(s3, "data/pick-models/_state.json")
    except Exception:  # noqa: BLE001
        cur = {}
    if cur.get("version") != "1.2.0":
        lam.invoke(FunctionName="justhodl-pick-models", InvocationType="Event", Payload=b"{}")
    else:
        t0 = 0
    st = {}
    for _ in range(60):
        time.sleep(15)
        try:
            st = s3json(s3, "data/pick-models/_state.json")
        except Exception:  # noqa: BLE001
            st = {}
        if st.get("version") == "1.2.0" and (not t0 or st.get("at", "") >= time.strftime("%Y-%m-%dT%H:%M", time.gmtime(t0 - 60))):
            break
    check(st.get("version") == "1.2.0", "pick-models 1.2.0 published: %s" % json.dumps(st)[:600])
    out = lam.invoke(FunctionName="justhodl-tool-verdicts", Payload=b"{}")
    r.log("tool-verdicts: %s" % out["Payload"].read().decode()[:600])

    r.section("2. documents")
    doc = s3json(s3, "data/pick-models.json")
    ms = {m["id"]: m for m in doc.get("models") or []}
    for mid in NEW:
        m = ms.get(mid) or {}
        e, l = (m.get("record") or {}).get("early") or {}, (m.get("record") or {}).get("late") or {}
        r.kv(**{mid: "%s | 1996-2010 %.1f%% vs %.1f%% t %s | 2011+ %.1f%% vs %.1f%% t %s worst %.1f%% vs %.1f%%" % (
            m.get("verdict"), (e.get("cagr") or 0) * 100, (e.get("cagr_all") or 0) * 100, e.get("t"), (l.get("cagr") or 0) * 100,
            (l.get("cagr_all") or 0) * 100, l.get("t"), (l.get("mdd") or 0) * 100, (l.get("mdd_all") or 0) * 100)})
    check(all(mid in ms for mid in NEW), "all nine new models published")
    dr = doc.get("default_risk") or {}
    r.kv(default_risk=json.dumps({k: dr.get(k) for k in ("record", "flagged_today")})[:900], flagged_first=json.dumps((dr.get("flagged") or [])[:12]))
    check((dr.get("record") or {}).get("verdict") == "risk" and (dr.get("flagged_today") or 0) >= 50, "default-risk warning: verdict %s, %s flagged" % ((dr.get("record") or {}).get("verdict"), dr.get("flagged_today")))
    check(len(doc.get("tested_left_out") or []) >= 5, "tested-and-left-out list published")
    tv = s3json(s3, "data/tool-verdicts.json")
    rows = {t["id"]: t for t in tv.get("tools") or []}
    mine = ["ddwarn"] + ["pm_" + m for m in NEW]
    r.kv(verdicts=json.dumps({k: (rows.get(k) or {}).get("verdict") for k in mine}), headline=tv.get("headline"))
    check(all(k in rows for k in mine), "tool verdicts list every new tool")

    r.section("3. live pages")
    want = (ROOT / "jh-pick-models.js").read_text()[-300:]
    live = False
    for _ in range(80):
        try:
            if want in p8040.get("/jh-pick-models.js?x=%d" % time.time()) and 'id="pm-risk"' in p8040.get("/pick-models.html?x=%d" % time.time()):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    check(live, "justhodl.ai serves the new pick-models page and script")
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
            page.goto("%s/pick-models.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(80):
                if safe_eval(page, "() => document.body.getAttribute('data-pm-ready')"):
                    break
                page.wait_for_timeout(500)
            page.wait_for_timeout(1500)
            info = safe_eval(page, """() => {
                const r = document.getElementById('pm-risk'), rows = r ? [].slice.call(r.querySelectorAll('tr[data-sym]')) : [];
                const ids = [].map.call(document.querySelectorAll('#pm-score tr[data-id]'), x => x.getAttribute('data-id'));
                const head = [].map.call(document.querySelectorAll('#pm-stocks th'), x => x.textContent);
                return {ready: document.body.getAttribute('data-pm-ready'), tiles: r ? r.querySelectorAll('.pm-tile').length : 0, tileText: r ? [].map.call(r.querySelectorAll('.pm-tile'), x => x.textContent).join(' | ') : '',
                  first: rows.length ? rows[0].getAttribute('data-sym') : null, rows: rows.length, ids: ids, head: head, chips: [].filter.call(document.querySelectorAll('#pm-stocks .pm-chip'), x => /Default risk/.test(x.textContent)).length,
                  left: document.querySelectorAll('#pm-leftout li').length, nan: /NaN|undefined/.test(document.getElementById('pm-risk').textContent + document.getElementById('pm-score').textContent),
                  wide: document.documentElement.scrollWidth > window.innerWidth + 4};
            }""") or {}
            r.log("%s: %s" % (name, json.dumps(info)[:3000]))
            check(info.get("ready") == "1" and info.get("tiles") == 4 and info.get("first") == "SPY" and info.get("rows", 0) >= 50 and all(m in (info.get("ids") or []) for m in NEW)
                  and "Default safety" in (info.get("head") or []) and "Earnings month" in (info.get("head") or []) and info.get("left", 0) >= 5 and not info.get("nan"),
                  "%s: default-risk warning (S&P 500 first, %s rows), nine new models in the scorecard, new columns, left-out list" % (name, info.get("rows")))
            check(not info.get("wide"), "%s: page fits the screen width" % name)
            for sec in ("s-risk", "s-score", "s-stocks", "s-method"):
                page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); }", sec)
                page.wait_for_timeout(400)
                shots["%s-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=62)
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            page.goto("%s/proven-tools.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            txt = ""
            for _ in range(60):
                txt = safe_eval(page, "() => document.body.innerText") or ""
                if "Default-risk warning" in txt:
                    break
                page.wait_for_timeout(1000)
            check("Default-risk warning" in txt and "Earnings-month premium" in txt and "Low volatility" in txt, "%s: proven-tools.html lists the new tools" % name)
            page.evaluate("() => { const x = [].find.call(document.querySelectorAll('*'), e => e.children.length === 0 && /Default-risk warning/.test(e.textContent)); if (x) x.scrollIntoView({block:'center'}); }")
            page.wait_for_timeout(400)
            shots["%s-proven-tools" % name] = page.screenshot(type="jpeg", quality=62)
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
        r.fail("hf tools batch 4: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("hf tools batch 4 live: engine, verdicts, pick-models page and proven tools, desktop and phone")
