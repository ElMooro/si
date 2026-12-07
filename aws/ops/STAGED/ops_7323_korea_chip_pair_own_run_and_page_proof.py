#!/usr/bin/env python3
"""ops 7323 - read only, re-runnable: the Korea chip pair after boom stage's own run with 1.10.0, and its row on the page.

Khalid, 2026-12-07 08:57 CT: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no
stage. I have not looked into why. Do this"

Boom stage 1.10.0 gives the KR-semis pair a value leg when the news tape holds no first-20-days figure: Korea's
whole-month goods exports on the year, from the Asia leads document. The engine runs once a day (14:07 UTC) and keeps
one record a day, so it is never run by hand: this op waits for its own run.

  1. the published document: version, the pair's value leg, its label and month, its stage, the context beside it;
     the other nineteen pairs still there
  2. boom-stage.html in a real browser: the pair's row reads the document's label and stage; no script error
     (screenshots 1-boom-stage-kr-semis, 2-boom-stage-kr-semis-phone)

Nothing is written; no function is run; no key is read.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7323_korea_chip_pair_own_run_and_page_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
ROW = "() => { const tr = [...document.querySelectorAll('#boom-pairs tr')].find(t => t.children[0] && t.children[0].innerText.trim() === 'KR-semis'); return tr ? [...tr.children].map(c => c.innerText.trim().slice(0, 220)) : null; }"
CENTRE = "() => { const tr = [...document.querySelectorAll('#boom-pairs tr')].find(t => t.children[0] && t.children[0].innerText.trim() === 'KR-semis'); if (tr) tr.scrollIntoView({ block: 'center' }); return document.documentElement.scrollWidth - document.documentElement.clientWidth; }"
TAPE = "asia-leads KR 1-20 flash (news-tape)"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def small(value, most=700):
    return clean(json.dumps(value, ensure_ascii=False, default=str))[:most]


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, waiting, shots = [], [], {}
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1400])
            if not ok:
                fails.append(text)
            return ok

        def wait(text):
            waiting.append(text)
            r.warn("waiting: " + clean(text)[:500])

        def doc(key):
            obj = s3.get_object(Bucket=BUCKET, Key=key)
            raw = obj["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), obj["LastModified"]

        r.heading("ops 7323 - the Korea chip pair: boom stage's own run and the page (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        r.section("1. the published document")
        boom, when = doc("data/boom-stage.json")
        asia, asia_when = doc("data/asia-leads.json")
        pairs = {p.get("id"): p for p in boom.get("pairs") or [] if isinstance(p, dict)}
        pair = pairs.get("KR-semis") or {}
        value, new = pair.get("value") or {}, boom.get("version") in ("1.10.0", "1.11.0")
        try:
            bank, bank_when = doc("data/korea-trade.json")
        except Exception as exc:  # noqa: BLE001 - the bank may not have had its first run
            bank, bank_when = {}, None
            r.log("the Korea trade reading: not there (%s)" % type(exc).__name__)
        bank_chips = (bank.get("chips") or {}) if bank.get("ok") else {}
        if bank_when:
            r.log("the Korea trade reading (written %s UTC): month %s, %s month(s) behind, stale %s; chips %s on the year" % (
                bank_when.strftime("%m-%d %H:%M"), bank.get("month"), bank.get("months_behind"), bank.get("stale"), bank_chips.get("yoy_pct")))
        tape = ((asia.get("korea_flash_tape") or {}).get("latest") or {}).get("yoy_pct")
        month = asia.get("korea_exports") or {}
        r.log("Asia leads (written %s UTC): the tape's first-20-days figure %s; whole-month exports %s on the year for %s" % (
            asia_when.strftime("%m-%d %H:%M"), tape, month.get("yoy_pct") and round(month["yoy_pct"], 2), str(month.get("last_period"))[:7]))
        if not new:
            wait("boom stage has not run since its deploy (version %s, written %s UTC); its run is 14:07 UTC" % (boom.get("version"), when.strftime("%m-%d %H:%M")))
            r.log("the pair as it stands: stage %s; value %s" % (pair.get("stage"), small(value)))
        else:
            r.log("written %s UTC, version %s: KR-semis stage %s (%s); value %s" % (when.strftime("%m-%d %H:%M"), boom.get("version"), pair.get("stage"), pair.get("why"), small(value)))
            official = (pair.get("context") or {}).get("korea_chips") or {}
            beside = (pair.get("context") or {}).get("korea_exports") or {}
            check(isinstance(beside, dict) and (beside.get("month") or beside.get("why")), "the whole-month figure is beside the pair: %s" % small(beside, 600))
            if str(value.get("src")).startswith("Korea's semiconductor exports"):
                check(official.get("month") == bank.get("month") and str(bank.get("month")) in str(value.get("src")) and value.get("yoy_pct") == round(bank_chips.get("yoy_pct"), 1),
                      "the leg is the trade ministry's semiconductor exports, with its month in the label: %s%% | %s" % (value.get("yoy_pct"), value.get("src")))
                check(pair.get("stage") not in (None, "NA"), "the pair has a stage: %s (%s); gateway ports %s%% against their baseline" % (
                    pair.get("stage"), pair.get("why"), (pair.get("volume") or {}).get("vs_baseline_pct")))
                r.log("    beside it: %s" % small(official, 700))
            elif boom.get("version") == "1.11.0" and bank_chips and not bank.get("stale") and bank_when and bank_when < when:
                check(False, "the Korea trade reading was there before the run and the pair did not take it: %s" % small(official, 300))
            elif isinstance(tape, (int, float)) and not isinstance(tape, bool):
                check(value.get("src") == TAPE and value.get("yoy_pct") == tape, "the tape holds a first-20-days figure, so it has the leg: %s%%" % value.get("yoy_pct"))
            elif isinstance(value.get("yoy_pct"), (int, float)):
                check(str(beside.get("month")) in str(value.get("src")) and "whole month, all goods" in str(value.get("src")) and value.get("yoy_pct") == round(beside.get("exports_yoy_pct"), 1),
                      "the leg is Korea's whole-month exports, with its month in the label: %s%% | %s" % (value.get("yoy_pct"), value.get("src")))
                check(pair.get("stage") not in (None, "NA"), "the pair has a stage: %s (%s); gateway ports %s%% against their baseline" % (
                    pair.get("stage"), pair.get("why"), (pair.get("volume") or {}).get("vs_baseline_pct")))
            else:
                check(bool(beside.get("why")), "the pair has no figure and says why: %s" % beside.get("why"))
            check(len(pairs) == 20, "the population is as it was: %d pairs" % len(pairs))
            for other in ("TW-semis", "CN-broad"):
                o = pairs.get(other) or {}
                r.log("%s as it was: stage %s on %s%% (%s)" % (other, o.get("stage"), (o.get("value") or {}).get("yoy_pct"), str((o.get("value") or {}).get("src"))[:70]))
            check(all(boom.get(k) is False for k in ("calls_eligible", "execution_eligible", "sizing_eligible", "forecast_qualified")), "every flag of the document is False")

        r.section("2. boom-stage.html in a browser")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page, js):
                for _ in range(6):
                    try:
                        return page.evaluate(js)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return None

            for tag, (w, h, mobile) in (("desk", (1440, 900, False)), ("phone", (390, 844, True))):
                ctx = browser.new_context(viewport={"width": w, "height": h}, user_agent=UA, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/boom-stage.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                row = None
                for _ in range(40):
                    page.wait_for_timeout(1000)
                    row = look(page, ROW)
                    if row:
                        break
                joined = " ".join(row or [])
                if new and isinstance(value.get("yoy_pct"), (int, float)):
                    check(bool(row) and str(value.get("src"))[:40] in joined and str(pair.get("stage")).replace("_", "")[:8] in joined.replace("_", "").replace("\n", "").replace(" ", ""),
                          "%s: the KR-semis row reads the document's label and stage: %s" % (tag, (row or [])[:7]))
                else:
                    r.log("%s: the KR-semis row: %s" % (tag, (row or [])[:7]))
                look(page, CENTRE)
                page.wait_for_timeout(400)
                shots["1-boom-stage-kr-semis" if tag == "desk" else "2-boom-stage-kr-semis-phone"] = page.screenshot(type="jpeg", quality=72)
                check(not errs, "%s: no script error on boom-stage.html%s" % (tag, (": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()
            browser.close()

        r.section("Screenshots")
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
            r.log("screenshot %s: %s bytes" % (k, format(len(img), ",")))

        r.section("Verdict")
        if fails:
            r.fail("%d checks failed" % len(fails))
        elif waiting:
            r.ok("nothing failed; boom stage has not had its own run with the new code yet")
        else:
            r.ok("the Korea chip pair reads on boom stage's own run and on the page")
        r.kv(status="RED" if fails else "WAITING" if waiting else "GREEN", failures=len(fails), waiting=len(waiting))
        if fails:
            sys.exit(1)


if __name__ == "__main__":
    main()
