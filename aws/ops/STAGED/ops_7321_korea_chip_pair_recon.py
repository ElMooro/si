#!/usr/bin/env python3
"""ops 7321 - read only, re-runnable: why boom stage's Korea chip pair (KR-semis) has no sales reading and no stage.

Khalid, 2026-12-07 08:57 CT: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no
stage. I have not looked into why. Do this"

Audit before building. The bucket is read; nothing is written; no function is run; no key is read.

  1. what the Asia leads document holds for Korea today (the monthly exports block, the customs flash block and the
     news-tape flash block the pair reads), and the tape's own kept file
  2. the pair as boom stage published it, and how often it had a reading over the days its record keeps
  3. the Asia trade bank's Korea lane (it waits for a Bank of Korea key)
  4. one honest request each to a few official pages that might serve Korea's exports by item without a key - only
     to learn whether they answer a plain client at all (status, type, size, title; no body is copied)
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7321_korea_chip_pair_recon"
BUCKET = "justhodl-dashboard-live"
CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"
PAGES = (
    ("Korea Customs Service trade statistics portal", "https://tradedata.go.kr/cts/index.do"),
    ("Korea Customs Service statistics portal, English", "https://unipass.customs.go.kr/ets/index_eng.do"),
    ("Trade ministry, English site", "https://english.motir.go.kr/"),
    ("Trade ministry, Korean site", "https://www.motir.go.kr/"),
    ("Government press releases", "https://www.korea.kr/briefing/pressReleaseList.do"),
    ("National indicators, exports and imports", "https://www.index.go.kr/unify/idx-info.do?idxCd=1066"),
    ("UN Comtrade public preview, Korea HS 8542 monthly", "https://comtradeapi.un.org/public/v1/preview/C/M/HS?reporterCode=410&period=202609&partnerCode=0&cmdCode=8542&flowCode=X"),
)


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    text = re.sub(r"\b0\d{1,2}[- ]\d{3,4}[- ]\d{4}\b", "<phone>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def small(value, most=700):
    return clean(json.dumps(value, ensure_ascii=False, default=str))[:most]


def ask(url):
    req = urllib.request.Request(url, headers={"User-Agent": CLIENT, "Accept": "*/*"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read(600_000)
            return resp.status, resp.headers.get("Content-Type", ""), raw
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers.get("Content-Type", "") if exc.headers else "", b""
    except Exception as exc:
        return None, type(exc).__name__, b""


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def attempt(key):
            try:
                return read(key)
            except Exception as exc:
                r.log("    %s: not read (%s)" % (key, type(exc).__name__))
                return None

        r.heading("ops 7321 - the Korea chip pair: what it reads and why it is empty (read only)")
        r.log("now %s UTC, day %d of the month" % (now.strftime("%Y-%m-%d %H:%M"), now.day))

        r.section("1. the Asia leads document, Korea")
        asia = attempt("data/asia-leads.json") or {}
        r.log("version %s, generated %s; top keys %s" % (asia.get("version"), str(asia.get("generated_at"))[:16], sorted(asia)[:40]))
        for name in ("korea_exports", "korea_flash", "korea_flash_tape"):
            block = asia.get(name)
            if not isinstance(block, dict):
                r.log("%s: %s" % (name, small(block, 200)))
                continue
            r.log("%s keys: %s" % (name, sorted(block)))
            shown = {k: v for k, v in block.items() if k not in ("history", "series", "observations", "raw_head", "head", "items")}
            r.log("    %s" % small(shown, 1300))
            for k in ("history", "series", "observations"):
                if isinstance(block.get(k), list):
                    r.log("    %s: %d rows; last 3 %s" % (k, len(block[k]), small(block[k][-3:], 400)))
        tape = attempt("asia/kr-flash-tape.json") or {}
        r.log("the tape's kept file: written %s, %d hits" % (str(tape.get("at"))[:16], len(tape.get("hits") or [])))
        for h in (tape.get("hits") or [])[:10]:
            r.log("    period %s | exports %s%% | chips %s%% | published %s | via %s | %s" % (
                h.get("period"), h.get("yoy_pct"), h.get("semis_yoy_pct"), h.get("published"), h.get("via"), clean(h.get("headline") or "")[:110]))
        cache = attempt("kcs/flash-cache.json")
        if cache is not None:
            r.log("the customs flash cache: %s" % small(cache, 600))

        r.section("2. the pair as boom stage published it")
        boom = attempt("data/boom-stage.json") or {}
        r.log("version %s, generated %s; top keys %s" % (boom.get("version"), str(boom.get("generated_at") or boom.get("as_of"))[:16], sorted(boom)[:40]))
        pair = next((p for p in (boom.get("pairs") or []) if p.get("id") == "KR-semis"), None)
        r.log("KR-semis: %s" % small(pair, 1200))
        hist = boom.get("history") or boom.get("stage_history") or {}
        if isinstance(hist, dict) and hist:
            days = sorted(hist)
            had = [d for d in days if isinstance(hist[d], dict) and (hist[d].get("KR-semis") not in (None, "NA", {}) and (hist[d].get("KR-semis") or {}) != {})]
            r.log("its record in the document: %d days %s .. %s; sample %s" % (len(days), days[0], days[-1], small({d: hist[d].get("KR-semis") if isinstance(hist[d], dict) else None for d in days[-25:]}, 1500)))
            r.log("days with something for KR-semis: %d of %d" % (len(had), len(days)))
        else:
            r.log("no day-by-day record in the document under 'history' (%s)" % type(hist).__name__)
        try:
            keys = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix="data/boom-stage", MaxKeys=50).get("Contents") or []]
            r.log("keys beside it: %s" % keys[:30])
        except Exception as exc:
            r.log("listing: %s" % type(exc).__name__)

        r.section("3. the Asia trade bank's Korea lane")
        man = attempt("data/warm/asia-trade/manifest.json") or {}
        r.log("manifest: %s" % small({k: man.get(k) for k in ("as_of", "version", "hk_resources", "cl_resources", "kr_series", "kr_status", "failures")}, 700))

        r.section("4. official pages, one honest request each (status, type, size, title only)")
        for label, url in PAGES:
            status, kind, raw = ask(url)
            text = raw.decode("utf-8", "replace")
            title = re.search(r"<title[^>]*>(.*?)</title>", text, re.S | re.I)
            words = {w: len(re.findall(w, text)) for w in ("반도체", "수출", "semiconductor", "Semiconductor", "export")}
            head = ""
            if "json" in (kind or "").lower() or text[:1] in "{[":
                try:
                    doc = json.loads(text)
                    rows = doc.get("data") if isinstance(doc, dict) else None
                    head = " | json keys %s, rows %s, first %s" % (sorted(doc)[:8] if isinstance(doc, dict) else type(doc).__name__, len(rows) if isinstance(rows, list) else None, small(rows[0] if isinstance(rows, list) and rows else None, 500))
                except Exception:
                    head = " | not json after all"
            r.log("%s: status %s | %s | %d bytes | title %s | words %s%s" % (
                label, status, clean(kind)[:50], len(raw), clean(title.group(1).strip())[:70] if title else None, {k: v for k, v in words.items() if v}, head))

        r.section("Verdict")
        latest = ((asia.get("korea_flash_tape") or {}).get("latest"))
        r.ok("read only; the pair reads korea_flash_tape.latest = %s" % ("a print" if latest else "nothing"))


if __name__ == "__main__":
    main()
