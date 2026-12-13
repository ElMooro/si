#!/usr/bin/env python3
"""ops 7746 - first run of justhodl-alarm-board 1.0.0, plus two read-only probes for the next parts.

Khalid, 2026-12-13: side bar alarm blocks (Treasury auctions, liquidity, black swan, stress) that flash and say why
against past crises; later the same day: margin debt and 3x bull/inverse fund flows on the side panel, and the 1-month,
4-week, 2-year and 30-year Treasury rates in Watch.
  A. waits for the function to deploy, invokes it once (it writes data/alarm-board.json and -history.json), reads back
  B. FINRA margin statistics: the xlsx on FINRA's page, how many months it holds (read-only)
  C. FRED via the site's resolver: DGS1MO, DTB4WK, DGS2, DGS30, BOGZ1FL663067003Q (read-only)
No key is logged.
"""
from pathlib import Path
import io
import json
import re
import sys
import time
import urllib.parse
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7746_alarm_board_first_run"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-alarm-board"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
FINRA = ["https://www.finra.org/rules-guidance/key-topics/margin-accounts/margin-statistics",
         "https://www.finra.org/investors/investing/investment-products/stocks/margin-statistics"]


def get(url, binary=False, timeout=40):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) JustHodl/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        b = r.read()
    return b if binary else b.decode("utf-8", "ignore")


def xlsx_rows(blob):
    z = zipfile.ZipFile(io.BytesIO(blob))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        sx = z.read("xl/sharedStrings.xml").decode("utf-8", "ignore")
        shared = [re.sub(r"<[^>]+>", "", m) for m in re.findall(r"<si>(.*?)</si>", sx, re.S)]
    sheets = sorted(n for n in z.namelist() if re.match(r"xl/worksheets/sheet\d+\.xml", n))
    out = {}
    for sh in sheets:
        xml = z.read(sh).decode("utf-8", "ignore")
        rows = []
        for rxml in re.findall(r"<row[^>]*>(.*?)</row>", xml, re.S):
            row = {}
            for ref, ctype, cv in re.findall(r'<c[^>]*?r="([A-Z]+)\d+"[^>]*?(?:t="(\w+)")?[^>]*>.*?<v>(.*?)</v>', rxml, re.S):
                if ctype == "s":
                    try:
                        cv = shared[int(cv)]
                    except Exception:  # noqa: BLE001
                        pass
                col = 0
                for ch in ref:
                    col = col * 26 + (ord(ch) - 64)
                row[col - 1] = cv
            if row:
                rows.append([row.get(i, "") for i in range(max(row) + 1)])
        out[sh] = rows
    return out


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7746 - alarm board first run")
        r.section("A. first run")
        deadline = time.time() + 900
        ok = False
        while time.time() < deadline:
            try:
                cfg = lam.get_function_configuration(FunctionName=FN)
                if cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in ("Successful", None):
                    ok = True
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(20)
        if not ok:
            r.fail("function not deployed within 15 minutes")
        else:
            r.kv(memory=cfg.get("MemorySize"), timeout=cfg.get("Timeout"), modified=cfg.get("LastModified"))
            t0 = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            payload = json.loads(resp["Payload"].read() or b"{}")
            r.kv(seconds=round(time.time() - t0, 1), function_error=resp.get("FunctionError"))
            r.ok("result: %s" % json.dumps(payload)[:1500])
            try:
                doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/alarm-board.json")["Body"].read())
                r.ok("headline: %s" % doc.get("headline"))
                r.kv(missing=json.dumps(doc.get("missing")), generated=doc.get("generated_at"))
                for b in doc.get("blocks") or []:
                    r.section("block %s: %s (score %s, %s of %s flagged)" % (b["id"], b["band"], b.get("score"), b.get("flagged"), b.get("parts")))
                    for w in b.get("why") or []:
                        r.ok("why: " + w)
                    for m in b.get("measures") or []:
                        r.ok("%s | %s | rank %s | %s %s on %s | since %s" % (m["id"], m["band"], m.get("rank"), m.get("value"), m.get("unit"), m.get("date"), m.get("since")))
                    for f in b.get("fleet") or []:
                        r.ok("fleet %s | %s | %s" % (f["id"], f["band"], f.get("why")))
                    for c in (b.get("countries") or [])[:14]:
                        r.ok("country %s | %s | rank %s | %s" % (c["country"], c["band"], c.get("rank"), c.get("value")))
                    if b.get("follow_rate"):
                        r.ok("follow rate %s; before crises %s" % (json.dumps(b["follow_rate"]), json.dumps(b.get("before_crises"))))
                h = s3.head_object(Bucket=BUCKET, Key="data/alarm-board-history.json")
                r.kv(history_bytes=h["ContentLength"])
            except Exception as e:  # noqa: BLE001
                r.fail("read back: %s" % e)
        r.section("B. FINRA margin statistics (read-only)")
        for url in FINRA:
            try:
                html = get(url)
            except Exception as e:  # noqa: BLE001
                r.fail("%s: %s" % (url, e))
                continue
            links = sorted(set(re.findall(r'href="([^"]+\.xlsx[^"]*)"', html, re.I)))
            r.kv(page=url, xlsx_links=json.dumps(links)[:600])
            for href in links:
                u = href if href.startswith("http") else "https://www.finra.org" + href
                try:
                    blob = get(u, binary=True)
                    sheets = xlsx_rows(blob)
                    for sh, rows in sheets.items():
                        r.ok("%s %s: %d rows; first rows %s; last rows %s" % (u, sh, len(rows), json.dumps(rows[:4])[:500], json.dumps(rows[-3:])[:500]))
                except Exception as e:  # noqa: BLE001
                    r.fail("%s: %s" % (u, e))
            if links:
                break
        r.section("C. FRED series via the resolver (read-only)")
        for sid in ("DGS1MO", "DTB4WK", "DGS2", "DGS30", "DGS10", "BOGZ1FL663067003Q"):
            try:
                url = RESOLVER + "/series?id=" + urllib.parse.quote("fred:" + sid)
                doc = json.loads(get(url, timeout=60))
                obs = [o for o in (doc.get("obs") or []) if o and o[1] is not None]
                r.ok("%s: %d obs, %s to %s, last %s" % (sid, len(obs), obs[0][0] if obs else None, obs[-1][0] if obs else None, obs[-1][1] if obs else None))
            except Exception as e:  # noqa: BLE001
                r.fail("%s: %s" % (sid, e))


if __name__ == "__main__":
    main()
