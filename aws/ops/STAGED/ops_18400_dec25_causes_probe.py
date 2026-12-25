"""ops 18400 (read only) - failing-engines task, Dec 25: the details behind ops 9999.
1. trade-nowcast: CPB's newest World Trade Monitor page and every workbook link on it (the engine wants one exact name).
2. Full error lines (longer) for trade-nowcast, port-cargo, fifx-vol-migration, boom-stage, ka-metrics since Dec 24.
3. Whether the BIS answers now (one small request) and each engine's schedule.
Nothing is invoked or changed. Query strings are cut."""
from pathlib import Path
import re
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
CUT = re.compile(r"(https?://[^\s?'\"]+)\?[^\s'\"]*")
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research)"}


def get(url, limit=4_000_000):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=40) as r:
        return r.status, r.read(limit)


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    start = int(time.time() * 1000) - 40 * 3600 * 1000
    with report("ops_18400_dec25_causes_probe") as r:
        r.heading("ops 18400 - causes behind the Dec 24-25 failures")
        r.section("CPB World Trade Monitor")
        try:
            st, raw = get("https://www.cpb.nl/sitemap.xml")
            root = ET.fromstring(raw)
            ns = "{http://www.sitemaps.org/schemas/sitemap/0.9}"
            urls = [(n.findtext(ns + "loc"), n.findtext(ns + "lastmod")) for n in root.findall(ns + "url")]
            wtm = [u for u in urls if u[0] and ("wereldhandelsmonitor" in u[0] or "world-trade-monitor" in u[0])]
            r.kv(sitemap_status=st, entries=len(urls), wtm_entries=len(wtm))
            for u in sorted(wtm, key=lambda x: x[1] or "")[-6:]:
                r.log("sitemap %s %s" % u)
            months = ["januari", "februari", "maart", "april", "mei", "juni", "juli", "augustus", "september", "oktober", "november", "december"]
            best = None
            for u, lm in wtm:
                m = re.search(r"/wereldhandelsmonitor/cpb-wereldhandelsmonitor-(%s)-(\d{4})$" % "|".join(months), u)
                if m:
                    key = (int(m.group(2)), months.index(m.group(1)))
                    if best is None or key > best[0]:
                        best = (key, u)
            if best:
                st, page = get(best[1])
                html = page.decode("utf-8", "replace")
                links = sorted(set(re.findall(r'href="([^"]+)"', html)))
                book = [l for l in links if ".xlsx" in l.lower() or "cpbmedia" in l.lower() or "xls" in l.lower()]
                r.kv(page=best[1], status=st, links=len(links), workbook_links=len(book))
                for l in book[:20]:
                    r.log("workbook link: %s" % CUT.sub(r"\1?...", l))
                for k in ("contenttype", "publicationdatetime", "og:url"):
                    m = re.search(r'<meta[^>]+(?:name|property)="%s"[^>]+content="([^"]*)"' % re.escape(k), html)
                    r.log("meta %s = %s" % (k, m.group(1) if m else None))
        except Exception as e:
            r.warn("CPB read failed: %s %s" % (type(e).__name__, str(e)[:160]))
        r.section("BIS now")
        try:
            st, raw = get("https://stats.bis.org/api/v2/data/dataflow/BIS/WS_XRU/1.0/M.US.USD.A?lastNObservations=1&format=csvfile", 200000)
            r.kv(bis_status=st, bytes=len(raw))
        except Exception as e:
            r.kv(bis_error=type(e).__name__ + " " + str(e)[:120])
        r.section("Schedules")
        for name in ("justhodl-trade-nowcast", "justhodl-port-cargo", "justhodl-bis-xru", "justhodl-boom-stage", "justhodl-fifx-vol-migration", "justhodl-ka-metrics"):
            found = []
            tok = None
            while True:
                kw = {"MaxResults": 100, "NamePrefix": name.replace("justhodl-", "")[:20]}
                out = sch.list_schedules(**kw) if not tok else sch.list_schedules(NextToken=tok, **kw)
                found += [s["Name"] for s in out.get("Schedules") or []]
                tok = out.get("NextToken")
                if not tok:
                    break
            for prefix in ("justhodl-" + name.replace("justhodl-", ""),):
                out = sch.list_schedules(MaxResults=100, NamePrefix=prefix)
                found += [s["Name"] for s in out.get("Schedules") or []]
            for s in sorted(set(found))[:4]:
                try:
                    d = sch.get_schedule(Name=s)
                    r.kv(engine=name, schedule=s, expr=d.get("ScheduleExpression"), state=d.get("State"), retries=(d.get("Target") or {}).get("RetryPolicy"))
                except Exception as e:
                    r.log("%s: %s" % (s, type(e).__name__))
        for fn in ("justhodl-trade-nowcast", "justhodl-port-cargo", "justhodl-fifx-vol-migration", "justhodl-boom-stage", "justhodl-ka-metrics"):
            r.section(fn + " errors")
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=start, limit=400,
                                            filterPattern='?ERROR ?Error ?"Task timed out" ?START ?"[port-cargo]" ?"throttle" ?"[ka" ?"[boom"').get("events") or []
                starts = [e for e in ev if e["message"].startswith("START")]
                r.kv(fn=fn, starts=len(starts), first_start=time.strftime("%m-%d %H:%M", time.gmtime(starts[0]["timestamp"] / 1000)) if starts else None)
                for e in starts[-8:]:
                    r.log("start %s" % time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)))
                seen = set()
                for e in [x for x in ev if not x["message"].startswith("START")][-40:]:
                    msg = CUT.sub(r"\1?...", e["message"].strip()).replace("\n", " | ")[:900]
                    sig = re.sub(r"\d", "", msg)[:200]
                    if sig in seen:
                        continue
                    seen.add(sig)
                    r.log("%s %s" % (time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)), msg))
                    if len(seen) >= 8:
                        break
            except Exception as e:
                r.warn("logs: %s" % type(e).__name__)


if __name__ == "__main__":
    main()
