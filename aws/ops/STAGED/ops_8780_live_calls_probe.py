#!/usr/bin/env python3
"""ops 8780 - read-only probe: where can JustHodl find live earnings call webcasts?

Khalid, 2026-12-16 18:13 UTC: "Do we have a way to listening to earnings call live? If we do add to the engine earnings".
Before anything is built, ask every source already in the system and the free ones:
  A  Massive (Polygon) Benzinga conference calls /benzinga/v1/calls (webcast_url, start_time) - which plan answers.
  B  FMP stable earnings-calendar with includeReportTimes, and any confirmed-calendar endpoint (time, url fields).
  C  SEC EDGAR: each coming S&P 500 reporter's last earnings 8-K (Item 2.02) exhibit - webcast link + call time text;
     any 8-K in the last 30 days announcing the coming call; full-text search for "webcast" in the last week; how fast
     the current 8-K feed shows a new filing.
  D  Nasdaq's public earnings calendar (time field).
Prints no key or presigned link.
"""
from pathlib import Path
import gzip, json, re, sys, time, urllib.parse, urllib.request
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_8780_live_calls_probe"
SEC_UA = {"User-Agent": "JustHodl Research raafouis@gmail.com", "Accept-Encoding": "gzip, deflate"}
WEB_UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"}
TICKERS = ["MU", "LEN", "NKE", "ACN", "CTAS", "GIS", "CCL", "DRI", "FDS", "PAYX", "JBL", "FDX", "ORCL", "ADBE", "AVGO", "COST"]


def raw(url, headers, timeout=30):
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout) as r:
        b = r.read()
        if r.headers.get("Content-Encoding") == "gzip" or b[:2] == b"\x1f\x8b":
            b = gzip.decompress(b)
        return b.decode("utf-8", "ignore")


def js(url, headers, timeout=30):
    return json.loads(raw(url, headers, timeout))


def scrub(s):
    return re.sub(r"(apikey|apiKey|token|key)=[^&\s\"']+", r"\1=***", str(s))


def text_of(html):
    t = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", html)
    t = re.sub(r"(?s)<[^>]+>", " ", t)
    t = t.replace("&nbsp;", " ").replace("&#160;", " ").replace("&amp;", "&").replace("&#8217;", "'").replace("&#8220;", '"').replace("&#8221;", '"')
    return re.sub(r"\s+", " ", t)


CALL_RE = re.compile(r"[^.]{0,260}(conference call|webcast|earnings call)[^.]{0,320}\.", re.I)
URL_RE = re.compile(r"(https?://[^\s\"'<>)]+|(?:www\.)?[a-z0-9-]+(?:\.[a-z0-9-]+)+/[^\s\"'<>)]*)", re.I)


def main():
    from ops_report import report
    from managed_secret import managed_secret
    with report(NAME) as r:
        r.heading("ops 8780 - live earnings call sources")
        now = datetime.now(timezone.utc)

        r.section("A  Massive Benzinga calls")
        try:
            try:
                from massive import get_massive_key
                mk = get_massive_key()
            except Exception:
                mk = managed_secret(("MASSIVE_API_KEY", "POLYGON_API_KEY"), ("/justhodl/massive-api-key",))
            for q in ("ticker=MU&limit=5", "start_time.gte=%s&limit=20&sort=start_time.asc" % now.date().isoformat()):
                try:
                    d = js("https://api.polygon.io/benzinga/v1/calls?%s&apiKey=%s" % (q, mk), WEB_UA)
                    res = d.get("results") or []
                    r.ok("calls %s -> status=%s n=%d" % (q, d.get("status"), len(res)))
                    for x in res[:8]:
                        r.log("CALL %s %s %s status=%s url=%s" % (x.get("ticker"), x.get("start_time"), (x.get("call_title") or "")[:50], x.get("status"), x.get("webcast_url")))
                except urllib.error.HTTPError as e:
                    r.log("calls %s HTTP %s %s" % (q, e.code, scrub(e.read()[:200])))
        except Exception as e:
            r.log("massive error %s %s" % (type(e).__name__, scrub(e)))

        r.section("B  FMP calendars")
        key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        a, b = now.date().isoformat(), (now.date() + timedelta(days=3)).isoformat()
        for path in ("stable/earnings-calendar?from=%s&to=%s&includeReportTimes=true" % (a, b),
                     "stable/earnings-calendar-confirmed?from=%s&to=%s" % (a, b),
                     "stable/earnings-confirmed?from=%s&to=%s" % (a, b),
                     "api/v4/earning-calendar-confirmed?from=%s&to=%s" % (a, b)):
            try:
                d = js("https://financialmodelingprep.com/%s&apikey=%s" % (path, key), WEB_UA)
                if isinstance(d, list):
                    r.ok("%s -> %d rows; keys %s" % (path.split("?")[0], len(d), sorted(d[0].keys()) if d else []))
                    for x in [x for x in d if x.get("symbol") in TICKERS][:8]:
                        r.log("FMPROW %s" % scrub(json.dumps(x)[:400]))
                else:
                    r.log("%s -> %s" % (path.split("?")[0], scrub(json.dumps(d)[:200])))
            except urllib.error.HTTPError as e:
                r.log("%s HTTP %s %s" % (path.split("?")[0], e.code, scrub(e.read()[:160])))
            except Exception as e:
                r.log("%s error %s" % (path.split("?")[0], type(e).__name__))

        r.section("C1  SEC: last earnings 8-K exhibit per company")
        cikmap = {}
        try:
            for v in js("https://www.sec.gov/files/company_tickers.json", SEC_UA).values():
                cikmap[v["ticker"].upper()] = int(v["cik_str"])
            r.ok("cik map %d" % len(cikmap))
        except Exception as e:
            r.fail("cik map %s" % type(e).__name__)
        for t in TICKERS:
            cik = cikmap.get(t)
            if not cik:
                r.log("%s no cik" % t)
                continue
            try:
                sub = js("https://data.sec.gov/submissions/CIK%010d.json" % cik, SEC_UA)
                rec = sub["filings"]["recent"]
                rows = list(zip(rec["form"], rec["filingDate"], rec["accessionNumber"], rec["items"], rec["primaryDocument"], rec.get("acceptanceDateTime", [""] * len(rec["form"]))))
                eight = [x for x in rows if x[0] in ("8-K", "6-K")][:12]
                r.log("%s cik %d recent 8-K: %s" % (t, cik, "; ".join("%s %s [%s]" % (x[1], x[5][11:16] if x[5] else "", x[3]) for x in eight[:6])))
                e202 = [x for x in eight if "2.02" in (x[3] or "")]
                ann = [x for x in eight if "2.02" not in (x[3] or "") and x[1] >= (now.date() - timedelta(days=40)).isoformat()]
                for label, pick in (("earnings", e202[:1]), ("other-recent", ann[:2])):
                    for x in pick:
                        acc = x[2].replace("-", "")
                        idx = js("https://www.sec.gov/Archives/edgar/data/%d/%s/index.json" % (cik, acc), SEC_UA)
                        docs = [i["name"] for i in idx["directory"]["item"] if i["name"].lower().endswith((".htm", ".html", ".txt"))]
                        ex = [n for n in docs if re.search(r"ex-?99|ex99|exhibit99|dex99", n, re.I)] or docs[:2]
                        for n in ex[:2]:
                            time.sleep(0.15)
                            tx = text_of(raw("https://www.sec.gov/Archives/edgar/data/%d/%s/%s" % (cik, acc, n), SEC_UA))
                            sents = [m.group(0).strip() for m in CALL_RE.finditer(tx)][:3]
                            urls = sorted({u.rstrip(".,;") for s in sents for u in URL_RE.findall(s)})
                            r.log("%s %s %s %s accepted=%s doc=%s" % (t, label, x[1], x[3], x[5], n))
                            for s in sents:
                                r.log("   SENT %s" % s[:520])
                            r.log("   URLS %s" % urls[:6])
                time.sleep(0.2)
            except Exception as e:
                r.log("%s error %s %s" % (t, type(e).__name__, str(e)[:120]))

        r.section("C2  SEC full-text search: webcast in 8-K, last 7 days")
        try:
            q = urllib.parse.urlencode({"q": '"webcast"', "forms": "8-K", "dateRange": "custom",
                                        "startdt": (now.date() - timedelta(days=7)).isoformat(), "enddt": now.date().isoformat()})
            d = js("https://efts.sec.gov/LATEST/search-index?%s" % q, SEC_UA)
            hits = (d.get("hits") or {}).get("hits") or []
            r.ok("efts total=%s shown=%d" % (((d.get("hits") or {}).get("total") or {}).get("value"), len(hits)))
            for h in hits[:25]:
                s = h.get("_source") or {}
                r.log("EFTS %s %s %s items=%s %s" % (s.get("file_date"), (s.get("display_names") or [""])[0][:50], s.get("form"), s.get("items"), h.get("_id")))
        except Exception as e:
            r.log("efts error %s %s" % (type(e).__name__, str(e)[:160]))

        r.section("C3  SEC current 8-K feed latency")
        try:
            feed = raw("https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type=8-K&company=&dateb=&owner=include&start=0&count=40&output=atom", SEC_UA)
            ups = re.findall(r"<updated>([^<]+)</updated>", feed)[1:11]
            tits = re.findall(r"<title>([^<]+)</title>", feed)[1:11]
            r.ok("feed entries %d; now %s" % (feed.count("<entry>"), now.isoformat()[:19]))
            for u, ti in zip(ups, tits):
                r.log("FEED %s %s" % (u, ti[:90]))
        except Exception as e:
            r.log("feed error %s" % type(e).__name__)

        r.section("D  Nasdaq earnings calendar")
        try:
            d = js("https://api.nasdaq.com/api/calendar/earnings?date=%s" % (now.date() + timedelta(days=1)).isoformat(),
                   dict(WEB_UA, Accept="application/json", Origin="https://www.nasdaq.com", Referer="https://www.nasdaq.com/"))
            rows = ((d.get("data") or {}).get("rows")) or []
            r.ok("nasdaq rows %d keys %s" % (len(rows), sorted(rows[0].keys()) if rows else []))
            for x in [x for x in rows if x.get("symbol") in TICKERS][:6]:
                r.log("NDQ %s" % json.dumps(x)[:300])
        except Exception as e:
            r.log("nasdaq error %s" % type(e).__name__)


if __name__ == "__main__":
    main()
