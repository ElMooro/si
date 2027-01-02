#!/usr/bin/env python3
"""ops 7287 - READ ONLY, re-runnable: do the two free sources answer an honest client from here, and in what shape?

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order 1. Borrow cost and shares available, every
stock, daily ... 2. Taiwan monthly company sales ...".

A. Interactive Brokers' public FTP of shortable stocks (the login its own help page gives): which files, how large,
   when written; the United States file's header, columns, row count, the spread of fee rates and of shares available,
   five large names. No identifier of a security is printed (ISIN / FIGI / contract-number columns are named, never
   read out).
B. Taiwan's monthly company revenue: the two exchanges' open-data feeds (listed, over-the-counter) - status, rows, field
   names, the month they hold, how many companies have filed; and where the history sits (the Market Observation Post
   System's monthly pages), for a recent month and an old one.
Nothing is written. No function is run. No key is read. Every request says who is asking.
"""
from datetime import datetime, timezone
from pathlib import Path
import ftplib
import io
import json
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7287_borrow_and_taiwan_probe"
CLIENT = "JustHodl-source-probe/1.0 (+https://justhodl.ai)"
_MASK = [(re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), "<isin>"), (re.compile(r"\bBBG[A-Z0-9]{9}\b"), "<figi>"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for rx, to in _MASK:
        text = rx.sub(to, text)
    return text.replace("\n", " ")


def quant(xs, qs=(0.5, 0.75, 0.9, 0.95, 0.99)):
    xs = sorted(xs)
    return {q: xs[min(len(xs) - 1, int(q * len(xs)))] for q in qs} if xs else {}


def main():
    from ops_report import report
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1500])      # noqa: E731
        r.heading("ops 7287 - borrow file and Taiwan revenue feeds, probed (read only), %s UTC" % datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"))

        r.section("A. Interactive Brokers' public FTP")
        for host in ("ftp2.interactivebrokers.com", "ftp3.interactivebrokers.com"):
            try:
                ftp = ftplib.FTP(host, timeout=45)
                ftp.login("shortstock", "")
                names = ftp.nlst()
                say("%s: login accepted; %d entries: %s" % (host, len(names), sorted(names)[:60]))
                rows = []
                for n in sorted(names):
                    if not n.endswith(".txt"):
                        continue
                    try:
                        size = ftp.size(n)
                    except Exception:  # noqa: BLE001
                        size = None
                    try:
                        mt = ftp.sendcmd("MDTM " + n).split()[-1]
                    except Exception:  # noqa: BLE001
                        mt = "?"
                    rows.append("%s %s bytes, written %s" % (n, size, mt))
                say("files: " + "; ".join(rows))
                buf = io.BytesIO()
                ftp.retrbinary("RETR usa.txt", buf.write)
                raw = buf.getvalue()
                ftp.quit()
                text = raw.decode("utf-8", "replace")
                lines = text.splitlines()
                heads = [l for l in lines if l.startswith("#")]
                say("usa.txt: %d bytes, %d lines; lines that start with #: %s" % (len(raw), len(lines), [h[:110] for h in heads[:4]] + ["... " + heads[-1][:60]] if heads else []))
                cols = next((h.lstrip("#").strip("|").split("|") for h in heads if "SYM" in h.upper()), [])
                say("columns: %s" % cols)
                idx = {c.strip().upper(): i for i, c in enumerate(cols)}
                data = [l.split("|") for l in lines if l and not l.startswith("#")]
                say("data rows: %d; fields per row: %s" % (len(data), sorted({len(d) for d in data})[:6]))

                def col(name):
                    i = idx.get(name)
                    return [d[i] for d in data if i is not None and i < len(d)]

                cur = {}
                for c in col("CUR"):
                    cur[c] = cur.get(c, 0) + 1
                say("currencies: %s" % dict(sorted(cur.items(), key=lambda kv: -kv[1])[:6]))
                fees, bad = [], 0
                for v in col("FEERATE"):
                    try:
                        fees.append(float(v))
                    except ValueError:
                        bad += 1
                say("fee rate (%% a year): %d numbers, %d not numbers; quantiles %s; highest %s; over 10%%: %d, over 50%%: %d, over 100%%: %d" % (
                    len(fees), bad, quant(fees), max(fees) if fees else None, sum(1 for f in fees if f > 10), sum(1 for f in fees if f > 50), sum(1 for f in fees if f > 100)))
                reb = []
                for v in col("REBATERATE"):
                    try:
                        reb.append(float(v))
                    except ValueError:
                        pass
                say("rebate rate: %d numbers; lowest %s, median %s, highest %s" % (len(reb), min(reb) if reb else None, quant(reb).get(0.5), max(reb) if reb else None))
                av = col("AVAILABLE")
                shapes = {}
                for v in av:
                    k = "capped (>N)" if v.startswith(">") else ("number" if v.replace(",", "").isdigit() else "other:" + v[:12])
                    shapes[k] = shapes.get(k, 0) + 1
                nums = [int(v.replace(",", "")) for v in av if v.replace(",", "").isdigit()]
                say("shares available: shapes %s; of the numbers: zero %d, under 10,000: %d, median %s" % (shapes, sum(1 for n in nums if n == 0), sum(1 for n in nums if n < 10000), quant(nums).get(0.5)))
                syms = col("SYM")
                say("symbols: %d, distinct %d; with a space %d, with a dot %d; examples of odd ones %s" % (len(syms), len(set(syms)), sum(1 for s in syms if " " in s), sum(1 for s in syms if "." in s), [s for s in syms if not re.fullmatch(r"[A-Z]{1,5}", s)][:12]))
                keep = [idx.get(k) for k in ("SYM", "CUR", "REBATERATE", "FEERATE", "AVAILABLE")]
                for want in ("AAPL", "NVDA", "TSLA", "GME", "AMC", "SPY"):
                    hit = next((d for d in data if d and d[idx.get("SYM", 0)] == want), None)
                    say("   %s: %s" % (want, [hit[i] for i in keep if i is not None and i < len(hit)] if hit else "not in the file"))
                break
            except Exception as e:  # noqa: BLE001
                say("%s: %s %s" % (host, type(e).__name__, str(e)[:200]))

        r.section("B. Taiwan monthly revenue")

        def get(url, n=3_000_000):
            req = urllib.request.Request(url, headers={"User-Agent": CLIENT, "Accept": "*/*"})
            with urllib.request.urlopen(req, timeout=60) as resp:
                return resp.status, resp.headers.get("Content-Type"), resp.read(n)

        for label, url in (("listed (TWSE open data)", "https://openapi.twse.com.tw/v1/opendata/t187ap05_L"), ("over the counter (TPEx open data)", "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O"),
                           ("public companies (TWSE open data)", "https://openapi.twse.com.tw/v1/opendata/t187ap05_P")):
            try:
                st, ct, raw = get(url, 20_000_000)
                doc = json.loads(raw.decode("utf-8-sig"))
                say("%s: HTTP %s, %s, %d bytes, %d rows" % (label, st, ct, len(raw), len(doc)))
                if doc:
                    say("   field names: %s" % list(doc[0].keys()))
                    months = {}
                    for row in doc:
                        m = str(row.get("資料年月") or row.get("DataYearMonth") or "?")
                        months[m] = months.get(m, 0) + 1
                    say("   the months held (ROC year + month): %s" % months)
                    days = {}
                    for row in doc:
                        d = str(row.get("出表日期") or row.get("ReportDate") or "?")
                        days[d] = days.get(d, 0) + 1
                    say("   report dates: %s" % dict(sorted(days.items())[-4:]))
                    for code in ("2330", "2317", "2382", "6669", "3661", "5274"):
                        hit = next((row for row in doc if str(row.get("公司代號") or row.get("SecuritiesCompanyCode") or "") == code), None)
                        if hit:
                            say("   %s: %s" % (code, {k: v for k, v in list(hit.items())[:14]}))
            except Exception as e:  # noqa: BLE001
                say("%s: %s %s" % (label, type(e).__name__, str(e)[:200]))
        try:
            st, ct, raw = get("https://openapi.twse.com.tw/v1/swagger.json", 6_000_000)
            paths = list((json.loads(raw).get("paths") or {}).keys())
            say("TWSE's catalogue: %d paths; those about revenue or t187ap05: %s" % (len(paths), [p for p in paths if "t187ap05" in p or "t21" in p][:10]))
        except Exception as e:  # noqa: BLE001
            say("TWSE's catalogue: %s %s" % (type(e).__name__, str(e)[:160]))
        r.section("B2. where the history sits (one recent month, one old month; listed and over the counter)")
        for label, url in (
                ("page, listed, 2025-10", "https://mopsov.twse.com.tw/nas/t21/sii/t21sc03_114_10_0.html"),
                ("page, otc, 2025-10", "https://mopsov.twse.com.tw/nas/t21/otc/t21sc03_114_10_0.html"),
                ("page, listed, 2013-01", "https://mopsov.twse.com.tw/nas/t21/sii/t21sc03_102_1_0.html"),
                ("page, listed, 2010-06", "https://mopsov.twse.com.tw/nas/t21/sii/t21sc03_99_6.html"),
                ("csv, listed, 2025-10", "https://mopsov.twse.com.tw/server-java/FileDownLoad?step=9&functionName=show_file2&filePath=/t21/sii/&fileName=t21sc03_114_10.csv"),
                ("csv, listed, 2013-01", "https://mopsov.twse.com.tw/server-java/FileDownLoad?step=9&functionName=show_file2&filePath=/t21/sii/&fileName=t21sc03_102_1.csv"),
                ("old host page, listed, 2025-10", "https://mops.twse.com.tw/nas/t21/sii/t21sc03_114_10_0.html")):
            try:
                st, ct, raw = get(url, 12_000_000)
                enc = "utf-8"
                try:
                    text = raw.decode("utf-8")
                except UnicodeDecodeError:
                    text, enc = raw.decode("big5", "replace"), "big5"
                say("%s: HTTP %s, %s, %d bytes, read as %s; rows that look like a company line: %d; holds 2330: %s; first 160 characters: %s" % (
                    label, st, ct, len(raw), enc, len(re.findall(r"(?m)^\s*\"?\d{4}\"?,|<td[^>]*>\s*\d{4}\s*</td>", text)), "2330" in text, re.sub(r"\s+", " ", text[:160])))
                if label.startswith("csv") and "2330" in text:
                    head = text.splitlines()[0]
                    row = next((l for l in text.splitlines() if l.startswith("\"2330\"") or ",2330," in l or l.split(",")[2:3] == ["2330"]), "")
                    say("   csv header: %s" % head[:400])
                    say("   csv row of 2330: %s" % row[:400])
            except Exception as e:  # noqa: BLE001
                say("%s: %s %s" % (label, type(e).__name__, str(e)[:160]))
        r.kv(read_only=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
