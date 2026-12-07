#!/usr/bin/env python3
"""ops 7298 - read only, re-runnable: why the Taiwan export-orders engine's two feeds fail, and where the files are now.

Khalid, 2026-12-07 02:14 CT: "First work on this: Not done ... Broken feed found: the Taiwan export-orders engine
returns errors on both its feeds".

  A. what justhodl-taiwan-moea published last: its own error lines
  B. the two addresses it asks, asked from here with an honest client: status, type, size, first characters
  C. the open-data platform's record of the datasets (data.gov.tw): the files' present addresses
  D. candidates found: read with the engine's own parser - how many months each gives
  E. who else holds the same figures (asia-leads' Taiwan orders block): field names and its last period

Nothing is written; no function is run; no key is read. About twenty requests to two public sites.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7298_taiwan_export_orders_feed_probe"
BUCKET = "justhodl-dashboard-live"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
BASE = "https://service.moea.gov.tw/EE520/opendata/"
OLD = ["經濟部統計處_外銷訂單_按地區分.csv", "經濟部統計處_工業生產_電子零組件業.csv"]
GUESSES = ["統計處外銷訂單_按地區分.csv", "統計處_外銷訂單_按地區分.csv", "統計處工業生產_電子零組件業.csv", "統計處_工業生產_電子零組件業.csv",
           "外銷訂單_按地區分.csv", "工業生產_電子零組件業.csv"]
PLATFORM = ["https://data.gov.tw/api/v2/rest/dataset/146531", "https://data.gov.tw/api/v2/rest/dataset/146531?format=json"]


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return text.replace("\n", " ").replace("\r", " ")


def quoted(url):
    p = urllib.parse.urlsplit(url)
    return urllib.parse.urlunsplit((p.scheme, p.netloc, urllib.parse.quote(p.path), p.query, p.fragment))


def ask(url, data=None, headers=None, timeout=40, limit=3_000_000):
    """(status or error name, content type, bytes read, body bytes)."""
    req = urllib.request.Request(quoted(url), data=data, headers=dict({"User-Agent": UA, "Accept": "*/*"}, **(headers or {})))
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read(limit)
            return r.status, r.headers.get("Content-Type"), len(body), body, r.geturl()
    except urllib.error.HTTPError as e:
        body = b""
        try:
            body = e.read(2000)
        except Exception:  # noqa: BLE001
            pass
        return "HTTP %s" % e.code, e.headers.get("Content-Type") if e.headers else None, len(body), body, url
    except Exception as e:  # noqa: BLE001
        return "%s: %s" % (type(e).__name__, str(getattr(e, "reason", e))[:120]), None, 0, b"", url


def text_of(raw):
    for enc in ("utf-8-sig", "utf-8", "big5", "cp950"):
        try:
            return raw.decode(enc), enc
        except Exception:  # noqa: BLE001
            pass
    return raw.decode("utf-8", "ignore"), "utf-8 (lossy)"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    found = {}
    with report(NAME) as r:
        r.heading("ops 7298 - the Taiwan export-orders feeds: why they fail and where the files are, %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        r.section("A. what the engine published last")
        try:
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/taiwan-moea.json")["Body"].read())
            r.log("generated %s; errors: %s" % (doc.get("generated_at"), clean(json.dumps(doc.get("_errors"), ensure_ascii=False))[:600]))
            r.log("export_orders: %s" % clean(json.dumps(doc.get("export_orders"), ensure_ascii=False))[:300])
            r.log("semiconductor: %s" % clean(json.dumps(doc.get("semiconductor"), ensure_ascii=False))[:300])
        except Exception as e:  # noqa: BLE001
            r.warn("the document was not read: %s" % type(e).__name__)
        try:
            vs = s3.list_object_versions(Bucket=BUCKET, Prefix="data/taiwan-moea.json", MaxKeys=40).get("Versions") or []
            sizes = [(str(v["LastModified"])[:16], v["Size"]) for v in vs if v["Key"] == "data/taiwan-moea.json"]
            r.log("kept copies, newest first (when, bytes): %s" % sizes[:14])
            big = next((v for v in vs if v["Key"] == "data/taiwan-moea.json" and v["Size"] > 5000), None)
            if big:
                old = json.loads(s3.get_object(Bucket=BUCKET, Key="data/taiwan-moea.json", VersionId=big["VersionId"])["Body"].read())
                eo = old.get("export_orders") or {}
                r.log("the last whole copy is of %s: export orders latest %s = %s (%s), %s months" % (str(big["LastModified"])[:16], eo.get("latest_period"), eo.get("latest_value"), eo.get("unit"), eo.get("n")))
        except Exception as e:  # noqa: BLE001
            r.warn("the kept copies were not listed: %s" % type(e).__name__)

        r.section("B. the two addresses the engine asks, asked from here")
        for name in OLD:
            for label, headers in (("honest client", None), ("the engine's own client string", {"User-Agent": "Mozilla/5.0 (justhodl-taiwan)"})):
                st, ct, n, body, _ = ask(BASE + name, headers=headers)
                head = clean(text_of(body[:400])[0])[:200] if body else ""
                r.log("%-34s %-30s -> %s | %s | %s bytes | %s" % (name[:34], label, st, ct, format(n, ","), head))
                if st == 200 and n > 5000:
                    found.setdefault(name, body)
        try:
            ctx = ssl.create_default_context()
            import socket
            with socket.create_connection(("service.moea.gov.tw", 443), timeout=15) as sock:
                with ctx.wrap_socket(sock, server_hostname="service.moea.gov.tw") as s:
                    cert = s.getpeercert()
                    r.log("the host answers on 443; certificate valid until %s" % cert.get("notAfter"))
        except Exception as e:  # noqa: BLE001
            r.log("the host on 443: %s: %s" % (type(e).__name__, str(e)[:160]))
        for name in GUESSES:
            st, ct, n, body, _ = ask(BASE + name, timeout=25)
            r.log("guess %-40s -> %s | %s | %s bytes" % (name, st, ct, format(n, ",")))
            if st == 200 and n > 5000:
                found.setdefault(name, body)
        st, ct, n, body, _ = ask(BASE, timeout=25)
        r.log("the folder itself -> %s | %s | %s bytes | %s" % (st, ct, n, clean(text_of(body[:300])[0])[:160] if body else ""))

        r.section("C. the open-data platform's record")
        links = []
        for url in PLATFORM:
            st, ct, n, body, _ = ask(url, headers={"Accept": "application/json"})
            txt = text_of(body)[0] if body else ""
            r.log("%s -> %s | %s | %s bytes | %s" % (url, st, ct, format(n, ","), clean(txt[:500])))
            links += re.findall(r"https?://[^\s\"'<>\\]+", txt)
        st, ct, n, body, _ = ask("https://data.gov.tw/api/front/dataset/list", data=json.dumps({"bool": [{"fulltext": {"value": "外銷訂單 按地區分"}}], "filter": [], "page_num": 1, "page_limit": 10,
                                                                                                    "tids": [], "sort": "_score_desc"}).encode("utf-8"),
                                  headers={"Content-Type": "application/json", "Accept": "application/json"})
        txt = text_of(body)[0] if body else ""
        r.log("search for the export-orders dataset -> %s | %s | %s bytes | %s" % (st, ct, format(n, ","), clean(txt[:700])))
        ids = sorted(set(re.findall(r"\"nid\"\s*:\s*\"?(\d{4,7})", txt)))[:6]
        for i in ids:
            st, ct, n, body, _ = ask("https://data.gov.tw/api/v2/rest/dataset/%s" % i, headers={"Accept": "application/json"})
            t2 = text_of(body)[0] if body else ""
            title = re.search(r"\"title\"\s*:\s*\"([^\"]{0,80})", t2)
            r.log("dataset %s -> %s | %s | %s" % (i, st, title.group(1) if title else "", clean(" ".join(re.findall(r"https?://[^\s\"'<>\\]+", t2))[:400])))
            links += re.findall(r"https?://[^\s\"'<>\\]+", t2)
        links = [u for u in dict.fromkeys(links) if u.lower().endswith((".csv", ".json", ".xml")) or "opendata" in u.lower()]
        r.log("file addresses named by the platform: %s" % clean(json.dumps([urllib.parse.unquote(u) for u in links], ensure_ascii=False))[:1500])
        for u in links[:8]:
            u = urllib.parse.unquote(u.replace("\\/", "/"))
            st, ct, n, body, _ = ask(u, timeout=40)
            r.log("   %s -> %s | %s | %s bytes | %s" % (u[-70:], st, ct, format(n, ","), clean(text_of(body[:300])[0])[:140] if body else ""))
            if st == 200 and n > 5000:
                found.setdefault(u, body)

        r.section("D. what was found, read as the engine reads it")
        if not found:
            r.warn("no file was read from any address")
        for name, body in found.items():
            txt, enc = text_of(body)
            lines = txt.splitlines()
            r.log("%s: %s bytes, %s, %s lines" % (clean(name)[-80:], format(len(body), ","), enc, format(len(lines), ",")))
            for ln in lines[:4]:
                r.log("      %s" % clean(ln)[:200])
            r.log("      ... %s" % clean(lines[-1])[:200] if lines else "")

        r.section("E. the same figures elsewhere in the bucket")
        try:
            al = json.loads(s3.get_object(Bucket=BUCKET, Key="data/asia-leads.json")["Body"].read())
            for k, v in al.items():
                if "taiwan" in k.lower() and isinstance(v, dict):
                    r.log("asia-leads.%s: fields %s" % (k, sorted(v)[:24]))
                    r.log("   last period %s, last value %s, error %s, status %s" % (v.get("last_period"), v.get("last_value"), clean(v.get("error"))[:120], v.get("measurement_status")))
        except Exception as e:  # noqa: BLE001
            r.warn("asia-leads was not read: %s" % type(e).__name__)
        r.ok("probe done: nothing written, no function run")
    return 0


if __name__ == "__main__":
    sys.exit(main())
