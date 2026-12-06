#!/usr/bin/env python3
"""ops 7257 - read only, re-runnable: the shape of three new sources and of the banked series nothing reads yet.

New York Fed reserve demand elasticity workbook, Cleveland Fed systemic risk indicator workbook, the OFR hedge fund
monitor series the bank already holds (names, shape, newest), Treasury constant-maturity yields in the warehouse.
Nothing is written; no engine is run.
"""
from pathlib import Path
import gzip
import importlib.util
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7257_plumbing_source_shapes"
BUCKET = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "JustHodl-ops/1.0 (plumbing data study; https://justhodl.ai)", "Accept": "*/*"}


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ").replace("\r", "").strip()


def ask(url, limit=6_000_000):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as resp:
        return resp.status, resp.headers.get("Content-Type", ""), resp.read(limit)


def main():
    import boto3
    from ops_report import report
    X = load("xlsx_min", ROOT / "aws/lambdas/justhodl-plumbing-sources/source/xlsx_min.py")
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7257 - shapes of the new sources and of banked series nothing reads (read only)")

        def dump(label, raw):
            book = X.workbook(raw)
            for sheet, rows in book.items():
                filled = [row for row in rows if any(c is not None for c in row)]
                r.log("%s / sheet '%s': %d rows" % (label, sheet, len(filled)))
                for row in filled[:7] + ([["..."]] if len(filled) > 10 else []) + filled[-3:]:
                    cells = []
                    for c in row[:12]:
                        d = X.serial_date(c) if isinstance(c, float) else None
                        cells.append(d or ("%.5g" % c if isinstance(c, float) else str(c)[:46]))
                    r.log("    | " + clean(" ; ".join(cells))[:230])

        r.section("1. New York Fed - reserve demand elasticity workbook")
        try:
            st, ct, raw = ask("https://www.newyorkfed.org/medialibrary/Research/Interactives/Data/elasticity/download-data")
            dump("RDE", raw)
        except Exception as e:  # noqa: BLE001
            r.log("not read: %s %s" % (type(e).__name__, clean(str(e))[:120]))

        r.section("2. Cleveland Fed - systemic risk indicator workbook")
        try:
            st, ct, raw = ask("https://www.clevelandfed.org/indicators-and-data/systemic-risk-indicator")
            html = raw.decode("utf-8", "replace")
            found = sorted(set(re.findall(r'href="([^"]+systemic-risk-indicators?/[^"]+\.xlsx[^"]*)"', html)))
            r.log("workbook links in the page: %d" % len(found))
            for link in found[:3]:
                url = link if link.startswith("http") else "https://www.clevelandfed.org" + link
                r.log("    path shape: %s" % clean(re.sub(r"/[0-9a-f]{20,}", "/<hash>", url))[:200])
                st, ct, raw = ask(url)
                dump("SRI", raw)
        except Exception as e:  # noqa: BLE001
            r.log("not read: %s %s" % (type(e).__name__, clean(str(e))[:120]))

        r.section("3. Treasury FedInvest - does the page itself answer an honest client")
        for url in ("https://www.treasurydirect.gov/GA-FI/FedInvest/selectSecurityPriceDate", "https://www.treasurydirect.gov/GA-FI/FedInvest/todaySecurityPriceDetail"):
            try:
                st, ct, raw = ask(url, limit=200_000)
                r.log("%s -> HTTP %s %s %s bytes" % (url, st, ct[:40], format(len(raw), ",")))
            except Exception as e:  # noqa: BLE001
                r.log("%s -> %s %s" % (url, type(e).__name__, clean(str(e))[:80]))

        r.section("4. the OFR hedge fund monitor series the bank holds")
        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        try:
            state = read("data/warm/ofr-hfm/state.json")
            cat = state.get("catalog") or []
            r.log("catalog entries %d; one entry: %s" % (len(cat), clean(json.dumps(cat[0]))[:300]))
            names = [c.get("mnemonic") if isinstance(c, dict) else c for c in cat]
            titles = {(c.get("mnemonic") if isinstance(c, dict) else c): (c.get("series_name") or c.get("name") or c.get("description") or "") if isinstance(c, dict) else "" for c in cat}
            for fam in ("SCOOS", "FICC"):
                for n in sorted(x for x in names if x.startswith(fam)):
                    r.log("    %s | %s" % (n, clean(titles.get(n, ""))[:150]))
            for pat, label in ((r"^FPF-ALLQHF_(GAV|NAV|LEVERAGERATIO|GNE|BORROWING|REPO|PB|OTHERSECURED|UNSECURED|CASH|LIQUIDITY|FINANCING)", "Form PF, all qualifying hedge funds"),
                               (r"^FPF-STRATEGY_(CREDIT|MACRO|RV|MULTI)", "Form PF by strategy"), (r"^TFF-.*(UST|TY|US|TU|FV|TN|UB|ZN|ZT|ZF|ZB).*", "Treasury futures positions")):
                hit = sorted(x for x in names if re.search(pat, x))
                r.log("%s: %d series" % (label, len(hit)))
                for n in hit[:46]:
                    r.log("    %s | %s" % (n, clean(titles.get(n, ""))[:120]))
            tokens = {}
            for n in names:
                if n.startswith("FPF-"):
                    tokens[n.split("-")[1].split("_")[0]] = tokens.get(n.split("-")[1].split("_")[0], 0) + 1
                if n.startswith("TFF-"):
                    tokens["TFF:" + n.split("-")[1].split("_")[0]] = tokens.get("TFF:" + n.split("-")[1].split("_")[0], 0) + 1
            r.log("first tokens: %s" % sorted(tokens.items(), key=lambda kv: -kv[1])[:40])
            for n in [x for x in names if x.startswith("FPF-")][:1] + [x for x in names if x.startswith("TFF-")][:1] + [x for x in names if x.startswith("SCOOS")][:1]:
                key = "data/warm/ofr-hfm/series/%s.json.gz" % n
                try:
                    doc = read(key)
                    obs = doc.get("observations") or doc.get("timeseries") or doc.get("data") or []
                    r.log("series file %s: keys %s; %d observations; first %s last %s" % (n, sorted(doc.keys())[:10], len(obs), obs[:1], obs[-1:]))
                except Exception as e:  # noqa: BLE001
                    r.log("series file %s not read: %s" % (key, type(e).__name__))
        except Exception as e:  # noqa: BLE001
            r.log("the bank's state was not read: %s %s" % (type(e).__name__, clean(str(e))[:100]))

        r.section("5. Treasury constant-maturity yields in the warehouse")
        for sid in "DGS1MO DGS3MO DGS6MO DGS1 DGS2 DGS3 DGS5 DGS7 DGS10 DGS20 DGS30".split():
            try:
                with urllib.request.urlopen(urllib.request.Request(PROXY + "/series?id=" + urllib.parse.quote("fred:" + sid), headers={"User-Agent": "Mozilla/5.0 jh-ops"}), timeout=60) as resp:
                    doc = json.loads(resp.read())
                obs = doc.get("obs") or doc.get("bars") or []
                first, last = obs[0], obs[-1]
                r.log("%s: %d observations, %s .. %s; document keys %s" % (sid, len(obs), str(first)[:40], str(last)[:40], sorted(doc.keys())[:8]))
            except Exception as e:  # noqa: BLE001
                r.log("%s: not served (%s)" % (sid, type(e).__name__))
            time.sleep(0.2)


if __name__ == "__main__":
    main()
