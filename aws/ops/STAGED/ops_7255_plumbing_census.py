#!/usr/bin/env python3
"""ops 7255 - read only, re-runnable: what the system holds today for plumbing stress, and how old each piece is.

1. every document of every plumbing-related engine (names from the checkout's engine list), against the freshness
   monitor's own report and the object's date in the bucket;
2. what the provider banks hold (New York Fed markets, Fed data download, FiscalData, OFR, BoE, BoJ);
3. which Federal Reserve / FRED plumbing series the warehouse serves, and their newest date.
Nothing is written; no engine is run; no provider is asked (only the site's own resolver).
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7255_plumbing_census"
BUCKET = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 jh-ops"}
KW = re.compile(r"repo|plumb|liquid|funding|nyfed|ofr|eurodollar|stress|crisis|fails|dealer|collateral|sofr|mmf|ici-|fdic|margin|swap|treasury-|fed-|fedliq|frbddp|fiscaldata|hkma|boe-|boj-|snb-|ecb-|cb-inj|move-|term-prem|stablecoin|peg|cef-|gap-metrics|china-liq|auction|reserve|rrp|tga|cmdi|bis-|usd-|ciss|canar", re.I)
SKIP = re.compile(r"refining|firm-stress|stress-scenarios|stress-loadings|stress-simulator|import-canary|spend-governor|dealer-gex|liquidity-capacity|liquidity-profile|concentration|fed-nlp|fed-speak|fed-pivot|crypto-funding|hyperliquid|auction-crisis-ai|auction-interpreter|crisis-knowledge|cboe|reports-builder|email-reports|daily-")
FRED = """SOFR SOFR1 SOFR25 SOFR75 SOFR99 SOFRVOL SOFR30DAYAVG SOFR90DAYAVG EFFR EFFR1 EFFR25 EFFR75 EFFR99 EFFRVOL OBFR OBFR1 OBFR99
OBFRVOL IORB RRPONTSYD RRPONTSYAWARD RPONTSYD RPONTTLD WLCFLPCL WLCFLSCL WLCFOCEL H41RESPPALDKNWW SWPT WLRRAFOIAL WLRRAL WSEFINTL1 WFCDA
WRESBAL WTREGEN WDTGAL WALCL WLODLL WDFOL TOTRESNS DCPF3M DCPN3M DCPF1M DCPN30 RIFSPPNA2P2D30NB RIFSPPNAAD30NB RIFSPPFAAD30NB
COMPOUT FINCPN ABCOMP NONFINCP AMERIBOR STLFSI4 NFCI ANFCI NFCILEVERAGE NFCICREDIT NFCIRISK NFCINONFINLEVERAGE KCFSI TEDRATE
DTB4WK DTB3 DGS1MO DGS3MO DPCREDIT H8B3094NCBA H8B3094NSMCA H8B3094NLGCA H8B3094NFRA CASACBW027SBOG CASSCBW027SBOG CASLCBW027SBOG
CASFRIW027SBOG DPSACBW027SBOG DPSSCBW027SBOG DPSLCBW027SBOG LTDACBW027SBOG H8B3092NCBA H8B3095NCBA MMMFFAQ027S WRMFNS WRMFSL RMFSL
BOGZ1FL664090005Q BOGZ1FL663067003Q BOGZ1FL403069330Q DRTSCILM SUBLPDCISTQNQ THREEFYTP10 MORTGAGE30US WSHOMCB SWP1690 TREAST
BAMLH0A0HYM2 BAMLC0A0CM T10Y2Y DFF DFEDTARU DFEDTARL TB3MS WGMMNS WIMFSL QUSPAM770A NCBCMDPMVCE""".split()


def clean(text):
    text = str(text)
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", text)
    text = re.sub(r"(api_?key=|apikey=|token=|auth=|key=|Bearer\s+)[^&\s\"']*", r"\1***", text, flags=re.I)
    text = re.sub(r"\b[A-Za-z0-9_\-]{40,}\b", "<long token>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ").strip()


def series(sid):
    for attempt in range(2):
        try:
            with urllib.request.urlopen(urllib.request.Request(PROXY + "/series?id=" + urllib.parse.quote(sid), headers=UA), timeout=60) as resp:
                doc = json.loads(resp.read())
            obs = []
            for row in doc.get("obs") or doc.get("bars") or []:
                d, v = (row[0], row[1]) if isinstance(row, list) else (row.get("time") or row.get("date"), row.get("close", row.get("value")))
                try:
                    v = float(v)
                except (TypeError, ValueError):
                    continue
                if d and v == v:
                    obs.append((str(d)[:10], v))
            return sorted(obs)
        except Exception:  # noqa: BLE001
            time.sleep(2)
    return []


def shape(doc, depth=0, cap=14):
    """A short description of a document: its keys, counts and small values - never a long value."""
    if isinstance(doc, dict):
        parts = []
        for k in list(doc)[:cap]:
            v = doc[k]
            if isinstance(v, dict):
                parts.append("%s{%d}" % (k, len(v)) + ((":" + shape(v, depth + 1, 8)) if depth < 1 else ""))
            elif isinstance(v, list):
                parts.append("%s[%d]" % (k, len(v)))
            else:
                parts.append("%s=%s" % (k, str(v)[:28]))
        return "; ".join(parts) + (" ...+%d" % (len(doc) - cap) if len(doc) > cap else "")
    if isinstance(doc, list):
        return "[%d]" % len(doc)
    return str(doc)[:40]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)

    def read(key):
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return json.loads(raw)

    def age(key):
        try:
            h = s3.head_object(Bucket=BUCKET, Key=key)
            return (now - h["LastModified"]).total_seconds() / 86400.0, h["ContentLength"]
        except Exception:  # noqa: BLE001
            return None, None

    with report(NAME) as r:
        r.heading("ops 7255 - what the system holds for plumbing stress (read only)")
        man = json.loads((ROOT / "engine-manifest.json").read_text())["engines"]
        if isinstance(man, dict):
            man = [dict(v, engine=v.get("engine", k)) for k, v in man.items()]
        engines = [e for e in man if KW.search(e.get("engine") or "") and not SKIP.search(e.get("engine") or "")]

        r.section("1. each plumbing engine's documents")
        mon = {}
        try:
            text = json.dumps(read("data/_freshness-monitor.json"))
            for m in re.finditer(r'\{"key": "([^"]+)", "status": "([A-Z_]+)"', text):
                mon[m.group(1)] = m.group(2)
            r.log("the freshness monitor's report names %d documents" % len(mon))
        except Exception as e:  # noqa: BLE001
            r.log("the monitor's report was not read: %s" % type(e).__name__)
        fresh, old = [], []
        for e in sorted(engines, key=lambda x: x["engine"]):
            keys = [k if isinstance(k, str) else (k.get("key") or "") for k in (e.get("keys") or [])]
            keys = [k for k in keys if k and "*" not in k][:6]
            best = None
            for k in keys:
                a, size = age(k)
                if a is not None and (best is None or a < best[0]):
                    best = (a, size, k)
            name = e["engine"].replace("justhodl-", "")
            if best is None:
                old.append((9999, "%s: no document found (%d named)" % (name, len(keys))))
            elif best[0] <= 3.2:
                fresh.append("%s %.1fd" % (name, best[0]))
            else:
                old.append((best[0], "%s: newest %.0f days old (%s, %s bytes, monitor %s)" % (name, best[0], best[2], format(best[1], ","), mon.get(best[2], "-"))))
        r.log("written in the last three days (%d): %s" % (len(fresh), ", ".join(fresh)))
        r.log("older or absent (%d):" % len(old))
        for _, line in sorted(old):
            r.log("    " + line)

        r.section("2. the provider banks")
        for prefix in ("data/warm/nyfed-markets/", "data/warm/nyfed-research/", "data/warm/ofr/", "data/warm/ofr-hfm/", "data/warm/frbddp-full/", "data/warm/fiscaldata-full/",
                       "data/warm/boe-full/", "data/warm/boj-full/", "data/warm/nyfed/", "data/warm/treasury/", "data/warm/fdic/", "data/warm/nyfed-cmdi/", "data/warm/finra-full/", "data/warm/ici/"):
            try:
                files, folders, n, newest = [], {}, 0, None
                for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix, PaginationConfig={"MaxItems": 6000}):
                    for o in page.get("Contents") or []:
                        n += 1
                        rest = o["Key"][len(prefix):]
                        newest = o["LastModified"] if newest is None or o["LastModified"] > newest else newest
                        if "/" in rest:
                            f = folders.setdefault(rest.split("/")[0], [0, o["LastModified"]])
                            f[0] += 1
                            f[1] = max(f[1], o["LastModified"])
                        else:
                            files.append("%s %s %s" % (rest, o["LastModified"].strftime("%m-%d"), format(o["Size"], ",")))
                r.log("%s %d objects%s, newest %s" % (prefix, n, "+" if n >= 6000 else "", newest.strftime("%Y-%m-%d") if newest else "-"))
                if folders:
                    r.log("    folders: " + "; ".join("%s %d (%s)" % (k, v[0], v[1].strftime("%m-%d")) for k, v in sorted(folders.items())[:40]))
                if files:
                    r.log("    files: " + "; ".join(files[:26]))
            except Exception as e:  # noqa: BLE001
                r.log("%s not listed: %s" % (prefix, type(e).__name__))
        for key in ("data/warm/nyfed-markets/latest-summary.json", "data/warm/nyfed-markets/repo-deep-summary.json", "data/warm/ofr-hfm/state.json", "data/warm/ofr/state.json",
                    "data/warm/frbddp-full/manifest.json", "data/warm/fiscaldata-full/manifest.json", "data/warm/boe-full/manifest.json", "data/warm/boj-full/manifest.json",
                    "data/warm/plumbing-panel-summary.json"):
            try:
                doc = read(key)
                r.log("%s: %s" % (key, clean(shape(doc))[:700]))
                text = json.dumps(doc)
                if "ofr-hfm" in key or key.endswith("ofr/state.json"):
                    names = re.findall(r'"([A-Z]{2,6}-[A-Z0-9_\-]{3,60})"', text)
                    fam = {}
                    for nme in set(names):
                        fam[nme.split("-")[0]] = fam.get(nme.split("-")[0], 0) + 1
                    r.log("    mnemonic families: %s" % sorted(fam.items(), key=lambda kv: -kv[1])[:24])
                if "frbddp" in key or "fiscaldata" in key or "boe-full" in key or "boj-full" in key:
                    for word in ("H41", "H8", "CP", "SCOOS", "SLOOS", "H15", "Z1", "CHGDEL", "E2", "G19", "FOR", "PRATES", "operating_cash", "deposits_withdrawals", "dts", "debt_to_penny",
                                 "auctions", "buyback", "SONIA", "repo", "reserve", "call", "current_account"):
                        c = len(re.findall(r"\b%s\b" % re.escape(word), text, flags=re.I))
                        if c:
                            r.log("    '%s' appears %d times" % (word, c))
            except Exception as e:  # noqa: BLE001
                r.log("%s not read: %s" % (key, type(e).__name__))

        r.section("3. Federal Reserve / FRED plumbing series the warehouse serves")
        have, late, missing = [], [], []
        for sid in FRED:
            obs = series("fred:" + sid)
            if not obs:
                missing.append(sid)
                continue
            days = (now.date() - datetime.strptime(obs[-1][0], "%Y-%m-%d").date()).days
            (have if days <= 45 else late).append("%s %s..%s n=%d" % (sid, obs[0][0][:7], obs[-1][0], len(obs)))
            time.sleep(0.15)
        r.log("served, newest within 45 days (%d): %s" % (len(have), "; ".join(have)))
        r.log("served, newest older than 45 days (%d): %s" % (len(late), "; ".join(late)))
        r.log("not served (%d): %s" % (len(missing), " ".join(missing)))
        r.kv(engines=len(engines), fresh=len(fresh), old=len(old), fred_served=len(have), fred_late=len(late), fred_missing=len(missing))


if __name__ == "__main__":
    main()
