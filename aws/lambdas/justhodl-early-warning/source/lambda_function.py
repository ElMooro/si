"""justhodl-early-warning - free early warnings of funding stress, dollar shortage, industry booms and black swans.

Khalid, 2026-12-10: "Next keep exploring free data we should add to my system that would enrich it and improve it
exponentially. Focus on financial plumbing, heads up that would give you early warnings that an industry is about to
boom or boost, early warnings of an upcoming financial crisis, dollar shortage, global liquidity crisis and black swans".
From the ranked list that followed he picked "All ten".

Each reading is its own section, read in isolation: a publisher that does not answer leaves that section's last good
reading in place and the others run on. Publishers' terms were read first (ops 7346): ABI's forbid automated use, so
bankruptcies come from the US Courts' own tables; WSTS needs written permission and is not asked; JMTBA has no
published terms and is not asked. The sources: the system's series store (Fed Z.1 FHLB advances), FDIC, US Census,
BIS, SAFE, Japan's Cabinet Office, US Courts, USGS, GDACS (one request, inside its robots window), CISA, JODI, and the
system's own IMF and SEC banks for COFER and Form D. 1.1.0: Cloudflare Radar internet outages, switched on by the
owner's own token in SSM (/justhodl/cloudflare-radar-token); until it exists that section waits quietly.
1.1.1: every section and every flag in the overview carries its source's credit, so a page that shows one shows the credit. About 15 requests a day, one to two seconds apart per publisher.

Writes data/early-warning.json (every section's headline and flags), data/early-warning/<section>.json, and what a
section must remember in data/warm/early-warning/<section>.json.gz. A file is written only when it changed.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request

import ew_hazards
import ew_industry
import ew_money
from ew_common import Refused, Shape, Waiting

VERSION = "1.2.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"
PACE = 1.5
RETRY_WAITS = (12.0, 40.0)  # a busy answer (429/503) is asked again after these waits (ops 7760: bank-funding lost Dec 13 to one 429)
BUSY = ("status 429", "status 503")
BUDGET = 780.0
OVERVIEW = "data/early-warning.json"
STATE = "data/warm/early-warning/_state.json"
SECTIONS = [
    # (section, reader, public file, what it remembers)
    ("bank-funding", ew_money.bank_funding, "data/early-warning/bank-funding.json", None),
    ("global-liquidity", ew_money.global_liquidity, "data/early-warning/global-liquidity.json", None),
    ("china-fx", ew_money.safe_fx, "data/early-warning/china-fx.json", "data/warm/early-warning/china-fx.json.gz"),
    ("reserves", ew_money.cofer, "data/early-warning/reserves.json", None),
    ("business-formation", ew_industry.business_formation, "data/early-warning/business-formation.json", None),
    ("machinery-orders", ew_industry.machinery_orders, "data/early-warning/machinery-orders.json", "data/warm/early-warning/machinery-orders.json.gz"),
    ("private-raises", ew_industry.form_d, "data/early-warning/private-raises.json", "data/warm/early-warning/private-raises.json.gz"),
    ("oil-flows", ew_industry.jodi_oil, "data/early-warning/oil-flows.json", "data/warm/early-warning/oil-flows.json.gz"),
    ("bankruptcies", ew_hazards.bankruptcies, "data/early-warning/bankruptcies.json", "data/warm/early-warning/bankruptcies.json.gz"),
    ("earthquakes", ew_hazards.earthquakes, "data/early-warning/earthquakes.json", None),
    ("disasters", ew_hazards.disasters, "data/early-warning/disasters.json", "data/warm/early-warning/disasters.json.gz"),
    ("cyber", ew_hazards.exploited_vulnerabilities, "data/early-warning/cyber.json", None),
    ("internet-outages", ew_hazards.internet_outages, "data/early-warning/internet-outages.json", None),
]
LEVELS = {"alert": 0, "warn": 1, "boom": 2}


def secret(name):
    """A key the owner stored in SSM himself; "" while it does not exist. Never logged."""
    from managed_secret import managed_secret
    return managed_secret((), (name,))


def ask(url, most=8_000_000, headers=None):
    req = urllib.request.Request(url, headers=dict({"User-Agent": CLIENT, "Accept": "*/*"}, **(headers or {})))
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            if resp.status != 200:
                raise Refused("status %s from %s" % (resp.status, urllib.parse.urlsplit(url).hostname))
            return resp.read(most + 1)[:most]
    except urllib.error.HTTPError as exc:
        raise Refused("status %s from %s" % (exc.code, urllib.parse.urlsplit(url).hostname)) from None
    except Refused:
        raise
    except Exception as exc:  # noqa: BLE001 - any failure to answer is a refusal
        raise Refused(type(exc).__name__) from None


def get_json(s3, key, zipped=False):
    try:
        body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001 - absent on a first run
        return None
    return json.loads(gzip.decompress(body) if zipped else body)


def fingerprint(doc):
    return hashlib.sha256(json.dumps({k: v for k, v in doc.items() if k not in ("generated_at", "read_at")}, sort_keys=True,
                                     ensure_ascii=False).encode("utf-8")).hexdigest()


def run(s3, fetch, now, dry=False, only=None, log=print, clock=time.monotonic, sleep=time.sleep, secret_reader=None):
    started = clock()
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    state = get_json(s3, STATE) or {}
    marks = dict(state.get("marks") or {})
    asked = [0]
    last_at = [None]

    def get(url, most=8_000_000, headers=None):
        if last_at[0] is not None:
            wait = PACE - (clock() - last_at[0])
            if wait > 0:
                sleep(wait)
        for wait in RETRY_WAITS + (None,):
            asked[0] += 1
            try:
                return fetch(url, most, headers=headers) if headers else fetch(url, most)
            except Refused as exc:
                if wait is None or not str(exc).startswith(BUSY) or clock() - started + wait > BUDGET:
                    raise
                log("[early-warning] %s; asking again in %ds" % (exc, wait))
                sleep(wait)
            finally:
                last_at[0] = clock()

    ctx = {"now": now, "stamp": stamp, "s3": s3, "bucket": BUCKET, "resolver": RESOLVER, "pause": lambda: None,
           "late": lambda: clock() - started > BUDGET, "secret": secret_reader}
    sections, problems, written = {}, [], []
    for name, reader, public, warm in SECTIONS:
        if only and name not in only:
            continue
        held = (get_json(s3, warm, zipped=True) if warm else None) or {}
        before = asked[0]
        try:
            doc, keep = reader(get, held, ctx)
            doc = dict(doc, section=name, generated_at=stamp, ok=True, engine="justhodl-early-warning", version=VERSION)
        except Waiting as exc:
            log("[early-warning] %s switched off: %s" % (name, exc))
            sections[name] = {"ok": False, "waiting": str(exc)[:300], "headline": None, "as_of": None, "flags": []}
            continue
        except (Refused, Shape) as exc:
            problems.append("%s: %s" % (name, exc))
            log("[early-warning] %s not read: %s" % (name, exc))
            old = get_json(s3, public) or {}
            sections[name] = {"ok": False, "problem": str(exc)[:300], "headline": old.get("headline"), "as_of": old.get("as_of"),
                              "flags": old.get("flags") or [], "credit": old.get("credit"), "kept_from": old.get("generated_at")}
            continue
        except Exception as exc:  # noqa: BLE001 - one section's bug must not stop the others
            problems.append("%s: %s %s" % (name, type(exc).__name__, str(exc)[:200]))
            log("[early-warning] %s failed: %s" % (name, traceback.format_exc()[-1500:]))
            old = get_json(s3, public) or {}
            sections[name] = {"ok": False, "problem": "%s: %s" % (type(exc).__name__, str(exc)[:200]), "headline": old.get("headline"),
                              "as_of": old.get("as_of"), "flags": old.get("flags") or [], "credit": old.get("credit"), "kept_from": old.get("generated_at")}
            continue
        sections[name] = {"ok": True, "headline": doc.get("headline"), "as_of": doc.get("as_of"), "credit": doc.get("credit"),
                          "flags": [dict(f, credit=doc.get("credit")) for f in doc.get("flags") or []],
                          "requests": asked[0] - before}
        mark = fingerprint(doc)
        if not dry and s3 is not None:
            if marks.get(name) != mark:
                s3.put_object(Bucket=BUCKET, Key=public, Body=json.dumps(doc, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
                              ContentType="application/json", CacheControl="public, max-age=600")
                written.append(public)
                marks[name] = mark
            if warm and keep and keep != held:
                s3.put_object(Bucket=BUCKET, Key=warm, Body=gzip.compress(json.dumps(keep, ensure_ascii=False, separators=(",", ":")).encode("utf-8"), 6),
                              ContentType="application/json", ContentEncoding="gzip")
                written.append(warm)
        log("[early-warning] %s: %s" % (name, doc.get("headline")))
    flags = sorted(({"section": n, **f} for n, s in sections.items() for f in s.get("flags") or []), key=lambda f: LEVELS.get(f.get("level"), 9))
    overview = {"engine": "justhodl-early-warning", "version": VERSION, "generated_at": stamp, "ok": any(s["ok"] for s in sections.values()),
                "sections": sections, "flags": flags, "counts": {lvl: sum(1 for f in flags if f.get("level") == lvl) for lvl in LEVELS},
                "problems": problems, "requests_this_run": asked[0],
                "files": {n: p for n, _, p, _ in SECTIONS},
                "not_built": {"wsts": "World chip sales: WSTS's terms need its written permission",
                              "jmtba": "Japan machine-tool orders: JMTBA publishes no terms for automated use",
                              "bdc-non-accruals": "BDC non-accrual loans: the SEC files carry no common tag for them yet",
                              "8k-history": "8-K event history: the system's 8-K feed has not updated since 2026-10-16"}}
    if only:
        old = get_json(s3, OVERVIEW) or {}
        overview["sections"] = dict(old.get("sections") or {}, **sections)
        overview["flags"] = sorted(({"section": n, **f} for n, s in overview["sections"].items() for f in s.get("flags") or []), key=lambda f: LEVELS.get(f.get("level"), 9))
        overview["counts"] = {lvl: sum(1 for f in overview["flags"] if f.get("level") == lvl) for lvl in LEVELS}
    if not dry and s3 is not None:
        mark = fingerprint({k: v for k, v in overview.items() if k != "requests_this_run"} | {"sections": {n: {k: v for k, v in s.items() if k != "requests"} for n, s in overview["sections"].items()}})
        if marks.get("_overview") != mark:
            s3.put_object(Bucket=BUCKET, Key=OVERVIEW, Body=json.dumps(overview, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
                          ContentType="application/json", CacheControl="public, max-age=600")
            written.append(OVERVIEW)
            marks["_overview"] = mark
        s3.put_object(Bucket=BUCKET, Key=STATE, Body=json.dumps({"at": stamp, "version": VERSION, "marks": marks, "requests": asked[0],
                                                              "problems": problems, "seconds": round(clock() - started, 1)}).encode("utf-8"),
                      ContentType="application/json")
    out = {"waiting": sorted(n for n, s in sections.items() if s.get("waiting")), "ok": overview["ok"], "engine": "justhodl-early-warning", "version": VERSION, "dry_run": bool(dry), "at": stamp,
           "sections_ok": sum(1 for s in sections.values() if s["ok"]), "sections": len(sections), "flags": overview["counts"],
           "problems": problems, "requests": asked[0], "written": len(written), "seconds": round(clock() - started, 1)}
    log("[early-warning] " + json.dumps(out, ensure_ascii=False))
    return out, overview


def lambda_handler(event=None, context=None):
    import boto3
    event = event if isinstance(event, dict) else {}
    s3 = boto3.client("s3", region_name="us-east-1")
    out, _ = run(s3, ask, datetime.now(timezone.utc), dry=bool(event.get("dry_run")), only=event.get("only"), secret_reader=secret)
    return out
