"""justhodl-world-data - World Bank and IMF figures as documents a world map can read.

Once a day it reads the World Bank bank's own state, converts the indicators whose file the bank changed since the last
run (the first run converts them all, as far as its time allows; the next run carries on), reads the IMF bank's World
Economic Outlook file when that changed, and writes
  data/world-data/wb/<indicator>.json    one document per World Bank indicator
  data/world-data/imf/<indicator>.json   one document per indicator of the World Economic Outlook
  data/world-data/index.json             small: what there is, the short list a page opens with, the economies
  data/world-data/list.json              every indicator that has a document: name, periods, how many economies
It asks no provider anything.  A day on which neither bank changed writes nothing.

Measured on the live banks (ops 7061, 2026-11-29): 600 indicators read and cut in 3.2 s, 32 at a time; about one World
Bank file in five has no figure for any economy (sub-national rows, aggregates only, or headings that are not periods)
and gets no document; some files print six economies twice, and the row with more figures stands.

Events:  {}                              the daily run
         {"dry_run": true, "limit": 40}  convert a sample, write nothing, return the summary
         {"limit": N}                    convert at most N World Bank indicators this run
         {"force_imf": true}             read the World Economic Outlook file again

Read by data.html's world map (jh-world-map-desks.js, desk "worlddata").
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import csv
import gzip
import json
import os
import time
import zipfile

import boto3
from botocore.config import Config

import wd_build as B

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
WB_BANK = "data/warm/worldbank-full/"
IMF_FILE = "data/warm/imf-full/src/WEO.xml.gz"
OUT = "data/world-data/"
INDEX_KEY = OUT + "index.json"
LIST_KEY = OUT + "list.json"
STATE_KEY = OUT + "_state/converted.json.gz"          # the engine's own ledger; not a document for the site
WORKERS, BUDGET_S, MIN_BANK, MIN_PLACES = 32, 640, 1000, 150

s3 = boto3.client("s3", config=Config(max_pool_connections=WORKERS * 2, retries={"max_attempts": 4, "mode": "standard"}))


def _get(key):
    body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body


def _state():
    try:
        return json.loads(_get(STATE_KEY))
    except Exception:                                # noqa: BLE001 - the first run has no ledger
        return {"wb": {}, "imf": {}, "imf_etag": None, "places": {}}


def _put_doc(key, doc):
    body = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8"), 6, mtime=0)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", ContentEncoding="gzip", CacheControl="public, max-age=3600")
    return len(body)


def lasting(exc):
    """A file that is missing or does not open will not open tomorrow either; a read that failed on the way may."""
    code = ((getattr(exc, "response", None) or {}).get("Error") or {}).get("Code")
    return isinstance(exc, (zipfile.BadZipFile, csv.Error, KeyError, IndexError, ValueError)) or code in ("NoSuchKey", "404")


def convert(code, entry, name, write, economies=None):
    """One World Bank indicator: (code, ledger entry, places or None, bytes written).  No entry: try again next run."""
    try:
        table = B.wb_table(s3.get_object(Bucket=S3_BUCKET, Key="%ssrc/%s.zip" % (WB_BANK, code))["Body"].read())
        doc = B.wb_doc(code, table, name, economies)
    except Exception as exc:                         # noqa: BLE001 - one file that does not open must not stop the rest
        if not lasting(exc):
            return code, None, None, 0
        return code, {"sha": entry.get("sha"), "error": type(exc).__name__}, None, 0
    if doc is None:
        return code, {"sha": entry.get("sha"), "empty": True}, None, 0
    file = "wb/%s.json" % B.safe(code)
    doc["bank"] = {"sha": entry.get("sha"), "checked": entry.get("checked")}
    n = _put_doc(OUT + file, doc) if write else len(json.dumps(doc, separators=(",", ":")))
    return code, {"sha": entry.get("sha"), "row": B.index_row(doc, file)}, B.places_of(table), n


def lambda_handler(event, context):
    event = event or {}
    started = time.time()
    dry = bool(event.get("dry_run"))
    now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    bank = (json.loads(_get(WB_BANK + "_state/state.json")).get("have")) or {}
    if len(bank) < MIN_BANK:
        raise RuntimeError("nothing is published: the World Bank bank's state names only %d indicators" % len(bank))
    try:
        names = {x["id"]: x.get("name") for x in json.loads(_get(WB_BANK + "catalog.json.gz")).get("indicators", [])}
    except Exception:                                # noqa: BLE001 - names also stand in every file
        names = {}
    st = _state()
    todo = sorted(c for c, v in bank.items() if (st["wb"].get(c) or {}).get("sha") != v.get("sha"))
    waiting = len(todo)
    if event.get("limit") is not None or dry:
        todo = todo[:int(event.get("limit") or 40)]
    done = errors = empty = written = again = 0
    places = dict(st.get("places") or {})
    if len(places) < MIN_PLACES:                     # the World Bank's main table of economies, from the file that has them all
        places = B.places_of(B.wb_table(s3.get_object(Bucket=S3_BUCKET, Key="%ssrc/%s.zip" % (WB_BANK, B.REFERENCE))["Body"].read()))
    if len(places) < MIN_PLACES:
        raise RuntimeError("nothing is published: the World Bank's table of economies has only %d rows" % len(places))

    def one(code):
        return convert(code, bank[code], names.get(code), not dry, places)

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for at in range(0, len(todo), WORKERS * 8):
            if time.time() - started > BUDGET_S:
                break
            for code, entry, pl, n in pool.map(one, todo[at:at + WORKERS * 8]):
                if entry is None:
                    again += 1
                    continue
                st["wb"][code] = entry
                done += 1
                written += n
                errors += 1 if entry.get("error") else 0
                empty += 1 if entry.get("empty") else 0
                if pl and code == B.REFERENCE:
                    places = pl

    imf = {"read": False}
    head = s3.head_object(Bucket=S3_BUCKET, Key=IMF_FILE)
    etag = head["ETag"].strip('"')
    if etag != st.get("imf_etag") or event.get("force_imf"):
        docs, skipped, hdr = B.imf_docs(_get(IMF_FILE).decode("utf-8", "replace"))
        rows = {}
        for doc in docs:
            file = "imf/%s.json" % B.safe(doc["id"])
            doc["bank"] = {"etag": etag, "kept": head["LastModified"].isoformat(timespec="seconds")}
            written += _put_doc(OUT + file, doc) if not dry else 0
            rows[doc["id"]] = {"row": B.index_row(doc, file)}
        imf = {"read": True, "indicators": len(docs), "skipped": len(skipped), "published": (hdr.get("publication_date") or "")[:10], "flow": hdr.get("flow")}
        if docs:
            st["imf"], st["imf_etag"], st["imf_head"] = rows, etag, {"published": (hdr.get("publication_date") or "")[:10], "updated": (hdr.get("update_date") or "")[:10], "flow": hdr.get("flow"),
                                                                    "kept": head["LastModified"].isoformat(timespec="seconds"), "skipped": skipped}

    changed = bool(done or imf["read"])
    rows = [v["row"] for _, v in sorted(st["wb"].items()) if v.get("row")] + [v["row"] for _, v in sorted(st["imf"].items()) if v.get("row")]
    left = waiting - done
    out = {"version": B.VERSION, "bank_indicators": len(bank), "waiting": waiting, "converted": done, "left": left, "empty": empty, "errors": errors, "to_try_again": again, "imf": imf, "indexed": len(rows),
           "wb_indexed": sum(1 for r in rows if r[0] == "wb"), "imf_indexed": sum(1 for r in rows if r[0] == "imf"), "bytes_written": written, "changed": changed, "seconds": round(time.time() - started, 1)}
    if dry:
        out["dry_run"] = True
        print("DRY RUN, nothing written: %s" % json.dumps(out))
        return out
    if changed:
        st["places"], st["updated_at"] = places, now
        index = {"schema": B.SCHEMA, "version": B.VERSION, "engine": "justhodl-world-data", "generated_at": now,
                 "counts": {"indicators": len(rows), "wb": out["wb_indexed"], "imf": out["imf_indexed"], "wb_in_bank": len(bank), "wb_left": left,
                            "wb_without_a_figure": sum(1 for v in st["wb"].values() if v.get("empty")), "wb_unreadable": sum(1 for v in st["wb"].values() if v.get("error"))},
                 "sources": {"wb": {"bank": WB_BANK, "name": "World Bank Open Data"}, "imf": dict(st.get("imf_head") or {}, bank=IMF_FILE, name="IMF World Economic Outlook")},
                 "imf_recoded": B.IMF_RECODE, "places": places, "featured": B.featured(rows), "list": {"key": LIST_KEY, "cols": B.INDEX_COLS, "rows": len(rows)},
                 "rules": {
                     "figures": "Every figure is the provider's own, as its file prints it. A period without a figure stays empty: nothing is carried forward or estimated.",
                     "economies": "An economy is a row the World Bank gives a region to. Its aggregates (World, regions, income groups) and the IMF's country groups are kept apart and never coloured.",
                     "imf": "The IMF's World Economic Outlook carries projections: its documents say from which year. National-currency series cannot be compared across countries.",
                     "freshness": "A document is rewritten only when the bank's file changed.",
                 }}
        _put_doc(LIST_KEY, {"schema": B.SCHEMA, "generated_at": now, "cols": B.INDEX_COLS, "rows": rows})
        _put_doc(INDEX_KEY, index)
        s3.put_object(Bucket=S3_BUCKET, Key=STATE_KEY, Body=gzip.compress(json.dumps(st, separators=(",", ":")).encode("utf-8"), 6, mtime=0), ContentType="application/gzip")
    print("%s %s" % ("DONE" if changed else "UNCHANGED", json.dumps(out)))
    return out
