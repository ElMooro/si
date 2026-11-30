#!/usr/bin/env python3
"""ops 7119 - ETF Global on AWS Data Exchange: is the account entitled, what is there, is it current (READ-ONLY probe).

Khalid, 2026-11-30 16:35 ET: he subscribed to ETF Global's three free products (daily fund flows, constituents, fund
profiles) - "make sure everything is good on your end".

This op asks AWS Data Exchange, with the runner's own role, and writes nothing to the warehouse:
  1. who is asking, and whether that role may ask Data Exchange at all
  2. the data sets the account is entitled to (several regions), by product
  3. each data set's revisions: how many, the oldest, the newest - is the feed current?
  4. the newest revisions' assets: names, sizes, how they are reached (a snapshot to export, or S3 read in place)
  5. the head of the newest small files: the column NAMES, and for the flows file the newest dates it holds
It prints names, counts, dates and sizes. It never prints an identifier of a security (a column whose name says CUSIP,
ISIN, SEDOL, FIGI or "identifier" is named and its values are not read out), nor a signed address.
"""
from collections import Counter
from pathlib import Path
import csv
import gzip
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7119_etf_global_data_exchange_probe"
REGIONS = ("us-east-1", "us-east-2", "us-west-2", "eu-west-1", "eu-central-1", "ap-southeast-1")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+|X-Amz-[A-Za-z-]+=|Signature=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"https?://\S+"), "[address]"), (re.compile(r"\b[0-9a-fA-F]{32,}\b"), "[hex]")]
SECRET_COL = re.compile(r"cusip|isin|sedol|figi|\blei\b|identifier|\bid\b", re.I)
ID_SHAPED = re.compile(r"^(?=[A-Z0-9]*\d)[A-Z0-9]{9}$|^[A-Z]{2}[A-Z0-9]{10}$|^[A-Z0-9]{7}$|^BBG[A-Z0-9]{9}$")


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def mb(n):
    return "%.1f MB" % ((n or 0) / 1e6)


def main():
    import boto3
    from botocore.exceptions import ClientError
    from ops_report import report
    fails = []
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7119 - ETF Global on AWS Data Exchange: entitled, what is there, is it current (read-only)")
        # ------------------------------------------------------------------------------------------------ 1. who asks
        r.section("1. Who is asking")
        ident = boto3.client("sts", region_name="us-east-1").get_caller_identity()
        arn = str(ident.get("Arn") or "")
        say("account %s, the runner asks as %s %s" % (ident.get("Account"), "the user" if ":user/" in arn else "the role", arn.split("/")[1] if "/" in arn else "?"))

        # --------------------------------------------------------------------------------------- 2. entitled data sets
        r.section("2. Data sets the account is entitled to")
        found, denied = [], {}
        for region in REGIONS:
            dx = boto3.client("dataexchange", region_name=region)
            try:
                sets, token = [], None
                while True:
                    kw = {"Origin": "ENTITLED", "MaxResults": 25}
                    if token:
                        kw["NextToken"] = token
                    page = dx.list_data_sets(**kw)
                    sets += page.get("DataSets") or []
                    token = page.get("NextToken")
                    if not token:
                        break
                say("%-14s %d entitled data sets" % (region, len(sets)))
                for d in sets:
                    found.append((region, d))
            except ClientError as exc:
                denied[region] = exc.response.get("Error", {}).get("Code")
                say("%-14s not answered: %s" % (region, denied[region]))
            except Exception as exc:             # noqa: BLE001
                denied[region] = type(exc).__name__
                say("%-14s not answered: %s" % (region, denied[region]))
        if denied and not found:
            check(False, "the runner's role may not ask Data Exchange (%s): a permission is to be added before anything can be read" % dict(Counter(denied.values())))
            r.kv(read_only=True, entitled=0, denied=len(denied))
            raise SystemExit(1)
        by_product = {}
        for region, d in found:
            pid = ((d.get("OriginDetails") or {}).get("ProductId")) or "no product named"
            by_product.setdefault(pid, []).append((region, d))
        for pid, lst in by_product.items():
            say("product %s: %d data sets" % (pid, len(lst)))
            for region, d in sorted(lst, key=lambda x: str(x[1].get("Name"))):
                say("    %-44s %-18s %s  made %s, changed %s" % (str(d.get("Name"))[:44], d.get("AssetType"), region, str(d.get("CreatedAt"))[:10], str(d.get("UpdatedAt"))[:10]))
        names = " | ".join(str(d.get("Name")) for _r, d in found)
        check(len(found) >= 3, "the account is entitled to %d data sets" % len(found))
        have = {k: bool(re.search(pat, names, re.I)) for k, pat in (("flows", r"fund\s*flow"), ("constituents", r"constituent"), ("profiles", r"industry|profile"))}
        check(all(have.values()), "all three of ETF Global's products are there: flows %s, constituents %s, profiles %s" % (have["flows"], have["constituents"], have["profiles"]))

        # ------------------------------------------------------------------------------------------- 3 + 4. revisions
        r.section("3. Each data set's revisions and the newest one's files")
        newest_assets = {}
        for region, d in sorted(found, key=lambda x: str(x[1].get("Name"))):
            dx = boto3.client("dataexchange", region_name=region)
            revs, token, pages = [], None, 0
            try:
                while pages < 80:
                    kw = {"DataSetId": d["Id"], "MaxResults": 200}
                    if token:
                        kw["NextToken"] = token
                    page = dx.list_data_set_revisions(**kw)
                    revs += page.get("Revisions") or []
                    token = page.get("NextToken")
                    pages += 1
                    if not token:
                        break
            except ClientError as exc:
                say("%-44s revisions not listed: %s" % (str(d.get("Name"))[:44], exc.response.get("Error", {}).get("Code")))
                continue
            revs.sort(key=lambda x: str(x.get("CreatedAt")))
            if not revs:
                say("%-44s no revision" % str(d.get("Name"))[:44])
                continue
            last = revs[-1]
            say("%-44s %d revisions%s, from %s to %s; the newest five made: %s" % (str(d.get("Name"))[:44], len(revs), " (and more)" if token else "", str(revs[0].get("CreatedAt"))[:10], str(last.get("CreatedAt"))[:16],
                                                                               [str(x.get("CreatedAt"))[:10] for x in revs[-5:]]))
            say("    the newest revision's note: %s; finalized %s; revoked %s" % (str(last.get("Comment") or "")[:120], last.get("Finalized"), last.get("Revoked")))
            assets, token = [], None
            try:
                while True:
                    kw = {"DataSetId": d["Id"], "RevisionId": last["Id"], "MaxResults": 200}
                    if token:
                        kw["NextToken"] = token
                    page = dx.list_revision_assets(**kw)
                    assets += page.get("Assets") or []
                    token = page.get("NextToken")
                    if not token or len(assets) >= 2000:
                        break
            except ClientError as exc:
                say("    its files not listed: %s" % exc.response.get("Error", {}).get("Code"))
                continue
            kinds = Counter(a.get("AssetType") for a in assets)
            sized = [(a.get("Name"), ((a.get("AssetDetails") or {}).get("S3SnapshotAsset") or {}).get("Size")) for a in assets]
            say("    files in it: %d %s; total %s; names %s" % (len(assets), dict(kinds), mb(sum(s or 0 for _n, s in sized)), [(str(n)[:60], mb(s)) for n, s in sorted(sized, key=lambda x: str(x[0]))[-6:]]))
            for a in assets[:2]:
                acc = (a.get("AssetDetails") or {}).get("S3DataAccessAsset")
                if acc:
                    say("    read in place: key prefixes %s, keys %d; an access point is given: %s" % ([str(p)[:60] for p in (acc.get("KeyPrefixes") or [])[:4]], len(acc.get("Keys") or []), bool(acc.get("S3AccessPointAlias"))))
            newest_assets[d.get("Name")] = (region, d, last, assets)
        newest_made = {name: str(v[2].get("CreatedAt"))[:10] for name, v in newest_assets.items()}
        say("the newest revision of each data set: %s" % newest_made)
        current = {name: day for name, day in newest_made.items() if re.search(r"YTD", str(name), re.I)}
        check(bool(current) and all(day >= "2026-11-20" for day in current.values()),
              "the year-to-date data sets are current (a revision in the last ten days): %s" % (current or "no data set named YTD"))

        # ----------------------------------------------------------------------------------------- 5. heads of files
        r.section("5. The head of the newest files (column names; values of identifier columns are not read out)")

        def peek(region, d, rev, asset, tail=False):
            """The first (or last) 256 KB of a snapshot file through a signed address, never printed."""
            dx = boto3.client("dataexchange", region_name=region)
            job = dx.create_job(Type="EXPORT_ASSET_TO_SIGNED_URL", Details={"ExportAssetToSignedUrl": {"AssetId": asset["Id"], "DataSetId": d["Id"], "RevisionId": rev["Id"]}})
            dx.start_job(JobId=job["Id"])
            url = None
            for _ in range(40):
                j = dx.get_job(JobId=job["Id"])
                if j.get("State") == "COMPLETED":
                    url = ((j.get("Details") or {}).get("ExportAssetToSignedUrl") or {}).get("SignedUrl")
                    break
                if j.get("State") in ("ERROR", "CANCELLED", "TIMED_OUT"):
                    return None, "the export job ended %s" % j.get("State")
                time.sleep(1.5)
            if not url:
                return None, "no address in time"
            size = ((asset.get("AssetDetails") or {}).get("S3SnapshotAsset") or {}).get("Size") or 0
            span = "bytes=%d-%d" % (max(0, size - 262144), size - 1) if tail and size > 262144 else "bytes=0-262143"
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"Range": span}), timeout=60) as resp:
                    return resp.read(), None
            except urllib.error.HTTPError as exc:
                return None, "HTTP %d" % exc.code
            except Exception as exc:             # noqa: BLE001
                return None, type(exc).__name__

        def as_text(raw, name):
            if raw[:2] == b"\x1f\x8b":
                try:
                    return gzip.GzipFile(fileobj=io.BytesIO(raw)).read(400000).decode("utf-8", "replace")
                except Exception:                # noqa: BLE001 - a cut gzip stream still gives its first part
                    import zlib
                    return zlib.decompressobj(31).decompress(raw).decode("utf-8", "replace")
            if raw[:2] == b"PK":
                try:
                    zf = zipfile.ZipFile(io.BytesIO(raw))
                    return zf.read(zf.namelist()[0])[:400000].decode("utf-8", "replace")
                except Exception:                # noqa: BLE001
                    return ""
            return raw.decode("utf-8", "replace")

        def show(name, text, tail=False):
            lines = [ln for ln in text.splitlines() if ln.strip()]
            if tail:
                lines = lines[1:]                                   # the first line of a tail is a cut one
            if not lines:
                say("    %s: no line read" % name)
                return None
            delim = "|" if lines[0].count("|") > lines[0].count(",") else ("\t" if lines[0].count("\t") > lines[0].count(",") else ",")
            rows = list(csv.reader(lines[:4000], delimiter=delim))
            head = rows[0]
            say("    %s: %d lines in this part, fields split by %r, %d columns" % (name, len(rows), delim, len(head)))
            return rows

        def safe_row(cols, row):
            out = {}
            for c, v in zip(cols, row):
                if SECRET_COL.search(str(c)) or ID_SHAPED.match(str(v).strip()):
                    continue
                out[str(c)[:28]] = str(v)[:28]
            return out

        headers = {}
        for name, (region, d, rev, assets) in sorted(newest_assets.items()):
            snaps = [a for a in assets if a.get("AssetType") == "S3_SNAPSHOT"]
            if not snaps:
                say("%s: not a snapshot data set (its files are read in place): no head taken here" % name)
                continue
            is_head = bool(re.search(r"header", str(name), re.I))
            pick = sorted(snaps, key=lambda a: str(a.get("Name")))
            targets = pick[:6] if is_head else pick[-1:]
            for a in targets:
                try:
                    raw, why = peek(region, d, rev, a)
                except ClientError as exc:
                    raw, why = None, "the role may not export: %s" % exc.response.get("Error", {}).get("Code")
                if raw is None:
                    say("%s / %s: not read (%s)" % (name, str(a.get("Name"))[:60], why))
                    continue
                text = as_text(raw, a.get("Name"))
                rows = show("%s / %s" % (name, str(a.get("Name"))[:60]), text)
                if not rows:
                    continue
                first = rows[0]
                looks_like_names = sum(1 for c in first if re.search(r"[A-Za-z_]{3,}", c) and not re.search(r"\d{4}-\d\d-\d\d|^\d+(\.\d+)?$", c)) >= 0.7 * len(first)
                if looks_like_names:
                    headers[name] = first
                    say("        column names: %s" % [str(c)[:30] for c in first][:70])
                    for row in rows[1:3]:
                        say("        a row (identifier columns left out): %s" % safe_row(first, row))
                else:
                    say("        no line of names at its top; its first line has %d fields, the first five (identifier-shaped ones left out): %s" % (
                        len(first), [("-" if ID_SHAPED.match(str(v).strip()) else str(v)[:20]) for v in first[:5]]))
                if not is_head and re.search(r"YTD", str(name), re.I):
                    try:
                        raw_t, why_t = peek(region, d, rev, a, tail=True)
                    except ClientError as exc:
                        raw_t, why_t = None, exc.response.get("Error", {}).get("Code")
                    if raw_t is not None and raw_t[:2] not in (b"\x1f\x8b", b"PK"):
                        rows_t = show("%s / %s (its end)" % (name, str(a.get("Name"))[:50]), raw_t.decode("utf-8", "replace"), tail=True)
                        if rows_t:
                            dates = Counter(v for row in rows_t for v in row[:6] if re.fullmatch(r"\d{4}-\d\d-\d\d|\d{1,2}/\d{1,2}/\d{4}|\d{8}", str(v).strip()))
                            say("        dates in its last lines: %s" % dict(sorted(dates.items())[-6:]))
                    elif raw_t is not None:
                        say("        its end is compressed: the dates it holds are read when the whole file is kept")
        r.kv(read_only=True, entitled=len(found), data_sets_with_revisions=len(newest_assets), failed=len(fails))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
