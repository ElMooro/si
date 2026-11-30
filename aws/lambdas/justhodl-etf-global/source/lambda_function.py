"""justhodl-etf-global - ETF Global's own files, from AWS Data Exchange.

Khalid subscribed the account to ETF Global's three free products on 2026-11-30 (daily fund flows, constituents, fund
profiles - "ETF ... - US Listed - 2017 to Present"): the feed Massive resold, straight from its publisher. This engine
is the one on this side that may read it (the role's inline policy dataexchange-entitled-read: reading and export
jobs, nothing else); the ops runner may not, by the sealed guardrails.

0.1.0 LOOKS ONLY. Event {"probe": true} (the only one it answers) asks Data Exchange what the account is entitled to
and returns, writing nothing:
  * the data sets, by product, in each region asked
  * each data set's revisions - how many, the oldest, the newest: is the feed current?
  * the newest revision's files: names, sizes, how they are reached
  * the head of the newest files: the column NAMES and two rows without any identifier; for a year-to-date file the
    dates in its last lines
It has no schedule. The keeping of the files and the schedule come with 1.0.0, once what is there has been seen.
A signed address is never returned or logged; no identifier of a security leaves this function.
"""
from collections import Counter
import json
import os
import re
import time
import urllib.error
import urllib.request

import boto3
from botocore.exceptions import ClientError

import eg_read as R

ENGINE = "justhodl-etf-global"
REGIONS = tuple(os.environ.get("ADX_REGIONS", "us-east-1,us-east-2,us-west-2,eu-west-1").split(","))
PEEK = 262144                    # bytes read from an end of a file
BUDGET_S = 480


def entitled(region):
    """[data set] the account is entitled to in a region, or the error code Data Exchange answered."""
    dx = boto3.client("dataexchange", region_name=region)
    out, token = [], None
    try:
        while True:
            kw = {"Origin": "ENTITLED", "MaxResults": 25}
            if token:
                kw["NextToken"] = token
            page = dx.list_data_sets(**kw)
            out += page.get("DataSets") or []
            token = page.get("NextToken")
            if not token:
                return out, None
    except ClientError as exc:
        return [], exc.response.get("Error", {}).get("Code")
    except Exception as exc:                         # noqa: BLE001
        return [], type(exc).__name__


def revisions(dx, data_set_id, pages=60):
    out, token, n = [], None, 0
    while n < pages:
        kw = {"DataSetId": data_set_id, "MaxResults": 200}
        if token:
            kw["NextToken"] = token
        page = dx.list_data_set_revisions(**kw)
        out += page.get("Revisions") or []
        token = page.get("NextToken")
        n += 1
        if not token:
            break
    out.sort(key=lambda x: str(x.get("CreatedAt")))
    return out, bool(token)


def assets_of(dx, data_set_id, revision_id, cap=2000):
    out, token = [], None
    while True:
        kw = {"DataSetId": data_set_id, "RevisionId": revision_id, "MaxResults": 200}
        if token:
            kw["NextToken"] = token
        page = dx.list_revision_assets(**kw)
        out += page.get("Assets") or []
        token = page.get("NextToken")
        if not token or len(out) >= cap:
            return out


def size_of(asset):
    return ((asset.get("AssetDetails") or {}).get("S3SnapshotAsset") or {}).get("Size") or 0


def peek(dx, data_set_id, revision_id, asset, tail=False):
    """(bytes or None, why not): an end of a snapshot file, through an export job's signed address. The address is
    used here and nowhere else: it is not returned, kept or logged."""
    job = dx.create_job(Type="EXPORT_ASSET_TO_SIGNED_URL", Details={"ExportAssetToSignedUrl": {"AssetId": asset["Id"], "DataSetId": data_set_id, "RevisionId": revision_id}})
    dx.start_job(JobId=job["Id"])
    url = None
    for _ in range(30):
        j = dx.get_job(JobId=job["Id"])
        if j.get("State") == "COMPLETED":
            url = ((j.get("Details") or {}).get("ExportAssetToSignedUrl") or {}).get("SignedUrl")
            break
        if j.get("State") in ("ERROR", "CANCELLED", "TIMED_OUT"):
            return None, "the export job ended %s" % j.get("State")
        time.sleep(1.0)
    if not url:
        return None, "no address in time"
    size = size_of(asset)
    span = "bytes=%d-%d" % (max(0, size - PEEK), size - 1) if tail and size > PEEK else "bytes=0-%d" % (PEEK - 1)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"Range": span}), timeout=60) as resp:
            return resp.read(), None
    except urllib.error.HTTPError as exc:
        return None, "HTTP %d" % exc.code
    except Exception as exc:                         # noqa: BLE001 - never the exception's text: it can carry the address
        return None, type(exc).__name__


def head_of(dx, d, rev, asset, with_tail):
    """What the start of a file says: its column names (or that it has none), two rows without identifiers, and for a
    year-to-date file the dates in its last lines."""
    out = {"file": str(asset.get("Name"))[:90], "bytes": size_of(asset)}
    try:
        raw, why = peek(dx, d["Id"], rev["Id"], asset)
    except ClientError as exc:
        raw, why = None, exc.response.get("Error", {}).get("Code")
    if raw is None:
        out["not_read"] = why
        return out
    out["wrapped"] = "gzip" if raw[:2] == b"\x1f\x8b" else "zip" if raw[:2] == b"PK" else "plain"
    rows, delim = R.rows_of(R.as_text(raw))
    if not rows:
        out["not_read"] = "no line in its first part"
        return out
    out["split_by"], out["columns"] = delim, len(rows[0])
    names = rows[0] if R.is_names(rows[0]) else None
    if names:
        out["names"] = [str(c)[:40] for c in names][:120]
        out["identifier_columns"] = [str(c)[:40] for c in names if R.SECRET_COL.search(str(c))]
    else:
        out["names"] = None
        out["first_line_kinds"] = ["id" if R.id_shaped(v) else "date" if R.DATE.match(str(v).strip()) else "number" if re.fullmatch(r"-?[\d.,]+", str(v).strip()) else "text" for v in rows[0]][:60]
    out["rows"] = [R.safe_row(names, row) for row in rows[1 if names else 0:][:2]]
    out["dates_at_its_start"] = dict(sorted(R.dates_in(rows[1 if names else 0:]).items())[:4])
    if with_tail and out["wrapped"] == "plain" and size_of(asset) > PEEK:
        try:
            raw_t, why_t = peek(dx, d["Id"], rev["Id"], asset, tail=True)
        except ClientError as exc:
            raw_t, why_t = None, exc.response.get("Error", {}).get("Code")
        if raw_t is not None:
            rows_t, _d = R.rows_of(raw_t.decode("utf-8", "replace"), drop_first=True)
            out["dates_at_its_end"] = dict(sorted(R.dates_in(rows_t).items())[-6:])
        else:
            out["end_not_read"] = why_t
    elif with_tail:
        out["dates_at_its_start_only"] = True
    return out


def probe(event):
    t0 = time.time()
    out = {"engine": ENGINE, "version": R.VERSION, "probe": True, "writes": "nothing", "regions": {}, "data_sets": []}
    found = []
    for region in REGIONS:
        sets, err = entitled(region)
        out["regions"][region] = err or len(sets)
        found += [(region, d) for d in sets]
    out["entitled"] = len(found)
    products = Counter()
    for region, d in sorted(found, key=lambda x: str(x[1].get("Name"))):
        dx = boto3.client("dataexchange", region_name=region)
        pid = (d.get("OriginDetails") or {}).get("ProductId")
        products[pid] += 1
        item = {"name": str(d.get("Name"))[:80], "kind": d.get("AssetType"), "region": region, "product": pid, "made": str(d.get("CreatedAt"))[:10], "changed": str(d.get("UpdatedAt"))[:10]}
        try:
            revs, more = revisions(dx, d["Id"])
        except ClientError as exc:
            item["revisions_not_listed"] = exc.response.get("Error", {}).get("Code")
            out["data_sets"].append(item)
            continue
        item.update(revisions=len(revs), more_revisions=more, first=str(revs[0].get("CreatedAt"))[:10] if revs else None, newest=str(revs[-1].get("CreatedAt"))[:16] if revs else None,
                    newest_five=[str(x.get("CreatedAt"))[:10] for x in revs[-5:]], newest_note=str((revs[-1].get("Comment") if revs else "") or "")[:100])
        if revs:
            try:
                assets = assets_of(dx, d["Id"], revs[-1]["Id"])
            except ClientError as exc:
                item["files_not_listed"] = exc.response.get("Error", {}).get("Code")
                out["data_sets"].append(item)
                continue
            ordered = sorted(assets, key=lambda a: str(a.get("Name")))
            item.update(files=len(assets), files_by_kind=dict(Counter(a.get("AssetType") for a in assets)), files_bytes=sum(size_of(a) for a in assets),
                        file_names=[(str(a.get("Name"))[:70], size_of(a)) for a in ordered[:3] + (ordered[-4:] if len(ordered) > 3 else [])])
            acc = next(((a.get("AssetDetails") or {}).get("S3DataAccessAsset") for a in assets if (a.get("AssetDetails") or {}).get("S3DataAccessAsset")), None)
            if acc:
                item["read_in_place"] = {"key_prefixes": [str(p)[:60] for p in (acc.get("KeyPrefixes") or [])[:4]], "keys": len(acc.get("Keys") or []), "access_point_given": bool(acc.get("S3AccessPointAlias"))}
            snaps = [a for a in ordered if a.get("AssetType") == "S3_SNAPSHOT"]
            if snaps and time.time() - t0 < BUDGET_S and event.get("heads", True):
                small = bool(re.search(r"header", item["name"], re.I))
                item["heads"] = [head_of(dx, d, revs[-1], a, with_tail=not small) for a in (snaps[:8] if small else snaps[-1:])]
        out["data_sets"].append(item)
    out["products"] = dict(products)
    out["seconds"] = round(time.time() - t0, 1)
    return out


def lambda_handler(event, context):
    event = event or {}
    if not event.get("probe"):
        out = {"engine": ENGINE, "version": R.VERSION, "ok": False, "nothing_done": "0.1.0 answers only {\"probe\": true}: it looks at what Data Exchange holds and writes nothing"}
    else:
        out = probe(event)
        out["ok"] = bool(out.get("entitled"))
    print(json.dumps({k: v for k, v in out.items() if k != "data_sets"}, default=str)[:3000])
    return out
