"""s3_live.py - v1.8.0: what the live bucket is costing THIS HOUR, from its own access log (Khalid, 2026-12-24: "make sure ... no
anomaly would ever drive my monthly spending above the $600 max").

Every other brake sees Lambda time or the bill of the day before.  Two things could run up money unseen until the next morning:
an engine in a write loop (a cheap function can make thousands of paid writes a second) and downloads of the public files.  S3
hands over small log files within minutes to a couple of hours, so once an hour the files that ARRIVED since the last look are
sampled and priced.

  * Log file names end in random hex, so one of the 16 name parts is a fair 1/16 of everything: one part (a different one each
    hour) is listed, the files that arrived in the window are priority sampled (storage_writers.Sampler) and scaled by 16.
  * Writes and reads are booked on whoever made them, at list price including the archive copy each write causes.
  * Downloads count only what leaves AWS: requests not made by an engine's role.
  * A log line of one big file (the Windows installer, 145 MB) lies in a log file of a few hundred bytes, so where the sample draws it, it stands for
    hundreds like it: on 2026-12-31 2 GB were reported as 81.  A figure that would raise an alarm is therefore read again with `whole=True`: all 16
    parts, thousands of files, so one line can stand for itself about thirty times at the most (scripts/spend_backstop.py).

Pure except `measure`, whose S3 client is given.  The same file runs in the governor (writes: it holds the engine) and in the
backstop outside AWS (downloads: scripts/spend_backstop.py).
"""
import concurrent.futures as cf
import re
import threading
import time
from datetime import datetime, timedelta, timezone

import storage_writers as sw

LINE = re.compile(r'^\S+ \S+ \[[^\]]+\] (\S+) (\S+) \S+ (\S+) \S+ (?:"[^"]*"|-) (\S+) \S+ (\S+) (\S+) ')
WRITE = ("REST.PUT.OBJECT", "REST.COPY.OBJECT", "REST.POST.UPLOAD", "REST.POST.UPLOADS", "REST.PUT.PART", "REST.COPY.PART", "REST.POST.OBJECT")
FINISHED = ("REST.PUT.OBJECT", "REST.COPY.OBJECT", "REST.POST.UPLOAD", "REST.POST.OBJECT")       # each also makes an archive copy
LISTS = ("REST.GET.BUCKET", "REST.GET.BUCKETVERSIONS", "REST.GET.UPLOADS")
USD_WRITE = 5e-6                    # a PUT / COPY / POST / LIST
USD_ARCHIVE = 5.8e-6                # the archive copy: its own write ($0.005 per 1,000) and the two reads replication makes
USD_READ = 4e-7
USD_GB_OUT = 0.09
ROW = re.compile(r"<Key>([^<]+)</Key>.*?<LastModified>([^<]+)</LastModified>.*?<Size>(\d+)</Size>", re.S)
MIN_FILES = 25


def parse(text):
    """Yields (ip, kind, name, op, ok, bytes sent)."""
    for line in text.splitlines():
        m = LINE.match(line)
        if not m:
            continue
        ip, req, op, code, sent, _size = m.groups()
        kind, name = sw.writer_of(req) if req != "-" else ("public", "public")
        yield ip, kind, name, op, code[:1] in "23", int(sent) if sent.isdigit() else 0


def empty():
    return {"who": {}, "ips": {}, "gb_out": 0.0, "gb_public": 0.0}


def add(t, text, weight):
    for ip, kind, name, op, ok, sent in parse(text):
        if name.startswith("s3-replication"):
            continue                                                 # the archive's own reads are priced into every write
        if kind == "role" or op.startswith(("REST.PUT", "REST.POST", "REST.COPY", "REST.DELETE", "BATCH")) or op in LISTS or kind == "user":
            w = t["who"].setdefault((kind, name), {"writes": 0.0, "reads": 0.0, "usd": 0.0})
            if op in WRITE or op in LISTS:
                w["writes"] += weight
                w["usd"] += weight * (USD_WRITE + (USD_ARCHIVE if ok and op in FINISHED else 0.0))
            elif op.startswith(("REST.GET", "REST.HEAD")):
                w["reads"] += weight
                w["usd"] += weight * USD_READ
        if kind != "role" and sent:
            gb = weight * sent / 1024.0 ** 3
            t["gb_out"] += gb
            if kind == "public":
                t["gb_public"] += gb
            t["ips"][ip] = t["ips"].get(ip, 0.0) + gb


def summary(t, scale, hours):
    who = [{"kind": k, "name": n, "writes": int(v["writes"] * scale), "reads": int(v["reads"] * scale), "usd": round(v["usd"] * scale, 4)}
           for (k, n), v in t["who"].items()]
    who.sort(key=lambda x: (-x["usd"], x["name"]))
    ips = sorted(((ip, gb * scale) for ip, gb in t["ips"].items()), key=lambda x: -x[1])
    out = t["gb_out"] * scale
    return {"hours": round(hours, 2), "who": who[:15], "usd_requests": round(sum(x["usd"] for x in who), 4), "gb_out": round(out, 2),
            "gb_public": round(t["gb_public"] * scale, 2), "usd_out": round(out * USD_GB_OUT, 4),
            "top_ips": [(ip, round(gb, 2)) for ip, gb in ips[:5]]}


def rows_of(xml):
    """A ListObjectsV2 answer -> ([(key, arrived, size)], more to come)."""
    return [(k, m, int(n)) for k, m, n in ROW.findall(xml)], "<IsTruncated>true</IsTruncated>" in xml


def _page(s3, bucket, prefix, after):
    kw = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": 1000}
    if after:
        kw["StartAfter"] = after
    if hasattr(s3, "generate_presigned_url"):
        import urllib3
        if not sw._http:
            sw._http.append(urllib3.PoolManager(maxsize=12, retries=urllib3.Retry(4, backoff_factor=0.4, status_forcelist=(429, 500, 502, 503, 504)),
                                                timeout=urllib3.Timeout(connect=10, read=30)))
        r = sw._http[0].request("GET", s3.generate_presigned_url("list_objects_v2", Params=kw, ExpiresIn=300))
        if r.status != 200:
            raise RuntimeError("list answered %d" % r.status)        # never the address: it carries a signature
        return rows_of(r.data.decode("utf-8", "replace"))
    r = s3.list_objects_v2(**kw)
    return [(o["Key"], o["LastModified"], o["Size"]) for o in r.get("Contents") or []], bool(r.get("IsTruncated"))


def _utc(ts):
    if isinstance(ts, datetime):
        return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(ts).replace("Z", "+00:00"))


def measure(s3, live, since, now, account, region, k=300, budget_s=60.0, workers=16, clock=time.monotonic, rng=None, whole=False):
    """What arrived in the access log in (since, now].  -> {ok, reason, hours, who, usd_requests, gb_out, ...}; never raises.
    whole: every one of the 16 name parts instead of one of them."""
    t0 = clock()
    hours = max((now - since).total_seconds() / 3600.0, 0.01)
    out = {"ok": False, "reason": None, "hours": round(hours, 2), "log_files": 0, "read": 0}
    try:
        lg = s3.get_bucket_logging(Bucket=live).get("LoggingEnabled") or {}
        if not lg.get("TargetBucket"):
            return dict(out, reason="the bucket keeps no access log")
        bucket, parts = lg["TargetBucket"], "0123456789ABCDEF" if whole else "0123456789ABCDEF"[now.hour % 16]
        # a file is named after the day its requests were made: late files of yesterday still arrive in the first hours of a day
        days = sorted({now.date().isoformat(), since.date().isoformat()} | ({(now - timedelta(days=1)).date().isoformat()} if now.hour < 4 else set()))
        sampler = sw.Sampler(k, rng)

        def arrived_in(item):
            day, part = item
            prefix = "%s%s/%s/%s/%s/%s-00-00-00-%s" % (lg.get("TargetPrefix") or "", account, region, live, day.replace("-", "/"), day, part)
            after, found = None, []
            while clock() - t0 <= budget_s * 0.6:
                rows, more = _page(s3, bucket, prefix, after)
                found += [(key, size) for key, arrived, size in rows if since < _utc(arrived) <= now]
                if not more or not rows:
                    return found
                after = rows[-1][0]
            return None                                                  # not read to its end
        with cf.ThreadPoolExecutor(max_workers=min(workers, len(parts))) as ex:
            lists = list(ex.map(arrived_in, [(day, part) for day in days for part in parts]))
        for found in lists:
            for key, size in found or []:
                sampler.add(key, size)
        out["log_files"] = sampler.n
        if None in lists:
            return dict(out, reason="the log list was not read in time")
        if sampler.n < MIN_FILES:
            return dict(out, reason="only %d log files arrived" % sampler.n)
        picked, t, lock, bad = sampler.picked(), empty(), threading.Lock(), []

        def read_one(item):
            if clock() - t0 > budget_s:
                return
            try:
                text = s3.get_object(Bucket=bucket, Key=item[0])["Body"].read().decode("utf-8", "replace")
            except Exception as e:  # noqa: BLE001
                bad.append(type(e).__name__)
                return
            with lock:
                add(t, text, item[1])
                out["read"] += 1
        with cf.ThreadPoolExecutor(max_workers=workers) as ex:
            list(ex.map(read_one, picked))
        if out["read"] < 0.8 * len(picked):
            return dict(out, reason="only %d of %d log files could be read%s" % (out["read"], len(picked), " (%s)" % bad[0] if bad else ""))
        return dict(out, ok=True, **summary(t, 16.0 / len(parts) * len(picked) / out["read"], hours))
    except Exception as e:  # noqa: BLE001 - a check that cannot be made must never stop the governor
        code = getattr(e, "response", {}).get("Error", {}).get("Code") if hasattr(e, "response") else None
        return dict(out, reason="the access log could not be read (%s)" % (code or (str(e) if isinstance(e, RuntimeError) else type(e).__name__)))


def strikes(amounts, rate_line, hard_line, hours, before, now):
    """Two looks in a row above the hourly line, or one above the hard line.  -> ([names that trip], {name: first seen})."""
    trip, watch = [], {}
    for name, amount in amounts.items():
        if amount >= hard_line:
            trip.append(name)
        elif amount / max(hours, 0.5) >= rate_line:
            seen = (before or {}).get(name)
            if seen and 0.5 <= (now - _utc(seen)).total_seconds() / 3600.0 <= 4.0:
                trip.append(name)
            else:
                watch[name] = now.isoformat()
    return sorted(trip, key=lambda n: -amounts[n]), watch
