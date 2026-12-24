"""storage_writers.py - v1.7.0: who really filled the bucket on one day (Khalid, 2026-12-24: "Yes, change it").

Until v1.6.1 the storage fuse held the most EXPENSIVE engine of the day (Lambda cost).  On 2026-12-22 that was the
symbol directory, while the search index builder had written two thirds of the new files.  Now the fuse reads the
bucket's own access logs for that day, counts what each writer added, and holds the engine that did it.

How the day is measured
  * S3 delivers 500-700 thousand small log files a day; a burst sits in a few big ones, so a uniform sample misses it
    (ops 17100 read 55 thousand writes where there were 148 thousand).  Priority sampling (Duffield, Lund, Thorup 2007):
    file i of size s gets priority s/u, the K highest are read, and each counts max(1, tau/s) times, tau being the
    (K+1)th priority.  The estimate is unbiased, whatever the sizes.
  * files added = successful uploads and copies + delete markers (a delete keeps the file and adds a marker).
  * a file already at its 10 old copies gains nothing from one more rewrite (the lifecycle rule drops the oldest), so a
    few of each leading writer's files are looked at and its count is scaled by the share that really adds a row.

Who is held (`choose`): only an engine whose own part of the day is at least `min_share`; never an exempt one, never
one already held.  A writer that is not an engine (a GitHub workflow, the console) is named and nothing is held for it.
When the day cannot be measured the caller falls back to the old rule.  Pure except `measure`, whose S3 client is given.
"""
import concurrent.futures as cf
import heapq
import random
import re
import threading
import time
from urllib.parse import unquote

LINE = re.compile(r'^\S+ \S+ \[[^\]]+\] \S+ (\S+) \S+ (\S+) (\S+) (?:"([^"]*)"|-) (\S+) \S+ (\S+) (\S+) ')     # a batch delete's lines carry a bare - for the address
ADDS = ("REST.PUT.OBJECT", "REST.COPY.OBJECT", "REST.POST.UPLOAD")      # POST.UPLOAD = a multipart upload completed
MARKS = ("REST.DELETE.OBJECT", "BATCH.DELETE.OBJECT")
OPS = ADDS + MARKS
HINTS = (".PUT.OBJECT ", ".COPY.OBJECT ", ".POST.UPLOAD ", ".DELETE.OBJECT ")
CAPPED_AT = 11                    # the current copy + the 10 old ones the lifecycle rule keeps
KEEP_KEYS = 24
MIN_PARTS = 4                     # of the 16 parts of a day's log list
MIN_FILES = 200                   # fewer log files read than this is no measurement


def writer_of(requester):
    """-> (kind, name): an assumed role's session name is the function's name; a user is a workflow or a person.
    The event becomes a public GitHub issue, so only our own workflows' user is named."""
    if ":assumed-role/" in requester:
        parts = requester.split("/")
        return "role", parts[-1]
    if ":user/" in requester:
        name = requester.split("/")[-1]
        return "user", name if name.startswith("github-actions") else "an AWS user"
    return "other", "another AWS identity"


def parse(text):
    """Yields (kind, name, key, rows, bytes) for every write or delete that succeeded."""
    for line in text.splitlines():
        if not any(h in line for h in HINTS):
            continue
        m = LINE.match(line)
        if not m or m.group(2) not in OPS or not m.group(5).startswith("2"):
            continue
        op, key = m.group(2), unquote(m.group(3))
        if op in MARKS and "versionid=" in (m.group(4) or "").lower():
            continue                                             # takes one old copy away, adds no marker
        size = int(m.group(7)) if op in ADDS and m.group(7).isdigit() else 0
        kind, name = writer_of(m.group(1))
        yield kind, name, key, 1, size


class Sampler:
    """The K log files with the highest size/u, and tau, the next priority."""
    def __init__(self, k, rng=None):
        self.k, self.rng, self.heap, self.n, self.bytes = k, rng or random.Random(), [], 0, 0

    def add(self, key, size):
        self.n += 1
        self.bytes += size
        item = (max(size, 1) / (1.0 - self.rng.random()), key, max(size, 1))
        if len(self.heap) <= self.k:
            heapq.heappush(self.heap, item)
        elif item[0] > self.heap[0][0]:
            heapq.heapreplace(self.heap, item)

    def picked(self):
        """[(key, weight)]"""
        if len(self.heap) <= self.k:
            return [(k, 1.0) for _p, k, _s in self.heap]
        tau = self.heap[0][0]
        return [(k, max(1.0, tau / s)) for p, k, s in self.heap if (p, k) != (self.heap[0][0], self.heap[0][1])]


class Tally:
    def __init__(self, rng=None):
        self.rng, self.rows = rng or random.Random(), {}

    def add(self, text, weight):
        for kind, name, key, rows, size in parse(text):
            t = self.rows.setdefault((kind, name), {"files": 0.0, "bytes": 0.0, "keys": []})
            t["files"] += rows * weight
            t["bytes"] += size * weight
            heapq.heappush(t["keys"], (self.rng.random() ** (1.0 / weight), key))
            if len(t["keys"]) > KEEP_KEYS:
                heapq.heappop(t["keys"])


def table(tally, scale=1.0, new_share=None):
    """[{writer, kind, files, gb, new_share}] with files and gb being what was ADDED, largest file count first."""
    out = []
    for (kind, name), t in tally.rows.items():
        s = (new_share or {}).get((kind, name), 1.0)
        out.append({"writer": name, "kind": kind, "writes": int(round(t["files"] * scale)), "files": int(round(t["files"] * scale * s)),
                    "gb": round(t["bytes"] * scale * s / 1024.0 ** 3, 2), "new_share": round(s, 2)})
    return sorted(out, key=lambda x: (-x["files"], -x["gb"], x["writer"]))


ROW = re.compile(r"<Key>([^<]+)</Key>.*?<Size>(\d+)</Size>", re.S)
_http = []


def rows_of(xml):
    """A ListObjectsV2 answer -> ([(key, size)], more to come)."""
    return [(k, int(n)) for k, n in ROW.findall(xml)], "<IsTruncated>true</IsTruncated>" in xml


def list_page(s3, bucket, prefix, after):
    """One page of a list, read with a pattern instead of the SDK's XML parser: the governor runs on a third of a CPU,
    where parsing a day's 700 pages the usual way took over 4 minutes (ops 17106)."""
    kw = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": 1000}
    if after:
        kw["StartAfter"] = after
    if not hasattr(s3, "generate_presigned_url"):
        r = s3.list_objects_v2(**kw)
        return [(o["Key"], o["Size"]) for o in r.get("Contents") or []], bool(r.get("IsTruncated"))
    if not _http:
        import urllib3
        _http.append(urllib3.PoolManager(maxsize=12, retries=urllib3.Retry(4, backoff_factor=0.4, status_forcelist=(429, 500, 502, 503, 504)),
                                         timeout=urllib3.Timeout(connect=10, read=30)))
    r = _http[0].request("GET", s3.generate_presigned_url("list_objects_v2", Params=kw, ExpiresIn=300))
    if r.status != 200:
        raise RuntimeError("list answered %d" % r.status)            # never the address: it carries a signature
    return rows_of(r.data.decode("utf-8", "replace"))


def measure(s3, live, day, account, region, k=3000, budget_s=420.0, workers=24, clock=time.monotonic, rng=None):
    """-> {ok, day, reason, log_files, read, writers: [...], total_files, total_gb}; never raises."""
    t0 = clock()
    out = {"ok": False, "day": day, "reason": None, "log_files": 0, "read": 0, "writers": [], "total_files": 0, "total_gb": 0.0}
    try:
        lg = s3.get_bucket_logging(Bucket=live).get("LoggingEnabled") or {}
        if not lg.get("TargetBucket"):
            return dict(out, reason="the bucket keeps no access log")
        bucket = lg["TargetBucket"]
        base = "%s%s/%s/%s/%s/%s-00-00-00-" % (lg.get("TargetPrefix") or "", account, region, live, day.replace("-", "/"), day)
        sampler, lock, done = Sampler(k, rng), threading.Lock(), []

        def list_one(h):
            rows, after = [], None
            while True:
                if clock() - t0 > budget_s * 0.5:
                    return
                page, more = list_page(s3, bucket, base + h, after)
                rows += page
                if not more or not page:
                    break
                after = page[-1][0]
            with lock:
                done.append(h)
                for key, size in rows:
                    sampler.add(key, size)
        # names end in random hex, so each of the 16 parts is itself a fair sample of the day: a list cut short by the
        # clock is still used when at least MIN_PARTS parts are whole
        with cf.ThreadPoolExecutor(max_workers=6) as ex:
            list(ex.map(list_one, "0123456789ABCDEF"))
        out.update(log_files=sampler.n, parts=len(done))
        if len(done) < MIN_PARTS:
            return dict(out, reason="the day's log list was not read in time (%d of 16 parts missing)" % (16 - len(done)))
        if not sampler.n:
            return dict(out, reason="no access log for %s" % day)
        picked = sampler.picked()
        (rng or random).shuffle(picked)                          # a read cut short by the clock is still a fair sample
        tally, bad = Tally(rng), []

        def read_one(item):
            if clock() - t0 > budget_s * 0.9:
                return
            try:
                text = s3.get_object(Bucket=bucket, Key=item[0])["Body"].read().decode("utf-8", "replace")
            except Exception as e:  # noqa: BLE001
                bad.append(type(e).__name__)
                return
            with lock:
                tally.add(text, item[1])
                out["read"] += 1
        with cf.ThreadPoolExecutor(max_workers=workers) as ex:
            list(ex.map(read_one, picked))
        if out["read"] < min(MIN_FILES, len(picked)) or len(bad) > 0.05 * len(picked):
            return dict(out, reason="only %d of %d log files could be read%s" % (out["read"], len(picked), " (%s)" % bad[0] if bad else ""))
        scale = len(picked) / float(out["read"]) * 16.0 / len(done)
        share = {}
        for row in lead(table(tally, scale)):
            who = (row["kind"], row["writer"])
            if clock() - t0 < budget_s:
                share[who] = adding_share(s3, live, [key for _p, key in tally.rows[who]["keys"]])
        rows = table(tally, scale, share)
        return dict(out, ok=bool(rows), reason=None if rows else "no write in the log", writers=rows[:12], secs=round(clock() - t0, 1),
                    total_files=sum(x["files"] for x in rows), total_gb=round(sum(x["gb"] for x in rows), 2))
    except Exception as e:  # noqa: BLE001 - the caller falls back to the cost rule
        code = getattr(e, "response", {}).get("Error", {}).get("Code") if hasattr(e, "response") else None
        return dict(out, reason="the access log could not be read (%s)" % (code or (str(e) if isinstance(e, RuntimeError) else type(e).__name__)))


def reachable(s3, live):
    """'readable', or why the access log cannot be read (then a trip falls back to the cost rule)."""
    try:
        lg = s3.get_bucket_logging(Bucket=live).get("LoggingEnabled") or {}
        if not lg.get("TargetBucket"):
            return "the bucket keeps no access log"
        got = s3.list_objects_v2(Bucket=lg["TargetBucket"], Prefix=lg.get("TargetPrefix") or "", MaxKeys=1).get("Contents") or []
        if not got:
            return "the access log is empty"
        s3.get_object(Bucket=lg["TargetBucket"], Key=got[0]["Key"])["Body"].read()
        s3.list_object_versions(Bucket=live, Prefix="index.html", MaxKeys=1)
        return "readable"
    except Exception as e:  # noqa: BLE001
        return "%s: %s" % (type(e).__name__, str(e)[:120])


def lead(rows, n=8):
    """The writers worth a closer look: the largest by files and by size."""
    by_size = sorted(rows, key=lambda x: -x["gb"])[:n // 2]
    return rows[:n] + [x for x in by_size if x not in rows[:n]]


def adding_share(s3, live, keys):
    """The part of a writer's files that gain a row from one more write; 1.0 when it cannot be told."""
    def one(key):
        try:
            r = s3.list_object_versions(Bucket=live, Prefix=key, MaxKeys=40)
        except Exception:  # noqa: BLE001
            return None
        return sum(1 for x in (r.get("Versions") or []) + (r.get("DeleteMarkers") or []) if x.get("Key") == key)
    with cf.ThreadPoolExecutor(max_workers=8) as ex:
        got = [n for n in ex.map(one, sorted(set(keys))) if n]
    return sum(1 for n in got if n < CAPPED_AT) / float(len(got)) if got else 1.0


def basis_of(assessment, cfg):
    """'files' or 'gb': the measure that went furthest past its own report line that day."""
    files = (assessment.get("delta_objects") or 0) / float(cfg["storage_objects_warn"])
    size = max((assessment.get("delta_gb") or 0) / float(cfg["storage_warn_gb"]), (assessment.get("delta_pct") or 0) / float(cfg["storage_warn_pct"]))
    return "gb" if size > files else "files"


def choose(measured, basis, engines, exempt, held, n, min_share):
    """engines: names that are real functions.  -> (names to hold, [{writer, kind, share, files, gb, verdict}])."""
    total = float(measured.get("total_gb" if basis == "gb" else "total_files") or 0)
    rows, picks = sorted(measured.get("writers") or [], key=lambda x: -x[basis]), []
    seen = []
    for x in rows[:8]:
        share = x[basis] / total if total else 0.0
        engine = x["kind"] == "role" and x["writer"] in engines
        if share < min_share:
            verdict = "below %d%%" % round(100 * min_share)
        elif not engine:
            verdict = "not an engine"
        elif x["writer"] in held:
            verdict = "already held"
        elif x["writer"] in exempt:
            verdict = "exempt"
        elif len(picks) >= n:
            verdict = "next in line"
        else:
            verdict = "hold"
            picks.append(x["writer"])
        seen.append({"writer": x["writer"], "kind": "engine" if engine else x["kind"], "share": round(share, 3), "files": x["files"],
                     "gb": x["gb"], "writes": x["writes"], "verdict": verdict})
    return picks, seen


def sentence(row, basis):
    what = "%.0f GB" % row["gb"] if basis == "gb" else "%s files" % "{:,}".format(row["files"])
    return "%s: %s, %d%% of the day (%s)" % (row["writer"], what, round(100 * row["share"]), row["verdict"])
