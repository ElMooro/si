"""A chart lookup may not run for minutes, nor be repeated right after it failed (2026-12-25).

That morning this engine cost about $11 in three hours and the spending guard stopped it.  Hundreds of European Central Bank series were opened one
after another; the ECB's own service stopped answering, and each lookup then unpacked every yearly file of its dataset in full (up to 6 GB of memory,
two to four minutes, often ending without an answer).  Nothing remembered the failure, so the next opening paid for it again.

Three limits, put in place at the entry point (the engine's own file belongs to other lanes' ledgers and is not edited):
  - ecb:          the ECB's service gets one try of 12 s; when it does not answer it is left alone for five minutes.  The stored yearly files are then read
                  line by line, so memory stays small, for at most 30 s.  The numbers and their order are what the engine's own reader returns.
  - any lookup:   one /series or /quote request from the web ends after 60 s with a plain message instead of running on.
  - failed ones:  a /series lookup that failed after more than 8 s is remembered for two hours and answered from that note.  &nocache=1 asks again.
"""
import csv
import gzip
import hashlib
import io
import json
import signal
import threading
import time
import urllib.error
import urllib.parse

WEB_LIMIT_S = 60
SLOW_S = 8
KEEP_S = 2 * 3600
ECB_TRY_S = 12
ECB_PAUSE_S = 300
ECB_FILES_S = 30
NOTES = "data/series-cache/_failed/"
_ecb = {"until": 0.0}


class TookTooLong(BaseException):
    """Not an Exception: the lookups catch those and go on to their next source."""


def note_key(sid):
    return NOTES + hashlib.sha1(sid.encode()).hexdigest() + ".json"


def remembered(s3, bucket, sid, now=None):
    try:
        note = json.loads(s3.get_object(Bucket=bucket, Key=note_key(sid))["Body"].read())
        return note["answer"] if note.get("id") == sid and (now or time.time()) - note["at"] < KEEP_S else None
    except Exception:  # noqa: BLE001 - no note, or not readable: look it up
        return None


def remember(s3, bucket, sid, answer, seconds):
    if seconds < SLOW_S or not sid:
        return False
    try:
        s3.put_object(Bucket=bucket, Key=note_key(sid), ContentType="application/json", CacheControl="no-store",
                      Body=json.dumps({"id": sid, "at": time.time(), "seconds": round(seconds, 1), "answer": answer}).encode())
        return True
    except Exception:  # noqa: BLE001
        return False


def rows_of(lines, want, until, clock=time.time):
    """(date, value) rows and labels of one series, from the text lines of an ECB file.  A file is sorted by series, so reading stops after it."""
    head = next(csv.reader([next(lines, b"").decode("utf-8", "replace")]), [])
    ix = {h: i for i, h in enumerate(head)}
    ki, ti, vi = ix.get("KEY"), ix.get("TIME_PERIOD"), ix.get("OBS_VALUE")
    if ki is None or ti is None or vi is None:
        return [], {}
    obs, meta, mark, n = [], {}, want.encode(), 0
    for line in lines:
        n += 1
        if n % 20000 == 0 and clock() > until:
            raise TimeoutError("the stored ECB files took longer than %d s" % ECB_FILES_S)
        if mark not in line:
            if obs:
                break
            continue
        p = next(csv.reader(io.StringIO(line.decode("utf-8", "replace"))), [])
        if len(p) <= max(ti, vi, ki) or p[ki] != want:
            continue
        obs.append((p[ti], p[vi]))
        if not meta:
            meta = {f: p[ix[f]] for f in ("TITLE", "TITLE_COMPL", "UNIT", "UNIT_MEASURE", "FREQ") if f in ix and ix[f] < len(p)}
    return obs, meta


def ecb_reader(lf):
    """The engine's r_ecb with limits (same answer: rows, name, unit, source line)."""
    def r_ecb(sid, rest, d):
        flow, _, key = rest.partition(":")
        flow = flow.upper()
        if not key:
            raise ValueError("ecb needs FLOW:KEY")
        skey = key[len(flow) + 1:] if key.upper().startswith(flow + ".") else key
        obs, meta, src = [], {}, None
        if time.time() < _ecb["until"]:
            src = "api-paused"
        else:
            try:
                b, _, _ = lf._http("https://data-api.ecb.europa.eu/service/data/%s/%s?format=csvdata" % (flow, urllib.parse.quote(skey)), timeout=ECB_TRY_S, retries=0)
                obs, meta = lf._parse_ecb_csv(b.decode("utf-8", "replace"))
                src = "ecb-api"
            except Exception as e:  # noqa: BLE001
                src = "api-failed:" + str(e)[:60]
                if not (isinstance(e, urllib.error.HTTPError) and e.code in (400, 404)):      # it said no to this id: the service itself is fine
                    _ecb["until"] = time.time() + ECB_PAUSE_S
        if not obs:
            files = sorted(o["Key"] for o in lf._list("data/warm/ecb/data/" + flow) if o["Key"].rsplit("/", 1)[-1].split("__")[0].split(".")[0] == flow and o["Key"].endswith(".dat.gz"))
            want = key if key.upper().startswith(flow + ".") else flow + "." + key
            until = time.time() + ECB_FILES_S
            for fk in files:
                try:
                    body = lf.s3.get_object(Bucket=lf.BUCKET, Key=fk)["Body"]
                    with gzip.GzipFile(fileobj=io.BufferedReader(_Raw(body), 1 << 20)) as z:
                        o2, m2 = rows_of(iter(z.readline, b""), want, until)
                    obs.extend(o2)
                    meta = meta or m2
                except TimeoutError:
                    raise
                except Exception:  # noqa: BLE001
                    continue
            src = (src + " -> " if src else "") + "warehouse:ecb raw (%d slices)" % len(files)
        name = meta.get("TITLE_COMPL") or meta.get("TITLE") or lf.label_key("ecb", flow, skey) or (d[lf.D_TITLE] if d else None) or (flow + " · " + skey)
        return lf._result(sid, "ecb", obs, name=name, unit=meta.get("UNIT") or meta.get("UNIT_MEASURE"), freq=meta.get("FREQ") or skey.split(".")[0], source=src,
                          extra={"flow": flow, "key": skey, "source_url": "https://data.ecb.europa.eu/data/datasets/%s/%s.%s" % (flow, flow, skey)})
    return r_ecb


class _Raw(io.RawIOBase):
    def __init__(self, body):
        self.body = body

    def readable(self):
        return True

    def readinto(self, b):
        got = self.body.read(len(b))
        b[:len(got)] = got
        return len(got)


def _answer(sid, text):
    return {"statusCode": 504, "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*", "Cache-Control": "no-store"},
            "body": json.dumps({"id": sid, "obs": [], "quotes": {}, "error": text, "alternatives": []})}


def guarded(handler, s3, bucket, limit=WEB_LIMIT_S):
    """The engine's handler with the time limit and the notes, for /series and /quote requests from the web only."""
    def run(event, context):
        path = str((event or {}).get("rawPath") or "").rstrip("/") if isinstance(event, dict) else ""
        if path not in ("/series", "/quote"):
            return handler(event, context)
        qs = event.get("queryStringParameters") or {}
        sid = (qs.get("id") or "").strip() if path == "/series" else ""
        if sid and qs.get("nocache") != "1":
            old = remembered(s3, bucket, sid)
            if old:
                return old
        t0, timed = time.time(), threading.current_thread() is threading.main_thread()

        def ring(_n, _f):
            raise TookTooLong()
        before = signal.signal(signal.SIGALRM, ring) if timed else None
        try:
            if timed:
                signal.setitimer(signal.ITIMER_REAL, limit)
            out = handler(event, context)
        except TookTooLong:
            out = _answer(sid, "The source took longer than %d seconds. Try again later." % limit)
        finally:
            if timed:
                signal.setitimer(signal.ITIMER_REAL, 0)
                signal.signal(signal.SIGALRM, before)
        if sid and isinstance(out, dict) and (out.get("statusCode") or 200) >= 500:
            remember(s3, bucket, sid, out, time.time() - t0)
        return out
    return run


def install(lf):
    lf.RESOLVERS["ecb"] = ecb_reader(lf)
    lf.lambda_handler = guarded(lf.lambda_handler, lf.s3, lf.BUCKET)
    return lf.lambda_handler
