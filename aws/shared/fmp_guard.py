"""fmp_guard -- one door for every request this system sends to Financial Modeling Prep.

The plan allows 150 GB of answers per rolling 30 days for the whole account. On 2027-01-01 it was spent: every engine was
refused ("Bandwidth Limit Reach"), each asked again on its own, and a few would have published empty tables over good ones.

    import fmp_guard; fmp_guard.install()        # fmp_bankfirst.install() does it for its callers

From then on, for every urllib request of this process to financialmodelingprep.com (any opener, whoever built it):
  * packed answers: gzip is asked for and unpacked here, the caller reads the same bytes as before;
  * one refusal is enough: FMP's bandwidth refusal is written down for the whole fleet (HOLD_KEY). While it stands nobody
    asks FMP; the caller gets the same 429 at once. Every HOLD_S one engine, and only one, tries again; an answer lifts it;
  * nothing good is overwritten with nothing: for 15 minutes after a refusal in this process, a document under data/ that
    would shrink below KEEP_SHARE of the stored one is not written. The stored one stays, with its own date;
  * a count: one log line per burst, "[fmp-guard] use {...}" = calls, bytes over the wire and bytes read, by endpoint.
The daily sum and its alarm: scripts/fmp_use.py, workflow fmp-use.yml.
Without S3 (tests, a role that may not read the marker) every rule but the marker still holds. The key is never printed."""
from __future__ import annotations

import gzip
import io
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.client import HTTPMessage

BUCKET = os.environ.get("FMP_GUARD_BUCKET") or "justhodl-dashboard-live"
HOLD_KEY = "data/warm/fmp/_hold.json"
HOLD_S = 1800                      # one try for the whole fleet every half hour
LOOK_S = 300                       # how long a container trusts what it read of the marker
KEEP_SHARE = 0.7
KEEP_FOR_S = 900
HOST = re.compile(r"^https?://(?:[a-z0-9-]+\.)?financialmodelingprep\.com(?=[/:?#]|$)", re.I)
REFUSAL = b'{"Error Message": "Bandwidth Limit Reach (held: FMP refused this account and is asked again every half hour)"}'
NOT_IN = {"justhodl-fmp-bank"}
_lock = threading.RLock()
_st = {"s3": None, "looked": 0.0, "hold": None, "etag": None, "refused_at": 0.0, "use": {}, "timer": None, "probing": False, "on": False}
KEPT = []


# ---------------------------------------------------------------- the marker ------------------------------------------
def _client():
    if _st["s3"] is None and not (os.environ.get("AWS_LAMBDA_FUNCTION_NAME") or os.environ.get("FMP_GUARD_MARKER") == "1"):
        _st["s3"] = False                  # only an engine reads the fleet's marker: a test on a runner with keys must not
    if _st["s3"] is None:
        try:
            import boto3
            from botocore.config import Config
            _st["s3"] = boto3.client("s3", region_name="us-east-1", config=Config(connect_timeout=3, read_timeout=5, retries={"max_attempts": 2}))
        except Exception:  # noqa: BLE001
            _st["s3"] = False
    return _st["s3"] or None


def _look(now):
    """The marker as stored, at most once per LOOK_S."""
    if now - _st["looked"] < LOOK_S:
        return _st["hold"]
    _st["looked"] = now
    s3 = _client()
    if s3 is None:
        return _st["hold"]
    try:
        got = s3.get_object(Bucket=BUCKET, Key=HOLD_KEY)
        doc = json.loads(got["Body"].read())
        _st["hold"], _st["etag"] = (doc if doc.get("until") else None), got.get("ETag")
    except Exception:  # noqa: BLE001 - no marker, or no right to read it: nothing is held
        _st["hold"], _st["etag"] = None, None
    return _st["hold"]


def _write(doc, claim=False):
    s3 = _client()
    if s3 is None:
        return True
    extra = {"IfMatch": _st["etag"]} if claim and _st["etag"] else {}
    try:
        got = s3.put_object(Bucket=BUCKET, Key=HOLD_KEY, Body=json.dumps(doc).encode(), ContentType="application/json", CacheControl="no-store", **extra)
        _st["etag"] = got.get("ETag")
        return True
    except Exception:  # noqa: BLE001 - another engine took the try first (or no right to write)
        return False


def held(now=None):
    """True while FMP is known to refuse the account. Free to call before every request."""
    now = now or time.time()
    with _lock:
        hold = _look(now)
        return bool(hold) and now < float(hold.get("until") or 0)


def since():
    """ISO time of the first refusal of the present hold, or None."""
    return (_st["hold"] or {}).get("since")


def _may_ask(now):
    """Before a request: False = held. At the end of a hold one process claims the try, the others keep waiting."""
    with _lock:
        hold = _look(now)
        if not hold:
            return True
        if now < float(hold.get("until") or 0):
            return False
        new = {**hold, "until": now + HOLD_S, "tries": int(hold.get("tries") or 0) + 1}
        mine = _write(new, claim=True)
        _st["hold"], _st["looked"], _st["probing"] = new, now, mine
        return mine


def _refused(now):
    with _lock:
        _st["refused_at"] = now
        old = _st["hold"] or {}
        doc = {"until": now + HOLD_S, "since": old.get("since") or time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)), "tries": int(old.get("tries") or 0),
               "by": os.environ.get("AWS_LAMBDA_FUNCTION_NAME", ""), "last": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))}
        if not old or now >= float(old.get("until") or 0) or _st["probing"]:
            _write(doc)
            print("[fmp-guard] FMP refused: the plan's data is used up; nobody asks again for %d minutes" % (HOLD_S // 60))
        _st["hold"], _st["looked"], _st["probing"] = doc, now, False
        _keep_good()


def _answered():
    with _lock:
        if _st["hold"]:
            print("[fmp-guard] FMP answers again (refused since %s)" % _st["hold"].get("since"))
            _write({"until": 0, "since": None, "ended": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "was_since": _st["hold"].get("since")})
            _st["hold"], _st["probing"] = None, False


# ---------------------------------------------------------------- the count -------------------------------------------
def _endpoint(url):
    path = urllib.parse.urlsplit(url).path.strip("/")
    path = path[7:] if path.startswith("stable/") else path
    return "/".join(p for p in path.split("/")[:2] if re.match(r"^[a-z][a-z0-9_-]{2,}$", p)) or "other"


def _count(url, wire, raw):
    with _lock:
        row = _st["use"].setdefault(_endpoint(url), [0, 0, 0])
        row[0] += 1
        row[1] += wire
        row[2] += raw
        if _st["timer"] is None:
            _st["timer"] = threading.Timer(2.0, flush)
            _st["timer"].daemon = True
            _st["timer"].start()


def flush():
    """One log line with everything counted since the last one."""
    with _lock:
        use, _st["use"], _st["timer"] = _st["use"], {}, None
    if use:
        print("[fmp-guard] use " + json.dumps(use, separators=(",", ":"), sort_keys=True))


# ---------------------------------------------------------------- the answer ------------------------------------------
class Answer(io.BytesIO):
    """What urlopen gives back, already read and unpacked: the parts of an HTTPResponse the fleet uses."""
    version, chunked, debuglevel = 11, False, 0

    def __init__(self, body, resp, url):
        super().__init__(body)
        self.status = self.code = getattr(resp, "status", None) or getattr(resp, "code", 200)
        self.reason = getattr(resp, "reason", "OK")
        self.url = resp.geturl() if hasattr(resp, "geturl") else url
        self.length = len(body)
        head = HTTPMessage()
        for k, v in (resp.headers.items() if getattr(resp, "headers", None) is not None else []):
            if k.lower() not in ("content-encoding", "content-length", "transfer-encoding"):
                head[k] = v
        head["Content-Length"] = str(len(body))
        self.headers = self.msg = head
        self.fp = self

    def getcode(self):
        return self.status

    def getheader(self, name, default=None):
        return self.headers.get(name, default)

    def getheaders(self):
        return list(self.headers.items())

    def geturl(self):
        return self.url

    def info(self):
        return self.headers

    def isclosed(self):
        return self.closed


def _opened(plain):
    def opened(self, fullurl, data=None, *args, **kwargs):
        url = fullurl if isinstance(fullurl, str) else getattr(fullurl, "full_url", "")
        if not HOST.match(url or ""):
            return plain(self, fullurl, data, *args, **kwargs)
        now = time.time()
        if not _may_ask(now):
            with _lock:
                _st["refused_at"] = now
                _keep_good()
            raise urllib.error.HTTPError(url, 429, "Too Many Requests", HTTPMessage(), io.BytesIO(REFUSAL))
        if isinstance(fullurl, str):
            fullurl = urllib.request.Request(fullurl)
        own = not fullurl.has_header("Accept-encoding")
        if own:
            fullurl.add_unredirected_header("Accept-encoding", "gzip")
        try:
            resp = plain(self, fullurl, data, *args, **kwargs)
        except urllib.error.HTTPError as e:
            if e.code == 429:
                try:
                    body = e.read(4000)
                except Exception:  # noqa: BLE001
                    body = b""
                if b"andwidth" in body:
                    _refused(now)
                raise urllib.error.HTTPError(e.filename or url, 429, e.reason, e.headers, io.BytesIO(body)) from None
            raise
        if _st["hold"]:
            _answered()
        packed = str((resp.headers or {}).get("Content-Encoding") or "").lower() == "gzip"
        if packed and not own:                       # the caller asked for it packed and unpacks it itself
            try:
                _count(url, int(resp.headers.get("Content-Length") or 0), 0)
            except (TypeError, ValueError):
                pass
            return resp
        with resp:
            wire = resp.read()
        body = gzip.decompress(wire) if packed else wire
        _count(url, len(wire), len(body))
        return Answer(body, resp, url)
    opened.fmp_guard = True
    return opened


# ---------------------------------------------------------------- nothing good is overwritten with nothing ------------
def _size(body):
    return len(body.encode("utf-8")) if isinstance(body, str) else len(body) if isinstance(body, (bytes, bytearray)) else None


def _keep_good():
    """Hooked in at the first refusal only: an engine that was not refused is never looked at."""
    try:
        from botocore.client import BaseClient
    except Exception:  # noqa: BLE001
        return
    plain = BaseClient._make_api_call
    if getattr(plain, "fmp_guard", False):
        return

    def call(self, operation, params):
        if operation == "PutObject" and time.time() - _st["refused_at"] < KEEP_FOR_S:
            key, new = str(params.get("Key") or ""), _size(params.get("Body"))
            if key.startswith("data/") and key != HOLD_KEY and "/_state" not in key and key.endswith((".json", ".json.gz")) and new is not None:
                try:
                    old = plain(self, "HeadObject", {"Bucket": params["Bucket"], "Key": key})
                except Exception:  # noqa: BLE001 - nothing stored yet: nothing to lose
                    old = None
                same = old and (old.get("ContentEncoding") or "") == (params.get("ContentEncoding") or "")
                if same and new < KEEP_SHARE * int(old.get("ContentLength") or 0):
                    KEPT.append(key)
                    print("[fmp-guard] kept the last good %s (%d bytes, FMP refused; the new one had %d)" % (key, old["ContentLength"], new))
                    return {"ETag": old.get("ETag"), "ResponseMetadata": {"HTTPStatusCode": 200, "HTTPHeaders": {}, "RetryAttempts": 0}, "FmpGuardKept": True}
        return plain(self, operation, params)
    call.fmp_guard = True
    BaseClient._make_api_call = call


def install():
    """Every urllib opener of this process. Does nothing inside the bulk bank, which has its own rules."""
    plain = urllib.request.OpenerDirector.open
    if _st["on"] or getattr(plain, "fmp_guard", False) or os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "") in NOT_IN or os.environ.get("FMP_GUARD_DISABLE") == "1":
        return
    opened = _opened(plain)
    opened.jh_pass = getattr(plain, "jh_pass", False)        # jh_pass looks for its own mark before it hooks in
    urllib.request.OpenerDirector.open = opened
    _st["on"] = True
