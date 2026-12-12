"""lda_bank: read the official lobbying disclosures (Lobbying Disclosure Act filings) from lda.gov and keep them
as one compact bank file per quarter.

Source: the Senate Office of Public Records LDA API, https://lda.gov/api/v1/ (no key needed). Anonymous use is
limited to 15 requests a minute and 25 filings a page, so every request waits MIN_GAP_S after the previous one
and a 429 answer waits the time the server names. Terms of use: say when the data was retrieved and that the
Office of Public Records cannot vouch for the data (ATTRIBUTION below goes on every output).

Bank layout (bucket justhodl-dashboard-live):
  data/lobbying-bank/<year>-Q<n>.json.gz  {"quarter", "records": [...], "issue_names", "complete", "next_page",
                                           "count", "fetched_at", "updated_at"}
  data/lobbying-bank/_state.json          incremental cursor {"cursor_date", "cursor_page", ...}

A compact record (registrations are left out, they carry no quarter and no amount):
  u uuid, t filing type, y year, q quarter 1-4, p posted time, ri/rn registrant id/name, ci/cn client id/name,
  s the client files for itself (client_self_select),
  a amount (income for a lobbying firm, expenses for a self-filer; None when the form leaves both blank),
  i issue codes, b bills named, d first activity text (160 chars)
"""
import gzip
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

API = "https://lda.gov/api/v1/"
UA = "JustHodl lobbying reader (personal research)"
MIN_GAP_S = 4.3                      # 15 requests a minute anonymous -> one every 4 s, plus a margin
PAGE_SIZE = 25                       # the API ignores larger page sizes
BUCKET = "justhodl-dashboard-live"
BANK_PREFIX = "data/lobbying-bank/"
STATE_KEY = BANK_PREFIX + "_state.json"
SOURCE_NAME = "lda.gov (U.S. Senate Office of Public Records, Lobbying Disclosure Act filings)"
ATTRIBUTION = ("Lobbying Disclosure Act filings from lda.gov, the U.S. Senate Office of Public Records. "
               "The Office of Public Records cannot vouch for the data.")
PERIODS = {"first_quarter": 1, "second_quarter": 2, "third_quarter": 3, "fourth_quarter": 4}
PERIOD_NAMES = {v: k for k, v in PERIODS.items()}

_BILL_RE = re.compile(
    r"\b(H\.?\s?J\.?\s?RES|S\.?\s?J\.?\s?RES|H\.?\s?CON\.?\s?RES|S\.?\s?CON\.?\s?RES|H\.?\s?RES|S\.?\s?RES|H\.?\s?R|S)"
    r"\.?\s?(\d{1,5})\b", re.I)
_BILL_LABEL = {"HJRES": "H.J.Res.", "SJRES": "S.J.Res.", "HCONRES": "H.Con.Res.", "SCONRES": "S.Con.Res.",
               "HRES": "H.Res.", "SRES": "S.Res.", "HR": "H.R.", "S": "S."}


def extract_bills(text):
    """Bill numbers named in an activity text: H.R.1234, S.567, H.Res.12 and the joint/concurrent forms."""
    out = set()
    for m in _BILL_RE.finditer(text or ""):
        kind = re.sub(r"[^A-Z]", "", m.group(1).upper())
        num = int(m.group(2))
        if kind == "S" and not re.match(r"S\.?\s?\d", m.group(0), re.I):
            continue
        if kind == "S" and num < 10 and "." not in m.group(0):
            continue                                  # "S 3" style noise inside sentences
        label = _BILL_LABEL.get(kind)
        if label and 0 < num < 20000:
            out.add(f"{label}{num}")
    return sorted(out)


def quarter_key(year, q):
    return f"{int(year)}-Q{int(q)}"


def parse_quarter_key(k):
    y, q = k.split("-Q")
    return int(y), int(q)


def quarter_window(now, n=6):
    """The n quarter keys ending at the calendar quarter of now, oldest first."""
    y, q = now.year, (now.month - 1) // 3 + 1
    keys = []
    for _ in range(n):
        keys.append(quarter_key(y, q))
        q -= 1
        if q == 0:
            y, q = y - 1, 4
    return list(reversed(keys))


def _num(v):
    if v in (None, ""):
        return None
    try:
        return float(str(v).replace("$", "").replace(",", ""))
    except ValueError:
        return None


def normalize(f, issue_names=None):
    """One API filing -> a compact record, or None for a registration or a filing with no quarter."""
    ftype = str(f.get("filing_type") or "")
    q = PERIODS.get(f.get("filing_period") or "")
    year = f.get("filing_year")
    if not ftype or ftype.startswith("R") or not q or not year:
        return None
    client = f.get("client") or {}
    reg = f.get("registrant") or {}
    income, expenses = _num(f.get("income")), _num(f.get("expenses"))
    amount = income if income is not None else expenses
    codes, texts = [], []
    for a in f.get("lobbying_activities") or []:
        c = a.get("general_issue_code")
        if c and c not in codes:
            codes.append(c)
            if issue_names is not None and a.get("general_issue_code_display"):
                issue_names[c] = a["general_issue_code_display"]
        if a.get("description"):
            texts.append(str(a["description"]))
    joined = " ".join(texts)
    return {
        "u": f.get("filing_uuid"), "t": ftype, "y": int(year), "q": q,
        "p": str(f.get("dt_posted") or "")[:19],
        "ri": reg.get("id"), "rn": (reg.get("name") or "").strip()[:120],
        "ci": client.get("id"), "cn": (client.get("name") or "").strip()[:120],
        "s": bool(client.get("client_self_select")),
        "a": amount, "i": codes, "b": extract_bills(joined), "d": (texts[0] if texts else "")[:160],
    }


class Reader:
    """Polite reader for the LDA API: one request every MIN_GAP_S, waits out 429s, gives up at the deadline."""

    def __init__(self, gap=MIN_GAP_S, deadline=None, log=print, opener=None):
        self.gap, self.deadline, self.log = gap, deadline, log
        self.opener = opener or urllib.request.urlopen
        self._last = 0.0
        self.n_requests = 0
        self.n_throttled = 0

    def time_left(self):
        return float("inf") if self.deadline is None else self.deadline - time.time()

    def get(self, path, params=None):
        """GET API+path -> parsed JSON; None for a 404 (past the last page). Raises TimeoutError at the deadline."""
        url = API + path + (("?" + urllib.parse.urlencode(params)) if params else "")
        for attempt in range(6):
            wait = self._last + self.gap - time.time()
            if wait > 0:
                if wait > self.time_left():
                    raise TimeoutError("deadline")
                time.sleep(wait)
            self._last = time.time()
            self.n_requests += 1
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            try:
                with self.opener(req, timeout=60) as r:
                    return json.loads(r.read())
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    return None
                if e.code == 429:
                    self.n_throttled += 1
                    try:
                        ra = float(e.headers.get("Retry-After") or 45)
                    except ValueError:
                        ra = 45.0
                    if ra + 2 > self.time_left():
                        raise TimeoutError("deadline (throttled)")
                    self.log(f"[lda] throttled, waiting {ra:.0f}s")
                    time.sleep(ra + 2)
                    continue
                if e.code >= 500 and attempt < 3:
                    time.sleep(10 * (attempt + 1))
                    continue
                raise
            except (urllib.error.URLError, TimeoutError, OSError) as e:
                if attempt < 3 and self.time_left() > 30:
                    self.log(f"[lda] network error {e}; retrying")
                    time.sleep(10 * (attempt + 1))
                    continue
                raise
        raise RuntimeError(f"gave up on {url}")


# ── storage ──────────────────────────────────────────────────────────────────────────────────────────────

def bank_key(qk):
    return f"{BANK_PREFIX}{qk}.json.gz"


def empty_quarter(qk):
    return {"quarter": qk, "records": [], "issue_names": {}, "complete": False, "next_page": 1,
            "count": None, "fetched_at": None, "updated_at": None}


def load_quarter(s3, qk, bucket=BUCKET):
    try:
        body = s3.get_object(Bucket=bucket, Key=bank_key(qk))["Body"].read()
    except Exception as e:  # noqa: BLE001  (NoSuchKey and the like)
        if "NoSuchKey" in str(e) or "404" in str(e) or "Not Found" in str(e):
            return empty_quarter(qk)
        raise
    doc = json.loads(gzip.decompress(body))
    doc.setdefault("issue_names", {})
    return doc


def save_quarter(s3, doc, bucket=BUCKET):
    """Write the quarter file; returns its gzip size."""
    doc["records"].sort(key=lambda r: (r.get("p") or "", r.get("u") or ""))
    doc["updated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    body = gzip.compress(json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8"), 6)
    s3.put_object(Bucket=bucket, Key=bank_key(doc["quarter"]), Body=body, ContentType="application/gzip",
                  CacheControl="no-cache")
    return len(body)


def merge(doc, recs):
    """Add or replace records by uuid; returns how many were new or changed."""
    idx = {r["u"]: i for i, r in enumerate(doc["records"])}
    n = 0
    for r in recs:
        if not r or not r.get("u"):
            continue
        i = idx.get(r["u"])
        if i is None:
            idx[r["u"]] = len(doc["records"])
            doc["records"].append(r)
            n += 1
        elif doc["records"][i] != r:
            doc["records"][i] = r
            n += 1
    return n


def load_state(s3, bucket=BUCKET):
    try:
        return json.loads(s3.get_object(Bucket=bucket, Key=STATE_KEY)["Body"].read())
    except Exception:  # noqa: BLE001
        return {}


def save_state(s3, state, bucket=BUCKET):
    s3.put_object(Bucket=bucket, Key=STATE_KEY, Body=json.dumps(state, indent=1).encode("utf-8"),
                  ContentType="application/json", CacheControl="no-cache")


def fetch_quarter_pages(reader, doc, max_pages=None, save_every=None, on_save=None, log=print):
    """Backfill: page through one quarter (filing_year + filing_period, oldest posted first) from doc['next_page'].
    Stops at the end (marks complete), at max_pages, or when the reader's deadline comes."""
    y, q = parse_quarter_key(doc["quarter"])
    pages = 0
    while max_pages is None or pages < max_pages:
        page = doc.get("next_page") or 1
        try:
            b = reader.get("filings/", {"filing_year": y, "filing_period": PERIOD_NAMES[q],
                                        "ordering": "dt_posted", "page": page})
        except TimeoutError:
            log(f"[lda] {doc['quarter']}: deadline at page {page}")
            break
        if b is None or not b.get("results"):
            doc["complete"] = True
            break
        doc["count"] = b.get("count")
        recs = [normalize(f, doc["issue_names"]) for f in b["results"]]
        merge(doc, [r for r in recs if r and r["y"] == y and r["q"] == q])
        doc["next_page"] = page + 1
        doc["fetched_at"] = doc.get("fetched_at") or datetime.now(timezone.utc).isoformat(timespec="seconds")
        pages += 1
        if not b.get("next"):
            doc["complete"] = True
            break
        if save_every and on_save and pages % save_every == 0:
            on_save(doc)
            log(f"[lda] {doc['quarter']}: page {page} of ~{-(-int(b.get('count') or 0) // PAGE_SIZE)}, "
                f"{len(doc['records'])} records")
    return pages
