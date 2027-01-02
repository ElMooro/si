"""FMP Ultimate warehouse reader -- S3 first, the provider never, for anything justhodl-fmp-bank has banked.

The bank (aws/lambdas/justhodl-fmp-bank) stores FMP's bulk CSVs verbatim (gzip) under data/warm/fmp-bank/:

    <endpoint>/latest.csv.gz                       snapshot bulks (rating-bulk, dcf-bulk, scores-bulk, ratios-ttm-bulk,
    <endpoint>/part-N/latest.csv.gz                key-metrics-ttm-bulk, price-target-summary-bulk,
                                                   upgrades-downgrades-consensus-bulk, peers-bulk, profile-bulk, etf-holder-bulk)
    <endpoint>/<year>/<period>.csv.gz              statements / growth / ratios / key-metrics / financial-growth bulks
                                                   (period annual | Q1..Q4), earnings-surprises-bulk/<year>/year.csv.gz
    eod-bulk/<year>/<date>.csv.gz                  every listed symbol's close for one session

This module gives consumers the same shapes they got from the per-symbol /stable endpoints (a list of dict rows per
symbol, newest first), read from the bank with a small per-container cache, so the 233 FMP engines can stop paying
~7,000 per-symbol calls a day and all read ONE dated copy of the same number (warehouse-first doctrine, 2026-09-02).
Misses return None so a caller can still fall through to fmp_stable.fmp_get.  Never raises on S3 errors.

Bundle via deploy-lambdas (aws/shared).  No key, no network except S3.
"""
from __future__ import annotations

import csv
import gzip
import io
import json
import os
import threading
import time

import boto3

_S3 = boto3.client("s3", region_name="us-east-1")
_BUCKET = "justhodl-dashboard-live"
ROOT = "data/warm/fmp-bank/"
_TTL = 900
_cache: dict = {}                      # small objects (JSON, manifests): key -> (fetched_at, bytes|None, metadata)
_MAX_CACHED = 24


POINT_SCAN_MIN_MB = int(os.environ.get("FMP_BANK_POINT_SCAN_MIN_MB") or "1024")


def _point_scans_allowed():
    """May ONE symbol's answer fall back from the per-symbol books to a whole-market table decode?

    2026-10-26, the why.html desk (justhodl-equity-research, 1 GB, request-serving): 145 requests in 7 h, median heap
    976 MB, 19 died Runtime.OutOfMemory / 300 s - every book miss (a delisted, foreign or OTC name) decoded statement
    year-files and the snapshot bulk into a container that never shrinks back.  At or below POINT_SCAN_MIN_MB the
    books answer or nobody does (the shim then goes live); batch engines above it keep the scan.  Local runs (no
    Lambda memory variable) keep the scan so the offline tests cover it."""
    try:
        mem = int(os.environ.get("AWS_LAMBDA_FUNCTION_MEMORY_SIZE") or 0)
    except (TypeError, ValueError):
        return True
    return mem == 0 or mem > POINT_SCAN_MIN_MB


def _text_budget():
    """Chars of decoded CSV kept per container: 30% of the Lambda's memory, clamped to [48 MB, 640 MB]; local 256 MB.
    (First light 2026-10-25: at 20% the 512 MB engines thrashed on two statement year-files; the engines themselves use
    ~100-250 MB, and a table costs ~1.3x its text while it is being built.)"""
    try:
        mb = int(os.environ.get("FMP_BANK_TEXT_BUDGET_MB") or 0)
        if mb:
            return mb << 20
        mem = int(os.environ.get("AWS_LAMBDA_FUNCTION_MEMORY_SIZE") or 0)
        return max(48 << 20, min(640 << 20, (mem << 20) * 3 // 10)) if mem else 256 << 20
    except (TypeError, ValueError):
        return 256 << 20


class _Table:
    """One banked CSV, decoded once, with a lazily built symbol -> row-span index.

    The bulks are whole-market files (profile-bulk ~94k rows, a statements year-file ~30k rows); parsing one into dicts
    per lookup cost seconds and ~10x its size in memory, so a per-symbol consumer looping 1,000 names would have timed
    out or run the container out of memory (2026-10-25 review before the consumer lane widened).  Here the text is
    parsed ONCE with csv.reader to record each row's character span, and a symbol lookup re-parses only its own rows.
    """
    __slots__ = ("key", "text", "header", "spans", "symcol", "touched", "meta")

    def __init__(self, key, text, meta=None):
        self.key, self.text, self.touched, self.meta = key, text, time.time(), meta or {}
        self.header, self.spans, self.symcol = None, None, None

    def _build(self):
        lines = _Lines(self.text)
        reader = csv.reader(lines)
        try:
            self.header = next(reader)
        except StopIteration:
            self.header, self.spans = [], {}
            return
        low = [h.strip().lower() for h in self.header]
        self.symcol = low.index("symbol") if "symbol" in low else None
        spans = {}
        if self.symcol is not None:
            col = self.symcol
            while True:
                start = lines.pos
                try:
                    row = next(reader)
                except StopIteration:
                    break
                if col < len(row):
                    spans.setdefault(_norm(row[col]), []).append((start, lines.pos))
        self.spans = spans

    def rows_for(self, symbol):
        """Typed dict rows whose symbol column equals `symbol` (dash/dot variants merged), in file order."""
        if self.spans is None:
            self._build()
        if not self.spans:
            return []
        sym = _norm(symbol)
        keys = [sym] if "-" not in sym else [sym, sym.replace("-", ".")]
        spans = []
        for k in keys:
            spans.extend(self.spans.get(k) or [])
        if not spans:
            return []
        spans.sort()
        buf = io.StringIO("".join(self.text[a:b] for a, b in spans))
        return [_typed(dict(zip(self.header, r))) for r in csv.reader(buf) if r]

    def all_rows(self):
        if self.spans is None:
            self._build()
        return [_typed(r) for r in csv.DictReader(io.StringIO(self.text))]


class _Lines:
    """Line iterator that reports how far csv.reader has consumed (quoted fields may span physical lines)."""
    __slots__ = ("text", "pos")

    def __init__(self, text):
        self.text, self.pos = text, 0

    def __iter__(self):
        return self

    def __next__(self):
        t = self.text
        if self.pos >= len(t):
            raise StopIteration
        nl = t.find("\n", self.pos)
        end = len(t) if nl < 0 else nl + 1
        line = t[self.pos:end]
        self.pos = end
        return line


_TABLES: dict = {}                     # key -> _Table (LRU by touched; total chars <= _text_budget())
_LOCK = threading.Lock()               # eviction + the per-key load registry
_LOADING: dict = {}                    # key -> threading.Lock held while that table is being fetched/decoded


def _load_slots():
    """Whole-market tables decoding at once per container: one below 1.5 GB (a build costs ~2.3x the table's text while
    gz bytes, bytes and str coexist), two above; local 2."""
    try:
        mem = int(os.environ.get("AWS_LAMBDA_FUNCTION_MEMORY_SIZE") or 0)
    except (TypeError, ValueError):
        mem = 0
    return 2 if (not mem or mem >= 1536) else 1


_LOAD_SLOTS = threading.BoundedSemaphore(_load_slots())
# 2026-10-26 (bank fusion first light): eight worker threads of a 768 MB engine each missed `_TABLES` for the same
# ratios-ttm bulk at the same instant and each fetched + decoded the 60 MB file (gz bytes + bytes + str = ~3x) ->
# Runtime.OutOfMemory in 9 s.  One loader per key now; the others wait and reuse; two decodes in flight at most.
_MISSING: dict = {}                    # key -> time the bank answered "no such object" (negative cache, _TTL)
STATS = {"s3_gets": 0, "s3_misses": 0, "table_builds": 0, "table_evictions": 0, "table_refetches": 0, "book_only_misses": 0}
_EVICTED: set = set()

STATEMENTS = {
    "income-statement": "income-statement-bulk", "balance-sheet-statement": "balance-sheet-statement-bulk",
    "cash-flow-statement": "cash-flow-statement-bulk", "income-statement-growth": "income-statement-growth-bulk",
    "balance-sheet-statement-growth": "balance-sheet-statement-growth-bulk",
    "cash-flow-statement-growth": "cash-flow-statement-growth-bulk", "key-metrics": "key-metrics-bulk",
    "ratios": "ratios-bulk", "financial-growth": "financial-growth-bulk",
}
SNAPSHOTS = {
    "ratios-ttm": "ratios-ttm-bulk", "key-metrics-ttm": "key-metrics-ttm-bulk", "scores": "scores-bulk",
    "financial-scores": "scores-bulk", "rating": "rating-bulk", "ratings-snapshot": "rating-bulk",
    "discounted-cash-flow": "dcf-bulk", "price-target-summary": "price-target-summary-bulk",
    "grades-consensus": "upgrades-downgrades-consensus-bulk", "upgrades-downgrades-consensus": "upgrades-downgrades-consensus-bulk",
    "stock-peers": "peers-bulk", "profile": "profile-bulk",
}


class _ThreadLast:
    """The key + S3 metadata of the last object read, PER THREAD (engines read FMP from thread pools; the freshness guard
    in fmp_bankfirst must see its own thread's answer, never a neighbour's)."""

    def __init__(self):
        self._tl = threading.local()

    def _d(self):
        d = getattr(self._tl, "d", None)
        if d is None:
            d = self._tl.d = {"key": None, "meta": None}
        return d

    def get(self, k, default=None):
        return self._d().get(k, default)

    def __getitem__(self, k):
        return self._d()[k]

    def __setitem__(self, k, v):
        self._d()[k] = v


_LAST = _ThreadLast()                 # fmp_bankfirst freshness guard reads _LAST["key"] / _LAST["meta"]


def reset_last_answer():
    _LAST["key"], _LAST["meta"] = None, None


def last_answer():
    """Provenance of the last object this thread read: {"key": S3 key | None, "pulled_at": iso | None, "as_of": iso | None}.
    The received-original research engines (aws/shared/bank_originals) record it next to a bank-served original."""
    m = _LAST.get("meta") or {}
    return {"key": _LAST.get("key"), "pulled_at": m.get("pulled_at"), "as_of": m.get("as_of") or m.get("date")}


def last_answer_age_days():
    """Age in days of the last object read, from its pulled_at / as_of metadata (None when unknown)."""
    m = _LAST.get("meta") or {}
    stamp = m.get("pulled_at") or m.get("as_of") or m.get("date")
    if not stamp:
        return None
    try:
        from datetime import datetime, timezone
        t = datetime.fromisoformat(str(stamp)[:19].replace("Z", ""))
        return (datetime.now(timezone.utc).replace(tzinfo=None) - t).total_seconds() / 86400.0
    except Exception:  # noqa: BLE001
        return None


def _fetch(key):
    """(decoded bytes | None, S3 metadata) for one banked object; a missing object is remembered for _TTL seconds."""
    now = time.time()
    if now - _MISSING.get(key, 0) < _TTL:
        return None, None
    STATS["s3_gets"] += 1
    try:
        obj = _S3.get_object(Bucket=_BUCKET, Key=key)
        raw = obj["Body"].read()
        meta = obj.get("Metadata") or {}
        if key.endswith(".gz"):
            raw = gzip.decompress(raw)
        return raw, meta
    except Exception:  # noqa: BLE001
        STATS["s3_misses"] += 1
        if len(_MISSING) > 4096:
            _MISSING.clear()
        _MISSING[key] = now
        return None, None


def _get(key):
    """Small objects (JSON, manifests) through the bytes cache."""
    now = time.time()
    hit = _cache.get(key)
    if hit and now - hit[0] < _TTL:
        _LAST["key"], _LAST["meta"] = key, (hit[2] if len(hit) > 2 else None)
        return hit[1]
    val, meta = _fetch(key)
    if len(_cache) >= _MAX_CACHED:
        _cache.pop(next(iter(_cache)))
    _cache[key] = (now, val, meta)
    if val is not None:
        _LAST["key"], _LAST["meta"] = key, meta
    return val


def _table(key):
    """The decoded, indexable CSV at `key` (None when not banked), kept per container within _text_budget().
    One loader per key: concurrent callers of the same table wait for the first decode and reuse it."""
    t = _TABLES.get(key)
    if t is not None:
        t.touched = time.time()
        _LAST["key"], _LAST["meta"] = key, t.meta
        return t
    with _LOCK:
        lock = _LOADING.get(key)
        if lock is None:
            lock = _LOADING[key] = threading.Lock()
    with lock:
        t = _TABLES.get(key)                          # loaded by the thread we waited for
        if t is not None:
            t.touched = time.time()
            _LAST["key"], _LAST["meta"] = key, t.meta
            return t
        with _LOAD_SLOTS:
            raw, meta = _fetch(key)
            if not raw:
                return None
            if key in _EVICTED:
                STATS["table_refetches"] += 1
            text = raw.decode("utf-8", "replace")
            del raw
        budget = _text_budget()
        if len(text) > budget:                            # one file larger than the whole budget: serve it uncached
            STATS["table_builds"] += 1
            _LAST["key"], _LAST["meta"] = key, meta
            return _Table(key, text, meta)
        with _LOCK:
            while _TABLES and sum(len(x.text) for x in _TABLES.values()) + len(text) > budget:
                victim = min(_TABLES.values(), key=lambda x: x.touched)
                _TABLES.pop(victim.key, None)
                _EVICTED.add(victim.key)
                STATS["table_evictions"] += 1
        t = _TABLES[key] = _Table(key, text, meta)
        STATS["table_builds"] += 1
        _LAST["key"], _LAST["meta"] = key, meta
        return t


def _rows(key):
    """Every row of a banked CSV as typed dicts (whole-market consumers); None when not banked."""
    t = _table(key)
    if t is None:
        return None
    try:
        return t.all_rows()
    except Exception:  # noqa: BLE001
        return None


def _rows_for(key, symbol):
    """One symbol's rows from a banked CSV via the span index; None when the file is not banked, [] when absent."""
    t = _table(key)
    if t is None:
        return None
    try:
        return t.rows_for(symbol)
    except Exception:  # noqa: BLE001
        return None


def thrashing():
    """True when tables keep being evicted and re-read: the working set does not fit this container's budget and the
    bank is now slower than the provider - fmp_bankfirst stops consulting it for the rest of the invocation."""
    return STATS["table_refetches"] >= 6


# Fields FMP serves as JSON strings even when they look numeric (identifiers, dates, codes): a bank answer must carry
# the same types as the live JSON or a consumer comparing fiscalYear == "2025" or building an SEC URL from a zero-padded
# cik would break.  Everything else numeric-looking becomes a number; "true"/"false" become booleans (FMP's JSON booleans
# arrive as those words in the CSV bulks).
STRING_FIELDS = {"symbol", "cik", "date", "fiscalyear", "calendaryear", "period", "reportedcurrency", "filingdate", "accepteddate", "link", "finallink",
                 "companyname", "currency", "exchange", "exchangeshortname", "exchangefullname", "industry", "sector", "country", "description", "ceo", "website",
                 "ipodate", "isin", "cusip", "address", "city", "state", "zip", "phone", "image", "name", "type", "ticker", "lei", "sic", "sicdescription",
                 "stateoflocation", "stateofincorporation", "fiscalyearend", "formtype", "fillingdate", "ratingrecommendation", "rating", "gradingcompany",
                 "newgrade", "previousgrade", "action", "publisheddate", "title", "text", "url", "site", "publisher", "label", "peerslist", "transactiontype",
                 "reportingname", "typeofowner", "securityname", "acquisitionordisposition", "formtype", "securitiesowned", "lastupdated", "updatedat", "createdat"}


def _num(v, key=None):
    if v is None or v == "":
        return None
    if key is not None and str(key).lower() in STRING_FIELDS:
        return v
    s = str(v)
    low = s.lower()
    if low in ("true", "false"):
        return low == "true"
    if len(s) > 1 and s[0] == "0" and s[1].isdigit():              # zero-padded code (cik, fips, zip): a string in FMP's JSON
        return v
    try:
        f = float(s)
        return int(f) if f.is_integer() and "." not in s and "e" not in low else f
    except (TypeError, ValueError):
        return v


def _typed(row):
    return {k: _num(v, k) for k, v in row.items()}


def _norm(tk):
    return str(tk or "").upper().strip()


def _meta_get(key):
    """A metadata read (manifests) through the bytes cache that never counts as the thread's last ANSWER: the
    freshness guard reads the manifest after the table, and bank_originals records last_answer() as provenance."""
    saved = (_LAST.get("key"), _LAST.get("meta"))
    try:
        return _get(key)
    finally:
        _LAST["key"], _LAST["meta"] = saved


def manifest():
    raw = _meta_get(ROOT + "manifest.json")
    try:
        return json.loads(raw) if raw else {}
    except Exception:  # noqa: BLE001
        return {}


def as_of():
    return manifest().get("updated_at")


def served(endpoint_bulk):
    return endpoint_bulk in (manifest().get("endpoints_served") or [])


def _by_symbol(rows, symbol):
    sym = _norm(symbol)
    alt = sym.replace("-", ".")
    return [_typed(r) for r in rows if _norm(r.get("symbol") or r.get("Symbol")) in (sym, alt)]


def _snapshot_keys(bulk):
    """The banked file(s) of a snapshot bulk: one latest.csv.gz, or its part-N files."""
    whole = ROOT + bulk + "/latest.csv.gz"
    if _table(whole) is not None:
        return [whole]
    keys = []
    for part in range(0, 41):
        k = ROOT + "%s/part-%d/latest.csv.gz" % (bulk, part)
        if _table(k) is None:
            break
        keys.append(k)
    return keys


SNAPSHOT_BOOK = "snapshots/latest"     # history book v1.3.0: one document per symbol holding every snapshot family


def snapshot_layouts(bulk):
    """Where the history book holds a snapshot family, best first: "combined" (v1.3.0: snapshots/latest/<SYM>.json.gz,
    every family of the symbol in one document) and / or "single" (v1.1-1.2: <bulk>/latest/<SYM>.json.gz, one document
    per family); [] when the book has neither built.  Both are listed only between the first combined write and the
    moment that block is complete - the writer takes the single-family blocks off the manifest then."""
    blocks = history_manifest().get("blocks") or {}

    def built(b):
        return isinstance(b, dict) and bool(b.get("refreshed_at")) and bool(b.get("symbols")) and not b.get("partial")
    out = []
    b = blocks.get(SNAPSHOT_BOOK)
    if built(b) and bulk in (b.get("bulks") or []):
        out.append("combined")
    if built(blocks.get("%s/latest" % bulk)):
        out.append("single")
    return out


def snapshot_layout(bulk):
    """The layout a snapshot family is read from ("combined" wins), or None when the book has not built it."""
    return (snapshot_layouts(bulk) or [None])[0]


def snapshot_doc(path, symbol):
    """One symbol's latest snapshot rows from the history book (wave 3b): the per-ticker shape - one small read, no
    whole-market table.  Returns {symbol, endpoint, bulk, period, as_of, rows, ...} or None when the block or the symbol
    is not there.  v1.3.0 of the book keeps every family of a symbol in one document, so a desk that asks nine families
    for one ticker reads one object (the bytes cache answers the other eight)."""
    bulk = SNAPSHOTS.get(path)
    if not bulk or not symbol:
        return None
    sym = _norm(symbol)
    cands = [c.replace("/", "_") for c in dict.fromkeys([sym, sym.replace("-", "."), sym.replace(".", "-")])]
    for layout in snapshot_layouts(bulk):
        for name in cands:
            if layout == "combined":
                doc = _wjson(HISTORY_ROOT + "snapshots/latest/%s.json.gz" % name)
                fam = (doc.get("families") or {}).get(bulk) if isinstance(doc, dict) and isinstance(doc.get("families"), dict) else None
                if isinstance(fam, dict) and isinstance(fam.get("rows"), list) and fam["rows"]:
                    return {"symbol": doc.get("symbol"), "endpoint": fam.get("endpoint"), "bulk": bulk, "period": "latest", "schema": doc.get("schema"),
                            "as_of": doc.get("as_of"), "n": len(fam["rows"]), "years": [], "rows": fam["rows"]}
            else:
                doc = _wjson(HISTORY_ROOT + "%s/latest/%s.json.gz" % (bulk, name))
                if isinstance(doc, dict) and isinstance(doc.get("rows"), list) and doc["rows"]:
                    return doc
    return None


def snapshot(path, symbol=None):
    """Latest banked snapshot rows for an endpoint family (ratios-ttm, key-metrics-ttm, scores, rating, dcf,
    price-target-summary, grades-consensus, stock-peers, profile); the whole market when symbol is None.
    For one symbol the history book's per-symbol document answers first (wave 3b); the bulk table is the fallback."""
    bulk = SNAPSHOTS.get(path)
    if not bulk:
        return None
    if symbol is not None:
        doc = snapshot_doc(path, symbol)
        if doc is not None:
            STATS["history_book_hits"] = STATS.get("history_book_hits", 0) + 1
            return [dict(r, symbol=r.get("symbol") or _norm(symbol)) for r in doc["rows"] if isinstance(r, dict)]
        if snapshot_layout(bulk) is not None and not _point_scans_allowed():
            STATS["book_only_misses"] = STATS.get("book_only_misses", 0) + 1       # the book is built and has no such symbol: no whole-market decode here
            return None
    keys = _snapshot_keys(bulk)
    if not keys:
        return None
    if symbol is None:
        rows = []
        for k in keys:
            rows.extend(_rows(k) or [])
        return rows or None
    out = []
    for k in keys:
        out.extend(_rows_for(k, symbol) or [])
    return out or None


HISTORY_ROOT = "data/warm/history-book/"
_HIST_MAN = {"at": 0.0, "doc": None}


def history_manifest(max_age_s=900):
    """The history book's manifest (justhodl-bank-histories): per-block refresh times; {} when the book is not there."""
    now = time.time()
    if _HIST_MAN["doc"] is not None and now - _HIST_MAN["at"] < max_age_s:
        return _HIST_MAN["doc"]
    raw = _meta_get(HISTORY_ROOT + "manifest.json")
    try:
        doc = json.loads(raw) if raw else {}
    except Exception:  # noqa: BLE001
        doc = {}
    _HIST_MAN.update(at=now, doc=doc if isinstance(doc, dict) else {})
    return _HIST_MAN["doc"]


def history_block(path, kind):
    """The history-book block record for (endpoint path, annual|quarter) when it has been built; None otherwise."""
    bulk = STATEMENTS.get(path)
    if not bulk:
        return None
    b = (history_manifest().get("blocks") or {}).get("%s/%s" % (bulk, kind))
    return b if isinstance(b, dict) and b.get("refreshed_at") and b.get("symbols") and not b.get("partial") else None


def history(path, symbol, kind="annual"):
    """One symbol's full statement / ratio / metric history from the history book: the document
    {symbol, endpoint, period, as_of, years, rows (newest first)} or None when the book has no such block or symbol.
    One small object, any depth - the per-ticker shape the whole-market year-files are not."""
    block = history_block(path, kind)
    if block is None:
        return None
    bulk = STATEMENTS[path]
    sym = _norm(symbol)
    for cand in dict.fromkeys([sym, sym.replace("-", "."), sym.replace(".", "-")]):
        doc = _wjson(HISTORY_ROOT + "%s/%s/%s.json.gz" % (bulk, kind, cand.replace("/", "_")))
        if isinstance(doc, dict) and isinstance(doc.get("rows"), list):
            return doc
    return None


def history_has(path, symbol, period="annual"):
    """True when the history book can answer this (path, symbol, period) - the bank-first shim then takes any limit."""
    kind = "annual" if str(period).lower() in ("annual", "fy") else "quarter"
    return history(path, symbol, kind) is not None


OWN_ROOT = "data/warm/fundamentals-history/"       # the system's own bank of SEC filings (justhodl-fundamentals-history)
# Inside the banks that file the paid source's own statements, and the banks the own statements are made from, the
# own bank never answers: a stand-in must never be filed as the provider's bytes, and a bank must not read itself.
OWN_NEVER_IN = frozenset({"justhodl-fmp-bank", "justhodl-fmp-walker", "justhodl-fmp-ratios", "justhodl-bank-histories", "justhodl-provider-bank", "justhodl-provider-catalog",
                          "justhodl-provider-coverage", "justhodl-polygon-bank", "justhodl-eia-bank", "justhodl-fundamentals-history", "justhodl-sec-ratios"})
_OWN_SMALL = {}


def _own_small(key):
    """The own bank's switch and heartbeat: two tiny objects, read here and not through the paid bank's cache, so its
    counters and its record of the last answer are untouched.  Bytes or None; remembered for _TTL seconds."""
    now = time.time()
    hit = _OWN_SMALL.get(key)
    if hit and now - hit[0] < _TTL:
        return hit[1]
    try:
        raw = _S3.get_object(Bucket=_BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        raw = None
    _OWN_SMALL[key] = (now, raw)
    return raw


def own_statements(path, symbol, period="annual", limit=None, years=None):
    """The three statements from the system's OWN bank first (Khalid, 2026-12-07: "Everything should read the new
    bank"): rows in the paid source's shape worked out from the company's SEC filings (aws/shared/sec_statements), or
    None - the switch is off for this function, the bank has not run for two days, the company has no document (a
    foreign filer, a fund), or the bank lacks the statement's leading lines - and the paid bank answers as before."""
    saved = (_LAST.get("key"), _LAST.get("meta"))
    try:
        import sec_statements
        kind = str(period or "annual").lower()
        if path not in sec_statements.PATHS or not symbol or kind not in ("annual", "fy", "quarter", "q1", "q2", "q3", "q4"):
            return None                              # only the periods the paid source names: anything else is not this bank's to guess
        if os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "") in OWN_NEVER_IN:
            return None
        if sec_statements.mode(None, _own_small) != "first" or not sec_statements.alive(_own_small):
            return None
        rows = sec_statements.rows(path, symbol, period="annual" if kind in ("annual", "fy") else kind, limit=None if years is not None else limit,
                                   read_json=_wjson, known=sec_statements.tickers(_own_small))
        if rows and years is not None:
            ys = {int(y) for y in years}
            rows = [r for r in rows if str(r.get("fiscalYear") or "").isdigit() and int(r["fiscalYear"]) in ys]
            rows = rows[:limit] if limit else rows
        if rows:
            STATS["own_bank_hits"] = STATS.get("own_bank_hits", 0) + 1
            return rows                              # the thread's last answer is now the company's own-bank document
        STATS["own_bank_misses"] = STATS.get("own_bank_misses", 0) + 1
    except Exception:  # noqa: BLE001
        STATS["own_bank_errors"] = STATS.get("own_bank_errors", 0) + 1
    _LAST["key"], _LAST["meta"] = saved              # no answer from the own bank: it must not pass for the paid bank's last answer
    return None


def own_has(path, symbol, period="annual"):
    """True when the own bank answers this (path, symbol, period): the bank-first shim then takes any limit.  A question,
    not an answer: the thread's last answer is left as it was."""
    saved = (_LAST.get("key"), _LAST.get("meta"))
    try:
        return bool(own_statements(path, symbol, period=period, limit=1))
    finally:
        _LAST["key"], _LAST["meta"] = saved


def statements(path, symbol, period="annual", limit=None, years=None):
    """History rows for one symbol, newest first (what /stable/<path>?symbol=&period=&limit= gave): from the system's
    own bank of SEC filings where it stands in (own_statements), else from the paid bank's dated bulks.

    period: 'annual' | 'quarter' (Q1..Q4 merged) | 'Q1'..'Q4'.  years: iterable of fiscal years to scan (default: every
    year the bank holds for that endpoint, newest first).  Returns None when the bank holds nothing for the request.
    """
    bulk = STATEMENTS.get(path)
    if not bulk:
        return None
    own = own_statements(path, symbol, period=period, limit=limit, years=years)
    if own:
        return own
    # wave 3 (2026-10-26): the history book answers per symbol in one small read, any depth
    kind = "annual" if period == "annual" else "quarter"
    hdoc = history(path, symbol, kind)
    if hdoc is not None:
        rows = [r for r in hdoc["rows"] if isinstance(r, dict)]
        if period not in ("annual", "quarter"):
            rows = [r for r in rows if str(r.get("period") or "").upper() == str(period).upper()]
        if years is not None:
            ys = {int(y) for y in years}
            rows = [r for r in rows if str(r.get("fiscalYear") or str(r.get("date") or "")[:4]).isdigit() and int(str(r.get("fiscalYear") or str(r.get("date") or "")[:4])) in ys]
        if rows:
            rows.sort(key=lambda r: str(r.get("date") or r.get("fiscalYear") or ""), reverse=True)
            STATS["history_book_hits"] = STATS.get("history_book_hits", 0) + 1
            return rows[:limit] if limit else rows
    if history_block(path, kind) is not None and not _point_scans_allowed():
        STATS["book_only_misses"] = STATS.get("book_only_misses", 0) + 1       # the book is built and has no such symbol: no whole-market decode here
        return None
    man = manifest()
    held = sorted({int(k.split("/")[1]) for k in (man.get("dated_keys") or []) if k.startswith(bulk + "/")}, reverse=True)
    if not held:
        held = list(range(int(time.strftime("%Y")), 1984, -1))
    if years is not None:
        held = [y for y in held if y in set(years)]
    periods = ["annual"] if period == "annual" else (["Q1", "Q2", "Q3", "Q4"] if period == "quarter" else [period])
    if limit and years is None:
        # a bounded ask scans only the years that can hold it (+1 for a company with a gap); every year-file is a
        # whole-market table (~10-20 MB decoded), so depth is what decides whether the working set fits the budget
        held = held[: -(-int(limit) // len(periods)) + 1]
    out = []
    misses = 0
    for y in held:
        got_any = False
        for p in periods:
            rows = _rows_for(ROOT + "%s/%d/%s.csv.gz" % (bulk, y, p), symbol)
            if rows is None:
                continue
            got_any = True
            out.extend(rows)
        misses = 0 if got_any else misses + 1
        if misses >= 3 and years is None:           # three consecutive unbanked years: the bank ends here
            break
        if limit and len(out) >= limit:
            break
    if not out:
        return None
    out.sort(key=lambda r: str(r.get("date") or r.get("fiscalYear") or ""), reverse=True)
    return out[:limit] if limit else out


def eod(date_iso, symbol=None):
    """Every listed symbol's close for one session (or one symbol's row)."""
    key = ROOT + "eod-bulk/%s/%s.csv.gz" % (date_iso[:4], date_iso)
    if symbol is None:
        return _rows(key)
    out = _rows_for(key, symbol)
    if out is None:
        return None
    return out[0] if out else None


def try_bank(path, qs=""):
    """Drop-in for fmp_book.try_harvest's contract: answer a /stable path+querystring from the bank or return None.

    Understands symbol=, period=, limit= (the shapes equity_enrich / fmp_stable callers use).  Anything else -> None.
    """
    from urllib.parse import parse_qs
    q = {k: v[0] for k, v in parse_qs(qs or "").items()}
    path = (path or "").strip("/")
    if "/" in path and "symbol" not in q:            # legacy path-style 'ratios/AAPL'
        path, _, q["symbol"] = path.partition("/")
    sym = q.get("symbol")
    if path in STATEMENTS and sym:
        period = q.get("period", "annual")
        if period in ("FY",):
            period = "annual"
        lim = int(q["limit"]) if str(q.get("limit", "")).isdigit() else None
        return statements(path, sym, period=period, limit=lim)
    if path in SNAPSHOTS and sym:
        return snapshot(path, sym)
    return None


# ---------------------------------------------------------------- the walker bank (non-bulk families) ----------------
WALKER_ROOT = "data/warm/fmp/"


def _period_split(base_annual, base_quarter):
    def pick(q):
        p = str(q.get("period", "annual")).lower()
        return base_quarter if p in ("quarter", "quarterly", "q", "q1", "q2", "q3", "q4") else base_annual
    return pick


# /stable path -> walker dataset id (str) or chooser(query) -> dataset id.  Entity = symbol unless noted.
WALKER_PATHS = {
    "analyst-estimates": _period_split("analyst-estimates-annual", "analyst-estimates-quarter"),
    "enterprise-values": _period_split("enterprise-values-annual", "enterprise-values-quarter"),
    "key-metrics": _period_split("key-metrics-annual", "key-metrics-quarter"),
    "ratios": _period_split("ratios-annual", "ratios-quarter"),
    "financial-growth": _period_split("financial-growth-annual", "financial-growth-quarter"),
    "income-statement-as-reported": _period_split("income-statement-as-reported-annual", "income-statement-as-reported-quarter"),
    "balance-sheet-statement-as-reported": _period_split("balance-sheet-statement-as-reported-annual", "balance-sheet-statement-as-reported-quarter"),
    "cash-flow-statement-as-reported": _period_split("cash-flow-statement-as-reported-annual", "cash-flow-statement-as-reported-quarter"),
    "financial-statement-full-as-reported": "financial-statement-full-as-reported-annual",
    "revenue-product-segmentation": _period_split("revenue-product-segmentation-annual", "revenue-product-segmentation-quarter"),
    "revenue-geographic-segmentation": _period_split("revenue-geographic-segmentation-annual", "revenue-geographic-segmentation-quarter"),
    "price-target": "price-target", "price-target-consensus": "price-target-consensus", "price-target-news": "price-target-news",
    "grades": "grades", "grades-historical": "grades-historical", "grades-news": "grades-news",
    "ratings-historical": "ratings-historical", "historical-rating": "historical-rating",
    "analyst-stock-recommendations": "analyst-stock-recommendations",
    "levered-discounted-cash-flow": "levered-discounted-cash-flow", "owner-earnings": "owner-earnings",
    "financial-reports-dates": "financial-reports-dates",
    "company-core-information": "company-core-information", "company-notes": "company-notes", "key-executives": "key-executives",
    "governance-executive-compensation": "governance-executive-compensation", "employee-count": "employee-count",
    "historical/employee-count": "historical-employee-count", "historical/shares-float": "historical-shares-float",
    "market-capitalization": "market-capitalization", "historical-market-capitalization": "historical-market-capitalization",
    "dividends": "dividends", "splits": "splits", "earnings": "earnings", "earnings-surprises": "earnings-surprises",
    "sec-profile": "sec-profile", "sec-filings-search/symbol": "sec-filings-search-symbol",
    "acquisition-of-beneficial-ownership": "acquisition-of-beneficial-ownership", "fail_to_deliver": "fail-to-deliver",
    "insider-trading/search": "insider-trading-search", "insider-trading/statistics": "insider-trading-statistics",
    "senate-trades": "senate-trades", "house-trades": "house-trades",
    "esg-ratings": "esg-ratings", "esg-disclosures": "esg-disclosures",
    "news/stock": "news-stock", "news/press-releases": "news-press-releases", "historical/social-sentiment": "historical-social-sentiment",
    "stock-peers": "stock-peers", "industry-classification-search": "industry-classification-search",
    "etf/info": "etf-info", "etf/holdings": "etf-holdings", "etf/portfolio-dates": "etf-portfolio-dates",
    "etf/sector-weightings": "etf-sector-weightings", "etf/country-weightings": "etf-country-weightings",
    "etf/asset-exposure": "etf-asset-exposure", "etf/holder": "etf-holder",
    "funds/disclosure-dates": "funds-disclosure-dates", "funds/disclosure-holders-latest": "funds-disclosure-holders-latest",
    "historical-price-eod/full": "historical-price-eod-full", "historical-price-eod/dividend-adjusted": "historical-price-eod-dividend-adjusted",
    "historical-price-eod/non-split-adjusted": "historical-price-eod-non-split-adjusted",
    "historical-price-eod/light": "historical-price-eod-full",            # projected to FMP's light shape below (symbol, date, price, volume)
    "earning-call-transcript-dates": "earning-call-transcript-dates",
    "economic-indicators": ("economic-indicators", "name"),
    "commitment-of-traders-report": ("commitment-of-traders-report", "symbol"),
    "commitment-of-traders-analysis": ("commitment-of-traders-analysis", "symbol"),
    "institutional-ownership/dates": ("institutional-ownership-dates", "cik"),
    "institutional-ownership/holder-performance-summary": ("institutional-ownership-holder-performance-summary", "cik"),
    "exchange-market-hours": ("exchange-market-hours", "exchange"), "holidays-by-exchange": ("holidays-by-exchange", "exchange"),
}
WALKER_PERIOD_PATHS = {
    "institutional-ownership/symbol-positions-summary": ("institutional-ownership-symbol-positions-summary", "symbol"),
    "institutional-ownership/extract-analytics/holder": ("institutional-ownership-extract-analytics-holder", "symbol"),
    "institutional-ownership/holder-industry-breakdown": ("institutional-ownership-holder-industry-breakdown", "cik"),
    "institutional-ownership/extract": ("institutional-ownership-extract", "cik"),
    "earning-call-transcript": ("earning-call-transcript", "symbol"),
    "funds/disclosure": ("funds-disclosure", "symbol"),
}
WALKER_LISTS = {
    "stock-list", "etf-list", "actively-trading-list", "financial-statement-symbol-list", "tradable-list", "available-exchanges",
    "available-sectors", "available-industries", "available-countries", "index-list", "commodities-list", "forex-list",
    "cryptocurrency-list", "earnings-transcript-list", "commitment-of-traders-list", "insider-trading-transaction-type",
    "standard-industrial-classification-list", "symbol-change", "all-exchange-market-hours", "market-risk-premium", "treasury-rates",
    "sp500-constituent", "nasdaq-constituent", "dowjones-constituent", "historical-sp500-constituent", "historical-nasdaq-constituent",
    "historical-dowjones-constituent",
}
_SAFE = None


def _safe(s):
    import re
    global _SAFE
    _SAFE = _SAFE or re.compile(r"[^A-Za-z0-9._=^-]")
    return _SAFE.sub("_", str(s))[:120] or "_"


def _wjson(key):
    raw = _get(key)
    if not raw:
        return None
    try:
        return json.loads(raw.decode("utf-8", "replace"))
    except Exception:  # noqa: BLE001
        return None


def walker_manifest():
    raw = _get(WALKER_ROOT + "manifest.json")
    try:
        return json.loads(raw) if raw else {}
    except Exception:  # noqa: BLE001
        return {}


def walker(dataset, entity=None, period=None, day=None, exchange=None):
    """Rows banked by justhodl-fmp-walker: lists (entity None -> latest), per-entity files, per-entity-period files
    (period=(year, quarter)), dated feeds (day='YYYY-MM-DD') and month windows (day='YYYY-MM').  None when not banked."""
    key = WALKER_ROOT + dataset
    if entity is None and period is None and day is None:
        return _wjson(key + "/latest.json.gz")
    if entity is not None:
        key += "/" + _safe(entity)
    if exchange:
        key += "/" + _safe(exchange)
    if period:
        key += "/%dQ%d" % (int(period[0]), int(period[1]))
    if day:
        key += ("/%s/%s" % (day[:4], day)) if (entity is None and len(day) == 10) else ("/" + day)
    return _wjson(key + ".json.gz")


def walker_days(dataset, days=30, end=None, where=None):
    """A daily_dated walker feed (insider-trading-latest, sector/industry pe + performance snapshots, 13f-asset-allocation):
    [(day, rows), ...] newest first for the last `days` calendar days ending at `end` (today UTC); days the bank lacks are
    skipped (a miss is cached, so the scan is cheap).  `where(row) -> bool` filters each day's rows AS THEY ARE READ, so a
    whole-feed day file is never retained past the predicate (the insider feed is ~3,000 rows a day).  [] when nothing is
    banked."""
    from datetime import date, datetime, timedelta, timezone
    out = []
    try:
        last = date.fromisoformat(end) if end else datetime.now(timezone.utc).date()
    except (TypeError, ValueError):
        last = datetime.now(timezone.utc).date()
    for i in range(max(0, int(days))):
        day = (last - timedelta(days=i)).isoformat()
        rows = walker(dataset, day=day)
        if isinstance(rows, list) and rows:
            if where is not None:
                rows = [r for r in rows if where(r)]
            out.append((day, rows))
    return out


def walker_latest_days(dataset, days=10, end=None, where=None):
    """Every banked day of a latest_pages walker feed (<id>/<YYYY-MM-DD>.json.gz: grades-latest-news, price-target-latest-news,
    institutional-ownership-latest, senate/house-latest, news-*) in the last `days`: [(day, rows), ...] newest first,
    `where` filtering on read.  Successive page-sets overlap (each day re-pulls the newest rows) - de-duplicate downstream."""
    from datetime import date, datetime, timedelta, timezone
    out = []
    try:
        last = date.fromisoformat(end) if end else datetime.now(timezone.utc).date()
    except (TypeError, ValueError):
        last = datetime.now(timezone.utc).date()
    for i in range(max(0, int(days))):
        day = (last - timedelta(days=i)).isoformat()
        rows = _wjson(WALKER_ROOT + dataset + "/" + day + ".json.gz")
        if isinstance(rows, list) and rows:
            if where is not None:
                rows = [r for r in rows if where(r)]
            out.append((day, rows))
    return out


def walker_latest(dataset, lookback_days=10, end=None):
    """The newest banked page-set of a latest_pages walker feed (institutional-ownership-latest, senate-latest,
    house-latest, news-*-latest, mergers-acquisitions-latest, grades/price-target news ...), written as
    <id>/<YYYY-MM-DD>.json.gz: (day, rows) or (None, None) when none of the last `lookback_days` days is banked."""
    from datetime import date, datetime, timedelta, timezone
    try:
        last = date.fromisoformat(end) if end else datetime.now(timezone.utc).date()
    except (TypeError, ValueError):
        last = datetime.now(timezone.utc).date()
    for i in range(max(1, int(lookback_days))):
        day = (last - timedelta(days=i)).isoformat()
        rows = _wjson(WALKER_ROOT + dataset + "/" + day + ".json.gz")
        if isinstance(rows, list) and rows:
            return day, rows
    return None, None


def walker_pages(dataset, day=None, lookback_days=10, max_pages=400):
    """Iterate the pages of a paged reference feed (shares-float-all, cik-list ...; <id>/<day>/pNNN.json.gz) one page at
    a time - memory stays at one page.  Yields (day, page_no, rows); nothing when the bank has no such day."""
    from datetime import date, datetime, timedelta, timezone
    days = [day] if day else []
    if not days:
        last = datetime.now(timezone.utc).date()
        days = [(last - timedelta(days=i)).isoformat() for i in range(max(1, int(lookback_days)))]
    for d in days:
        first = _wjson(WALKER_ROOT + dataset + "/" + d + "/p000.json.gz")
        if not isinstance(first, list):
            continue
        yield d, 0, first
        for page in range(1, max(1, int(max_pages))):
            rows = _wjson(WALKER_ROOT + dataset + "/" + d + "/p%03d.json.gz" % page)
            if not isinstance(rows, list):
                return
            yield d, page, rows
        return



def try_walker(path, q):
    """Answer a /stable path + parsed query from the walker bank (same shapes the live endpoint returns) or None."""
    head = (path or "").strip("/")
    if head in WALKER_LISTS and not q.get("symbol"):
        return walker(head.replace("/", "-"))
    spec = WALKER_PATHS.get(head)
    if spec is not None:
        if callable(spec):
            ds, ent_key = spec(q), "symbol"
        elif isinstance(spec, tuple):
            ds, ent_key = spec
        else:
            ds, ent_key = spec, "symbol"
        ent = q.get(ent_key)
        if not ent:
            return None
        rows = walker(ds, ent, exchange=q.get("exchange") if ds.startswith("historical-sector") or ds.startswith("historical-industry") else None)
        if rows is None:
            return None
        if head == "historical-price-eod/light" and isinstance(rows, list):
            # the light endpoint is the full file's (symbol, date, price=close, volume) - the same bank file answers both
            rows = [{"symbol": r.get("symbol") or ent, "date": r.get("date"), "price": r.get("close") if r.get("close") is not None else r.get("price"), "volume": r.get("volume")}
                    for r in rows if isinstance(r, dict) and r.get("date")]
        lim = q.get("limit")
        if isinstance(rows, list) and str(lim or "").isdigit():
            rows = rows[: int(lim)]
        return rows
    pspec = WALKER_PERIOD_PATHS.get(head)
    if pspec and q.get(pspec[1]) and q.get("year") and q.get("quarter"):
        try:
            return walker(pspec[0], q.get(pspec[1]), period=(int(q["year"]), int(str(q["quarter"]).replace("Q", ""))))
        except (TypeError, ValueError):
            return None
    return None


_try_bank_bulk = try_bank


def try_bank(path, qs=""):  # noqa: F811 - the public entry point now covers both banks
    """Bulk bank first (fmp-bank), then the walker bank (fmp-walker); None -> the caller goes live."""
    hit = _try_bank_bulk(path, qs)
    if hit:
        return hit
    from urllib.parse import parse_qs
    q = {k: v[0] for k, v in parse_qs(qs or "").items()}
    p = (path or "").strip("/")
    if "/" in p and "symbol" not in q and p.split("/")[0] in WALKER_PATHS and p.count("/") == 1 and not p.startswith(("historical/", "insider-trading/", "etf/", "funds/", "news/", "institutional-ownership/", "sec-filings-search/", "historical-price-eod/")):
        p, _, q["symbol"] = p.partition("/")                # legacy path-style 'dividends/AAPL'
    try:
        return try_walker(p, q)
    except Exception:  # noqa: BLE001
        return None
