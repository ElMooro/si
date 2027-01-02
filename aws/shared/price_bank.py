"""Dated daily closes from JustHodl's own price banks, as identified marks that can be re-verified (grading loop v5.1).

Equities and ETFs: data/warm/polygon-full/eod/<T>.json.gz - Polygon's grouped-daily sessions transposed per ticker
(justhodl-polygon-eod). Each row is the session Polygon published, adjusted for the splits Polygon knew when the
session's grouped file was fetched (data/warm/polygon-full/grouped/<Y>/<D>.json.gz; its write time is the fetch time).
So a split that executes after a session was fetched is NOT inside that session's row; this module finds those splits
in the banked Polygon split reference (data/warm/polygon-bank/splits/<YYYY-MM>.json.gz) and puts both ends of a pair on
the same share basis. A large split must also show in the bars (the close-to-close ratio lands on the split ratio);
when the two disagree the pair is refused, never guessed.

Crypto: data/warm/katlin/crypto-bars/<SYM>.json.gz (Polygon X:<SYM>USD daily bars, UTC days). Only finished days
are used.

Clock: a daily mark is observed at the END of its aggregation period (next midnight, New York for equities, UTC for
crypto), the same convention as outcome_price_evidence's Polygon parser. Prices are price returns: dividends are not
included on either the asset or the benchmark.

Evidence: evidence_sha256 binds (bank, symbol, bar timestamp, raw close). verify_mark() re-reads the bank row,
recomputes the digest, the split plan and the adjusted price. Nothing here calls a provider.
"""
from __future__ import annotations

from array import array
from bisect import bisect_left, bisect_right
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import hashlib
import json
import math
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
EOD_ROOT = "data/warm/polygon-full/eod/"
GROUPED_ROOT = "data/warm/polygon-full/grouped/"
SPLITS_ROOT = "data/warm/polygon-bank/splits/"
CRYPTO_ROOT = "data/warm/katlin/crypto-bars/"
EQUITY_PARSER = "jh-price-bank-close.v1"
CRYPTO_PARSER = "jh-crypto-bank-close.v1"
EQUITY_PROVIDER = "polygon-bank"
CRYPTO_PROVIDER = "polygon-crypto-bank"
CLOCK_BASIS = "aggregate_period_end_not_trade_time"
LARGE_SPLIT_LN = math.log(1.25)       # a split this large must show in the bars
SPLIT_TOL_LN = math.log(1.15)         # the printed ratio must land within 15% of the split's factor
JUMP_LN = math.log(2.5)               # an unexplained one-session move this large refuses the pair
GAP_DAYS = 10                         # rows further apart than this may be two different listings
NEAR_SESSIONS = 5                     # how far an entry/exit may slide to find a printed close
CLOSE_HOUR_ET = 16
CRYPTO_IDS = frozenset(('BTC', 'ETH', 'SOL', 'XRP', 'LTC', 'BCH', 'DOGE', 'ADA', 'AVAX', 'LINK'))


def sha(obj):
    return hashlib.sha256(json.dumps(obj, separators=(",", ":"), sort_keys=False).encode()).hexdigest()


def et_midnight_ms(day):
    d = day if isinstance(day, date) else date.fromisoformat(str(day)[:10])
    return int(datetime(d.year, d.month, d.day, tzinfo=ET).timestamp() * 1000)


def utc_midnight_ms(day):
    d = day if isinstance(day, date) else date.fromisoformat(str(day)[:10])
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp() * 1000)


def session_of(t_ms, kind="equity"):
    tz = ET if kind == "equity" else timezone.utc
    return datetime.fromtimestamp(t_ms / 1000, tz).date().isoformat()


def close_time(t_ms, kind="equity"):
    """When the session's close is printed (UTC)."""
    if kind == "equity":
        d = datetime.fromtimestamp(t_ms / 1000, ET)
        return d.replace(hour=CLOSE_HOUR_ET, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
    return datetime.fromtimestamp(t_ms / 1000, timezone.utc) + timedelta(days=1)


def period_end(t_ms, kind="equity"):
    if kind == "equity":
        d = datetime.fromtimestamp(t_ms / 1000, ET).date() + timedelta(days=1)
        return datetime(d.year, d.month, d.day, tzinfo=ET).astimezone(timezone.utc)
    return datetime.fromtimestamp(t_ms / 1000, timezone.utc) + timedelta(days=1)


def bank_symbol(symbol):
    """Polygon's spelling of a share class: BRK-B -> BRK.B. Crypto pairs keep their -USD."""
    s = str(symbol or "").strip().upper()
    if s.endswith("-USD"):
        return s
    parts = s.split("-")
    if len(parts) == 2 and parts[0].isalpha() and parts[1].isalpha() and len(parts[1]) == 1:
        return parts[0] + "." + parts[1]
    return s


class Series:
    __slots__ = ("symbol", "kind", "key", "t", "c")

    def __init__(self, symbol, kind, key, t, c):
        self.symbol, self.kind, self.key, self.t, self.c = symbol, kind, key, t, c

    def __len__(self):
        return len(self.t)

    def index(self, t_ms):
        i = bisect_left(self.t, t_ms)
        return i if i < len(self.t) and self.t[i] == t_ms else None

    def session_index(self, day):
        """Index of the bar for the session `day` (YYYY-MM-DD), whatever hour the bank stamped it at."""
        i = bisect_left(self.t, et_midnight_ms(day))
        return i if i < len(self.t) and session_of(self.t[i], self.kind) == str(day)[:10] else None

    @property
    def last_t(self):
        return self.t[-1] if len(self.t) else None


def _load_json(s3, bucket, key):
    raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def _missing(exc):
    code = str(((getattr(exc, "response", None) or {}).get("Error") or {}).get("Code") or "")
    return code in ("NoSuchKey", "404", "NotFound") or "NoSuchKey" in type(exc).__name__


class Bank:
    """Per-run read cache over the banks. Thread-safe enough for preload(); grading itself is single-threaded."""

    def __init__(self, s3, bucket, now=None):
        self.s3, self.bucket = s3, bucket
        self.now = now or datetime.now(timezone.utc)
        self.equities, self.cryptos, self.split_months, self.fetched = {}, {}, {}, {}
        self.stats = {"equity_read": 0, "equity_missing": 0, "crypto_read": 0, "crypto_missing": 0,
                      "split_months_read": 0, "fetch_heads": 0, "errors": 0}

    # ---------------------------------------------------------------- loading
    def equity(self, symbol):
        sym = bank_symbol(symbol)
        if sym in self.equities:
            return self.equities[sym]
        key = EOD_ROOT + sym + ".json.gz"
        series = None
        try:
            doc = _load_json(self.s3, self.bucket, key)
            fields = doc.get("fields") or []
            if str(doc.get("ticker") or "").upper() == sym and doc.get("adjusted") is True and fields[:1] == ["t"] and "c" in fields:
                ci = fields.index("c")
                rows = sorted((r for r in doc.get("rows") or [] if isinstance(r, list) and len(r) > ci), key=lambda r: r[0])
                t, c = array("q"), array("d")
                for r in rows:
                    try:
                        tv, cv = int(r[0]), float(r[ci])
                    except (TypeError, ValueError):
                        continue
                    if cv > 0 and math.isfinite(cv) and (not len(t) or tv > t[-1]):
                        t.append(tv)
                        c.append(cv)
                series = Series(sym, "equity", key, t, c)
                self.stats["equity_read"] += 1
        except Exception as e:  # noqa: BLE001
            self.stats["equity_missing" if _missing(e) else "errors"] += 1
        self.equities[sym] = series
        return series

    def crypto(self, symbol):
        sym = str(symbol or "").upper().removesuffix("-USD").removeprefix("X:")
        if sym.endswith("USD") and len(sym) > 3:
            sym = sym[:-3]
        if sym in self.cryptos:
            return self.cryptos[sym]
        key = CRYPTO_ROOT + sym + ".json.gz"
        series = None
        try:
            doc = _load_json(self.s3, self.bucket, key)
            banked = str(doc.get("banked_at") or "")[:10]
            rows = sorted((r for r in doc.get("rows") or [] if isinstance(r, list) and len(r) >= 5), key=lambda r: str(r[0]))
            t, c = array("q"), array("d")
            for r in rows:
                day = str(r[0])[:10]
                # a day is final only when the bank was written after it ended, and it is not the newest row
                if not banked or day >= banked or r is rows[-1]:
                    continue
                try:
                    cv = float(r[4])
                except (TypeError, ValueError):
                    continue
                tv = utc_midnight_ms(day)
                if cv > 0 and math.isfinite(cv) and (not len(t) or tv > t[-1]):
                    t.append(tv)
                    c.append(cv)
            series = Series(sym, "crypto", key, t, c)
            self.stats["crypto_read"] += 1
        except Exception as e:  # noqa: BLE001
            self.stats["crypto_missing" if _missing(e) else "errors"] += 1
        self.cryptos[sym] = series
        return series

    def preload(self, equities=(), cryptos=(), threads=32):
        eq = [s for s in {bank_symbol(x) for x in equities} if s and s not in self.equities]
        cr = [s for s in set(cryptos) if s and s not in self.cryptos]
        with ThreadPoolExecutor(max_workers=threads) as pool:
            list(pool.map(self.equity, eq))
            list(pool.map(self.crypto, cr))

    def calendar(self):
        return self.equity("SPY")

    def _split_month(self, month):
        """{ticker: [[execution_date, split_from, split_to], ...]} for one month; None when the file failed to read."""
        if month not in self.split_months:
            index = {}
            try:
                doc = _load_json(self.s3, self.bucket, SPLITS_ROOT + month + ".json.gz")
                rows = doc if isinstance(doc, list) else (doc.get("results") or [])
                for r in rows:
                    if not isinstance(r, dict):
                        continue
                    try:
                        a, b = float(r.get("split_from")), float(r.get("split_to"))
                    except (TypeError, ValueError):
                        continue
                    if a > 0 and b > 0 and a != b:
                        index.setdefault(str(r.get("ticker") or "").upper(), []).append(
                            [str(r.get("execution_date") or "")[:10], a, b])
                self.stats["split_months_read"] += 1
            except Exception as e:  # noqa: BLE001
                if not _missing(e):
                    self.stats["errors"] += 1
                    index = None
            self.split_months[month] = index
        return self.split_months[month]

    def splits(self, symbol, after_day, upto_day):
        """Recorded splits with execution date in (after_day, upto_day]. None when a month file failed to read."""
        out = []
        d = date.fromisoformat(after_day[:7] + "-01")
        end = upto_day[:7]
        while d.isoformat()[:7] <= end:
            index = self._split_month(d.isoformat()[:7])
            if index is None:
                return None
            for ex, a, b in index.get(symbol, ()):
                if after_day < ex <= upto_day:
                    out.append([ex, a, b])
            d = (d.replace(day=28) + timedelta(days=4)).replace(day=1)
        out.sort()
        return out

    def fetched_on(self, session):
        """New York date on which the session's grouped file was written (fetched from Polygon)."""
        if session not in self.fetched:
            val = None
            try:
                h = self.s3.head_object(Bucket=self.bucket, Key="%s%s/%s.json.gz" % (GROUPED_ROOT, session[:4], session))
                val = h["LastModified"].astimezone(ET).date().isoformat()
                self.stats["fetch_heads"] += 1
            except Exception as e:  # noqa: BLE001
                self.stats["equity_missing" if _missing(e) else "errors"] += 1
            self.fetched[session] = val
        return self.fetched[session]


# -------------------------------------------------------------------- split plan
def split_plan(bank, series, i_entry, i_exit):
    """(pair_splits, entry_factor, problem) for the pair of rows i_entry < i_exit of an equity series.

    pair_splits: every recorded split executed after the entry session and on/before the exit session, each as
    [execution_date, split_from, split_to, applied(bool)] - applied when the entry row predates it (the row was fetched
    before the split executed). entry_factor multiplies the entry close onto the exit's share basis."""
    e_day, x_day = session_of(series.t[i_entry]), session_of(series.t[i_exit])
    recorded = bank.splits(series.symbol, e_day, x_day)
    if recorded is None:
        return None, None, "split_reference_unreadable"
    if not recorded:
        return [], 1.0, None
    fetched = bank.fetched_on(e_day)
    if not fetched:
        return None, None, "entry_fetch_time_unknown"
    plan, factor = [], 1.0
    for ex, a, b in recorded:
        applied = fetched < ex
        f = a / b
        if abs(math.log(f)) >= LARGE_SPLIT_LN:
            printed = _printed(series, ex, f, i_entry, i_exit)
            if printed != applied:
                return None, None, "split_basis_ambiguous"
        if applied:
            factor *= f
        plan.append([ex, a, b, applied])
    return plan, factor, None


def _printed(series, ex_day, factor, i_lo, i_hi):
    """Does the bar series still show the split as a price step on its execution session (or the next two)?"""
    j = bisect_left(series.t, et_midnight_ms(ex_day), i_lo + 1, i_hi + 1)
    for k in range(j, min(j + 3, i_hi + 1)):
        if k <= i_lo:
            continue
        pc, c = series.c[k - 1], series.c[k]
        if pc > 0 and c > 0 and abs(math.log(c / pc) - math.log(factor)) <= SPLIT_TOL_LN:
            return True
    return False


def integrity_problem(series, i_entry, i_exit, plan):
    """A reason to refuse the pair from its own bars, or None: a calendar gap (a possible ticker hand-over) or a
    one-session move too large to be ordinary trading that no applied split explains."""
    explained = set()
    for ex, a, b, applied in plan or []:
        if applied:
            j = bisect_left(series.t, et_midnight_ms(ex), i_entry + 1, i_exit + 1)
            explained.update(range(j, min(j + 3, i_exit + 1)))
    unit = 86_400_000
    for k in range(i_entry + 1, i_exit + 1):
        if (series.t[k] - series.t[k - 1]) / unit > GAP_DAYS:
            return "history_gap"
        pc, c = series.c[k - 1], series.c[k]
        if k not in explained and abs(math.log(c / pc)) > JUMP_LN:
            return "unexplained_price_jump"
    return None


# -------------------------------------------------------------------------- marks
def build_equity_mark(sym, t, raw, factor, basis_session, pair_splits, key):
    t, raw, factor = int(t), float(raw), float(factor)
    return {
        "symbol": sym, "instrument_id": "equity:US:" + sym, "currency": "USD", "provider": EQUITY_PROVIDER,
        "price": raw * factor, "raw_close": raw, "split_factor": factor,
        "as_of": session_of(t), "bar_timestamp_ms": t,
        "observed_at": period_end(t).isoformat(), "observation_time_basis": CLOCK_BASIS,
        "adjustment_basis": "split_adjusted_price", "adjustment_basis_session": basis_session,
        "pair_splits": pair_splits,
        "adjustment_vintage": sha([EQUITY_PROVIDER, sym, basis_session, pair_splits]),
        "evidence_parser": EQUITY_PARSER, "evidence_sha256": sha([EQUITY_PROVIDER, sym, t, raw]),
        "evidence": {"key": key},
    }


def equity_mark(series, i, factor, basis_session, pair_splits):
    return build_equity_mark(series.symbol, series.t[i], series.c[i], factor, basis_session, pair_splits, series.key)


def build_crypto_mark(base, t, raw, key):
    t, raw = int(t), float(raw)
    day = session_of(t, "crypto")
    return {
        "symbol": base + "-USD", "instrument_id": "crypto:%s/USD" % base, "currency": "USD",
        "provider": CRYPTO_PROVIDER, "price": raw, "raw_close": raw, "split_factor": 1.0,
        "as_of": day, "bar_timestamp_ms": t,
        "observed_at": period_end(t, "crypto").isoformat(), "observation_time_basis": CLOCK_BASIS,
        "adjustment_basis": "unadjusted_spot",
        "evidence_parser": CRYPTO_PARSER, "evidence_sha256": sha([CRYPTO_PROVIDER, base, day, raw]),
        "evidence": {"key": key},
    }


def crypto_mark(series, i):
    return build_crypto_mark(series.symbol, series.t[i], series.c[i], series.key)


def pair_marks(bank, series, i_entry, i_exit):
    """(entry_mark, exit_mark, problem) on one comparable basis."""
    if series.kind == "crypto":
        return crypto_mark(series, i_entry), crypto_mark(series, i_exit), None
    plan, factor, problem = split_plan(bank, series, i_entry, i_exit)
    if problem:
        return None, None, problem
    problem = integrity_problem(series, i_entry, i_exit, plan)
    if problem:
        return None, None, problem
    basis = session_of(series.t[i_exit])
    return (equity_mark(series, i_entry, factor, basis, plan), equity_mark(series, i_exit, 1.0, basis, plan), None)


# ------------------------------------------------------------------- verification
def _close(a, b):
    return a is not None and b is not None and math.isclose(float(a), float(b), rel_tol=1e-12, abs_tol=1e-10)


def verify_mark(bank, mark):
    """Re-derive a bank mark from the bank. Returns a list of problems ([] when the mark is reproduced exactly)."""
    try:
        parser = mark.get("evidence_parser")
        t = int(mark.get("bar_timestamp_ms"))
        raw = float(mark.get("raw_close"))
        if parser == CRYPTO_PARSER:
            sym = str(mark.get("instrument_id", "")).removeprefix("crypto:").removesuffix("/USD")
            series = bank.crypto(sym)
            if series is None:
                return ["price_bank_series_unavailable"]
            i = series.index(t)
            if i is None or not _close(series.c[i], raw):
                return ["price_bank_row_missing_or_changed"]
            if mark != crypto_mark(series, i):
                return ["price_bank_mark_not_reproduced"]
            return []
        if parser != EQUITY_PARSER:
            return ["unsupported_price_evidence_parser"]
        sym = str(mark.get("instrument_id", "")).removeprefix("equity:US:")
        if not sym or sym != mark.get("symbol"):
            return ["price_evidence_instrument_mismatch"]
        series = bank.equity(sym)
        if series is None:
            return ["price_bank_series_unavailable"]
        i = series.index(t)
        if i is None or not _close(series.c[i], raw):
            return ["price_bank_row_missing_or_changed"]
        basis = str(mark.get("adjustment_basis_session") or "")
        j = series.session_index(basis) if len(basis) == 10 else None
        if j is None or j < i:
            return ["price_bank_basis_session_invalid"]
        if j == i:
            plan, factor = mark.get("pair_splits") or [], 1.0
            # the exit end: the pair's split list is checked on the entry end; here only the basis must agree
        else:
            plan, factor, problem = split_plan(bank, series, i, j)
            if problem:
                return ["price_bank_" + problem]
            if plan != mark.get("pair_splits"):
                return ["price_bank_split_plan_mismatch"]
        if mark != equity_mark(series, i, factor, basis, plan):
            return ["price_bank_mark_not_reproduced"]
        return []
    except (TypeError, ValueError, KeyError, AttributeError, OverflowError):
        return ["price_bank_mark_invalid"]
