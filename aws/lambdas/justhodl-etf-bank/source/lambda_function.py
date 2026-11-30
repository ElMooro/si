"""justhodl-etf-bank - what fund issuers publish about their own funds, kept day by day.

A bank: it asks the issuers (no key, public files) and keeps what they answer; engines read the warehouse.

  data/warm/etf-bank/ledger/<source>.json.gz     per fund [date, NAV, shares outstanding, net assets], newest first
        sources: ishares, ssga, invesco, proshares, direxion (the issuers' own figures) and fmp (FMP's shares for
        every US-listed fund, read from the FMP bank's profile file: the tier below, refreshed every few days)
  data/warm/etf-bank/holdings/<TICKER>.json.gz   the fund's holdings as the issuer last published them, and the
        quantities of the publication before (so a reader can tell what was bought and sold)
  data/warm/etf-bank/manifest.json               what each source answered in the last run

A fund's net flow is the change in its shares outstanding times its NAV; the ledgers are what that is computed from
when ETF Global's feed (through Massive) is gone. A source that publishes a fund's whole history (iShares' workbook,
State Street's NAV history workbook, Invesco's list of days) fills the fund's ledger back at once: the fund's
flows do not wait for the days to pile up. Events: {} | {"dry_run": true} | {"only": ["ishares", ...]} |
{"workbooks": n} | {"histories": n}
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.error
import urllib.request

import boto3
from botocore.config import Config

import eb_parse as E

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/etf-bank/"
LEDGER = ROOT + "ledger/%s.json.gz"
HOLDINGS = ROOT + "holdings/%s.json.gz"
MANIFEST = ROOT + "manifest.json"
STATE = ROOT + "_state/state.json.gz"
BUDGET_S = int(os.environ.get("BUDGET_S", "800"))
WORKBOOKS_PER_RUN = int(os.environ.get("WORKBOOKS_PER_RUN", "150"))
SEED_BYTES, DAILY_BYTES = 60000, 2500                 # ProShares' NAV file: its head only (newest days first)
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
US = ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA")
ISHARES_CATALOGUE = ("https://www.ishares.com/us/product-screener/product-screener-v3.1.jsn?dcrPath=/templatedata/config/product-screener-v3/data/en/us-ishares/"
                     "ishares-product-screener-backend-config&siteEntryPassthrough=true")
ISHARES_WORKBOOK = ("https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v1/get-fund-document?appSubType=ISHARES&appType=PRODUCT_PAGE"
                    "&component=fundDownload&locale=en_US&portfolioId=%s&targetSite=us-ishares&userType=individual")
SSGA_CATALOGUE = "https://www.ssga.com/bin/v1/ssmp/fund/fundfinder?country=us&language=en&role=intermediary&product=etfs&ui=fund-finder"
SSGA_HISTORY = "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/navhist-us-en-%s.xlsx"
HISTORIES_PER_RUN = int(os.environ.get("HISTORIES_PER_RUN", "64"))      # a source's funds whose whole history is read again each run, by turns
HISTORY_S = int(os.environ.get("HISTORY_S", "240"))                     # the most seconds a source's histories may take of a run
INVESCO_PRICES = "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/%s/prices?idType=ticker&variationType=priceListing&productType=ETF"
INVESCO_HOLDINGS = "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/%s/holdings/fund?idType=ticker&productType=ETF"
INVESCO_HISTORY = "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/%s/navs?idType=ticker&productType=ETF&startDate=%s"
INVESCO_HEADERS = {"Origin": "https://www.invesco.com", "Referer": "https://www.invesco.com/"}
HISTORY_FIRST_DAYS, HISTORY_AGAIN_DAYS = 640, 45      # calendar days asked of a list of days: until the ledger is long (its 420 sessions), and on a fund's later turns
HISTORY_LONG = 250                                    # sessions in a fund's ledger from which only the last days are asked again
PROSHARES_NAV = "https://accounts.profunds.com/etfdata/ByFund/%s-historical_nav.csv"
DIREXION_FILE = "https://www.direxion.com/holdings/%s.csv"
HOSTS = ("https://www.ishares.com/", "https://www.blackrock.com/", "https://www.ssga.com/", "https://dng-api.invesco.com/", "https://accounts.profunds.com/", "https://www.direxion.com/")

_S3 = None


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(retries={"max_attempts": 4, "mode": "standard"}, max_pool_connections=24))
    return _S3


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get_json(key, default=None):
    try:
        body = s3().get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:                         # noqa: BLE001
        return default
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    return json.loads(body)


def put_json(key, doc, cache="no-cache"):
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    extra = {}
    if key.endswith(".gz"):
        body, extra["ContentEncoding"] = gzip.compress(body, 6), "gzip"
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache, **extra)
    return len(body)


def http(url, headers=None, timeout=40, byte_range=None):
    """(status, body bytes). Only the issuers' own hosts are asked. Never raises."""
    if not url.startswith(HOSTS):
        return 0, b""
    h = {"User-Agent": UA, "Accept": "*/*", "Accept-Encoding": "gzip"}
    h.update(headers or {})
    if byte_range:
        h["Range"], h["Accept-Encoding"] = "bytes=0-%d" % (byte_range - 1), "identity"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as resp:
            raw = resp.read()
            if resp.headers.get("Content-Encoding") == "gzip":
                raw = gzip.decompress(raw)
            return resp.status, raw
    except urllib.error.HTTPError as exc:
        return exc.code, b""
    except Exception:                         # noqa: BLE001 - a timeout or reset is a status, not a crash
        return 0, b""


def universe():
    """{ticker: {name, issuer, price, cap}} for every US-listed fund in FMP's profile file, and the file's date."""
    import fmp_bank
    out = {}
    for p in fmp_bank.snapshot("profile") or []:
        if p.get("isEtf") not in (True, "true", "True") or str(p.get("exchange") or "").upper() not in US:
            continue
        t = str(p.get("symbol") or "").upper()
        if t:
            out[t] = {"name": str(p.get("companyName") or "")[:90], "issuer": E.issuer_of(p.get("companyName")), "price": E.num(p.get("price")), "cap": E.num(p.get("marketCap"))}
    as_of = getattr(fmp_bank, "as_of", lambda: None)()
    return out, (str(as_of)[:10] if as_of else None)


class Source:
    """One source's ledger and the count of what happened to it in this run."""

    def __init__(self, name, dry):
        self.name, self.dry = name, dry
        self.ledger = {}
        for t, f in ((get_json(LEDGER % name) or {}).get("funds") or {}).items():       # a ticker once kept with a catalogue's sign after it joins its fund
            ct = E.clean_ticker(t)
            if ct and len(f.get("rows") or []) >= len((self.ledger.get(ct) or {}).get("rows") or []):
                self.ledger[ct] = f
        self.added = self.restated = self.requests = self.bytes = 0
        self.errors = Counter()
        self.days = Counter()
        self.t0 = time.time()
        self.status = "ok"

    def take(self, ticker, rows, name=None, exact=False, count=True):
        """`count` is off for a history read beside the day's own reading: the fund was read once, not twice."""
        a, r = E.merge(self.ledger, ticker, rows, name=name, exact=exact)
        self.added += a
        self.restated += r
        if count and rows and rows[0]:
            self.days[rows[0][0]] += 1

    def close(self):
        funds = sum(1 for f in self.ledger.values() if f["rows"])
        doc = {"schema": E.SCHEMA, "source": self.name, "updated_at": now_iso(), "columns": ["date", "nav", "shares", "net_assets"], "funds": self.ledger}
        size = 0 if self.dry or self.status != "ok" and not self.added else put_json(LEDGER % self.name, doc)
        newest = max(self.days) if self.days else None
        return {"status": self.status, "funds_in_ledger": funds, "funds_read_now": sum(self.days.values()), "newest_day": newest, "funds_on_newest_day": self.days.get(newest, 0),
                "rows_added": self.added, "restated": self.restated, "requests": self.requests, "bytes_read": self.bytes, "errors": dict(self.errors),
                "seconds": round(time.time() - self.t0, 1), "ledger_bytes": size}


def keep_holdings(ticker, issuer, as_of, shares, rows, source, dry, sink=None):
    """The fund's holdings as last published; the publication before is kept as quantities (what changed is a reader's sum)."""
    if not as_of or not rows:
        return False
    rows = E.clean_rows(rows)
    old = get_json(HOLDINGS % ticker) or {}
    if old.get("as_of") == as_of and len(old.get("rows") or []) == len(rows) and old.get("fields_set") == E.HOLDING_FIELDS_SET:
        return False                                        # the same publication, kept with the same fields
    prev = old.get("prev")
    if old.get("as_of") and old.get("as_of") < as_of:
        prev = {"as_of": old["as_of"], "shares": old.get("shares"), "q": {str(r.get("t") or r.get("n")): [r.get("q"), r.get("w")] for r in old.get("rows") or []}}
    doc = {"schema": "etf-holdings.v1", "fund": ticker, "issuer": issuer, "source": source, "as_of": as_of, "shares": shares, "kept_at": now_iso(), "fields_set": E.HOLDING_FIELDS_SET,
           "n": len(rows), "rows": rows, "prev": prev}
    if not dry:
        put_json(HOLDINGS % ticker, doc)
    elif sink is not None:
        sink[ticker] = doc
    return True


def fan(items, fn, workers):
    with ThreadPoolExecutor(workers) as ex:
        return list(ex.map(fn, items))


def histories(src, sizes, asked, fetch, cap, until, workers=6, exact=True):
    """Read the whole history of a source's funds into its ledger: every fund never asked (the largest first), then
    `cap` of the others, the longest ago first. `fetch(ticker)` -> (rows newest first or None, why not, bytes).
    A fund that did not answer is marked as asked and waits its turn like the others. -> (read, the first fund read)."""
    order = E.workbook_order(sizes, asked)
    due = [t for t in order if t not in asked] + [t for t in order if t in asked][:cap]
    read, first = 0, None
    for i in range(0, len(due), workers * 4):
        if time.time() > until:
            src.errors["histories left for the next run"] += len(due) - i
            break
        for t, (rows, why, size) in zip(due[i:i + workers * 4], fan(due[i:i + workers * 4], fetch, workers)):
            src.requests += 1
            src.bytes += size
            asked[t] = now_iso()
            if not rows:
                src.errors["history: %s" % (why or "not read")] += 1
                continue
            src.take(t, rows, exact=exact, count=False)
            read += 1
            first = first or {"fund": t, "days": len(rows), "newest": rows[0], "oldest": rows[-1]}
    src.errors["histories read"] = read
    return read, first


def run(event, context):
    t0 = time.time()
    deadline = t0 + BUDGET_S
    dry = bool(event.get("dry_run"))
    only = set(event.get("only") or [])
    want = lambda n: not only or n in only                                  # noqa: E731
    state = get_json(STATE) or {}
    seen = state.setdefault("workbooks", {})
    missed = state.setdefault("workbook_misses", {})        # a fund whose workbook was asked for and not read: it waits its turn like the others
    if state.get("holding_fields_set") != E.HOLDING_FIELDS_SET:
        seen.clear()                                        # the holdings on file were kept with fewer fields: every fund is due again, the largest first
        state["holding_fields_set"] = E.HOLDING_FIELDS_SET
    uni, fmp_day = universe()
    by_issuer = {}
    for t, u in uni.items():
        by_issuer.setdefault(u["issuer"], []).append(t)
    report, samples, held, books, sink = {}, {}, Counter(), {}, ({} if dry and event.get("keep") else None)

    # ----------------------------------------------------------------------------------------------- iShares catalogue
    cat = {}
    if want("ishares"):
        src_i = src = Source("ishares", dry)
        st, raw = http(ISHARES_CATALOGUE, timeout=60)
        src.requests, src.bytes = 1, len(raw)
        try:
            if st != 200:
                raise E.NotHandled("status %d" % st)
            listed = E.ishares_screener(raw.decode("utf-8", "replace"))
            cat = {t: v for t, v in listed.items() if v["etf"]}
            for t in set(listed) - set(cat):
                # a mutual fund's share class: its entry carries the whole fund's assets, so no shares can be made of it, and it has no workbook
                src.errors["not an ETF, left out"] += 1
                if src.ledger.pop(t, None) is not None:
                    src.errors["not an ETF, taken out of the ledger"] += 1
                seen.pop(t, None)
                missed.pop(t, None)
            for t, v in cat.items():
                if v["row"]:
                    src.take(t, [v["row"]], name=v["name"])           # derived (net assets / NAV): never over a day the workbook gave exactly
        except (E.NotHandled, ValueError) as exc:
            src.status = "catalogue not read: %s" % str(exc)[:80]
    # ------------------------------------------------------------------------------------------------- State Street
    if want("ssga"):
        src = Source("ssga", dry)
        st, raw = http(SSGA_CATALOGUE, timeout=60)
        src.requests, src.bytes = 1, len(raw)
        try:
            if st != 200:
                raise E.NotHandled("status %d" % st)
            listed = E.ssga_finder(raw.decode("utf-8", "replace"))
            for t, v in listed.items():
                src.take(t, [v["row"]], name=v["name"])           # derived (net assets / NAV): never over a day the workbook gave exactly

            def ssga_book(t):
                st, raw = http(SSGA_HISTORY % t.lower(), timeout=60)
                if st != 200:
                    return None, "status %d" % st, len(raw)
                try:
                    return E.ssga_history(raw, t)[1], None, len(raw)
                except E.NotHandled as exc:
                    return None, str(exc)[:60], len(raw)
                except Exception as exc:                # noqa: BLE001 - a workbook of another make is a count in the report, not a crash
                    return None, "not read (%s)" % type(exc).__name__, len(raw)
            if want("histories"):
                _n, first = histories(src, {t: (v["row"] or [0, 0, 0, 0])[3] for t, v in listed.items()}, state.setdefault("ssga_histories", {}), ssga_book,
                                      int(event.get("histories", HISTORIES_PER_RUN)), min(deadline - 120, time.time() + HISTORY_S))
                if first:
                    samples["ssga_history"] = first
        except (E.NotHandled, ValueError) as exc:
            src.status = "catalogue not read: %s" % str(exc)[:80]
        report["ssga"], books["ssga"] = src.close(), src.ledger

    # ---------------------------------------------------------------------------------------------------- ProShares
    if want("proshares"):
        src = Source("proshares", dry)

        def one_p(t):
            size = DAILY_BYTES if len((src.ledger.get(t) or {}).get("rows") or []) > 30 else SEED_BYTES
            st, raw = http(PROSHARES_NAV % t, timeout=30, byte_range=size)
            try:
                rows = E.proshares_nav(raw.decode("utf-8", "replace"), t) if st in (200, 206) else None
            except E.NotHandled:
                rows = None
            return t, st, rows, len(raw)
        for t, st, rows, size in fan(sorted(by_issuer.get("ProShares") or []), one_p, 6):
            src.requests += 1
            src.bytes += size
            if rows:
                src.take(t, rows, name=uni[t]["name"], exact=True)
            else:
                src.errors["status %d" % st if st not in (200, 206) else "not this fund's file"] += 1
        report["proshares"], books["proshares"] = src.close(), src.ledger

    # ----------------------------------------------------------------------------------------------------- Direxion
    if want("direxion"):
        src = Source("direxion", dry)

        def one_d(t):
            st, raw = http(DIREXION_FILE % t, timeout=30)
            try:
                d = E.direxion_csv(raw.decode("utf-8", "replace"), t) if st == 200 else None
            except E.NotHandled:
                d = None
            return t, st, d, len(raw)
        for t, st, d, size in fan(sorted(by_issuer.get("Direxion") or []), one_d, 4):
            src.requests += 1
            src.bytes += size
            if d and d["shares"] and d["as_of"]:
                # the file carries shares but no NAV: the fund's last price (FMP) stands in for it, so a flow is shares moved x price
                src.take(t, [E.row(d["as_of"], uni[t]["price"], d["shares"])], name=uni[t]["name"], exact=True)
                if keep_holdings(t, "Direxion", d["as_of"], d["shares"], d["rows"], "Direxion daily file", dry, sink):
                    held["direxion"] += 1
            else:
                src.errors["status %d" % st if st != 200 else "not this fund's file"] += 1
        report["direxion"], books["direxion"] = src.close(), src.ledger

    # ------------------------------------------------------------------------------- FMP's shares for every US fund
    if want("fmp"):
        src = Source("fmp", dry)
        if fmp_day:
            for t, u in uni.items():
                if u["price"] and u["cap"] and u["price"] > 0 and u["cap"] > 0:
                    k = E.changed_only(src.ledger, t, E.row(fmp_day, u["price"], u["cap"] / u["price"], u["cap"]), name=u["name"])
                    src.added += k
                    src.days[fmp_day] += 1
        else:
            src.status = "the FMP bank gave no date"
        report["fmp"], books["fmp"] = src.close(), src.ledger

    # ------------------------------------------------------------------------------------------------------ Invesco
    if want("invesco"):
        src = Source("invesco", dry)

        seen_inv = state.setdefault("invesco_holdings", {})

        def one(t):
            st, raw = http(INVESCO_PRICES % t, headers=INVESCO_HEADERS, timeout=30)
            try:
                r = E.invesco_prices(raw.decode("utf-8", "replace"), t) if st == 200 else None
            except (E.NotHandled, ValueError):
                r = None
            return t, st, r, len(raw)
        priced = {}
        for t, st, r, size in fan(sorted(by_issuer.get("Invesco") or []), one, 12):
            src.requests += 1
            src.bytes += size
            if r:
                src.take(t, [r], name=uni[t]["name"], exact=True)
                priced[t] = r
            else:
                src.errors["status %d" % st if st != 200 else "not this fund's document"] += 1

        asked_inv = state.setdefault("invesco_histories", {})

        def invesco_days(t):
            # the whole span until the fund's ledger is long (a fund whose first asking failed is asked for the whole span again)
            have = len((src.ledger.get(t) or {}).get("rows") or [])
            since = (datetime.now(timezone.utc) - timedelta(days=HISTORY_AGAIN_DAYS if have >= HISTORY_LONG else HISTORY_FIRST_DAYS)).strftime("%Y-%m-%d")
            st, raw = http(INVESCO_HISTORY % (t, since), headers=INVESCO_HEADERS, timeout=60)
            if st != 200:
                return None, "status %d" % st, len(raw)
            try:
                return E.invesco_history(raw.decode("utf-8", "replace"), priced[t]), None, len(raw)
            except E.NotHandled as exc:
                return None, str(exc)[:60], len(raw)
            except Exception as exc:                    # noqa: BLE001
                return None, "not read (%s)" % type(exc).__name__, len(raw)
        if want("histories") and priced:
            # derived (net assets / NAV, to the share): never over the day the fund's own document gave exactly
            _n, first = histories(src, {t: r[3] for t, r in priced.items()}, asked_inv, invesco_days, int(event.get("histories", HISTORIES_PER_RUN)),
                                  min(deadline - 120, time.time() + HISTORY_S), exact=False)
            if first:
                samples["invesco_history"] = first

        def one_h(t):
            st, raw = http(INVESCO_HOLDINGS % t, headers=INVESCO_HEADERS, timeout=30)
            try:
                return t, st, (E.invesco_holdings(raw.decode("utf-8", "replace"), t) if st == 200 else None), len(raw)
            except (E.NotHandled, ValueError):
                return t, st, None, len(raw)
        todo = sorted(priced, key=lambda t: seen_inv.get(t, ""))[:int(event.get("invesco_holdings", 120))] if deadline - time.time() > 420 else []
        # a dozen at a time, four abreast; a dozen refusals in a row and the rest wait for tomorrow's run
        for i in range(0, len(todo), 12):
            answered = 0
            for t, st, hold, size in fan(todo[i:i + 12], one_h, 4):
                src.requests += 1
                src.bytes += size
                if hold and hold["rows"]:
                    answered += 1
                    seen_inv[t] = now_iso()
                    if keep_holdings(t, "Invesco", hold["as_of"], priced[t][2], hold["rows"], "Invesco holdings", dry, sink):
                        held["invesco"] += 1
                else:
                    src.errors["holdings status %d" % st if st != 200 else "holdings not this fund's"] += 1
            if not answered:
                src.errors["holdings left for the next run"] += len(todo) - i - len(todo[i:i + 12])
                break
        report["invesco"], books["invesco"] = src.close(), src.ledger

    # ------------------------------------------------- iShares' workbooks, last, with the time the other sources left
    if want("ishares"):
        src = src_i
        # the workbooks: holdings, and every day's exact shares since inception; a few funds a run, the largest first
        sizes = {t: (v["row"] or [0, 0, 0, 0])[3] for t, v in cat.items()}
        if cat and want("workbooks"):
            cap = int(event.get("workbooks", WORKBOOKS_PER_RUN))
            order = E.workbook_order(sizes, seen)
            done = 0
            for t in order[:cap]:
                if deadline - time.time() < 45:
                    break
                st, raw = http(ISHARES_WORKBOOK % cat[t]["pid"], timeout=90)
                src.requests += 1
                src.bytes += len(raw)
                why = None
                if st != 200:
                    why = "workbook status %d" % st
                else:
                    try:
                        wb = E.ishares_workbook(raw)
                    except E.NotHandled as exc:
                        why = str(exc)[:50]
                if why:
                    # asked and not read: marked as asked, so it comes round again with its lap and not at the head of every run
                    src.errors[why] += 1
                    seen[t] = now_iso()
                    missed[t] = {"n": (missed.get(t) or {}).get("n", 0) + 1, "why": why, "at": seen[t]}
                    continue
                missed.pop(t, None)
                if wb["history"]:
                    src.take(t, wb["history"], name=cat[t]["name"], exact=True)
                if keep_holdings(t, "iShares", wb["as_of"], wb["shares"], wb["rows"], "iShares fund download", dry, sink):
                    held["ishares"] += 1
                seen[t] = now_iso()
                done += 1
                samples.setdefault("ishares_workbook", {"fund": t, "as_of": wb["as_of"], "shares": wb["shares"], "holdings": len(wb["rows"]), "history_days": len(wb["history"]),
                                                        "first_rows": wb["rows"][:3], "history_head": wb["history"][:3]})
                time.sleep(0.15)
            src.errors["workbooks read"] = done
        report["ishares"], books["ishares"] = src.close(), src.ledger

    manifest = {"engine": "justhodl-etf-bank", "version": E.VERSION, "schema": E.SCHEMA, "generated_at": now_iso(), "universe": {"us_listed_funds": len(uni), "as_of": fmp_day,
                "by_issuer": dict(Counter(u["issuer"] or "other" for u in uni.values()).most_common(30))},
                "sources": report, "holdings_kept_now": dict(held), "workbooks_seen": len(set(seen) - set(missed)), "workbooks_not_read": len(missed), "holding_fields_set": E.HOLDING_FIELDS_SET, "run_seconds": round(time.time() - t0, 1), "dry_run": dry,
                "note": "A row is a fund's NAV, shares outstanding and net assets on a day as its issuer published them; fmp rows are FMP's figure and lag the issuer by days. "
                        "Only what an issuer's catalogue itself calls an ETF is kept: iShares' also lists BlackRock's mutual funds, one entry a share class. "
                        "A ticker is kept as an exchange writes it, without the sign a catalogue may print after it. "
                        "A line of an iShares workbook is kept with what it is and the exchange it trades on: a fund's Airbus in Paris is not AAR Corp in New York."}
    if not dry:
        put_json(MANIFEST, manifest, cache="max-age=300")
        state["updated_at"] = manifest["generated_at"]
        put_json(STATE, state)
    out = {"ok": any(v["status"] == "ok" and v["funds_read_now"] for v in report.values()), **manifest}
    if dry:
        out["samples"] = samples
        out["workbook_misses"] = missed
        out["workbooks_next"] = E.workbook_order({t: (v["row"] or [0, 0, 0, 0])[3] for t, v in cat.items()}, seen)[:40]
        if event.get("keep"):
            out["ledgers"], out["holdings"] = books, sink
    return out


def lambda_handler(event, context):
    out = run(event or {}, context)
    print(json.dumps({k: v for k, v in out.items() if k not in ("samples", "ledgers", "holdings", "workbook_misses", "workbooks_next")}, default=str)[:6000])
    return out
