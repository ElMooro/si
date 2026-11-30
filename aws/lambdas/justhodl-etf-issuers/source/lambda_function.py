"""justhodl-etf-issuers - fund issuers' own holdings files, every asset class, kept in the warehouse.

A bank: it asks the issuers (no key, public files) and keeps what they answer; engines read the warehouse.

  data/warm/etf-issuers/holdings/<TICKER>.json.gz   a fund's holdings as its issuer last published them - stocks, bonds,
        bills, cash, swaps, futures, options, each line with what it is - and the quantities of the publication before
  data/warm/etf-issuers/manifest.json                what each issuer answered in the last run, and what is on file
  data/warm/etf-issuers/_state/state.json.gz         when each fund was last asked; what is on file

Issuers: State Street (daily workbook), Global X, KraneShares, ProShares, ARK, YieldMax and Innovator (daily files),
First Trust (its holdings page), VanEck (workbook), Vanguard (its holdings service, month-end).
iShares, Invesco and Direxion are kept by justhodl-etf-bank. Schwab and WisdomTree refuse a reader that is not a
browser: their funds are read from FMP's holdings file and the SEC's N-PORT reports instead.
Events: {} | {"dry_run": true} (+ "keep": true) | {"only": ["ssga", ...]} | {"cap": n}
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
import http.cookiejar
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3
from botocore.config import Config

import ei_parse as E

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/etf-issuers/"
HOLDINGS = ROOT + "holdings/%s.json.gz"
MANIFEST = ROOT + "manifest.json"
STATE = ROOT + "_state/state.json.gz"
SSGA_LEDGER = "data/warm/etf-bank/ledger/ssga.json.gz"          # the ETF bank's ledger: State Street's funds and their net assets
BUDGET_S = int(os.environ.get("BUDGET_S", "800"))
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
US = ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA")
SSGA_FILE = "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/holdings-daily-us-en-%s.xlsx"
VANGUARD = "https://investor.vanguard.com/vmf/api/%s/portfolio-holding/%s?start=%d&count=500"
FIRST_TRUST = "https://www.ftportfolios.com/Retail/Etf/EtfHoldings.aspx?Ticker=%s"
GLOBALX = "https://assets.globalxetfs.com/funds/holdings/%s_full-holdings_%s.csv"
ARK = "https://assets.ark-funds.com/fund-documents/funds-etf-csv/%s"
KRANESHARES = "https://kraneshares.com/csv/%s_%s_holdings.csv"
PROSHARES = "https://accounts.profunds.com/etfdata/ByFund/%s-psdlyhld.csv"
YIELDMAX = "https://yieldmaxetfs.com/wp-content/uploads/funds/%s/TidalFG_Holdings_%s.csv"
INNOVATOR = "https://www.innovatoretfs.com/etf/xt_holdings.csv"
VANECK_FINDER = "https://www.vaneck.com/us/en/etf-mutual-fund-finder/etfs/"
VANECK_PAGE = "https://www.vaneck.com/us/en/investments/%s/holdings/"
VANECK_FILE = "https://www.vaneck.com/us/en/investments/%s/downloads/holdings/"
HOSTS = ("https://www.ssga.com/", "https://investor.vanguard.com/", "https://www.ftportfolios.com/", "https://assets.globalxetfs.com/", "https://assets.ark-funds.com/", "https://kraneshares.com/",
         "https://accounts.profunds.com/", "https://yieldmaxetfs.com/", "https://www.innovatoretfs.com/", "https://www.vaneck.com/")
NAMES = (("Vanguard ", "vanguard"), ("First Trust ", "firsttrust"), ("FT ", "firsttrust"), ("Global X ", "globalx"), ("KraneShares ", "kraneshares"), ("ProShares ", "proshares"), ("YieldMax", "yieldmax"),
         ("Innovator ", "innovator"), ("VanEck ", "vaneck"))
ISSUER = {"ssga": "State Street", "vanguard": "Vanguard", "firsttrust": "First Trust", "globalx": "Global X", "ark": "ARK", "kraneshares": "KraneShares", "proshares": "ProShares", "yieldmax": "YieldMax",
          "innovator": "Innovator", "vaneck": "VanEck"}
WHOLE_FUND = "the whole fund, every share class"      # a reader scales such a file's shares and dollars to the ETF's own assets
VANGUARD_DAYS = 6             # Vanguard publishes month-ends: a fund is asked again after this many days
VANGUARD_WHOLE = 75.0         # a reading whose weights add to less than this is a part of the fund (its largest bond fund's rounded weights add to 87)
VANGUARD_PAGES = 60           # pages of 500 lines a fund is read to (its largest bond fund has under 12,000 lines)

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
        body, extra = gzip.compress(body, 6), {"ContentEncoding": "gzip"}
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache, **extra)
    return len(body)


def session():
    return urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))


def http_get(url, opener=None, headers=None, timeout=40):
    """(status, body bytes). Only the issuers' own hosts are asked. Never raises."""
    if not url.startswith(HOSTS):
        return 0, b""
    h = {"User-Agent": UA, "Accept": "*/*", "Accept-Encoding": "gzip", "Accept-Language": "en-US,en;q=0.9"}
    h.update(headers or {})
    try:
        with (opener.open if opener else urllib.request.urlopen)(urllib.request.Request(url, headers=h), timeout=timeout) as resp:
            raw = resp.read()
            if resp.headers.get("Content-Encoding") == "gzip" or raw[:2] == b"\x1f\x8b":
                try:
                    raw = gzip.decompress(raw)
                except OSError:
                    pass
            return resp.status, raw
    except urllib.error.HTTPError as exc:
        return exc.code, b""
    except Exception:                         # noqa: BLE001 - a timeout or reset is a status, not a crash
        return 0, b""


def text_of(raw):
    return raw.decode("utf-8", "replace")


ARK_NAMES = {}                # {ticker: the fund's name today}, filled by universe(): ARK names its files after its funds


def universe():
    """{source: [tickers]} of US-listed funds by the family their name begins with, from FMP's profile file in the bank;
    a family's largest fund first (FMP's market value), so a run that cannot ask for all reads the largest."""
    import fmp_bank
    out, size = {}, {}
    for p in fmp_bank.snapshot("profile") or []:
        if p.get("isEtf") not in (True, "true", "True") or str(p.get("exchange") or "").upper() not in US or p.get("isActivelyTrading") in (False, "false", "False"):
            continue
        t, name = str(p.get("symbol") or "").upper(), str(p.get("companyName") or "").replace("®", "")
        if t in E.ARK_FILES:
            ARK_NAMES[t] = name
        for prefix, src in NAMES:
            if t and name.startswith(prefix):
                out.setdefault(src, []).append(t)
                size[t] = max(size.get(t, 0.0), E.num(p.get("marketCap") or p.get("mktCap")) or 0.0)
                break
    return {k: sorted(set(v), key=lambda t: (-size.get(t, 0.0), t)) for k, v in out.items()}


def sessions_back(n=7):
    """The last n weekdays, newest first, as dates."""
    d, out = datetime.now(timezone.utc).date(), []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= timedelta(days=1)
    return out


class Bank:
    """One run: what is asked, what is kept, and the count of what happened to each issuer."""

    def __init__(self, event, state):
        self.dry = bool(event.get("dry_run"))
        self.sink = {} if self.dry and event.get("keep") else None
        self.cap = int(event.get("cap", 0)) or None
        self.asked = state.setdefault("asked", {})
        self.have = state.setdefault("have", {})
        self.report = {}
        self.deadline = time.time() + BUDGET_S

    def keep(self, ticker, src, source, reading):
        """Keep a fund's holdings when they are a new publication. -> 'kept', 'same', or why not."""
        rows, as_of = reading.get("rows") or [], reading.get("as_of")
        if not as_of or not rows:
            return "no dated holdings"
        old = self.have.get(ticker) or {}
        if old.get("as_of") == as_of and old.get("n") == len(rows) and old.get("fields_set") == E.FIELDS_SET:
            return "same"
        prev = None
        if old.get("as_of") and old["as_of"] < as_of and not self.dry:
            before = get_json(HOLDINGS % ticker) or {}
            names = Counter(str(r.get("t") or r.get("n")) for r in before.get("rows") or [])      # a bond fund holds many lines under one name: those are not compared
            prev = {"as_of": before.get("as_of"), "shares": before.get("shares"),
                    "q": {str(r.get("t") or r.get("n")): [r.get("q"), r.get("w")] for r in before.get("rows") or [] if names[str(r.get("t") or r.get("n"))] == 1}}
        worth, weights = E.worth(rows)
        by_cls = Counter()
        for r in rows:
            by_cls[r["cls"] + ((" / " + r["sub"]) if r.get("sub") else "")] += r.get("mv") or 0.0
        doc = {"schema": E.SCHEMA, "fund": ticker, "issuer": ISSUER[src], "source": source, "as_of": as_of, "shares": reading.get("shares"), "net_assets": reading.get("net_assets"), "kept_at": now_iso(),
               "fields_set": E.FIELDS_SET, "place": "price", "scope": reading.get("scope"), "n": len(rows), "worth": round(worth, 2), "weights": round(weights, 3), "rows": rows, "prev": prev}
        if not self.dry:
            put_json(HOLDINGS % ticker, doc)
        elif self.sink is not None:
            self.sink[ticker] = doc
        self.have[ticker] = {"as_of": as_of, "n": len(rows), "issuer": ISSUER[src], "fields_set": E.FIELDS_SET, "worth": round(worth), "cls": {k: round(v) for k, v in by_cls.items() if v}}
        return "kept"

    def run(self, src, tickers, one, workers=4, source=None, wait_days=0):
        """Ask an issuer for its funds, the longest-unasked first. one(ticker) -> (reading | {fund: reading} | None, why, requests, bytes)."""
        t0 = time.time()
        rep = {"listed": len(tickers), "asked": 0, "read": 0, "kept": 0, "same": 0, "requests": 0, "bytes": 0, "errors": Counter(), "days": Counter(), "missed": []}
        fresh = (datetime.now(timezone.utc) - timedelta(days=wait_days)).isoformat() if wait_days else None
        # the longest-unasked first; among funds never asked, the order they were listed in (a family's largest first)
        todo = [t for t in sorted(tickers, key=lambda t: self.asked.get(t) or "") if not (fresh and (self.asked.get(t) or "") > fresh)]
        if self.cap:
            todo = todo[:self.cap]

        def guarded(t):
            if time.time() > self.deadline:
                return t, None, "left for the next run", 0, 0
            try:
                return (t,) + tuple(one(t))
            except E.NotHandled as exc:
                return t, None, str(exc)[:50], 1, 0
            except Exception as exc:          # noqa: BLE001 - one fund's file must not stop the others
                return t, None, type(exc).__name__, 1, 0
        with ThreadPoolExecutor(workers) as ex:
            for t, got, why, requests, size in ex.map(guarded, todo):
                rep["requests"] += requests
                rep["bytes"] += size
                if why == "left for the next run":
                    rep["errors"][why] += 1
                    continue
                rep["asked"] += 1
                self.asked[t] = now_iso()
                if not got:
                    rep["errors"][why or "not read"] += 1
                    rep["missed"].append("%s: %s" % (t, why or "not read"))
                    if wait_days:                        # a fund that was not read does not wait its days: it is asked again in the next run
                        self.asked[t] = (datetime.now(timezone.utc) - timedelta(days=wait_days, seconds=1)).isoformat()
                    continue
                for fund, reading in (got.items() if "rows" not in got else [(t, got)]):
                    rep["read"] += 1
                    rep["days"][reading.get("as_of")] += 1
                    done = self.keep(fund, src, source or (ISSUER[src] + " holdings file"), reading)
                    if done in ("kept", "same"):
                        rep[done] += 1
                    else:
                        rep["errors"][done] += 1
        newest = max((d for d in rep["days"] if d), default=None)
        self.report[src] = {"status": "ok" if rep["read"] or not rep["asked"] else "nothing read", "funds_listed": rep["listed"], "asked_now": rep["asked"], "read_now": rep["read"], "kept_now": rep["kept"],
                            "unchanged": rep["same"], "newest_day": newest, "funds_on_newest_day": rep["days"].get(newest, 0), "requests": rep["requests"], "bytes_read": rep["bytes"],
                            "errors": dict(rep["errors"]), "not_read": rep["missed"][:25], "seconds": round(time.time() - t0, 1)}


def run(event, context):
    t0 = time.time()
    only = set(event.get("only") or [])
    want = lambda n: not only or n in only                                  # noqa: E731
    state = get_json(STATE) or {}
    bank = Bank(event, state)
    uni = universe()

    # ------------------------------------------------------------------------------------------------- State Street
    if want("ssga"):
        ledger = (get_json(SSGA_LEDGER) or {}).get("funds") or {}
        assets = {}
        for t, f in ledger.items():                       # a catalogue prints a trademark sign after a ticker (GLD and GLDM): a ticker is read as an exchange writes it
            ct = re.sub(r"[^A-Z0-9.\-]", "", str(t).upper())
            net = (f.get("rows") or [[None, None, None, None]])[0][3]
            if ct and (ct not in assets or (net or 0) > (assets[ct] or 0)):
                assets[ct] = net

        def one_ssga(t):
            st, raw = http_get(SSGA_FILE % t.lower(), timeout=45)
            return (E.ssga_workbook(raw, t, assets.get(t)), None, 1, len(raw)) if st == 200 else (None, "status %d" % st, 1, len(raw))
        bank.run("ssga", sorted(assets, key=lambda t: (-(assets[t] or 0.0), t)), one_ssga, 4, "State Street daily holdings workbook")

    # --------------------------------------------------------------------------------- files named by a day: Global X
    def dated(src, probe, url_of):
        """The newest weekday an issuer has a file for (asked of one well-known fund), then every fund for that day."""
        day = None
        for d in sessions_back():
            st, _raw = http_get(url_of(probe, d), timeout=30)
            if st == 200:
                day = d
                break
        return day
    if want("globalx"):
        gx_url = lambda t, d: GLOBALX % (t.lower(), d.strftime("%Y%m%d"))    # noqa: E731
        day = dated("globalx", "BOTZ", gx_url)

        def one_gx(t):
            st, raw = http_get(gx_url(t, day), timeout=30)
            return (E.globalx_csv(text_of(raw), t), None, 1, len(raw)) if st == 200 else (None, "status %d" % st, 1, len(raw))
        if day:
            bank.run("globalx", uni.get("globalx") or [], one_gx, 4, "Global X full holdings file")
        else:
            bank.report["globalx"] = {"status": "no file for the last seven weekdays", "funds_listed": len(uni.get("globalx") or [])}
    if want("kraneshares"):
        kr_url = lambda t, d: KRANESHARES % (d.strftime("%m_%d_%Y"), t.lower())   # noqa: E731
        day_k = dated("kraneshares", "KWEB", kr_url)

        def one_kr(t):
            st, raw = http_get(kr_url(t, day_k), timeout=30)
            return (E.kraneshares_csv(text_of(raw), t), None, 1, len(raw)) if st == 200 else (None, "status %d" % st, 1, len(raw))
        if day_k:
            bank.run("kraneshares", uni.get("kraneshares") or [], one_kr, 3, "KraneShares holdings file")
        else:
            bank.report["kraneshares"] = {"status": "no file for the last seven weekdays", "funds_listed": len(uni.get("kraneshares") or [])}

    # ------------------------------------------------------------------------------------------------------ ProShares
    if want("proshares"):
        def one_ps(t):
            st, raw = http_get(PROSHARES % t, timeout=30)
            return (E.proshares_csv(text_of(raw), t), None, 1, len(raw)) if st == 200 else (None, "status %d" % st, 1, len(raw))
        bank.run("proshares", uni.get("proshares") or [], one_ps, 5, "ProShares daily holdings file")

    # ------------------------------------------------------------------------------------------------------------ ARK
    if want("ark"):
        def one_ark(t):
            """ARK names a fund's file after the fund, and leaves the old file up when it renames one: every name it may
            go by is asked (the fund's name today first), and the newest file is the one kept."""
            n = size = 0
            st, best = 0, None
            today = re.sub(r"[^A-Z0-9&.]+", "_", ARK_NAMES.get(t, "").upper()).strip("_")
            names = ([today + "_" + t + "_HOLDINGS.csv"] if today else []) + list(E.ARK_FILES[t])
            for name in dict.fromkeys(names):
                st, raw = http_get(ARK % urllib.parse.quote(name, safe="&._"), timeout=30)
                n, size = n + 1, size + len(raw)
                if st != 200:
                    continue
                try:
                    got = E.ark_csv(text_of(raw), t)
                except E.NotHandled:
                    continue
                if got.get("as_of") and (best is None or got["as_of"] > best["as_of"]):
                    best = got
            return (best, None, n, size) if best else (None, "status %d" % st, n, size)
        bank.run("ark", sorted(E.ARK_FILES), one_ark, 2, "ARK daily holdings file")

    # ------------------------------------------------------------------------------- Tidal's families: YieldMax, Innovator
    if want("yieldmax"):
        def one_ym(t):
            st, raw = http_get(YIELDMAX % (t, t), timeout=30)
            return (E.tidal_csv(text_of(raw), only=t)[t], None, 1, len(raw)) if st == 200 else (None, "status %d" % st, 1, len(raw))
        bank.run("yieldmax", uni.get("yieldmax") or [], one_ym, 4, "YieldMax holdings file")
    if want("innovator"):
        def one_inn(_t):
            st, raw = http_get(INNOVATOR, timeout=60)
            return (E.tidal_csv(text_of(raw)), None, 1, len(raw)) if st == 200 else (None, "status %d" % st, 1, len(raw))
        bank.run("innovator", ["(every fund, one file)"], one_inn, 1, "Innovator holdings file")
        bank.asked.pop("(every fund, one file)", None)

    # ---------------------------------------------------------------------------------------------------- First Trust
    if want("firsttrust"):
        def one_ft(t):
            st, raw = http_get(FIRST_TRUST % t, timeout=45)
            return (E.first_trust_page(text_of(raw), t), None, 1, len(raw)) if st == 200 else (None, "status %d" % st, 1, len(raw))
        bank.run("firsttrust", uni.get("firsttrust") or [], one_ft, 4, "First Trust holdings page")

    # --------------------------------------------------------------------------------------------------------- VanEck
    if want("vaneck"):
        jar = session()
        st, raw = http_get(VANECK_FINDER, opener=jar, timeout=45)
        slugs = E.vaneck_slugs(text_of(raw)) if st == 200 else {}

        def one_ve(t):
            http_get(VANECK_PAGE % slugs[t], opener=jar, timeout=40)             # the download answers a reader that has seen the fund's page
            st2, raw2 = http_get(VANECK_FILE % slugs[t], opener=jar, timeout=40)
            return (E.vaneck_workbook(raw2, t), None, 2, len(raw2)) if st2 == 200 else (None, "status %d" % st2, 2, len(raw2))
        if slugs:
            bank.run("vaneck", sorted(slugs), one_ve, 2, "VanEck holdings workbook")
        else:
            bank.report["vaneck"] = {"status": "fund finder status %d" % st, "funds_listed": 0}

    # ------------------------------------------------------------------- Vanguard, last: month-ends, many pages a fund
    if want("vanguard"):
        jar_v = session()
        ref = {"Referer": "https://investor.vanguard.com/"}

        def one_vg(t):
            rows, as_of, n, size, why_not = [], None, 0, 0, None
            for kind in ("stock", "bond", "short-term-reserve"):
                start, total = 1, None
                while total is None or start <= min(total, VANGUARD_PAGES * 500):
                    st, raw = http_get(VANGUARD % (t, kind, start), opener=jar_v, headers=ref, timeout=40)
                    n, size = n + 1, size + len(raw)
                    if st != 200:
                        if kind == "stock" and start == 1:
                            return None, "status %d" % st, n, size
                        break
                    try:
                        day, part, total = E.vanguard_json(text_of(raw), kind)
                    except E.NotHandled as exc:          # a fund with nothing of this kind answers without a date: its other kinds are still read
                        why_not = str(exc)[:50]
                        break
                    as_of = as_of or day
                    if kind == "stock" and start == 1 and (bank.have.get(t) or {}).get("as_of") == day and (bank.have.get(t) or {}).get("fields_set") == E.FIELDS_SET:
                        return {"as_of": day, "rows": [{}] * bank.have[t]["n"]}, None, n, size       # the month-end already on file: 'same', nothing more is asked
                    rows.extend(part)
                    start += 500
                    if not part:
                        break
            # Vanguard's ETF is one share class of a fund: its service gives the whole fund's portfolio, every share class together
            if rows and sum(r.get("w") or 0.0 for r in rows) < VANGUARD_WHOLE:
                return None, "a part of the fund only", n, size          # a kind that did not answer: a part is never kept as the fund
            return ({"as_of": as_of, "rows": rows, "scope": WHOLE_FUND}, None, n, size) if rows else (None, why_not or "no holdings", n, size)
        bank.run("vanguard", uni.get("vanguard") or [], one_vg, 3, "Vanguard holdings service (month-end)", wait_days=VANGUARD_DAYS)

    have = bank.have
    by_issuer, by_cls = Counter(), Counter()
    for h in have.values():
        by_issuer[h["issuer"]] += 1
        for k, v in (h.get("cls") or {}).items():
            by_cls[k] += v
    manifest = {"engine": "justhodl-etf-issuers", "version": E.VERSION, "schema": E.SCHEMA, "generated_at": now_iso(), "sources": bank.report,
                "on_file": {"funds": len(have), "by_issuer": dict(by_issuer.most_common()), "worth_usd": round(sum(h.get("worth") or 0 for h in have.values())),
                            "by_what_a_line_is_usd": {k: round(v) for k, v in by_cls.most_common()}, "newest_day": max((h["as_of"] for h in have.values()), default=None)},
                "fields_set": E.FIELDS_SET, "run_seconds": round(time.time() - t0, 1), "dry_run": bank.dry,
                "note": "A fund's holdings as its issuer last published them, every line with what it is: Equity, Fixed Income (Treasury, Agency and mortgage, Other bonds), Cash, Swaps, "
                        "Futures, Options, Funds, Other. No CUSIP, ISIN or SEDOL is kept. iShares, Invesco and Direxion are kept by justhodl-etf-bank; Schwab and WisdomTree refuse a "
                        "reader that is not a browser and are read from FMP's holdings file and the SEC's N-PORT reports."}
    if not bank.dry:
        put_json(MANIFEST, manifest, cache="max-age=300")
        state["updated_at"] = manifest["generated_at"]
        put_json(STATE, state)
    out = {"ok": any(v.get("read_now") for v in bank.report.values()), **manifest}
    if bank.dry and bank.sink is not None:
        out["holdings"] = bank.sink
    return out


def lambda_handler(event, context):
    out = run(event or {}, context)
    print(json.dumps({k: v for k, v in out.items() if k not in ("holdings", "note")}, default=str)[:6000])
    return out
