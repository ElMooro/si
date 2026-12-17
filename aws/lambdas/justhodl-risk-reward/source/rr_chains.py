"""Option chains for the payoff maps.

First the dealer gamma engine's private chain bank (gamma-vol-bank/chains/<day>/<key>.json.gz, read only, no new
calls), then Yahoo's free option chain with a browser-style session for symbols that bank does not keep: two calls per
symbol (the expiry list, then the one expiry used).
"""
import gzip
import http.cookiejar
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

import rr_options as O

GV_BANK = "gamma-vol-bank/chains/"
UA = "Mozilla/5.0 (compatible; JustHodl.ai research)"
YAHOO_SYM = {"BTCUSD": None, "ETHUSD": None, "SOLUSD": None}


def _http(url, opener, timeout=25):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json,text/html"})
    with opener.open(req, timeout=timeout) as r:
        return r.read()


def bank_chain(client, bucket, sym, now):
    """The gamma engine's banked chain for today or yesterday, in the plain dict shape rr_options takes."""
    key = sym.replace("^", "")
    for back in (0, 1, 2):
        day = (now - timedelta(days=back)).date().isoformat()
        try:
            raw = client.get_object(Bucket=bucket, Key=GV_BANK + "%s/%s.json.gz" % (day, key))["Body"].read()
        except Exception:  # noqa: BLE001
            continue
        try:
            d = json.loads(gzip.decompress(raw))
        except Exception:  # noqa: BLE001
            continue
        exps = []
        for e, rows in d.get("expiries") or []:
            exps.append((int(e), [{"K": float(r[0]), "call": bool(r[1]), "bid": float(r[3] or 0),
                                   "ask": float(r[4] or 0), "yiv": float(r[5] or 0),
                                   "last": float(r[7] or 0) if len(r) > 7 else 0.0} for r in rows]))
        if d.get("spot") and exps:
            return {"spot": float(d["spot"]), "expiries": exps, "from": "bank", "day": day}
    return None


class Yahoo:
    def __init__(self):
        self.jar = http.cookiejar.CookieJar()
        self.op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar))
        self.crumb = None
        self.fails = 0

    def start(self):
        for attempt in range(3):
            try:
                _http("https://fc.yahoo.com/", self.op, 15)
            except Exception:  # noqa: BLE001
                pass                      # answers 404 but sets the session cookie
            for host in ("query2", "query1"):
                try:
                    c = _http("https://%s.finance.yahoo.com/v1/test/getcrumb" % host, self.op, 15).decode().strip()
                    if c and len(c) < 40 and "<" not in c:
                        self.crumb = c
                        return True
                except Exception:  # noqa: BLE001
                    pass
            time.sleep(2 * (attempt + 1))
        return False

    def get(self, path):
        last = None
        for attempt in range(3):
            host = "query2" if attempt % 2 == 0 else "query1"
            sep = "&" if "?" in path else "?"
            u = "https://%s.finance.yahoo.com%s%scrumb=%s" % (host, path, sep, urllib.parse.quote(self.crumb or ""))
            try:
                return json.loads(_http(u, self.op, 25))
            except urllib.error.HTTPError as e:
                last = e.code
                if e.code == 404:
                    break
                if e.code in (401, 403) and attempt == 0:
                    self.start()
                time.sleep(1.2 * (attempt + 1))
            except Exception as e:  # noqa: BLE001
                last = str(e)[:40]
                time.sleep(0.8 * (attempt + 1))
        raise RuntimeError("yahoo %s" % last)

    def chain(self, sym, now_ts):
        ysym = sym.replace(".", "-")
        base = "/v7/finance/options/%s" % urllib.parse.quote(ysym)
        j = self.get(base)
        res = ((j.get("optionChain") or {}).get("result") or [None])[0]
        if not res:
            return None
        spot = (res.get("quote") or {}).get("regularMarketPrice")
        exps = [int(e) for e in res.get("expirationDates") or []]
        e = O.pick_expiry(exps, now_ts)
        if e is None or not spot:
            return None
        blk = None
        for b in res.get("options") or []:
            if int(b.get("expirationDate") or 0) == e:
                blk = b
        if blk is None:
            time.sleep(0.1)
            jj = self.get(base + "?date=%d" % e)
            rr = ((jj.get("optionChain") or {}).get("result") or [None])[0] or {}
            blk = (rr.get("options") or [None])[0] or {}
        rows = []
        for kind, lst in (("C", blk.get("calls")), ("P", blk.get("puts"))):
            for o in lst or []:
                if o.get("strike"):
                    rows.append({"K": float(o["strike"]), "call": kind == "C", "bid": float(o.get("bid") or 0),
                                 "ask": float(o.get("ask") or 0), "yiv": float(o.get("impliedVolatility") or 0),
                                 "last": float(o.get("lastPrice") or 0)})
        if not rows:
            return None
        return {"spot": float(spot), "expiries": [(e, rows)], "from": "yahoo"}


def chains(client, bucket, syms, deadline, log=None):
    """{sym: chain} for as many of syms as time allows. Bank first, then Yahoo one symbol at a time."""
    now = datetime.now(timezone.utc)
    now_ts = int(now.timestamp())
    out, need = {}, []
    for s in syms:
        if s in YAHOO_SYM and YAHOO_SYM[s] is None:
            continue
        ch = bank_chain(client, bucket, s, now)
        if ch:
            out[s] = ch
        else:
            need.append(s)
    if not need or time.time() > deadline:
        return out, need
    y = Yahoo()
    if not y.start():
        if log:
            log("yahoo session not started")
        return out, need
    missed = []
    for s in need:
        if time.time() > deadline or y.fails >= 8:
            missed.append(s)
            continue
        try:
            ch = y.chain(s, now_ts)
            if ch:
                out[s] = ch
            else:
                missed.append(s)
        except Exception:  # noqa: BLE001
            y.fails += 1
            missed.append(s)
        time.sleep(0.15)
    return out, missed
