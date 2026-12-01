#!/usr/bin/env python3
"""ops 7133 - justhodl-options-bank 1.0.0 (every option chain our engines read, from Cboe's delayed chains): dry run.
READ-ONLY: the engine's own code runs here in its dry mode (it writes nothing), no function is invoked, nothing is
written to the bucket.  It asks Cboe for each chain once (what the daily run will do) and Massive for a few pages to
measure the bank's answer against.

  1. the provider: does it answer a client that says who it is; what a chain carries (field names only)
  2. the engine's dry run over its whole list: how many chains, contracts, megabytes, seconds; what is not kept
  3. the reader: a Massive option request answered from the bank, side by side with Massive's own answer
  4. the answers pass the address and row rules our strictest engines apply
  5. who can read and write the bank's folder; a .json.gz key is not handed to a stranger
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import io
import json
import re
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-options-bank" / "source"))
NAME = "ops_7133_options_bank_dry_run"
LIVE = "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
CLOSE = ["SPY", "QQQ", "HYG", "AAPL", "IBIT"]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


class Store:
    """The bank as the reader will find it, held in memory."""
    def __init__(self):
        self.store = {}

    def get_object(self, Bucket, Key, **kw):
        if Key not in self.store:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.store[Key])}


def main():
    import boto3
    from ops_report import report
    import lambda_function as L
    import ob_build as B
    import options_bank_read as R
    import option_snapshot_capture as CAP
    s3 = boto3.client("s3", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")
    iam = boto3.client("iam")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7133 - the options bank from Cboe's delayed chains: dry run of justhodl-options-bank %s (read-only), %s" % (B.VERSION, now.isoformat(timespec="minutes")))

        r.section("1. the provider")
        payload, why, size = L.read_chain("SPY")
        check(payload is not None, "Cboe answers a client that says who it is (no browser headers): %s, %.1f MB" % (why or "HTTP 200", size / 1e6))
        if payload is None:
            for extra in ({"Accept": "*/*"}, {"Accept": "application/json", "Accept-Language": "en-US"}):
                req = urllib.request.Request(L.SOURCE % "SPY", headers=dict(L.HEADERS, **extra))
                try:
                    with urllib.request.urlopen(req, timeout=20) as resp:
                        say("with %s: HTTP %s" % (sorted(extra), resp.status))
                except urllib.error.HTTPError as e:
                    say("with %s: HTTP %s" % (sorted(extra), e.code))
                except Exception as e:                       # noqa: BLE001
                    say("with %s: %s" % (sorted(extra), type(e).__name__))
            r.kv(failed_checks=len(fails))
            raise SystemExit(1)
        data = payload.get("data") or {}
        say("top level: %s; timestamp written as %r" % (sorted(payload), str(payload.get("timestamp"))[:25]))
        say("the underlying's block: %s" % sorted(k for k in data if k != "options"))
        first = (data.get("options") or [{}])[0]
        say("a contract: %s" % sorted(first))
        say("a contract's last trade time is written as %r; the underlying's as %r" % (str(first.get("last_trade_time"))[:25], str(data.get("last_trade_time"))[:25]))
        unknown = sorted(set(B.TAKES.values()) - set(first))
        check(not unknown, "every field the bank keeps is in the provider's contract rows (missing: %s)" % unknown)
        session = B.session_of(now)
        say("this capture belongs to the session of %s" % session)

        r.section("2. the engine's dry run over its whole list")
        t0 = time.time()
        out = L.lambda_handler({"dry_run": True}, None)
        say("it said: %s" % json.dumps({k: v for k, v in out.items() if k not in ("sample", "not_kept")}))
        say("not kept (%d): %s" % (len(out.get("not_kept") or {}), json.dumps(out.get("not_kept") or {})[:1200]))
        check(out.get("kept", 0) >= 0.9 * out.get("underlyings", 1), "nine chains in ten or more are kept: %s of %s in %.0f s, %s contracts, %.1f MB on the wire"
              % (out.get("kept"), out.get("underlyings"), time.time() - t0, out.get("contracts"), out.get("mb_on_the_wire") or 0))
        check((time.time() - t0) < 600, "the whole list is read inside the function's time (%.0f s of 900)" % (time.time() - t0))
        say("from the desks' own lists: %s names" % out.get("from_the_desks"))

        r.section("3. the reader against Massive's own answer")
        bank = Store()
        man = {"symbols": {}}
        stamp = now.isoformat(timespec="seconds")
        docs = {}
        for sym in CLOSE:
            p, why, size = (payload, None, 0) if sym == "SPY" else L.read_chain(sym)
            if p is None:
                say("%s: %s" % (sym, why))
                continue
            doc = B.chain(sym, p, stamp, session)
            docs[sym] = doc
            key = L.CHAIN % (session[:4], session, sym)
            body = gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), 6)
            bank.store[key] = body
            man["symbols"][sym] = {"session": session, "key": key, **doc["counts"]}
            say("%s: %s  (%.0f KB kept a day)" % (sym, json.dumps(doc["counts"]), len(body) / 1e3))
        bank.store[R.MANIFEST] = gzip.compress(json.dumps(man).encode())
        R._S3 = bank
        R._cache.clear()
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]

        def massive(url, pages=12):
            rows, n = [], 0
            while url and n < pages:
                req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "Accept": "application/json", "User-Agent": "JustHodl-ops/1.0"})
                try:
                    with urllib.request.urlopen(req, timeout=25) as resp:
                        d = json.loads(resp.read())
                except urllib.error.HTTPError as e:
                    return rows, "HTTP %s" % e.code
                except Exception as e:                       # noqa: BLE001
                    return rows, type(e).__name__
                got = d.get("results")
                rows += got if isinstance(got, list) else [got] if got else []
                url = d.get("next_url")
                n += 1
            return rows, None

        def ours(url, pages=12):
            rows, n, last = [], 0, None
            while url and n < pages:
                raw = R.answer(url)
                if raw is None:
                    return rows, "no answer", last
                d = json.loads(raw)
                last = d
                got = d.get("results")
                rows += got if isinstance(got, list) else [got] if got else []
                url = d.get("next_url")
                n += 1
            return rows, None, last

        def side_by_side(label, url):
            m, mwhy = massive(url)
            o, owhy, _last = ours(url)
            if mwhy or owhy:
                say("%s: Massive %s (%d rows), the bank %s (%d rows)" % (label, mwhy or "answered", len(m), owhy or "answered", len(o)))
            mt = {x.get("details", {}).get("ticker"): x for x in m if isinstance(x, dict)}
            ot = {x.get("details", {}).get("ticker"): x for x in o if isinstance(x, dict)}
            both = sorted(set(mt) & set(ot))
            oi_same = sum(1 for k in both if (mt[k].get("open_interest") or 0) == (ot[k].get("open_interest") or 0))
            ivs = [abs(mt[k]["implied_volatility"] - ot[k]["implied_volatility"]) for k in both if mt[k].get("implied_volatility") and ot[k].get("implied_volatility")]
            dls = [abs(mt[k]["greeks"]["delta"] - ot[k]["greeks"]["delta"]) for k in both if (mt[k].get("greeks") or {}).get("delta") is not None and (ot[k].get("greeks") or {}).get("delta") is not None]
            vol_m = sum((mt[k].get("day") or {}).get("volume") or 0 for k in both)
            vol_o = sum((ot[k].get("day") or {}).get("volume") or 0 for k in both)
            m_iv = sum(1 for k in both if mt[k].get("implied_volatility"))
            o_iv = sum(1 for k in both if ot[k].get("implied_volatility"))
            say("%s: Massive %d contracts, the bank %d, in both %d (only Massive %d, only the bank %d); open interest the same on %d of %d; "
                "volatility on %d (Massive) and %d (bank) of them, apart by a median %.4f; delta apart by a median %.4f; day volume %s against %s"
                % (label, len(mt), len(ot), len(both), len(set(mt) - set(ot)), len(set(ot) - set(mt)), oi_same, len(both), m_iv, o_iv,
                   statistics.median(ivs) if ivs else float("nan"), statistics.median(dls) if dls else float("nan"), vol_m, vol_o))
            if m and o:
                mk = sorted({k for x in m[:200] for k in x})
                ok_ = sorted({k for x in o[:200] for k in x})
                say("   row fields - Massive: %s | the bank: %s" % (mk, ok_))
                for part in ("day", "details", "greeks", "last_quote", "last_trade", "underlying_asset"):
                    a = sorted({k for x in m[:200] for k in (x.get(part) or {})})
                    b = sorted({k for x in o[:200] for k in (x.get(part) or {})})
                    if a != b:
                        say("   %s - only Massive: %s | only the bank: %s" % (part, sorted(set(a) - set(b)), sorted(set(b) - set(a))))
            return mt, ot, both, oi_same

        today = now.date()
        res = {}
        if "SPY" in docs:
            spot = docs["SPY"]["underlying"]["price"]
            q = {"strike_price.gte": "%.2f" % (spot * 0.88), "strike_price.lte": "%.2f" % (spot * 1.12), "expiration_date.gte": str(today + timedelta(days=21)),
                 "expiration_date.lte": str(today + timedelta(days=45)), "sort": "ticker", "order": "asc", "limit": 250}
            res["regime"] = side_by_side("SPY, the regime engine's request (strikes within 12%, 21-45 days)", "https://api.massive.com/v3/snapshot/options/SPY?" + urllib.parse.urlencode(q))
            res["first"] = side_by_side("SPY, the first page by contract", "https://api.polygon.io/v3/snapshot/options/SPY?limit=250&sort=ticker&order=asc")
        if "QQQ" in docs:
            q = {"expiration_date.gte": str(today + timedelta(days=25)), "expiration_date.lte": str(today + timedelta(days=75)), "sort": "ticker", "order": "asc", "limit": 250}
            res["tail"] = side_by_side("QQQ, the tail-risk engine's request (25-75 days)", "https://api.polygon.io/v3/snapshot/options/QQQ?" + urllib.parse.urlencode(q))
        if "HYG" in docs:
            spot = docs["HYG"]["underlying"]["price"]
            q = {"strike_price.gte": "%.2f" % (spot * 0.88), "strike_price.lte": "%.2f" % (spot * 1.12), "expiration_date.gte": str(today + timedelta(days=21)),
                 "expiration_date.lte": str(today + timedelta(days=45)), "sort": "ticker", "order": "asc", "limit": 250}
            res["hyg"] = side_by_side("HYG, the regime engine's request", "https://api.massive.com/v3/snapshot/options/HYG?" + urllib.parse.urlencode(q))
        if "AAPL" in docs:
            exps = sorted({B.occ(row[0])["expiry"] for row in docs["AAPL"]["rows"]})
            exp = next((e for e in exps if e >= str(today + timedelta(days=20))), exps[-1])
            spot = docs["AAPL"]["underlying"]["price"]
            res["desk"] = side_by_side("AAPL, the options desk's request (one expiry %s, strikes within 30%%)" % exp,
                                       "https://api.polygon.io/v3/snapshot/options/AAPL?expiration_date=%s&strike_price.gte=%.2f&strike_price.lte=%.2f&limit=250" % (exp, spot * 0.7, spot * 1.3))
            m, mwhy = massive("https://api.polygon.io/v3/reference/options/contracts?underlying_ticker=AAPL&expiration_date=%s&limit=1000" % exp, pages=2)
            o, owhy, _l = ours("https://api.polygon.io/v3/reference/options/contracts?underlying_ticker=AAPL&expiration_date=%s&limit=1000" % exp, pages=2)
            ms, os_ = {x.get("ticker") for x in m}, {x.get("ticker") for x in o}
            check(bool(os_) and len(ms & os_) >= 0.97 * max(1, len(ms)), "the contract list of AAPL %s: Massive %d (%s), the bank %d, in both %d" % (exp, len(ms), mwhy or "answered", len(os_), len(ms & os_)))
            if m and o:
                say("   a listed contract - Massive's fields %s | the bank's %s" % (sorted(m[0]), sorted(o[0])))
        for label in ("regime", "tail", "hyg", "desk"):
            if label in res:
                mt, ot, both, oi_same = res[label]
                check(len(mt) > 0 and len(both) >= 0.97 * len(mt), "%s: the bank holds %d of Massive's %d contracts" % (label, len(both), len(mt)))
                check(oi_same >= 0.9 * max(1, len(both)), "%s: open interest equal on %d of %d" % (label, oi_same, len(both)))
        if "SPY" in docs:
            i = {f: n for n, f in enumerate(docs["SPY"]["fields"])}
            traded = sorted((row for row in docs["SPY"]["rows"] if (row[i["vol"]] or 0) > 0), key=lambda row: -(row[i["vol"]] or 0))[:1]
            for row in traded:
                url = "https://api.polygon.io/v2/aggs/ticker/O:%s/prev?adjusted=true" % row[0]
                m, mwhy = massive(url, pages=1)
                o, owhy, _l = ours(url, pages=1)
                say("the busiest SPY contract's bar - Massive: %s | the bank: %s" % (json.dumps(m[:1])[:260] if not mwhy else mwhy, json.dumps(o[:1])[:260] if not owhy else owhy))

        r.section("4. the strictest engines' own rules")
        if "SPY" in docs:
            url, n, bad = "https://api.massive.com/v3/snapshot/options/SPY?limit=250&sort=ticker&order=asc", 0, []
            seen = set()
            ceiling = int((time.time() + 1) * 1e9)
            while url and n < 128:
                d = json.loads(R.answer(url))
                n += 1
                if d.get("status") not in ("OK", "DELAYED") or len(d["results"]) > 250:
                    bad.append("envelope")
                for it in d["results"]:
                    det = it["details"]
                    dl = (it.get("greeks") or {}).get("delta")
                    if (not det["ticker"].startswith("O:SPY") or det["ticker"] in seen or det["contract_type"] not in ("call", "put") or it["underlying_asset"]["ticker"] != "SPY"
                            or (dl is not None and not (0 <= dl <= 1 if det["contract_type"] == "call" else -1 <= dl <= 0))
                            or ((it.get("day") or {}).get("last_updated") or 0) > ceiling or (it.get("open_interest") or 0) < 0):
                        bad.append(det["ticker"])
                    seen.add(det["ticker"])
                url = d.get("next_url")
                if url:
                    try:
                        if CAP.next_url(url, "SPY") != url or set(urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)) != {"cursor"}:
                            bad.append("cursor")
                    except ValueError as e:
                        bad.append("cursor: %s" % e)
            check(not bad, "the whole SPY chain in %d pages of 250: %d contracts, each once, every row and every next address inside the rules (%s)" % (n, len(seen), bad[:5]))
            own = sum(1 for row in docs["SPY"]["rows"] if B.occ(row[0])["root"] == "SPY")
            check(len(seen) == own, "every one of SPY's own %d contracts is answered (%d other-root contracts are kept in the bank and left out of answers)" % (own, len(docs["SPY"]["rows"]) - own))

        r.section("5. the bank's folder")
        roles = {}
        for cfg in sorted((ROOT / "aws" / "lambdas").glob("justhodl-*/config.json")):
            name = cfg.parent.name
            if not re.search(r"option|implied-prob|tail-risk|risk-regime|vol-regime|vol-surface|opex", name):
                continue
            try:
                c = json.loads(cfg.read_text())
            except Exception:                                # noqa: BLE001
                continue
            role = (c.get("role_arn") or c.get("role") or "lambda-execution-role").rsplit("/", 1)[-1]
            roles.setdefault(role, []).append(name)
        say("the option engines run under: %s" % json.dumps({k: len(v) for k, v in roles.items()}))
        for role in sorted(roles):
            try:
                arn = iam.get_role(RoleName=role)["Role"]["Arn"]
                sim = iam.simulate_principal_policy(PolicySourceArn=arn, ActionNames=["s3:GetObject", "s3:PutObject"],
                                                    ResourceArns=["arn:aws:s3:::%s/options-bank/cboe/2026/2026-12-01/SPY.json.gz" % LIVE])["EvaluationResults"]
                got = {e["EvalActionName"]: e["EvalDecision"] for e in sim}
                ok = got.get("s3:GetObject") == "allowed" and (role != "lambda-execution-role" or got.get("s3:PutObject") == "allowed")
                check(ok, "%s on the bank's folder: %s" % (role, got))
            except Exception as e:                           # noqa: BLE001
                say("%s: %s" % (role, type(e).__name__))
        try:
            req = urllib.request.Request("https://%s.s3.amazonaws.com/data/warm/polygon-full/today.json.gz" % LIVE, method="HEAD")
            with urllib.request.urlopen(req, timeout=15) as resp:
                check(False, "a .json.gz key answers a stranger: HTTP %s" % resp.status)
        except urllib.error.HTTPError as e:
            check(e.code in (403, 401), "a .json.gz key is not handed to a stranger: HTTP %s" % e.code)
        except Exception as e:                               # noqa: BLE001
            say("stranger's look: %s" % type(e).__name__)
        try:
            head = s3.head_object(Bucket=LIVE, Key="data/cboe-options-chain.json")
            say("the older five-symbol Cboe engine last wrote %s (it reads the same source from AWS)" % head["LastModified"].isoformat(timespec="minutes"))
        except Exception as e:                               # noqa: BLE001
            say("older Cboe document: %s" % type(e).__name__)
        r.kv(failed_checks=len(fails), kept=out.get("kept"), underlyings=out.get("underlyings"), contracts=out.get("contracts"))
        if fails:
            raise SystemExit(1)
        r.ok("the dry run is clean")


if __name__ == "__main__":
    main()
