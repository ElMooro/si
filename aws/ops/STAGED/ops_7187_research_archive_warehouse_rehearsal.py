#!/usr/bin/env python3
"""ops 7187 - REHEARSAL (read-only) of the daily report's research archive with the warehouse as a provider under
its own name, on the runner, with the engine's own collector and the reviewed compiler, over the report's real universe.

Khalid, 2026-12-02 13:54 CT: "...the daily report's research archive: they file Massive's answers as evidence, so they
need their own change to name the warehouse as the source."  2026-12-02 17:55 CT: "Now rewire the engines to the new
sources instead of massive ..."

Three collections of the same universe, each retained in MEMORY ONLY (nothing is written to the bucket):
    A  Massive answers (today's rule: its own bytes, provider "polygon")
    B  Massive refuses every stock (HTTP 403, simulated here): the warehouse answers, provider "warehouse"
    C  the fleet's switch says "first": the warehouse is asked first; Massive only for what it does not hold
Then each is compiled by aws/shared/daily_market_model.py and A is laid beside B stock by stock (session, close, the
changes), the replay checks are run on B (the engine's verify_sources and the sector engines' original()), and the size
of what would be kept each day is added up.

Massive: one question per stock of the universe (collection A), as the engine itself asks every weekday.  CoinGecko:
its one public question, three times.  No function is invoked.  Keys are never printed.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import urllib.error

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-daily-report-v3" / "source"))
NAME = "ops_7187_research_archive_warehouse_rehearsal"
BUCKET = "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


class Memory:
    """An S3 client that keeps what it is given in memory: the rehearsal's retained originals never reach the bucket."""

    def __init__(self):
        self.objects, self.meta = {}, {}

    def put_object(self, Bucket, Key, Body, **kw):
        if kw.get("IfNoneMatch") == "*" and Key in self.objects:
            exc = Exception("exists")
            exc.response = {"Error": {"Code": "PreconditionFailed"}}
            raise exc
        self.objects[Key], self.meta[Key] = Body, kw.get("Metadata", {})
        return {}

    def get_object(self, Bucket, Key, **kw):
        return {"Body": io.BytesIO(self.objects[Key]), "Metadata": self.meta.get(Key, {})}


def main():
    import boto3
    from ops_report import report
    import daily_market_store as market
    import daily_market_model as model
    import sector_market_replay as replay
    import massive_standin
    s3 = boto3.client("s3", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1700])      # noqa: E731

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1600])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7187 - the research archive with the warehouse as a named provider: rehearsal (read-only), %s" % now.isoformat(timespec="minutes"))

        r.section("1. the report's own universe (from its last run)")
        packet = json.loads(s3.get_object(Bucket=BUCKET, Key="data/report.json")["Body"].read())
        manifest = json.loads(s3.get_object(Bucket=BUCKET, Key=packet["replay"]["manifest_key"])["Body"].read())
        inputs = json.loads(s3.get_object(Bucket=BUCKET, Key=manifest["input"]["key"])["Body"].read())
        last = inputs["auxiliary"]["market_sources"]
        universe = list(last["universe"])
        names = {s: (v.get("name") or s) for s, v in last.get("equities", {}).items()}
        say("last run %s: universe %d stocks, %d retained, errors %s" % (packet.get("generated_at"), len(universe), len(last.get("equities", {})), dict(list(last.get("errors", {}).items())[:6])))
        say("the last run's providers: %s" % sorted({v["evidence"]["provider"] for v in last.get("equities", {}).values()}))
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        true_fetch, true_mode = market.fetch, market.warehouse_mode
        asked = []

        def counting(url, headers, deadline):
            if "api.polygon.io" in url:
                asked.append(url)
            return true_fetch(url, headers, deadline)

        def refusing(url, headers, deadline):
            if "api.polygon.io" in url:
                asked.append(url)
                raise urllib.error.HTTPError(url.split("?")[0], 403, "Forbidden", None, None)
            return true_fetch(url, headers, deadline)

        def run(label, fetch, how):
            del asked[:]
            mem = Memory()
            market.fetch, market.warehouse_mode = fetch, (lambda: how)
            try:
                got = market.collect(mem, "memory", universe, names, key)
            finally:
                market.fetch, market.warehouse_mode = true_fetch, true_mode
            stamp = datetime.now(timezone.utc).isoformat()
            built = model.build(got, stamp)
            by = {}
            for v in got["equities"].values():
                by[v["evidence"]["provider"]] = by.get(v["evidence"]["provider"], 0) + 1
            say("%s: retained %d of %d (%s); Massive asked %d times; collector errors %s; compiled %d; compiler errors %s" % (
                label, len(got["equities"]), len(universe), by, len(asked), dict(list(got["errors"].items())[:8]), len(built["stocks"]),
                {k: v for k, v in built["quality"]["errors"].items() if k not in got["errors"]}))
            return got, built, mem, len(asked)

        r.section("2. three collections")
        a_src, a, _, a_asked = run("A  Massive answers", counting, "auto")
        b_src, b, b_mem, b_asked = run("B  Massive refuses", refusing, "auto")
        c_src, c, _, c_asked = run("C  the warehouse first", counting, "first")
        n = len(universe)
        check(len(a["stocks"]) >= 0.9 * n and all(v["evidence"]["provider"] == "polygon" for v in a_src["equities"].values()), "A: %d of %d compiled, every original Polygon's own" % (len(a["stocks"]), n))
        check(len(b["stocks"]) >= 0.9 * len(a["stocks"]) and all(v["evidence"]["provider"] == "warehouse" for v in b_src["equities"].values()),
              "B: %d compiled from the warehouse (A: %d); every original under the name warehouse; missing against A: %s" % (len(b["stocks"]), len(a["stocks"]), sorted(set(a["stocks"]) - set(b["stocks"]))[:20]))
        check(c_asked <= n - len([v for v in c_src["equities"].values() if v["evidence"]["provider"] == "warehouse"]) and len(c["stocks"]) >= len(b["stocks"]),
              "C: Massive asked %d times for %d stocks; %d compiled" % (c_asked, n, len(c["stocks"])))
        check(not any("api.polygon.io" in k or "polygon" in k for k in b_mem.objects), "B: nothing was retained under Polygon's name (%d objects, all under data/evidence/warehouse/ or coingecko)" % len(b_mem.objects))

        r.section("3. A beside B, stock by stock")
        same_day = same_close = 0
        off = []
        for sym in sorted(set(a["stocks"]) & set(b["stocks"])):
            x, y = a["stocks"][sym], b["stocks"][sym]
            if x["date"] == y["date"]:
                same_day += 1
            gap = abs(y["last_observed_price"] / x["last_observed_price"] - 1) if x["last_observed_price"] else 1
            worst = 0.0
            for h in ("day", "week", "month", "quarter", "year", "ytd"):
                p, q = (x["changes"].get(h) or {}).get("value"), (y["changes"].get(h) or {}).get("value")
                if p is None or q is None:
                    worst = max(worst, 0.0 if p is q else 99.0)
                else:
                    worst = max(worst, abs(p - q))
            if x["date"] == y["date"] and gap <= 0.001 and worst <= 0.15:
                same_close += 1
            else:
                off.append((max(gap * 100, worst), sym, x["date"], y["date"], x["last_observed_price"], y["last_observed_price"], round(worst, 3), len(x["history"]), len(y["history"])))
        both = len(set(a["stocks"]) & set(b["stocks"]))
        say("%d stocks in both; the same session on %d; the same close (0.1%%) and the same changes (0.15 points) on %d" % (both, same_day, same_close))
        for row in sorted(off, reverse=True)[:14]:
            say("   apart: %s  session %s / %s  close %s / %s  widest change gap %s points  history %d / %d rows" % row[1:])
        check(both and same_day >= 0.97 * both, "the warehouse carries the same session as Massive on %d of %d" % (same_day, both))
        check(both and same_close >= 0.9 * both, "the same close and changes on %d of %d" % (same_close, both))
        vols = sorted((b["stocks"][s]["volume"] or 0) / a["stocks"][s]["volume"] for s in set(a["stocks"]) & set(b["stocks"]) if a["stocks"][s]["volume"])
        if vols:
            say("volume, warehouse over Massive: median %.3f, tenth %.3f, ninetieth %.3f" % (vols[len(vols) // 2], vols[len(vols) // 10], vols[(9 * len(vols)) // 10]))
        fresh = sum(1 for v in b["stocks"].values() if v["quality"]["status"] == "fresh")
        say("B: %d of %d rows fresh; the wording of a row: price_kind = %s" % (fresh, len(b["stocks"]), next(iter(b["stocks"].values()))["price_kind"] if b["stocks"] else "-"))
        say("B: the files named by the answers: %s" % sorted({v["response"]["stand_in"]["source"] for v in b_src["equities"].values()}))

        r.section("4. the replay checks on B")
        reader = lambda k: gzip.decompress(b_mem.objects[k])      # noqa: E731
        try:
            count = market.verify_sources(b_src, reader)
            check(count == len(b_src["equities"]) + (1 if b_src.get("crypto") else 0), "the engine's replay check accepts all %d originals" % count)
        except Exception as e:                      # noqa: BLE001
            check(False, "the engine's replay check: %s %s" % (type(e).__name__, e))
        bad = []
        for sym, src in b_src["equities"].items():
            try:
                replay.original(src, sym, reader)
            except Exception as e:                  # noqa: BLE001
                bad.append("%s: %s" % (sym, e))
        check(not bad, "the sector engines' check accepts every warehouse original (refused: %s)" % bad[:5])
        one = next(iter(b_src["equities"].values()), None)
        if one:
            forged = json.loads(json.dumps(one))
            forged["evidence"]["provider"] = "polygon"
            try:
                model.equity(forged, datetime.now(timezone.utc).isoformat())
                check(False, "a warehouse answer under Polygon's name was accepted")
            except ValueError as e:
                check("origin differs" in str(e), "a warehouse answer under Polygon's name is refused by the compiler: %s" % e)
            say("an original's address as it would be published: %s" % one["evidence"]["source_url"])

        r.section("5. what would be kept each day")
        sizes = sorted(len(v) for k, v in b_mem.objects.items() if "/warehouse/" in k)
        if sizes:
            say("warehouse originals: %d objects, %.1f KB in all compressed (median %.1f KB, largest %.1f KB) - about %.0f MB a year at one a weekday" % (
                len(sizes), sum(sizes) / 1e3, sizes[len(sizes) // 2] / 1e3, sizes[-1] / 1e3, sum(sizes) * 260 / 1e6))
        say("stand-in version %s; the switch read by this runner says: %s" % (massive_standin.VERSION, true_mode()))
        r.kv(universe=n, a=len(a["stocks"]), b=len(b["stocks"]), c=len(c["stocks"]), same_session=same_day, same_close=same_close, massive_questions=a_asked + c_asked)
        (r.ok if not fails else r.fail)("clean" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
