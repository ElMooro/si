#!/usr/bin/env python3
"""ops 7313 - read only, re-runnable: what the readers of the China liquidity document hold today, before the repair.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 3. China money and credit (a repair).

The bank (justhodl-china-money, data/china-money.json) is live. This looks at the other side: the China liquidity
document as it stands, what each engine that reads it has taken from it, and what the one shared reader
(aws/shared/china_money_read.py) makes of the bank's reading.

  1. the bank's reading through the shared reader
  2. the China liquidity document: its money, impulse, financing, rate and copper fields, and its older calculation
  3. what global tide's search of that document lands on (it looks for the first number under a matching name)
  4. the readers' own documents: global tide, boom stage, cycle clock, risk gate, risk regime, allocator,
     liquidity inflection - only their China fields
  5. the China liquidity engine's last runs: how long each took (it has a hard time limit)
  6. for information: what the engine's older rule would read on the bank's figures (nothing is switched on)

Nothing is written; no function is run; no key is read; no provider is asked.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7313_china_readers_recon"
BUCKET = "justhodl-dashboard-live"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def small(value, most=420):
    return clean(json.dumps(value, ensure_ascii=False, default=str))[:most]


def pick(box, names):
    return {k: box.get(k) for k in names if isinstance(box, dict) and k in box}


def dig(d, names, path=""):
    """global tide's own search, with the place it lands on."""
    if not isinstance(d, dict):
        return None
    for k, v in d.items():
        if any(n in k.lower() for n in names) and isinstance(v, (int, float)) and not isinstance(v, bool):
            return path + k, v
    for k, v in d.items():
        if isinstance(v, dict):
            found = dig(v, names, path + k + ".")
            if found is not None:
                return found
    return None


def walk(node, want, path="", out=None, most=12):
    """Every place whose key or text value names China, as (path, small value)."""
    out = [] if out is None else out
    if len(out) >= most:
        return out
    if isinstance(node, dict):
        for k, v in node.items():
            here = path + "." + str(k) if path else str(k)
            if want(k, v):
                out.append((here, v))
                if len(out) >= most:
                    return out
            else:
                walk(v, want, here, out, most)
    elif isinstance(node, list):
        for i, v in enumerate(node[:400]):
            walk(v, want, "%s[%d]" % (path, i), out, most)
    return out


def main():
    import boto3
    from ops_report import report
    import china_money_read as reader
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1400])
            if not ok:
                fails.append(text)
            return ok

        def doc(key):
            try:
                obj = s3.get_object(Bucket=BUCKET, Key=key)
                raw = obj["Body"].read()
                return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), obj["LastModified"], len(raw)
            except Exception as e:  # noqa: BLE001
                r.warn("%s could not be read: %s" % (key, type(e).__name__))
                return {}, None, 0

        r.heading("ops 7313 - the readers of the China liquidity document, before the repair (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        r.section("1. the bank's reading through the shared reader")
        book = reader.load(s3)
        check(book.get("ok"), "china_money_read %s: ok %s, month %s, %s months behind, stale %s, checked %s day(s) ago%s" % (
            reader.VERSION, book.get("ok"), book.get("month"), book.get("months_behind"), book.get("stale"), book.get("age_days"), "" if book.get("ok") else " - " + str(book.get("why"))))
        brief = reader.brief(book)
        r.log("headline: %s" % clean(reader.headline(book)))
        r.log("money: %s" % small(brief.get("money"), 700))
        r.log("M1 less M2 %s pts; money growth now less a year ago: %s" % (brief.get("m1_less_m2_pp"), small(brief.get("money_growth_acceleration"))))
        r.log("financing: %s" % small(brief.get("financing"), 700))
        r.log("credit impulse: %s" % small(brief.get("credit_impulse"), 700))
        r.log("the block is %d bytes as an engine would carry it" % len(json.dumps(brief, ensure_ascii=False)))

        r.section("2. the China liquidity document as it stands")
        cn, when, size = doc("data/china-liquidity.json")
        r.log("written %s UTC, %s bytes; version %s, contract %s; regime %s, portfolio_action %s, calls_eligible %s" % (
            when.strftime("%Y-%m-%d %H:%M") if when else None, format(size, ","), cn.get("version"), cn.get("contract"), cn.get("regime"), cn.get("portfolio_action"), cn.get("calls_eligible")))
        r.log("top-level names: %s" % small(sorted(cn), 900))
        r.log("money: %s" % small(pick(cn.get("money") or {}, ("m1_yoy_pct", "m2_yoy_pct", "m1_observation_date", "m2_observation_date", "status"))))
        r.log("credit_impulse: %s" % small(pick(cn.get("credit_impulse") or {}, ("value_pp", "impulse_pct", "value", "latest", "is_proxy", "signal", "measurement_status"))))
        tsf = cn.get("tsf") or {}
        r.log("tsf names: %s" % small(sorted(tsf), 400))
        for k in ("pboc_cn", "pboc_monthly", "monthly"):
            if isinstance(tsf.get(k), dict):
                r.log("tsf.%s: %s" % (k, small({a: b for a, b in tsf[k].items() if not isinstance(b, (dict, list))}, 600)))
        r.log("interbank_rate: %s" % small(pick(cn.get("interbank_rate") or {}, ("latest_pct", "change_3m_pp", "observation_date"))))
        r.log("currency: %s" % small(pick(cn.get("currency") or {}, ("usd_cny", "cny_change_3m_pct", "observation_date"))))
        r.log("dr_copper: %s" % small(pick(cn.get("dr_copper") or {}, ("copper_yoy_pct", "copper_gold_ratio", "observation_date"))))
        r.log("quality: %s" % small(cn.get("quality")))
        old = cn.get("legacy_calculation") or {}
        r.log("its older calculation (kept inside the document): regime %s; money %s; credit_impulse %s" % (
            old.get("regime"), small({a: b for a, b in (old.get("money") or {}).items() if not isinstance(b, (dict, list))}, 300),
            small({a: b for a, b in (old.get("credit_impulse") or {}).items() if not isinstance(b, (dict, list))}, 300)))
        review = (cn.get("measurement_review") or {}).get("series") or {}
        for sid in ("MANMM101CNM189S", "MYAGM2CNM189N", "IR3TIB01CNM156N", "DEXCHUS", "PCOPPUSDM"):
            row = review.get(sid) or {}
            r.log("review %s: status %s, latest %s, fresh %s, usable %s" % (sid, row.get("status"), row.get("latest_date"), row.get("freshness"), row.get("current_measurement_eligible")))

        r.section("3. where global tide's search of that document lands")
        for label, names in (("M2 growth", ("m2_yoy", "m2_growth")), ("M1 growth", ("m1_yoy",)), ("USDCNY", ("usdcny", "cny")), ("injection score", ("injection_score",))):
            found = dig(cn, names)
            r.log("%s -> %s" % (label, "nothing" if found is None else "%s = %s" % found))

        r.section("4. the readers' own China fields")
        tide, when, _ = doc("data/global-tide.json")
        r.log("global tide (written %s): china %s; gli %s" % (when.strftime("%m-%d %H:%M") if when else None, small(tide.get("china")), small(pick(tide.get("gli") or {}, ("impulse_score", "regime", "components")))))
        boom, when, _ = doc("data/boom-stage.json")
        pair = next((p for p in (boom.get("pairs") or []) if p.get("id") == "CN-broad"), {})
        r.log("boom stage (written %s, version %s): CN-broad %s" % (when.strftime("%m-%d %H:%M") if when else None, boom.get("version"), small(pick(pair, ("stage", "why", "value", "volume")), 700)))
        clock, when, _ = doc("data/cycle-clock.json")
        hits = walk(clock, lambda k, v: str(k) == "china" and isinstance(v, dict), most=3)
        r.log("cycle clock (written %s): %s" % (when.strftime("%m-%d %H:%M") if when else None, small(hits, 500)))
        gate, when, _ = doc("data/risk-gate.json")
        hits = walk(gate, lambda k, v: isinstance(v, dict) and v.get("input") == "china_m1_yoy_pct", most=2)
        hits = hits or [(p, v) for p, v in walk(gate, lambda k, v: isinstance(v, list) and any(isinstance(x, dict) and x.get("input") == "china_m1_yoy_pct" for x in v), most=2)]
        rows = [x for _, v in hits for x in (v if isinstance(v, list) else [v]) if isinstance(x, dict) and x.get("input") == "china_m1_yoy_pct"]
        r.log("risk gate (written %s): %s" % (when.strftime("%m-%d %H:%M") if when else None, small(rows, 500)))
        regime, when, _ = doc("data/risk-regime.json")
        hits = walk(regime, lambda k, v: str(k) == "china", most=4)
        r.log("risk regime (written %s): %s" % (when.strftime("%m-%d %H:%M") if when else None, small(hits, 400)))
        alloc, when, _ = doc("data/allocator.json")
        hits = walk(alloc, lambda k, v: isinstance(v, str) and "China liquidity" in v, most=6)
        r.log("allocator (written %s): %d line(s) naming China liquidity %s" % (when.strftime("%m-%d %H:%M") if when else None, len(hits), small([v for _, v in hits], 300)))
        infl, when, _ = doc("data/liquidity-inflection.json")
        hits = walk(infl, lambda k, v: str(k) == "china_engine", most=2)
        r.log("liquidity inflection (written %s): %s" % (when.strftime("%m-%d %H:%M") if when else None, small(hits, 500)))

        r.section("5. the China liquidity engine's last runs")
        try:
            logs = boto3.client("logs", region_name="us-east-1")
            out = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-china-liquidity", filterPattern="REPORT", startTime=int((now - timedelta(days=9)).timestamp() * 1000), limit=40)
            for e in (out.get("events") or [])[-8:]:
                m = re.search(r"Duration: ([\d.]+) ms.*?Memory Size: (\d+) MB.*?Max Memory Used: (\d+) MB", e.get("message", ""))
                if m:
                    r.log("%s UTC: %.1f s, memory %s of %s MB" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), float(m.group(1)) / 1000, m.group(3), m.group(2)))
            cfg = boto3.client("lambda", region_name="us-east-1").get_function_configuration(FunctionName="justhodl-china-liquidity")
            r.log("its limit: %s s, %s MB" % (cfg.get("Timeout"), cfg.get("MemorySize")))
        except Exception as e:  # noqa: BLE001
            r.warn("its runs could not be read: %s" % type(e).__name__)

        r.section("6. for information: the engine's older rule on the bank's figures (nothing is switched on)")
        acc = (brief.get("money_growth_acceleration") or {}).get("average_pp")
        m2 = reader.growth(book, "m2")
        ib = (cn.get("interbank_rate") or {}).get("change_3m_pp")
        copper = (cn.get("dr_copper") or {}).get("copper_yoy_pct")
        parts = [("money growth now less a year ago %s pts" % acc, 0 if acc is None else 2 if acc > 1.5 else -2 if acc < -1.5 else 0),
                 ("M2 growth %s%%" % m2, 0 if m2 is None else 1 if m2 > 9 else -1 if m2 < 6 else 0),
                 ("interbank rate over 3 months %s pts" % ib, 0 if ib is None else -1 if ib > 0.3 else 1 if ib < -0.3 else 0),
                 ("copper on the year %s%%" % copper, 0 if copper is None else 1 if copper > 8 else -1 if copper < -8 else 0)]
        score = sum(p for _, p in parts)
        r.log("; ".join("%s -> %+d" % p for p in parts))
        r.log("score %+d -> the older rule would say %s (it says EASING at +2 or more, TIGHTENING at -2 or less). The document's regime stays %s." % (
            score, "EASING" if score >= 2 else "TIGHTENING" if score <= -2 else "NEUTRAL", cn.get("regime")))
        r.log("risk gate's China input would read M1 growth %s%% -> adjustment %s (it adds 0.2 above 8%%, takes 0.3 below 0%%)" % (
            reader.growth(book, "m1"), None if reader.growth(book, "m1") is None else 0.2 if reader.growth(book, "m1") > 8 else -0.3 if reader.growth(book, "m1") < 0 else 0.0))

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
