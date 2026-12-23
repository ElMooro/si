""" - original idea O2 (Khalid, 2026-12-23 17:39 UTC: "Get creative and think of features and tools that would enhance my system
even further"). Read-only study: does the energy futures backwardation rule work better when speculators (CFTC managed money)
are crowded short, or worse when they are crowded long? Reads the futures-curves engine's private EIA bank and the warehouse's
CFTC disaggregated futures-only years; rules set before the test (fifths of each market's own trailing three years of weekly
readings, only reports dated on or before each monthly roll day); judged by aws/shared/strict_test after costs, 2011 on.
Writes nothing to the bucket.
"""
from pathlib import Path
import csv
import gzip
import io
import json
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-futures-curves" / "source"))
from ops_report import report  # noqa: E402
import fc_build as B  # noqa: E402
import strict_test as S  # noqa: E402

NAME = "ops_15023_o2_curve_crowded_shorts"
BUCKET = "justhodl-dashboard-live"
CODES = {"CL": "067651", "HO": "022651", "RB": "111659", "NG": "023651"}
LOOK, MIN_PRIOR, FIFTH = 156, 104, 0.2


def get(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw


def crowd_map(weeks):
    """weeks: sorted [(date, net share)] -> {date: 'short'|'long'|'mid'} from the reading's place in its own prior 156 weeks"""
    out = {}
    for i, (d, v) in enumerate(weeks):
        prior = [x for _, x in weeks[max(0, i - LOOK):i]]
        if len(prior) < MIN_PRIOR:
            continue
        below = sum(1 for x in prior if x < v) / len(prior)
        out[d] = "short" if below <= FIFTH else "long" if below >= 1 - FIFTH else "mid"
    return out


def crowd_at(cm, day):
    ds = [d for d in cm if d <= day]
    return cm[max(ds)] if ds else None


with report(NAME) as r:
    s3 = boto3.client("s3")
    bank = json.loads(get(s3, "futures-curves-bank/v1/eia.json.gz"))
    closes = bank.get("closes") or {}
    mons = {mk: B.monthly(mk, closes) for mk in B.TEST}
    r.kv(months=json.dumps({k: len(v) for k, v in mons.items()}))
    years = [str(y) for y in range(2006, 2027)]
    net = {mk: {} for mk in CODES}
    for y in years:
        try:
            txt = get(s3, "data/warm/cftc/history/disagg/%s.csv.gz" % y).decode()
        except Exception as e:  # noqa: BLE001
            r.log("year %s not read: %s" % (y, type(e).__name__))
            continue
        for row in csv.DictReader(io.StringIO(txt)):
            code = (row.get("cftc_contract_market_code") or "").strip()
            mk = next((k for k, c in CODES.items() if c == code), None)
            if not mk:
                continue
            try:
                oi = float(row["open_interest_all"])
                v = (float(row["m_money_positions_long_all"]) - float(row["m_money_positions_short_all"])) / oi
            except (KeyError, ValueError, ZeroDivisionError):
                continue
            net[mk][row["report_date_as_yyyy_mm_dd"][:10]] = v
    for mk in CODES:
        r.log("%s weekly readings %d from %s to %s" % (mk, len(net[mk]), min(net[mk]) if net[mk] else None, max(net[mk]) if net[mk] else None))
    if min(len(v) for v in net.values()) < 300:
        r.fail("too few CFTC readings")
        sys.exit(1)
    rules = {"crowded_short": [], "back_and_crowded_short": [], "back_not_crowded_long": [], "back": []}
    by_rule = {k: {} for k in rules}
    for mk, mon in mons.items():
        cm = crowd_map(sorted(net[mk].items()))
        s = B.series_for(mk, closes)
        rd = {x[:7]: x for x in B.roll_dates(sorted(s))}
        for k in rules:
            by_rule[k][mk] = []
        counts = {"short": 0, "long": 0, "mid": 0}
        for m, slope, ret in mon:
            c = crowd_at(cm, rd.get(m, m + "-24"))
            if c is None:
                continue
            counts[c] += 1
            back = slope > 0
            for k, hold in (("crowded_short", c == "short"), ("back_and_crowded_short", back and c == "short"),
                            ("back_not_crowded_long", back and c != "long"), ("back", back)):
                by_rule[k][mk].append((m, ["hold"] if hold else ["cash"], ret if hold else 0.0, ret))
        r.log("%s months with a crowd reading %s" % (mk, json.dumps(counts)))
    out = {}
    for k in rules:
        for mk, rows in list(by_rule[k].items()) + [("all4", B.combine(by_rule[k]))]:
            if len(rows) < 36:
                continue
            rec = S.strict_record(rows, kind="funds", survivor="free", set_from="2006-01", note=k)
            L = rec.get("late") or {}
            out["%s/%s" % (k, mk)] = {"verdict": rec["verdict"], "cuts_risk": rec.get("cuts_risk"), "net_ann": L.get("net_ann"),
                                      "base_ann": L.get("base_ann"), "t": L.get("t"), "net_worst": L.get("net_worst"),
                                      "base_worst": L.get("base_worst"), "held_share": round(sum(1 for x in rows if x[1] != ["cash"]) / len(rows), 3),
                                      "from": rows[0][0]}
            r.log("RESULT %-24s %-4s %s" % (k, mk, json.dumps(out["%s/%s" % (k, mk)])))
    now = {mk: crowd_at(crowd_map(sorted(net[mk].items())), "2099-12-31") for mk in CODES}
    r.kv(crowd_today=json.dumps(now), latest_report=json.dumps({mk: max(net[mk]) for mk in CODES}))
    (ROOT / "aws/ops/reports").mkdir(exist_ok=True)
    (ROOT / "aws/ops/reports/15023-o2.json").write_text(json.dumps({"results": out, "today": now}, indent=1))
    r.ok("O2 study done")
