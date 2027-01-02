#!/usr/bin/env python3
"""ops 7199 - READ-ONLY: every document in the freshness notice of 2026-12-03 judged against the schedule its own
engine really has, to split real trouble from the monitor's one-size limit (26 hours for every document).

For each of the documents the monitor did not call fresh:
  * who writes it (the deployed engine manifest), and which schedules really start that engine today
    (EventBridge rules and EventBridge Scheduler, read live; a switched-off schedule is said so);
  * the longest pause that schedule leaves between two runs (a weekday engine pauses 72 hours over a weekend,
    a weekly one 168 hours), worked out by walking the calendar;
  * a verdict: inside its own schedule / overdue (and whether the engine itself ran) / schedule switched off /
    no schedule / no writer known.
Also: the monitor's rules file (counts only) and who receives the notice (kinds only, never an address).

Nothing is written; no function is invoked.
"""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import calendar
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7199_freshness_real_or_noise"
BUCKET = "justhodl-dashboard-live"
REPORT = "data/_freshness-monitor.json"
TOPIC = "arn:aws:sns:us-east-1:857687956942:justhodl-fleet-alerts"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
DOW = {"SUN": 1, "MON": 2, "TUE": 3, "WED": 4, "THU": 5, "FRI": 6, "SAT": 7}
MONTHS = {m.upper(): i for i, m in enumerate(calendar.month_abbr) if m}


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def _field(expr, lo, hi, names=None):
    def val(tok):
        tok = tok.upper()
        if names and tok in names:
            return names[tok]
        return int(tok)
    out = set()
    for part in expr.split(","):
        step = 1
        if "/" in part:
            part, s = part.split("/")
            step = int(s)
        if part in ("*", "?"):
            a, b = lo, hi
        elif "-" in part:
            a, b = (val(x) for x in part.split("-"))
        else:
            a = val(part)
            b = hi if step > 1 else a
        seq = list(range(a, b + 1)) if a <= b else list(range(a, hi + 1)) + list(range(lo, b + 1))
        out.update(seq[::step])
    return out


def firings(expr, start, days=75):
    """Every start an AWS cron(...) expression makes in the window, or None when it is not understood."""
    m = re.fullmatch(r"cron\((.+)\)", expr.strip())
    if not m:
        return None
    f = m.group(1).split()
    if len(f) < 5:
        return None
    minute, hour, dom, month, dow = f[0], f[1], f[2], f[3], f[4]
    try:
        mins, hours = _field(minute, 0, 59), _field(hour, 0, 23)
        months = _field(month, 1, 12, MONTHS)
        last_day = dom.upper() == "L"
        doms = None if dom in ("*", "?") or last_day else _field(dom, 1, 31)
        dows = None if dow in ("*", "?") else _field(dow, 1, 7, DOW)
    except Exception:
        return None
    out = []
    day = start.replace(hour=0, minute=0, second=0, microsecond=0)
    for _ in range(days):
        ok = day.month in months
        if ok and last_day:
            ok = day.day == calendar.monthrange(day.year, day.month)[1]
        if ok and doms is not None:
            ok = day.day in doms
        if ok and dows is not None:
            ok = ((day.weekday() + 1) % 7) + 1 in dows
        if ok:
            for h in sorted(hours):
                for mi in sorted(mins):
                    out.append(day.replace(hour=h, minute=mi))
        day += timedelta(days=1)
    return out


def longest_pause(exprs, start):
    """Hours of the longest pause between two starts, over every expression together; None if none is understood."""
    times, rate = [], None
    for e in exprs:
        e = e.strip()
        m = re.fullmatch(r"rate\((\d+)\s+(\w+)\)", e)
        if m:
            n, unit = int(m.group(1)), m.group(2)
            h = n / 60 if unit.startswith("minute") else n if unit.startswith("hour") else n * 24
            rate = h if rate is None else min(rate, h)
            continue
        fs = firings(e, start)
        if fs:
            times.extend(fs)
    gap = None
    if len(times) >= 2:
        times = sorted(set(times))
        gap = max((b - a).total_seconds() / 3600 for a, b in zip(times, times[1:]))
    elif len(times) == 1:
        gap = 24.0 * 75
    if rate is not None:
        gap = rate if gap is None else min(gap, rate)
    return gap


def fn_of(arn):
    m = re.search(r":function:([A-Za-z0-9_-]+)", arn or "")
    return m.group(1) if m else None


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    cfg = Config(retries={"max_attempts": 8, "mode": "adaptive"}, max_pool_connections=24)
    s3 = boto3.client("s3", region_name="us-east-1", config=cfg)
    ev = boto3.client("events", region_name="us-east-1", config=cfg)
    sch = boto3.client("scheduler", region_name="us-east-1", config=cfg)
    lam = boto3.client("lambda", region_name="us-east-1", config=cfg)
    logs = boto3.client("logs", region_name="us-east-1", config=cfg)
    sns = boto3.client("sns", region_name="us-east-1", config=cfg)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("ops 7199 - the freshness notice: real trouble or the monitor's one-size limit (read-only)")

        # ------------------------------------------------------------ rules file + receivers
        r.section("A. the monitor's rules file and who receives the notice")
        try:
            man = json.loads(s3.get_object(Bucket=BUCKET, Key="data/_freshness-manifest.json")["Body"].read())
            ov = man.get("key_overrides") or {}
            vals = Counter()
            for v in ov.values():
                h = v.get("max_age_h", v.get("default_max_age_h")) if isinstance(v, dict) else v
                vals[str(h)] += 1
            r.log(f"rules {json.dumps(man.get('rules'))[:300]} | excluded folders {len(man.get('exclude_prefixes') or [])} | "
                  f"admin-only keys {len(man.get('admin_only_keys') or [])} | per-document limits {len(ov)}")
            r.log("excluded folders: " + clean(json.dumps(man.get("exclude_prefixes") or []))[:900])
            r.log("per-document limits by hours: " + json.dumps(dict(vals.most_common(30))))
            r.log("fields of the rules file: " + json.dumps(sorted(man.keys())))
            r.kv(per_document_limits=len(ov))
        except Exception as e:
            man, ov = {}, {}
            r.log(f"rules file unread: {type(e).__name__}")
        try:
            kinds = Counter()
            for page in sns.get_paginator("list_subscriptions_by_topic").paginate(TopicArn=TOPIC):
                for sub in page.get("Subscriptions", []):
                    proto = sub.get("Protocol")
                    kinds[f"lambda:{fn_of(sub.get('Endpoint'))}" if proto == "lambda" else proto] += 1
            r.log("the notice goes to: " + json.dumps(dict(kinds)))
        except Exception as e:
            r.log(f"receivers unread: {type(e).__name__}")

        # ------------------------------------------------------------ report + writers
        today = json.loads(s3.get_object(Bucket=BUCKET, Key=REPORT)["Body"].read())
        rows = [x for x in today.get("results") or [] if x.get("status") not in ("FRESH", None)]
        allrows = today.get("results") or []
        manifest = json.loads(s3.get_object(Bucket=BUCKET, Key="data/engine-manifest.json")["Body"].read())
        writers = defaultdict(list)
        for e in manifest.get("engines") or []:
            for k in e.get("keys") or []:
                writers[k].append(e.get("engine") or e.get("name"))

        # ------------------------------------------------------------ live schedules
        r.section("B. the schedules that really start the engines (read live)")
        sched = defaultdict(list)     # fn -> [(expr, enabled, kind, name)]
        rules = []
        for page in ev.get_paginator("list_rules").paginate():
            rules.extend(x for x in page.get("Rules", []) if x.get("ScheduleExpression"))

        def targets(rule):
            try:
                t = ev.list_targets_by_rule(Rule=rule["Name"]).get("Targets", [])
                return rule, [fn_of(x.get("Arn")) for x in t]
            except Exception:
                return rule, []
        with ThreadPoolExecutor(12) as pool:
            for rule, fns in pool.map(targets, rules):
                for fn in fns:
                    if fn:
                        sched[fn].append((rule["ScheduleExpression"], rule.get("State") == "ENABLED", "rule", rule["Name"]))
        n_rule_fns = len(sched)
        items = []
        try:
            for page in sch.get_paginator("list_schedules").paginate():
                items.extend(page.get("Schedules", []))
        except Exception as e:
            r.log(f"scheduler list unread: {type(e).__name__}")

        def one(item):
            try:
                g = sch.get_schedule(Name=item["Name"], GroupName=item.get("GroupName", "default"))
                return item, g.get("ScheduleExpression"), g.get("State") == "ENABLED", fn_of((g.get("Target") or {}).get("Arn"))
            except Exception:
                return item, None, False, None
        with ThreadPoolExecutor(12) as pool:
            for item, expr, on, fn in pool.map(one, items):
                if fn and expr:
                    sched[fn].append((expr, on, "scheduler", item["Name"]))
        r.log(f"{len(rules)} scheduled rules, {len(items)} scheduler entries -> {len(sched)} engines with a schedule "
              f"({n_rule_fns} by rule)")
        pause = {}
        unknown_expr = Counter()
        for fn, lst in sched.items():
            on = [e for e, enabled, _, _ in lst if enabled]
            pause[fn] = longest_pause(on, now) if on else None
            if on and pause[fn] is None:
                unknown_expr[" | ".join(on)[:80]] += 1
        r.log("longest pause between runs, engines by hours: " + json.dumps(dict(sorted(Counter(
            ("off" if not any(e[1] for e in sched[f]) else "?" if p is None else
             "<=24" if p <= 24.5 else "<=48" if p <= 48.5 else "<=72" if p <= 73 else "<=100" if p <= 100 else "<=170" if p <= 170 else ">170")
            for f, p in pause.items()).items()))))
        if unknown_expr:
            r.log("schedule expressions not understood: " + json.dumps(dict(unknown_expr.most_common(10))))

        # ------------------------------------------------------------ verdicts
        r.section("C. every not-fresh document against its own engine's schedule")

        def pick(key):
            cands = [w for w in writers.get(key, []) if w]
            if not cands:
                return None, 0
            stem = re.sub(r"\.json(\.gz)?$", "", key.split("/")[-1]).lower()
            top = key[len("data/"):].split("/")[0].lower().replace(".json", "")
            named = [c for c in cands if stem in c.lower() or top in c.lower() or c.lower().replace("justhodl-", "") in key.lower()]
            pool = named or cands
            with_s = [c for c in pool if pause.get(c) is not None]
            if with_s:
                return min(with_s, key=lambda c: pause[c]), len(cands)
            return pool[0], len(cands)

        verdicts = {}
        for x in rows:
            k = x["key"]
            fn, n_c = pick(k)
            age = x.get("source_age_h") if x.get("source_age_h") is not None else x.get("artifact_age_h")
            if fn is None:
                v = "no engine in the manifest writes it"
            elif fn not in sched:
                v = "its engine has no schedule"
            elif not any(e[1] for e in sched[fn]):
                v = "its engine's schedule is switched off"
            elif pause.get(fn) is None:
                v = "schedule not understood"
            elif x.get("status") == "MISSING" or age is None:
                v = "scheduled engine, document absent"
            elif age <= pause[fn] * 1.25 + 3:
                v = "inside its own schedule"
            else:
                v = "overdue against its own schedule"
            verdicts[k] = (v, fn, pause.get(fn), age, n_c)
        table = Counter((x.get("status"), x.get("reason_code") or "-", verdicts[x["key"]][0]) for x in rows)
        for (st, why, v), n in sorted(table.items(), key=lambda t: (t[0][0], -t[1])):
            r.log(f"  {n:>4}  {st:<12} {why:<24} {v}")
        tot = Counter(v[0] for v in verdicts.values())
        r.log("ALL: " + json.dumps(dict(tot.most_common())))
        r.kv(**{re.sub(r"[^a-z]+", "_", k): n for k, n in tot.items()})

        # ------------------------------------------------------------ did the overdue engines run
        r.section("D. the overdue ones: did the engine itself run")
        over = [k for k, v in verdicts.items() if v[0] in ("overdue against its own schedule", "scheduled engine, document absent")]
        fns = sorted({verdicts[k][1] for k in over})

        def last_run(fn):
            out = {"exists": True, "last": None}
            try:
                lam.get_function_configuration(FunctionName=fn)
            except Exception as e:
                out["exists"] = "ResourceNotFound" not in type(e).__name__ and "ResourceNotFound" not in str(e)[:200]
            try:
                st = logs.describe_log_streams(logGroupName=f"/aws/lambda/{fn}", orderBy="LastEventTime", descending=True, limit=1).get("logStreams", [])
                if st:
                    ts = st[0].get("lastEventTimestamp") or st[0].get("lastIngestionTime")
                    out["last"] = (now - datetime.fromtimestamp(ts / 1000, tz=timezone.utc)).total_seconds() / 3600 if ts else None
            except Exception:
                pass
            return fn, out
        ran = {}
        with ThreadPoolExecutor(10) as pool:
            for fn, out in pool.map(last_run, fns):
                ran[fn] = out
        groups = defaultdict(list)
        for k in over:
            v, fn, p, age, _ = verdicts[k]
            info = ran.get(fn, {})
            if not info.get("exists", True):
                g = "engine not deployed"
            elif info.get("last") is None:
                g = "engine has no run on record"
            elif info["last"] > p * 1.25 + 3:
                g = "ENGINE ITSELF HAS NOT RUN on schedule"
            else:
                g = "engine ran on time, document not rewritten"
            groups[g].append(k)
        for g, ks in sorted(groups.items(), key=lambda t: -len(t[1])):
            r.log(f"{g}: {len(ks)} document(s)")
            by_fn = defaultdict(list)
            for k in ks:
                by_fn[verdicts[k][1]].append(k)
            for fn, kk in sorted(by_fn.items(), key=lambda t: -max((verdicts[k][3] or 0) for k in t[1]))[:70]:
                p = pause.get(fn)
                ages = [verdicts[k][3] for k in kk if verdicts[k][3] is not None]
                last = ran.get(fn, {}).get("last")
                exprs = "; ".join(e for e, on, _, _ in sched.get(fn, []) if on)[:70]
                r.log(clean(f"    {fn} [{exprs}; pause {p:.0f} h; last ran {'?' if last is None else f'{last:.0f} h ago'}]: "
                            f"{len(kk)} doc(s), oldest {max(ages):.0f} h" if ages else
                            f"    {fn} [{exprs}; last ran {'?' if last is None else f'{last:.0f} h ago'}]: {len(kk)} absent doc(s)")
                      + " - " + ", ".join(k[len('data/'):] for k in sorted(kk)[:4]) + (" ..." if len(kk) > 4 else ""))
        r.kv(**{re.sub(r"[^a-z]+", "_", g.lower()): len(ks) for g, ks in groups.items()})

        # ------------------------------------------------------------ the other groups in brief
        r.section("E. the other groups, in brief")
        for name in ("its engine's schedule is switched off", "its engine has no schedule", "no engine in the manifest writes it"):
            ks = [k for k, v in verdicts.items() if v[0] == name]
            ages = sorted((verdicts[k][3] or 0) for k in ks)
            by_fn = Counter(verdicts[k][1] or "?" for k in ks)
            r.log(f"{name}: {len(ks)} document(s); age median {ages[len(ages) // 2] if ages else None} h, "
                  f"under 48 h: {sum(1 for a in ages if a and a <= 48)}, over 30 days: {sum(1 for a in ages if a > 720)}")
            r.log("    engines: " + clean(", ".join(f"{f} ({n})" for f, n in by_fn.most_common(45))))
            young = sorted((k for k in ks if (verdicts[k][3] or 1e9) <= 48), key=lambda k: verdicts[k][3] or 0)[:25]
            if young:
                r.log("    written in the last 48 h: " + clean(", ".join(f"{k[len('data/'):]} ({verdicts[k][3]:.0f} h)" for k in young)))
        inside = [k for k, v in verdicts.items() if v[0] == "inside its own schedule"]
        p_hist = Counter()
        for k in inside:
            p = verdicts[k][2]
            p_hist["pause <=24 h" if p <= 24.5 else "pause 25-72 h" if p <= 73 else "pause 73-170 h" if p <= 170 else "pause over 170 h"] += 1
        r.log(f"inside its own schedule: {len(inside)} | {json.dumps(dict(p_hist))}")
        daily_inside = [k for k in inside if verdicts[k][2] <= 24.5]
        r.log("    daily engines counted not fresh although inside their schedule (state / reason): " + json.dumps(dict(Counter(
            f"{x.get('status')}/{x.get('reason_code')}" for x in rows if x["key"] in set(daily_inside)).most_common())))
        # what a per-engine limit would leave
        fresh_now = sum(1 for x in allrows if x.get("status") == "FRESH")
        real = len(over)
        r.log(f"SUMMARY: {len(allrows)} tracked, {fresh_now} fresh by the flat limit; of the {len(rows)} others: "
              f"{len(inside)} are inside their own engine's schedule, {real} are overdue or absent with a live schedule, "
              f"{len(rows) - len(inside) - real} belong to engines with no live schedule or no known writer")
        r.ok("read complete")


if __name__ == "__main__":
    main()
