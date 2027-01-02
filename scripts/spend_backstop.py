#!/usr/bin/env python3
"""The second guard on the monthly limit ($600 since 2026-12-30), run outside AWS (GitHub, every hour: .github/workflows/spend-backstop.yml).  2026-12-24, Khalid:
"make sure ... no anomaly would ever drive my monthly spending above the ... max budget"; 2026-12-25: "lock spending under $400".

The spend governor lives inside the account it guards, sees one region and may not touch the bucket's public access.  This run
covers exactly those gaps, with the same readings and the same kind of holds:

  1. The governor itself.  No tick for more than 2.2 hours -> it is asked to run; if it still does not, its own code runs HERE, on the
     same state, so a brake or freeze that is due still happens.  Its switches (mode, schedule, alarm line) are checked every time.
  2. Downloads.  What left the live bucket for the internet since the last look (s3_live.py, access log, $0.09 a GB).  An ordinary DAY is
     8-40 GB.  30 GB an hour twice in a row, or 60 GB at once, trips: one address behind most of it is denied; if it is many, or it goes
     on, the bucket's public reads are closed.  The first reading is a small sample; one that is high is read again over all of the log before it counts.  Engines keep running.  It opens again by itself after 6 hours; the third time in a month
     it stays closed until someone opens it (--open).
  3. Other regions.  Nothing of ours runs outside us-east-1 (and the backup copies in us-west-2).  A function found anywhere else is set
     to zero and reported.

  4. The database.  AWS bills it by the read and write and only root may put a ceiling on a table, so a loop there would show a day late.
     Its own meters are read every hour: $1 an hour is reported once a day; $5 an hour twice, or $12 at once, freezes the fleet
     (ordinary: a few cents a day).  The governor lifts nothing by itself after that: run its restore once the loop is found.

GitHub starts an "hourly" job only every 4 to 8 hours (measured 2026-12-24), so checks 2 and 4 run inside AWS every hour as well: the engine
justhodl-spend-backstop is this same file (a test keeps the copies equal).  From here they run only when that engine has not looked for 2.2 hours, or
when it asks: the engine's role may not change who reads the bucket (on purpose), so it sees the flood, tells Khalid at once and leaves the closing to
the next run from here (at most every quarter of an hour, and after every ops, deploy or site run).

Everything it changes is written, with its value before, to the private bucket (spend-governor/backstop.json, backstop-flow.json) and as an event, which
becomes a GitHub issue.  The log of this run is public: it names no address and no amount.
    python3 scripts/spend_backstop.py                 the hourly run
    python3 scripts/spend_backstop.py --look          read everything, change nothing
    python3 scripts/spend_backstop.py --open          undo a download closure now
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GOVERNOR_SOURCE = ROOT / "aws" / "lambdas" / "justhodl-spend-governor" / "source"
if GOVERNOR_SOURCE.is_dir():                                        # in the repository; inside AWS the same files lie beside this one
    sys.path.insert(0, str(GOVERNOR_SOURCE))
import s3_live as sl  # noqa: E402

LIVE, PRIVATE, PREFIX = "justhodl-dashboard-live", "justhodl-ops-private-857687956942", "spend-governor/"
ACCOUNT, HOME, GOVERNOR = "857687956942", "us-east-1", "justhodl-spend-governor"
TOPIC = "arn:aws:sns:us-east-1:857687956942:justhodl-fleet-alerts"
SID = "SpendBackstopDownloads"
STATE, FLOW, INSIDE = "backstop.json", "backstop-flow.json", "justhodl-spend-backstop"      # its own notes; the notes of checks 2 and 4
STALE_H, RATE_GB_H, HARD_GB, COOLDOWN_H, MAX_MONTH, ONE_ADDRESS = 2.2, 30.0, 60.0, 6.0, 3, 0.6
USD_DB_WRITE, USD_DB_READ = 0.625e-6, 0.125e-6                    # a DynamoDB on-demand write / read unit
DB_SAY_H, DB_RATE_H, DB_HARD = 1.0, 5.0, 12.0
REGIONS = ("us-east-2", "us-west-1", "us-west-2", "ca-central-1", "sa-east-1", "eu-west-1", "eu-west-2", "eu-west-3", "eu-central-1", "eu-north-1",
           "ap-south-1", "ap-southeast-1", "ap-southeast-2", "ap-northeast-1", "ap-northeast-2", "ap-northeast-3")


def client(name, region=HOME):
    import boto3
    from botocore.config import Config
    return boto3.client(name, region_name=region, config=Config(retries={"max_attempts": 5, "mode": "standard"}, connect_timeout=10, read_timeout=70,
                                                                max_pool_connections=24))


def utc_now():
    return datetime.now(timezone.utc)


def when(ts):
    return datetime.fromisoformat(str(ts).replace("Z", "+00:00"))


class Run:
    def __init__(self, now, look=False, make=client, tick_here=None, wait_s=150, key=STATE, hands=True):
        self.now, self.look, self.make, self.tick_here, self.wait_s, self.key = now, look, make, tick_here, wait_s, key
        self.hands = hands                                  # may this run change the bucket's public access?
        self.s3 = make("s3")
        self.notes, self.trouble = [], []
        self.state = self.get(self.key) or {}
        if self.state.get("month") != now.strftime("%Y-%m"):
            self.state.update(month=now.strftime("%Y-%m"), closures=0)

    # ---- storage and notices
    def get(self, key):
        try:
            return json.loads(self.s3.get_object(Bucket=PRIVATE, Key=PREFIX + key)["Body"].read())
        except Exception as e:  # noqa: BLE001
            if getattr(e, "response", {}).get("Error", {}).get("Code") in ("NoSuchKey", "404"):
                return None
            raise

    def put(self, key, doc):
        self.s3.put_object(Bucket=PRIVATE, Key=PREFIX + key, Body=json.dumps(doc, indent=1, default=str, sort_keys=True).encode(),
                           ContentType="application/json", ServerSideEncryption="AES256")

    def say(self, text):
        self.notes.append(text)
        print("[backstop] " + text)

    def event(self, kind, subject, body, lines=()):
        """An immutable record (governor-alerts.yml turns it into an issue) and an e-mail."""
        self.trouble.append(kind)
        if self.look:
            return
        self.put("events/%sZ-%s.json" % (self.now.strftime("%Y%m%dT%H%M%S.%f"), kind), dict(body, kind=kind, at=self.now.isoformat(), by="backstop"))
        try:
            self.make("sns").publish(TopicArn=TOPIC, Subject=("JustHodl backstop: " + subject)[:99], Message="\n".join([subject] + list(lines) + [
                "Runbook: docs/ops/SPEND_GOVERNOR.md (the backstop)."]))
        except Exception as e:  # noqa: BLE001 - a notice must never stop a brake
            print("[backstop] e-mail not sent: %s" % type(e).__name__)

    # ---- 1. the governor itself
    def governor(self):
        st, control = self.get("state.json") or {}, self.get("control.json") or {}
        problems = []
        if control.get("mode") != "enforce":
            problems.append("the governor only watches (mode is not enforce)")
        try:
            if self.make("scheduler").get_schedule(Name=GOVERNOR + "-tick").get("State") != "ENABLED":
                problems.append("its hourly schedule is off")
        except Exception as e:  # noqa: BLE001
            problems.append("its hourly schedule could not be read (%s)" % type(e).__name__)
        lam = self.make("lambda")
        if lam.get_function_concurrency(FunctionName=GOVERNOR).get("ReservedConcurrentExecutions") == 0:
            problems.append("it is switched off (concurrency 0)")
        age = (self.now - when(st["updated_at"])).total_seconds() / 3600.0 if st.get("updated_at") else 99.0
        how = "alive"
        if age > STALE_H:
            how = "asked to run"
            if not self.look:
                try:
                    lam.invoke(FunctionName=GOVERNOR, InvocationType="Event", Payload=json.dumps({"action": "tick", "source": "ops"}).encode())
                except Exception as e:  # noqa: BLE001
                    self.say("the governor could not be started: %s" % type(e).__name__)
                if not self.ticked_since(st.get("updated_at")):
                    how = "run from outside"
                    self.tick_here()
                problems.append("no tick for %.1f hours; %s" % (age, how))
        self.say("governor: last tick %.1f h ago, %s%s" % (age, how, "; " + "; ".join(problems) if problems else ""))
        day = self.now.date().isoformat()
        if problems and self.state.get("governor_day") != day:
            self.state["governor_day"] = day
            self.event("backstop-governor", "the spend governor needs a look", {"problems": problems, "age_h": round(age, 1)}, problems)
        return how

    def ticked_since(self, before):
        end = time.monotonic() + self.wait_s
        while True:
            if (self.get("state.json") or {}).get("updated_at") != before:
                return True
            if time.monotonic() >= end:
                return False
            time.sleep(min(15, max(0, self.wait_s)))

    # ---- 2. downloads
    def policy(self):
        return json.loads(self.s3.get_bucket_policy(Bucket=LIVE)["Policy"])

    def public_block(self):
        try:
            return self.s3.get_public_access_block(Bucket=LIVE)["PublicAccessBlockConfiguration"]
        except Exception as e:  # noqa: BLE001
            if getattr(e, "response", {}).get("Error", {}).get("Code") == "NoSuchPublicAccessBlockConfiguration":
                return dict.fromkeys(("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets"), False)
            raise

    def deny(self, addresses):
        """The live policy with one statement of ours denying these addresses ([] takes the statement out)."""
        p = self.policy()
        rest = [s for s in p["Statement"] if s.get("Sid") != SID]
        if addresses:
            rest.append({"Sid": SID, "Effect": "Deny", "Principal": "*", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::%s/*" % LIVE,
                         "Condition": {"IpAddress": {"aws:SourceIp": sorted(addresses)}}})
        if rest != p["Statement"]:
            self.s3.put_bucket_policy(Bucket=LIVE, Policy=json.dumps(dict(p, Statement=rest), separators=(",", ":")))

    def close(self, m):
        st = self.state
        denied = list(st.get("denied") or [])
        top = m["top_ips"][0] if m.get("top_ips") else (None, 0.0)
        st["closures"] = int(st.get("closures") or 0) + 1
        for_good = st["closures"] >= MAX_MONTH
        st["until"] = None if for_good else (self.now + timedelta(hours=COOLDOWN_H)).isoformat()
        if top[0] and top[0] not in denied and top[1] >= ONE_ADDRESS * m["gb_out"]:
            denied.append(top[0])
            st["denied"] = denied[-20:]
            self.put(self.key, st)                          # what is about to change is on file before it changes
            self.deny(st["denied"])
            what = "one address took most of it and is refused"
        else:
            if not st.get("block_before"):
                st["block_before"] = self.public_block()
            self.put(self.key, st)
            self.s3.put_public_access_block(Bucket=LIVE, PublicAccessBlockConfiguration=dict(st["block_before"], RestrictPublicBuckets=True))
            what = "public reads of the live bucket are closed (engines keep running, pages show no data)"
        self.event("download-fuse", "downloads far above normal: %s" % what, {
            "gb": m["gb_out"], "hours": m["hours"], "usd": m["usd_out"], "closure_no": st["closures"], "until": st["until"], "what": what},
            ["%.0f GB left AWS in %.1f hours ($%.2f)." % (m["gb_out"], m["hours"], m["usd_out"]),
             "Opens again by itself after %.0f hours." % COOLDOWN_H if st["until"] else "Third time this month: stays closed until opened by hand.",
             "Open now: GitHub, Actions, Spend backstop, run with open."])
        return what

    def reopen(self, why):
        st = self.state
        if st.get("denied"):
            self.deny([])
        if st.get("block_before"):
            self.s3.put_public_access_block(Bucket=LIVE, PublicAccessBlockConfiguration=st["block_before"])
        did = bool(st.get("denied") or st.get("block_before"))
        for k in ("denied", "block_before", "until"):
            st.pop(k, None)
        if did:
            self.put(self.key, st)
            self.say("downloads open again (%s)" % why)
            self.event("download-fuse-open", "downloads open again (%s)" % why, {"why": why})
        return did

    def measured(self, since):
        """A quick look at a sixteenth of the log; a figure on or over the hourly line is read again over all sixteen parts, and that one counts.  When the
        second reading cannot be made, the first stands: a flood is never waved through."""
        m = sl.measure(self.s3, LIVE, since, self.now, ACCOUNT, HOME, k=400, budget_s=100)
        if m.get("ok") and m["gb_out"] / max(m["hours"], 0.5) >= RATE_GB_H:
            full = sl.measure(self.s3, LIVE, since, self.now, ACCOUNT, HOME, k=6000, budget_s=170, workers=48, whole=True)
            self.say("downloads: a high first reading, read again over the whole log: %s" % (("still high" if full["gb_out"] / max(full["hours"], 0.5) >= RATE_GB_H else "it was a wrong estimate")
                                                                                              if full.get("ok") else "not possible (%s), the first one stands" % full.get("reason")))
            m = dict(full, first_gb=m["gb_out"]) if full.get("ok") else m
        return m

    def downloads(self, reading=None):
        st = self.state
        if not self.look and self.hands and st.get("until") and self.now >= when(st["until"]):
            self.reopen("cooldown over")
        last = when(st["at"]) if st.get("at") else self.now - timedelta(hours=1)
        asked = bool(st.get("asked")) and self.hands
        since = max(min(last, self.now - timedelta(hours=1)) if asked else last, self.now - timedelta(hours=3))
        m = reading or self.measured(since)
        if not m.get("ok"):
            st["misses"] = int(st.get("misses") or 0) + 1
            self.say("downloads: no measurement this time (%s)" % m.get("reason"))
            if st["misses"] == 6:
                self.event("backstop-governor", "the bucket's access log could not be read 6 times in a row", {"reason": m.get("reason")})
            return "unmeasured"
        st.update(misses=0, at=self.now.isoformat(), last={k: m[k] for k in ("gb_out", "gb_public", "hours", "log_files", "read", "first_gb") if k in m})
        trip, watch = sl.strikes({"downloads": m["gb_out"]}, RATE_GB_H, HARD_GB, m["hours"], st.get("suspects"), self.now)
        if asked:                                           # the engine saw it twice (or far too much at once): one more high look is enough
            trip = trip or sorted(watch)
            if not self.look:
                st.pop("asked", None)
        st["suspects"] = watch
        if asked and not trip and not self.look:
            self.event("download-flood-over", "downloads are normal again: nothing was closed", {k: m[k] for k in ("gb_out", "hours")}, ["%.0f GB left AWS in the last %.1f hours." % (m["gb_out"], m["hours"])])
        if trip and not self.look:
            if st.get("block_before"):
                self.say("downloads: still high, already closed")
                return "closed"
            if not self.hands:
                if not st.get("asked"):
                    st["asked"] = self.now.isoformat()
                    self.event("download-flood", "downloads far above normal: the closing run is asked for", {k: m[k] for k in ("gb_out", "usd_out", "hours")}, [
                        "%.0f GB left AWS in %.1f hours ($%.2f)." % (m["gb_out"], m["hours"], m["usd_out"]),
                        "The guard on GitHub closes it at its next run.  To close it now: GitHub, Actions, Spend backstop, run."])
                self.say("downloads: far above normal, the run outside AWS is asked to close them")
                return "asked"
            self.say("downloads: far above normal, %s" % self.close(m))
            return "closed"
        self.say("downloads: %s" % ("far above normal" if trip else "high, one more look like this closes them" if watch else "normal"))
        return "trip" if trip else "watch" if watch else "normal"

    # ---- 3. other regions
    def regions(self):
        def one(region):
            lam, found = self.make("lambda", region), []
            try:
                for page in lam.get_paginator("list_functions").paginate():
                    found += [f["FunctionName"] for f in page["Functions"]]
            except Exception as e:  # noqa: BLE001 - a region that is not enabled has nothing running in it
                return region, None, type(e).__name__
            stopped = []
            for fn in found:
                try:
                    if lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions") != 0:
                        if not self.look:
                            lam.put_function_concurrency(FunctionName=fn, ReservedConcurrentExecutions=0)
                        stopped.append(fn)
                except Exception as e:  # noqa: BLE001
                    stopped.append("%s (not stopped: %s)" % (fn, type(e).__name__))
            return region, stopped, None
        with cf.ThreadPoolExecutor(8) as ex:
            rows = list(ex.map(one, REGIONS))
        found = {r: s for r, s, _ in rows if s}
        self.say("other regions: %d of %d read, %s" % (sum(1 for r in rows if r[2] is None), len(rows), "engines found and stopped" if found else "nothing runs there"))
        if found:
            self.event("backstop-region", "engines found outside our region and stopped", {"found": found},
                       ["%s: %s" % (r, ", ".join(s)) for r, s in found.items()] + ["Nothing of ours belongs there: treat it as a stolen key until shown otherwise."])
        return found

    # ---- 4. the database
    def database(self, usd=None):
        """usd: {table: dollars in the last whole hour}, measured unless given."""
        st, end = self.state, self.now.replace(second=0, microsecond=0)
        if usd is None:
            db, cw = self.make("dynamodb"), self.make("cloudwatch")
            tables = [t for page in db.get_paginator("list_tables").paginate() for t in page["TableNames"]]
            usd = {}
            for t in tables:
                usd[t] = sum(price * sum(x["Sum"] for x in cw.get_metric_statistics(
                    Namespace="AWS/DynamoDB", MetricName=metric, Dimensions=[{"Name": "TableName", "Value": t}], StartTime=end - timedelta(hours=1), EndTime=end,
                    Period=3600, Statistics=["Sum"])["Datapoints"]) for metric, price in (("ConsumedWriteCapacityUnits", USD_DB_WRITE), ("ConsumedReadCapacityUnits", USD_DB_READ)))
        total, day = sum(usd.values()), self.now.date().isoformat()
        trip, watch = sl.strikes({"database": total}, DB_RATE_H, DB_HARD, 1.0, st.get("db_suspects"), self.now)
        st["db_suspects"] = watch
        top = sorted(usd.items(), key=lambda x: -x[1])[:3]
        lines = ["%s: $%.2f in an hour" % x for x in top if x[1] > 0.01]
        if trip:
            if not self.look and st.get("db_day") != day:
                st["db_day"] = day
                self.make("lambda").invoke(FunctionName=GOVERNOR, InvocationType="Event", Payload=json.dumps(
                    {"action": "force", "stage": "FREEZE", "confirm": "FREEZE", "reason": "database storm seen by the backstop"}).encode())
                self.event("backstop-database", "the database is being read or written far above normal: the fleet is frozen", {"usd_hour": round(total, 2), "top": top},
                           lines + ["Lift it once the loop is found: the governor's restore action (runbook)."])
        elif total >= DB_SAY_H and not self.look and st.get("db_said") != day:
            st["db_said"] = day
            self.event("backstop-database", "the database costs more than usual this hour", {"usd_hour": round(total, 2), "top": top}, lines)
        self.say("database: %s" % ("far above normal" if trip else "high" if watch or total >= DB_SAY_H else "normal"))
        return "trip" if trip else "watch" if watch else "normal"

    def looked_h(self):
        """Hours since these checks last ran."""
        return (self.now - when(self.state["checked_at"])).total_seconds() / 3600.0 if self.state.get("checked_at") else 99.0

    def go(self, steps):
        for step in steps:
            try:
                step()
            except Exception as e:  # noqa: BLE001 - one check that cannot be made must not stop the others
                self.trouble.append(step.__name__)
                print("[backstop] %s could not be checked: %s %s" % (step.__name__, type(e).__name__, getattr(e, "response", {}).get("Error", {}).get("Code", "")))
        if not self.look:
            self.state["checked_at"] = self.now.isoformat()
            self.put(self.key, self.state)
        return self.trouble


def tick_from_here():
    """The governor's own code, on its own state, from outside AWS Lambda."""
    os.environ.setdefault("AWS_REGION", HOME)
    os.environ.setdefault("AWS_LAMBDA_FUNCTION_NAME", GOVERNOR)
    import contextlib
    import io
    import lambda_function as gov
    with contextlib.redirect_stdout(io.StringIO()):                # its log holds amounts, and this log is public
        out = gov.lambda_handler({"action": "tick", "source": "backstop"}, None)
    print("[backstop] the governor's tick ran from outside: stage %s" % out.get("stage"))
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--look", action="store_true")
    ap.add_argument("--open", action="store_true")
    a = ap.parse_args()
    now = utc_now()
    own, flow = Run(now, look=a.look, tick_here=tick_from_here), Run(now, look=a.look, key=FLOW)
    if a.open:
        if not flow.reopen("opened by hand"):
            print("[backstop] nothing was closed")
        return 0
    bad = list(own.go((own.governor, own.regions)))
    late = flow.looked_h()
    wanted = bool(flow.state.get("asked") or flow.state.get("until"))       # a closing or a reopening that only this run may do
    if late <= STALE_H and not a.look and not wanted:
        print("[backstop] downloads and database: checked inside AWS within the last hours")
        return 1 if bad else 0
    if late > STALE_H:
        print("[backstop] the hourly look inside AWS is missing, so it is made from here")
        if not a.look and own.state.get("inside_day") != now.date().isoformat():
            own.state["inside_day"] = now.date().isoformat()
            own.put(own.key, own.state)
            own.event("backstop-governor", "the hourly download and database guard inside AWS has not run", {"hours": round(late, 1)}, ["Engine %s; the checks ran from GitHub." % INSIDE])
    return 1 if bad + flow.go((flow.downloads,) if late <= STALE_H and not a.look else (flow.downloads, flow.database)) else 0


if __name__ == "__main__":
    sys.exit(main())
