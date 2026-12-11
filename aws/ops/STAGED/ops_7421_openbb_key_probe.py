#!/usr/bin/env python3
"""ops 7421 - READ-ONLY: AWS flagged the access key of IAM user OPENBB (2026-12-11 02:43 UTC, event
AWS_RISK_CREDENTIALS_EXPOSURE_SUSPECTED, support case 179695706500222). What did that key do, and did anyone
create anything with it?

A. IAM: the OPENBB user (keys, status, last used, policies, groups, console password, MFA); every user and key
   (created, status, last used); roles and customer policies created or changed since 2026-11-01.
B. CloudTrail (every enabled region, 90 days): every event made with the flagged key, and with the OPENBB user name;
   event names, regions, masked source address, user agent, errors; any new key it made is followed too.
C. CloudTrail (every enabled region, since 2026-12-01): creations an intruder would make (users, keys, passwords,
   policies, roles, instances, spot, functions, key pairs, SES, ...), by whom.
D. Inventory in every enabled region: instances (any state), spot requests / fleets, launch templates, key pairs,
   functions outside us-east-1 and those changed since 2026-12-08 in us-east-1; SES send quota.
E. Cost Explorer: 14 days by service and by region, month to date.
F. AWS Health: open account events and their details (which services are limited); GuardDuty findings if enabled.

Nothing is written to AWS. The repo is public, so source addresses are cut to their first two parts and key ids to
their last four characters (the flagged key id is printed whole; AWS already named it).
"""
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7421_openbb_key_probe"
FLAGGED = "AKIA...SCQWI"  # masked 2026-12-11 after the key was deleted (ops 7423); secret scan blocks full key ids
USER = "OPENBB"
NOW = datetime.now(timezone.utc)
SINCE_90 = NOW - timedelta(days=89)
SINCE_DEC = datetime(2026, 12, 1, tzinfo=timezone.utc)
WATCH = ["CreateUser", "CreateAccessKey", "CreateLoginProfile", "UpdateLoginProfile", "AttachUserPolicy",
         "PutUserPolicy", "AddUserToGroup", "CreateRole", "AttachRolePolicy", "PutRolePolicy", "CreatePolicy",
         "CreatePolicyVersion", "UpdateAssumeRolePolicy", "RunInstances", "RequestSpotInstances",
         "RequestSpotFleet", "CreateFleet", "CreateLaunchTemplate", "ImportKeyPair", "CreateKeyPair",
         "CreateFunction20150331", "UpdateFunctionCode20150331v2", "CreateFunctionUrlConfig",
         "GetFederationToken", "GetSessionToken", "ConsoleLogin", "CreateEmailIdentity", "VerifyEmailIdentity",
         "UpdateAccountSendingEnabled", "PutAccountSendingAttributes", "CreateDeployment", "CreateCluster",
         "CreateNotebookInstance", "CreateTrainingJob", "CreateEndpoint", "DeleteTrail", "StopLogging",
         "CreateInstances", "CreateContainerService", "CreateService", "PurchaseReservedInstancesOffering",
         "CreateSecurityGroup", "AuthorizeSecurityGroupIngress", "CreateBucket", "PutBucketPolicy"]


def mask_ip(ip):
    if not ip:
        return "-"
    parts = ip.split(".")
    if len(parts) == 4 and all(p.isdigit() for p in parts):
        return "%s.%s.x.x" % (parts[0], parts[1])
    if ":" in ip:
        return ip.split(":")[0] + ":...(v6)"
    return ip[:40]  # an AWS service name such as lambda.amazonaws.com


def mask_key(k):
    if not k:
        return "-"
    return k if k == FLAGGED else "..." + k[-4:]


def ts(d):
    return d.strftime("%Y-%m-%d %H:%M") if d else "-"


def lookup(ct, attr, value, start, cap=4000):
    out, tok = [], None
    while True:
        kw = dict(LookupAttributes=[{"AttributeKey": attr, "AttributeValue": value}], StartTime=start,
                  EndTime=NOW, MaxResults=50)
        if tok:
            kw["NextToken"] = tok
        for i in range(5):
            try:
                resp = ct.lookup_events(**kw)
                break
            except Exception as e:  # noqa: BLE001
                if "Throttl" in str(e) and i < 4:
                    time.sleep(1.5 * (i + 1))
                    continue
                raise
        out.extend(resp.get("Events", []))
        tok = resp.get("NextToken")
        if not tok or len(out) >= cap:
            return out, bool(tok)
        time.sleep(0.55)


def detail(ev):
    try:
        return json.loads(ev.get("CloudTrailEvent") or "{}")
    except Exception:  # noqa: BLE001
        return {}


def summarize(r, label, events):
    names, regions, ips, agents, errs, days = Counter(), Counter(), Counter(), Counter(), Counter(), Counter()
    first = last = None
    for ev in events:
        d = detail(ev)
        t = ev["EventTime"]
        first = t if first is None or t < first else first
        last = t if last is None or t > last else last
        names[ev["EventName"]] += 1
        regions[d.get("awsRegion", "?")] += 1
        ips[mask_ip(d.get("sourceIPAddress"))] += 1
        agents[(d.get("userAgent") or "-")[:70]] += 1
        days[t.strftime("%m-%d")] += 1
        if d.get("errorCode"):
            errs[d["errorCode"]] += 1
    r.log("%s: %d events, first %s, last %s" % (label, len(events), ts(first), ts(last)))
    if events:
        r.log("   by day %s" % sorted(days.items())[-30:])
        r.log("   event names %s" % names.most_common(40))
        r.log("   regions %s" % regions.most_common())
        r.log("   source (masked) %s" % ips.most_common(15))
        r.log("   user agents %s" % agents.most_common(10))
        r.log("   errors %s" % errs.most_common(10))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    cfg = Config(retries={"max_attempts": 6, "mode": "adaptive"}, read_timeout=40)
    iam = boto3.client("iam", config=cfg)
    ec2 = boto3.client("ec2", region_name="us-east-1", config=cfg)
    bad = 0
    with report(NAME) as r:
        r.heading("ops 7421 - flagged OPENBB access key: read-only investigation")
        try:
            regions = sorted(x["RegionName"] for x in ec2.describe_regions()["Regions"])
        except Exception as e:  # noqa: BLE001
            regions = ["us-east-1", "us-east-2", "us-west-1", "us-west-2"]
            r.warn("describe_regions failed %s: %s" % (type(e).__name__, str(e)[:160]))
        r.log("enabled regions (%d): %s" % (len(regions), regions))

        # ---------------- A. IAM
        r.section("A. IAM")
        try:
            u = iam.get_user(UserName=USER)["User"]
            r.log("user %s created %s password last used %s" % (USER, ts(u.get("CreateDate")),
                                                                 ts(u.get("PasswordLastUsed"))))
            for k in iam.list_access_keys(UserName=USER)["AccessKeyMetadata"]:
                lu = iam.get_access_key_last_used(AccessKeyId=k["AccessKeyId"])["AccessKeyLastUsed"]
                r.log("   key %s status %s created %s last used %s service %s region %s" % (
                    mask_key(k["AccessKeyId"]), k["Status"], ts(k["CreateDate"]), ts(lu.get("LastUsedDate")),
                    lu.get("ServiceName"), lu.get("Region")))
            r.log("   attached policies %s" % [p["PolicyName"] for p in
                                                iam.list_attached_user_policies(UserName=USER)["AttachedPolicies"]])
            r.log("   inline policies %s" % iam.list_user_policies(UserName=USER)["PolicyNames"])
            r.log("   groups %s" % [g["GroupName"] for g in iam.list_groups_for_user(UserName=USER)["Groups"]])
            try:
                lp = iam.get_login_profile(UserName=USER)["LoginProfile"]
                r.log("   console password: YES, created %s" % ts(lp.get("CreateDate")))
            except iam.exceptions.NoSuchEntityException:
                r.log("   console password: none")
            r.log("   MFA devices %d" % len(iam.list_mfa_devices(UserName=USER)["MFADevices"]))
        except Exception as e:  # noqa: BLE001
            bad += 1
            r.fail("OPENBB user read failed %s: %s" % (type(e).__name__, str(e)[:200]))
        try:
            r.log("account summary %s" % {k: v for k, v in iam.get_account_summary()["SummaryMap"].items()
                                          if k in ("Users", "Roles", "Policies", "AccessKeysPerUserQuota",
                                                   "AccountMFAEnabled", "AccountAccessKeysPresent", "Groups")})
            for pg in iam.get_paginator("list_users").paginate():
                for uu in pg["Users"]:
                    keys = iam.list_access_keys(UserName=uu["UserName"])["AccessKeyMetadata"]
                    kd = []
                    for k in keys:
                        lu = iam.get_access_key_last_used(AccessKeyId=k["AccessKeyId"])["AccessKeyLastUsed"]
                        kd.append("%s %s made %s used %s %s" % (mask_key(k["AccessKeyId"]), k["Status"],
                                                                 k["CreateDate"].strftime("%Y-%m-%d"),
                                                                 ts(lu.get("LastUsedDate")), lu.get("ServiceName")))
                    r.log("user %s created %s console-used %s keys %s" % (
                        uu["UserName"], uu["CreateDate"].strftime("%Y-%m-%d"), ts(uu.get("PasswordLastUsed")), kd))
        except Exception as e:  # noqa: BLE001
            bad += 1
            r.fail("user list failed %s: %s" % (type(e).__name__, str(e)[:200]))
        try:
            newroles = []
            for pg in iam.get_paginator("list_roles").paginate():
                newroles += [(x["RoleName"], ts(x["CreateDate"])) for x in pg["Roles"]
                             if x["CreateDate"] >= datetime(2026, 11, 1, tzinfo=timezone.utc)]
            r.log("roles created since 11-01: %s" % newroles)
            newpol = []
            for pg in iam.get_paginator("list_policies").paginate(Scope="Local"):
                newpol += [(x["PolicyName"], ts(x["CreateDate"]), ts(x["UpdateDate"])) for x in pg["Policies"]
                           if x["UpdateDate"] >= datetime(2026, 11, 1, tzinfo=timezone.utc)]
            r.log("customer policies created/changed since 11-01: %s" % newpol)
        except Exception as e:  # noqa: BLE001
            r.warn("roles/policies read failed %s: %s" % (type(e).__name__, str(e)[:200]))

        # ---------------- B. CloudTrail by key and user
        r.section("B. CloudTrail: what the flagged key and the OPENBB user did (90 days, every region)")
        try:
            trails = boto3.client("cloudtrail", region_name="us-east-1").describe_trails(includeShadowTrails=True)
            r.log("trails %s" % [(t["Name"], t.get("IsMultiRegionTrail"), t.get("HomeRegion"))
                                 for t in trails["trailList"]])
        except Exception as e:  # noqa: BLE001
            r.warn("describe_trails failed %s" % type(e).__name__)
        all_key, all_user, new_keys, truncated = [], [], set(), []
        for reg in regions:
            ct = boto3.client("cloudtrail", region_name=reg, config=cfg)
            try:
                ek, t1 = lookup(ct, "AccessKeyId", FLAGGED, SINCE_90)
                eu, t2 = lookup(ct, "Username", USER, SINCE_90)
                all_key += ek
                all_user += eu
                if t1 or t2:
                    truncated.append(reg)
                for ev in ek + eu:
                    if ev["EventName"] == "CreateAccessKey":
                        d = detail(ev)
                        nk = ((d.get("responseElements") or {}).get("accessKey") or {}).get("accessKeyId")
                        if nk:
                            new_keys.add(nk)
                if ek or eu:
                    r.log("%s: by key %d, by user %d" % (reg, len(ek), len(eu)))
            except Exception as e:  # noqa: BLE001
                bad += 1
                r.fail("%s lookup failed %s: %s" % (reg, type(e).__name__, str(e)[:160]))
        if truncated:
            r.warn("lookups capped at 4,000 events in %s" % truncated)
        summarize(r, "flagged key, all regions", all_key)
        summarize(r, "OPENBB user name, all regions", all_user)
        dec = [e for e in all_key if e["EventTime"] >= SINCE_DEC]
        summarize(r, "flagged key since 12-01", dec)
        writes = [e for e in all_key + all_user if not str(detail(e).get("readOnly", "true")).lower() == "true"]
        seen = set()
        r.log("non-read calls by the key or user (newest 60):")
        for ev in sorted(writes, key=lambda e: e["EventTime"], reverse=True):
            if ev["EventId"] in seen:
                continue
            seen.add(ev["EventId"])
            if len(seen) > 60:
                break
            d = detail(ev)
            res = [x.get("ResourceName") for x in ev.get("Resources", [])][:3]
            r.log("   %s %s %s src %s err %s res %s" % (ts(ev["EventTime"]), d.get("awsRegion"), ev["EventName"],
                                                       mask_ip(d.get("sourceIPAddress")), d.get("errorCode"), res))
        if new_keys:
            r.warn("keys made by the key or user: %s - following them" % [mask_key(k) for k in new_keys])
            for nk in new_keys:
                evs = []
                for reg in regions:
                    try:
                        e2, _ = lookup(boto3.client("cloudtrail", region_name=reg, config=cfg), "AccessKeyId", nk,
                                       SINCE_DEC)
                        evs += e2
                    except Exception:  # noqa: BLE001
                        pass
                summarize(r, "new key %s" % mask_key(nk), evs)

        # ---------------- C. creations since 12-01, every region
        r.section("C. CloudTrail since 12-01: creations an intruder would make (every region)")
        hits = []
        for reg in regions:
            ct = boto3.client("cloudtrail", region_name=reg, config=cfg)
            for name in WATCH:
                try:
                    evs, _ = lookup(ct, "EventName", name, SINCE_DEC, cap=400)
                except Exception as e:  # noqa: BLE001
                    r.warn("%s %s failed %s" % (reg, name, type(e).__name__))
                    continue
                for ev in evs:
                    d = detail(ev)
                    if (d.get("awsRegion") or reg) != reg:
                        continue  # global events show in every region; keep each once below
                    ui = d.get("userIdentity") or {}
                    who = ui.get("userName") or (ui.get("sessionContext") or {}).get("sessionIssuer", {}).get(
                        "userName") or ui.get("type")
                    hits.append((ev["EventTime"], reg, ev["EventName"], who, mask_key(ui.get("accessKeyId")),
                                 mask_ip(d.get("sourceIPAddress")), d.get("errorCode"),
                                 [x.get("ResourceName") for x in ev.get("Resources", [])][:3], ev["EventId"]))
                time.sleep(0.3)
        uniq = {h[-1]: h for h in hits}
        by = Counter((h[2], h[3]) for h in uniq.values())
        r.log("counts by (event, who): %s" % sorted(by.items(), key=lambda x: -x[1])[:60])
        odd = [h for h in uniq.values() if h[3] not in ("github-actions-justhodl",) and h[2] not in (
            "UpdateFunctionCode20150331v2", "CreateBucket")]
        r.log("not by the ops runner (newest 80):")
        for h in sorted(odd, reverse=True)[:80]:
            r.log("   %s %s %s by %s key %s src %s err %s res %s" % (ts(h[0]), *h[1:8]))

        # ---------------- D. inventory
        r.section("D. Inventory in every enabled region")
        for reg in regions:
            e = boto3.client("ec2", region_name=reg, config=cfg)
            line = []
            try:
                inst = [i for res in e.describe_instances()["Reservations"] for i in res["Instances"]]
                if inst:
                    line.append("instances %s" % [(i["InstanceId"], i["InstanceType"], i["State"]["Name"],
                                                   ts(i["LaunchTime"]), [t["Value"] for t in i.get("Tags", [])
                                                                         if t["Key"] == "Name"]) for i in inst])
                spot = e.describe_spot_instance_requests()["SpotInstanceRequests"]
                if spot:
                    line.append("spot %s" % [(s["SpotInstanceRequestId"], s["State"], ts(s["CreateTime"]))
                                             for s in spot])
                fl = e.describe_spot_fleet_requests()["SpotFleetRequestConfigs"]
                if fl:
                    line.append("spot fleets %s" % [(f["SpotFleetRequestId"], f["SpotFleetRequestState"]) for f in fl])
                fl2 = e.describe_fleets()["Fleets"]
                if fl2:
                    line.append("ec2 fleets %s" % [(f["FleetId"], f["FleetState"], ts(f["CreateTime"])) for f in fl2])
                lt = e.describe_launch_templates()["LaunchTemplates"]
                if lt:
                    line.append("launch templates %s" % [(x["LaunchTemplateName"], ts(x["CreateTime"])) for x in lt])
                kp = e.describe_key_pairs()["KeyPairs"]
                if kp:
                    line.append("key pairs %s" % [(x["KeyName"], ts(x.get("CreateTime"))) for x in kp])
            except Exception as ex:  # noqa: BLE001
                line.append("ec2 read failed %s %s" % (type(ex).__name__, str(ex)[:100]))
            try:
                lam = boto3.client("lambda", region_name=reg, config=cfg)
                fns = []
                for pg in lam.get_paginator("list_functions").paginate():
                    fns += pg["Functions"]
                if reg != "us-east-1":
                    if fns:
                        line.append("functions %s" % [(f["FunctionName"], f["LastModified"][:16]) for f in fns])
                else:
                    recent = [(f["FunctionName"], f["LastModified"][:16]) for f in fns
                              if f["LastModified"][:10] >= "2026-12-08"]
                    line.append("functions %d, changed since 12-08: %d (non-justhodl: %s)" % (
                        len(fns), len(recent), [x for x in recent if not x[0].startswith("justhodl-")][:30]))
            except Exception as ex:  # noqa: BLE001
                line.append("lambda read failed %s" % type(ex).__name__)
            try:
                q = boto3.client("ses", region_name=reg, config=cfg).get_send_quota()
                if q.get("SentLast24Hours") or q.get("Max24HourSend", 0) > 200:
                    line.append("SES sent24h %s max %s" % (q.get("SentLast24Hours"), q.get("Max24HourSend")))
            except Exception:  # noqa: BLE001
                pass
            if line:
                r.log("%s: %s" % (reg, " | ".join(line)))

        # ---------------- E. cost
        r.section("E. Cost Explorer")
        try:
            ce = boto3.client("ce", region_name="us-east-1", config=cfg)
            start = (NOW - timedelta(days=14)).strftime("%Y-%m-%d")
            end = (NOW + timedelta(days=1)).strftime("%Y-%m-%d")
            for dim in ("SERVICE", "REGION"):
                res = ce.get_cost_and_usage(TimePeriod={"Start": start, "End": end}, Granularity="DAILY",
                                            Metrics=["UnblendedCost"], GroupBy=[{"Type": "DIMENSION", "Key": dim}])
                for day in res["ResultsByTime"]:
                    g = sorted(((x["Keys"][0], round(float(x["Metrics"]["UnblendedCost"]["Amount"]), 2))
                                for x in day["Groups"]), key=lambda x: -x[1])
                    tot = round(sum(v for _, v in g), 2)
                    r.log("%s %s total $%.2f top %s" % (dim, day["TimePeriod"]["Start"], tot,
                                                        [x for x in g if x[1] >= 0.05][:8]))
            mtd = ce.get_cost_and_usage(TimePeriod={"Start": "2026-12-01", "End": end}, Granularity="MONTHLY",
                                        Metrics=["UnblendedCost"])
            r.log("month to date $%.2f" % float(mtd["ResultsByTime"][0]["Total"]["UnblendedCost"]["Amount"]))
        except Exception as e:  # noqa: BLE001
            r.warn("cost read failed %s: %s" % (type(e).__name__, str(e)[:200]))

        # ---------------- F. health + guardduty
        r.section("F. AWS Health and GuardDuty")
        try:
            h = boto3.client("health", region_name="us-east-1", config=cfg)
            evs = h.describe_events(filter={"eventStatusCodes": ["open", "upcoming"],
                                            "startTimes": [{"from": NOW - timedelta(days=30)}]})["events"]
            for ev in evs:
                r.log("health %s %s %s %s" % (ev["eventTypeCode"], ev.get("service"), ev.get("region"),
                                              ts(ev.get("startTime"))))
                if ev.get("service") == "RISK" or "RISK" in ev["eventTypeCode"]:
                    det = h.describe_event_details(eventArns=[ev["arn"]])["successfulSet"]
                    for dd in det:
                        txt = (dd.get("eventDescription") or {}).get("latestDescription", "")
                        r.log("   detail: %s" % txt[:1500].replace("\n", " "))
                        r.log("   metadata: %s" % json.dumps(dd.get("eventMetadata"))[:500])
                    try:
                        ents = h.describe_affected_entities(filter={"eventArns": [ev["arn"]]})["entities"]
                        r.log("   affected %s" % [(x.get("entityValue"), x.get("statusCode")) for x in ents][:20])
                    except Exception:  # noqa: BLE001
                        pass
        except Exception as e:  # noqa: BLE001
            r.warn("health read failed %s: %s" % (type(e).__name__, str(e)[:200]))
        for reg in ("us-east-1",):
            try:
                gd = boto3.client("guardduty", region_name=reg, config=cfg)
                dets = gd.list_detectors()["DetectorIds"]
                r.log("guardduty %s detectors %s" % (reg, dets))
                for did in dets:
                    ids = gd.list_findings(DetectorId=did, FindingCriteria={"Criterion": {
                        "updatedAt": {"Gte": int((NOW - timedelta(days=14)).timestamp() * 1000)}}})["FindingIds"]
                    if ids:
                        for f in gd.get_findings(DetectorId=did, FindingIds=ids[:30])["Findings"]:
                            r.log("   finding %s sev %s %s" % (f["Type"], f["Severity"], f["UpdatedAt"]))
            except Exception as e:  # noqa: BLE001
                r.warn("guardduty read failed %s" % type(e).__name__)
        if bad:
            r.fail("%d reads failed" % bad)
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
