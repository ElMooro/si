"""ops 7971 - read-only probe of the justhodl-port-cargo failure of Dec 14 (CaptureError: Whole provider acquisition
failed). Reads the full logs of the last runs, the private attempt manifests the engine retained on Dec 14 (which
request failed and what the provider answered), the five S3 inputs it reads, and probes the PortWatch ArcGIS layers
directly from the runner with the engine's own requests."""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-port-cargo"
PRIVATE = "audit-private/20260909-originals/port-cargo-research/"
BASE = "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services"
UA = {"User-Agent": "JustHodl/1.0 (ops@justhodl.ai)"}


def fetch(url, params):
    enc = urllib.parse.urlencode(params)
    req = urllib.request.Request(url + "?" + enc, headers=UA)
    t = time.time()
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
            return resp.getcode(), dict(resp.headers), raw, round(time.time() - t, 2)
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers or {}), e.read()[:2000], round(time.time() - t, 2)
    except Exception as e:  # noqa: BLE001
        return None, {}, ("%s: %s" % (type(e).__name__, e)).encode(), round(time.time() - t, 2)


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report("ops_7971_port_cargo_failure_probe") as r:
        r.heading("ops 7971 - port-cargo failure probe")
        r.section("log streams (last 5)")
        grp = "/aws/lambda/" + FN
        try:
            st = logs.describe_log_streams(logGroupName=grp, orderBy="LastEventTime", descending=True, limit=5).get("logStreams", [])
            for stream in st[:4]:
                ev = logs.get_log_events(logGroupName=grp, logStreamName=stream["logStreamName"], limit=80, startFromHead=True).get("events", [])
                r.log("stream %s" % stream["logStreamName"])
                for e in ev:
                    r.log("  " + time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:400].strip())
        except Exception as exc:  # noqa: BLE001
            r.warn("logs: %s" % str(exc)[:200])

        r.section("S3 inputs")
        for k in ("data/port-cargo.json", "data/warm/portwatch/layer-choice.json", "data/portwatch.json",
                  "data/impact/exposure-graph.json", "data/impact/betas.json"):
            try:
                h = s3.head_object(Bucket=B, Key=k)
                r.log("%s %s bytes=%s etag=%s" % (k, h["LastModified"].isoformat(), h["ContentLength"], h["ETag"]))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s: %s" % (k, str(exc)[:160]))
        try:
            r.log("layer-choice: " + s3.get_object(Bucket=B, Key="data/warm/portwatch/layer-choice.json")["Body"].read()[:400].decode())
        except Exception as exc:  # noqa: BLE001
            r.warn("layer-choice read: %s" % exc)

        r.section("private attempt manifests since Dec 14 00:00 UTC")
        since = datetime(2026, 12, 14, tzinfo=timezone.utc)
        objs = []
        pag = s3.get_paginator("list_objects_v2")
        n_all = 0
        for page in pag.paginate(Bucket=B, Prefix=PRIVATE):
            for o in page.get("Contents", []):
                n_all += 1
                if o["LastModified"] >= since:
                    objs.append(o)
        r.log("private objects total=%d since Dec14=%d" % (n_all, len(objs)))
        objs.sort(key=lambda o: o["LastModified"])
        shown = 0
        for o in objs:
            if o["Size"] > 4000:
                r.log("big %s %s size=%d" % (o["LastModified"].isoformat(), o["Key"][-20:], o["Size"]))
                continue
            raw = s3.get_object(Bucket=B, Key=o["Key"])["Body"].read()
            try:
                j = json.loads(raw)
            except Exception:  # noqa: BLE001
                r.log("raw %s %s: %s" % (o["LastModified"].isoformat(), o["Key"][-12:], raw[:300]))
                continue
            if isinstance(j, dict) and "request" in j:
                shown += 1
                req = j["request"]
                r.log("ATTEMPT %s status=%s http=%s err=%s url=%s body=%s headers=%s" % (
                    j.get("acquired_at"), j.get("status"), j.get("http_status"), j.get("error_type"),
                    req.get("url", "")[:260], (req.get("body_utf8") or "")[:120], json.dumps(j.get("headers"))[:300]))
                orig = j.get("original")
                if orig and (j.get("http_status") != 200 or orig.get("bytes", 0) < 3000):
                    body = s3.get_object(Bucket=B, Key=orig["key"])["Body"].read()
                    r.log("   body(%d): %s" % (len(body), body[:600].decode("utf-8", "replace")))
            else:
                r.log("json %s %s keys=%s" % (o["LastModified"].isoformat(), o["Key"][-12:], list(j)[:8] if isinstance(j, dict) else type(j).__name__))
        r.log("attempts shown=%d" % shown)

        r.section("direct probes of PortWatch layers")
        for name, url, params in [
            ("services directory", BASE, {"f": "pjson"}),
            ("daily meta", BASE + "/Daily_Ports_Data/FeatureServer/0", {"f": "pjson"}),
            ("catalog meta", BASE + "/PortWatch_ports_database/FeatureServer/0", {"f": "pjson"}),
            ("daily probe 1 row", BASE + "/Daily_Ports_Data/FeatureServer/0/query", {"where": "1=1", "outFields": "*", "resultRecordCount": 1, "f": "pjson"}),
            ("daily latest", BASE + "/Daily_Ports_Data/FeatureServer/0/query", {"where": "1=1", "outFields": "*", "orderByFields": "date DESC", "resultRecordCount": 1, "returnGeometry": "false", "f": "pjson"}),
        ]:
            code, hdrs, raw, dt = fetch(url, params)
            r.log("%s -> http=%s %.2fs bytes=%d ctype=%s" % (name, code, dt, len(raw), hdrs.get("Content-Type")))
            txt = raw.decode("utf-8", "replace")
            if name == "services directory":
                try:
                    svcs = [s.get("name") for s in json.loads(txt).get("services", [])]
                    r.log("   port-ish services: %s" % [s for s in svcs if "ort" in (s or "")])
                except Exception:  # noqa: BLE001
                    r.log("   " + txt[:500])
            elif name.endswith("meta"):
                try:
                    j = json.loads(txt)
                    if j.get("error"):
                        r.warn("   error: %s" % json.dumps(j["error"])[:400])
                    else:
                        r.log("   name=%s oid=%s maxRec=%s editDate=%s fields=%s" % (
                            j.get("name"), j.get("objectIdField"), j.get("maxRecordCount"),
                            (j.get("editingInfo") or {}).get("lastEditDate"),
                            [(f.get("name"), f.get("type")) for f in j.get("fields", [])][:40]))
                except Exception:  # noqa: BLE001
                    r.log("   " + txt[:600])
            else:
                r.log("   " + txt[:700])
        r.ok("done %s" % now.isoformat())


if __name__ == "__main__":
    main()
