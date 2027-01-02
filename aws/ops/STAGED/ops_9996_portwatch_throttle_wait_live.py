"""ops 9996 - portwatch: the IMF map service's shared per-minute quota answered code 429 on Dec 21-23 and the
store stopped at once. Main now waits a throttle out the way port cargo's reviewed store does (retained, never
calculated on, asked again after Retry-After, at most 4 times, within budget). This op deploys it, runs it live,
reads port cargo's last runs, and probes (read only) whether the IMF's cached download files answer.
No keys or query strings are printed."""
from pathlib import Path
import base64
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
FN = "justhodl-portwatch"
BUCKET = "justhodl-dashboard-live"
BASE = "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/"
LAYERS = ("Daily_Ports_Data", "Daily_Chokepoints_Data", "PortWatch_ports_database")


def settle(lam, fn):
    c = {}
    for _ in range(60):
        time.sleep(5)
        c = lam.get_function_configuration(FunctionName=fn)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
            return c
    return c


def get(url, timeout=40, limit=4096):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read(limit)
            return r.status, r.headers.get("Content-Type"), r.headers.get("Content-Length"), raw
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("Content-Type"), None, e.read(limit)
    except Exception as e:
        return None, type(e).__name__, None, b""


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=700, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    with report("ops_9996_portwatch_throttle_wait_live") as r:
        r.heading("ops 9996 - portwatch waits out the IMF quota throttle, one live run")
        src = (ROOT / "aws" / "lambdas" / FN / "source" / "portwatch_store.py").read_text()
        if "def throttle_wait" not in src:
            r.fail("main does not carry the throttle wait")
            sys.exit(1)
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        for _ in range(10):
            try:
                lam.update_function_code(FunctionName=FN, ZipFile=z)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(15)
        c = settle(lam, FN)
        if c.get("LastUpdateStatus") != "Successful":
            r.fail("update did not settle: %s" % c.get("LastUpdateStatus"))
            sys.exit(1)
        r.ok("code in place (%d bytes), modified %s" % (len(z), c.get("LastModified")))
        r.section("Live run")
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, Payload=b"{}", LogType="Tail")
        body = json.loads(out["Payload"].read() or b"{}")
        tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
        r.kv(seconds=round(time.time() - t0), function_error=out.get("FunctionError"), status=body.get("statusCode") if isinstance(body, dict) else None,
             body=str(body.get("body") if isinstance(body, dict) else body)[:400])
        for line in tail.splitlines():
            if "[portwatch]" in line or "failed" in line or "REPORT" in line or "Task timed out" in line:
                r.log(line.strip()[:260])
        h = s3.head_object(Bucket=BUCKET, Key="data/portwatch.json")
        live = json.loads(s3.get_object(Bucket=BUCKET, Key="data/portwatch.json")["Body"].read())
        r.kv(written=h["LastModified"].isoformat(), generated_at=live.get("generated_at"), ok=live.get("ok"),
             chokepoints=len(live.get("chokepoints") or []), worst=json.dumps(live.get("worst"), default=str)[:200])
        published = str(live.get("generated_at", ""))[:10] >= time.strftime("%Y-%m-%d", time.gmtime())
        r.section("Port cargo, last runs")
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-port-cargo", startTime=int((time.time() - 4 * 86400) * 1000),
                                        filterPattern='?"[port-cargo]" ?"failed" ?"REPORT" ?"Task timed out" ?"Error"', limit=300).get("events", [])
            for e in ev[-30:]:
                r.log(time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"].strip()[:220])
            for key in ("data/port-cargo.json",):
                try:
                    hh = s3.head_object(Bucket=BUCKET, Key=key)
                    r.kv(key=key, written=hh["LastModified"].isoformat(), bytes=hh["ContentLength"])
                except Exception as e:
                    r.warn("%s: %s" % (key, type(e).__name__))
            pc = lam.get_function_configuration(FunctionName="justhodl-port-cargo")
            r.kv(port_cargo_modified=pc.get("LastModified"), port_cargo_timeout=pc.get("Timeout"))
        except Exception as e:
            r.warn("port cargo read failed: %s" % type(e).__name__)
        r.section("IMF cached download files (read only)")
        for layer in LAYERS:
            code, ctype, clen, raw = get(BASE + layer + "/FeatureServer?f=json", limit=200000)
            item = None
            try:
                meta = json.loads(raw)
                item = meta.get("serviceItemId")
                r.kv(layer=layer, service_status=code, item=item, max_records=meta.get("maxRecordCount"),
                     extract=meta.get("supportsExtract") or (meta.get("capabilities") or "")[:80])
            except Exception:
                r.kv(layer=layer, service_status=code, note="no json")
            if not item:
                continue
            for name, url in (("hub_csv", "https://hub.arcgis.com/api/download/v1/items/%s/csv?redirect=false&layers=0" % item),
                              ("imf_hub_csv", "https://portwatch.imf.org/api/download/v1/items/%s/csv?redirect=false&layers=0" % item),
                              ("item_info", "https://www.arcgis.com/sharing/rest/content/items/%s?f=json" % item)):
                code, ctype, clen, raw = get(url, limit=3000)
                text = raw.decode("utf-8", "replace")
                info = ""
                try:
                    j = json.loads(raw)
                    info = json.dumps({k: j.get(k) for k in ("status", "resultUrl", "type", "modified", "size", "access", "title") if k in j}, default=str)[:300]
                except Exception:
                    info = text[:160]
                r.kv(layer=layer, probe=name, status=code, content_type=ctype, length=clen, info=info.split("?")[0] if "resultUrl" in info else info)
        if published:
            r.ok("portwatch published live")
        else:
            r.warn("portwatch did not publish; cause is in the lines above")


if __name__ == "__main__":
    main()
