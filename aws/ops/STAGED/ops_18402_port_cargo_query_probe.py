"""ops 18402 (read only) - port cargo: since Dec 24 the IMF's Daily_Ports_Data answers code 400 "Invalid query
parameters" to one of port cargo's questions. This op asks the same questions in the same order (schema, newest row,
count, ids, one chunk by GET and by POST) plus two other spellings of the date window, and prints which one fails and
the layer's date field. About 12 requests. Nothing is written."""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
BASE = "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/"
DAILY = BASE + "Daily_Ports_Data/FeatureServer/0"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research)"}


def ask(url, params, post=False):
    enc = urllib.parse.urlencode({**params, "f": "pjson"})
    req = urllib.request.Request(url, data=enc.encode(), headers={**UA, "Content-Type": "application/x-www-form-urlencoded"}) if post \
        else urllib.request.Request(url + "?" + enc, headers=UA)
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read().decode()), len(enc)


def main():
    from ops_report import report
    with report("ops_18402_port_cargo_query_probe") as r:
        r.heading("ops 18402 - which IMF question port cargo is refused")
        meta, _ = ask(DAILY, {})
        fields = {f["name"]: f.get("type") for f in meta.get("fields") or []}
        r.kv(layer_name=meta.get("name"), last_edit=(meta.get("editingInfo") or {}).get("lastEditDate"), n_fields=len(fields),
             date_type=fields.get("date"), id_field=meta.get("objectIdField"), max_records=meta.get("maxRecordCount"),
             std_sql=(meta.get("advancedQueryCapabilities") or {}).get("supportsSqlExpression"))
        r.log("fields: " + json.dumps(fields)[:900])
        latest, _ = ask(DAILY + "/query", {"where": "1=1", "outFields": "*", "orderByFields": "date DESC", "resultRecordCount": 1, "returnGeometry": "false"})
        if latest.get("error"):
            r.fail("newest row refused: %s" % json.dumps(latest["error"])[:300])
            return
        attrs = ((latest.get("features") or [{}])[0].get("attributes") or {})
        raw = attrs.get("date")
        r.kv(newest_date_raw=raw, newest_row_keys=",".join(sorted(attrs))[:300])
        if isinstance(raw, (int, float)):
            anchor = datetime.fromtimestamp(raw / 1000, timezone.utc).date()
        else:
            anchor = date.fromisoformat(str(raw)[:10])
        start = anchor - timedelta(days=41)
        wheres = {
            "port_cargo_timestamp": "date >= timestamp '%s' AND date <= timestamp '%s'" % (start, anchor),
            "date_literal": "date >= DATE '%s' AND date <= DATE '%s'" % (start, anchor),
            "timestamp_with_time": "date >= timestamp '%s 00:00:00' AND date <= timestamp '%s 23:59:59'" % (start, anchor),
        }
        ids_for = None
        for name, where in wheres.items():
            j, _ = ask(DAILY + "/query", {"where": where, "returnCountOnly": "true"})
            r.kv(where_kind=name, count=j.get("count"), error=json.dumps(j.get("error"))[:200] if j.get("error") else None)
            if name == "port_cargo_timestamp" and not j.get("error"):
                ids_for = where
            time.sleep(1)
        if ids_for:
            j, _ = ask(DAILY + "/query", {"where": ids_for, "returnIdsOnly": "true"})
            ids = j.get("objectIds") or []
            r.kv(step="ids", n=len(ids), id_field=j.get("objectIdFieldName"), error=json.dumps(j.get("error"))[:200] if j.get("error") else None)
            chunk = sorted(ids)[:1000]
            for post in (False, True):
                if not chunk:
                    break
                try:
                    j, n = ask(DAILY + "/query", {"where": ids_for, "objectIds": ",".join(map(str, chunk)), "outFields": "*", "returnGeometry": "false"}, post=post)
                    r.kv(step="chunk_" + ("post" if post else "get"), sent_chars=n, rows=len(j.get("features") or []),
                         error=json.dumps(j.get("error"))[:200] if j.get("error") else None)
                except Exception as e:
                    r.kv(step="chunk_" + ("post" if post else "get"), error=type(e).__name__ + " " + str(e)[:150])
                time.sleep(1)


if __name__ == "__main__":
    main()
