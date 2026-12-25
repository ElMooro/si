#!/usr/bin/env python3
"""ops 17905 - does a signed-in phone get the app's update? Reads latest.json and the screens through the site's own door exactly
as the released app does (Reads.java: X-JH-App + the owner's cookie), with the lock as it stands now. Read only."""
from pathlib import Path
import gzip
import hashlib
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "ops" / "checks")]


def main():
    import door_browser as d
    from ops_report import report
    import jh_pass
    d.mask()
    with report("ops_17905_phone_update_through_door") as r:
        jar = d.cookie_value(900)
        class Stay(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *a):
                return None
        o = urllib.request.build_opener(Stay)
        plain = jh_pass.plain_open

        def get(url, tag=None, who=True):
            h = {"User-Agent": "JustHodl/2.0.15 (Android)", "Accept-Encoding": "gzip"}
            if who:
                h.update({"X-JH-App": d.APP, "Cookie": d.NAME + "=" + jar})
            if tag:
                h["If-None-Match"] = tag
            t = time.time()
            try:
                a = plain(o, urllib.request.Request(url, headers=h), None, 40)
            except urllib.error.HTTPError as e:
                a = e
            b = a.read()
            if a.headers.get("Content-Encoding") == "gzip":
                b = gzip.decompress(b)
            return a.status, b, dict((k.lower(), v) for k, v in a.headers.items()), round(time.time() - t, 2)

        S, B = "https://justhodl.ai/_door/b/", "https://justhodl-dashboard-live.s3.amazonaws.com/"
        k = "data/desktop/phone/latest.json"
        for name, base, who in (("signed in", S, True), ("signed out", B, False)):
            st, b, h, s = get(base + k, None, who)
            say = {x: h.get(x) for x in ("etag", "cache-control", "cf-cache-status", "age", "content-type", "content-encoding")}
            (r.ok if st == 200 else r.fail)(f"{name}: latest.json {st}, {len(b)} bytes, {s} s, {say}")
            if st != 200:
                print(b[:200])
                continue
            n = json.loads(b)
            r.log(f"  screens {n['ui']['version']}, at {n.get('at')}")
            st2, _, h2, _ = get(base + k, h.get("etag"), who)
            r.log(f"  asked again with its tag: {st2}")
            st, b, h, s = get(base + n["ui"]["url"], None, who)
            (r.ok if st == 200 and len(b) > 5e5 else r.fail)(f"{name}: {n['ui']['url']} {st}, {len(b)} bytes, {s} s, sha {hashlib.sha256(b).hexdigest()[:12]}, {h.get('cf-cache-status')}")


if __name__ == "__main__":
    main()
