"""justhodl-community: the chart feed of the JustHodl phone app (shared charts, views, surveys, thumbs up, chat).

One address, one question at a time: POST {"op": ...} with the session the app got from op "hello". The app never reaches the
table itself. Pictures of prices licensed to the owner stay with their author (cf_rights). The room for tests is apart.
Secret and owner addresses: SSM /justhodl/community/config {"secret", "owners"}; nothing of it is in the code or the log."""
import base64
import gzip
import json
import os
import time
import urllib.error
import urllib.request

import boto3

import cf_cal
import cf_open
from cf_core import Floor, No
from cf_store import Dynamo
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

VERSION = "1.1.0"
SUPA = "https://bdmjenqcyvzouusfcgow.supabase.co/auth/v1/user"
SUPA_KEY = "sb_publishable_W6V6OaQ9aXvpVVV9k4Lrpg_pCPuBLvB"          # public by design: it stands in the site's auth-config.js
_keep = {}


def kept(name, secs, f):
    hit = _keep.get(name)
    if not hit or time.time() - hit[0] > secs:
        _keep[name] = hit = (time.time(), f())
    return hit[1]


def config():
    return kept("config", 3600, lambda: json.loads(boto3.client("ssm").get_parameter(Name=os.environ.get("CONFIG", "/justhodl/community/config"), WithDecryption=True)["Parameter"]["Value"]))


def fred():
    def get():
        try:
            return json.loads(boto3.client("s3").get_object(Bucket=os.environ.get("S3_BUCKET", "justhodl-dashboard-live"), Key="data/x-post/fred-rights.json")["Body"].read())
        except Exception as e:                                       # not readable: no FRED picture is shown to others
            print("fred rights not read:", type(e).__name__)
            return None
    return kept("fred", 6 * 3600, get)


def calendar(now):
    """One question to the provider serves every look of the next minute and a half."""
    key = kept("fmp", 3600, lambda: boto3.client("ssm").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"].strip())
    return kept("calendar", cf_cal.FRESH, lambda: cf_cal.fetch(key, now))


def past():
    return kept("past", 3 * 3600, lambda: json.loads(gzip.decompress(boto3.client("s3").get_object(Bucket=os.environ.get("S3_BUCKET", "justhodl-dashboard-live"), Key="release-history/us.json.gz")["Body"].read())))


def verify(token):
    """The person behind a sign-in, asked at the sign-in service itself."""
    if not (40 < len(token) < 6000 and token.count(".") == 2):
        return None
    try:
        r = urllib.request.urlopen(urllib.request.Request(SUPA, headers={"apikey": SUPA_KEY, "Authorization": "Bearer " + token}), timeout=8)
        u = json.loads(r.read(200000))
    except urllib.error.HTTPError as e:
        if e.code in (401, 403):
            return None
        raise No(503, "signin", "The sign-in service did not answer. Try again in a moment.") from e
    except (OSError, ValueError) as e:
        raise No(503, "signin", "The sign-in service did not answer. Try again in a moment.") from e
    m = u.get("user_metadata") or {}
    name = str(m.get("full_name") or m.get("name") or "").strip().split(" ")[0]
    return {"id": u.get("id"), "email": u.get("email"), "confirmed": bool(u.get("email_confirmed_at") or u.get("confirmed_at")), "name": "" if "@" in name else name}


def quick(token):
    """Nobody's phone asks this often: a runaway one is told to wait without a look at the table."""
    slot, seen = int(time.time() // 60), _keep.setdefault("quick", {})
    if seen.get("slot") != slot:
        seen.clear()
        seen["slot"] = slot
    seen[token] = seen.get(token, 0) + 1
    if seen[token] > 150:
        raise No(429, "pace", "That was a lot at once. Try again in a minute.")


def answer(status, body):
    return {"statusCode": status, "headers": {"Content-Type": "application/json", "Cache-Control": "no-store"}, "body": json.dumps(body, ensure_ascii=False)}


def table():
    return kept("db", 10 ** 9, lambda: Dynamo(os.environ.get("TABLE", "justhodl-community")))


def lambda_handler(event, context):
    if event.get("job") == "charts" and "requestContext" not in event:                  # its own schedule, once a day
        r = cf_open.refresh(table())
        print(json.dumps(r))
        return r
    http = ((event.get("requestContext") or {}).get("http") or {})
    if http.get("method") != "POST":
        return answer(405, {"error": "post", "say": "Open this in the JustHodl app."})
    op = "?"
    try:
        raw = event.get("body") or ""
        raw = base64.b64decode(raw) if event.get("isBase64Encoded") else raw
        body = json.loads(raw)
        if not isinstance(body, dict):
            raise ValueError
        op = str(body.get("op"))[:12]
        c = config()
        auth = (event.get("headers") or {}).get("authorization") or ""
        quick(auth or str((http.get("sourceIp") or "")))
        return answer(200, Floor(table(), c["secret"], c.get("owners") or [], verify, fred, calendar=calendar, past=past).handle(body, auth[7:] if auth.startswith("Bearer ") else ""))
    except No as e:
        return answer(e.status, {"error": e.error, "say": e.say})
    except ValueError:
        return answer(400, {"error": "body", "say": "That did not arrive whole. Try again."})
    except Exception as e:
        print(json.dumps({"op": op, "failed": type(e).__name__, "what": str(e)[:300]}))
        return answer(500, {"error": "failed", "say": "The feed had a problem. Try again in a moment."})
