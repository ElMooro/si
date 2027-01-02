"""ops 16016 - the sign-in lock rehearsed on the second address and for the phone app. GET only, findings sealed, the door
stays off."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import importlib.util
import re
import sys
import traceback
import urllib.error
import urllib.request

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
spec = importlib.util.spec_from_file_location("ops_16004", HERE / "ops_16004_sign_in_lock_every_page.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
SITE, TWO = "https://justhodl.ai", "https://00s.co"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
BUCKET = "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com"


def ask(url, headers=None):
    class Stay(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a):
            return None
    q = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 JustHodl-ops", **(headers or {})})
    for _ in range(2):
        try:
            with urllib.request.build_opener(Stay).open(q, timeout=45) as f:
                return f.status, len(f.read())
        except urllib.error.HTTPError as e:
            return e.code, len(e.read())
        except Exception as e:  # noqa: BLE001
            last = type(e).__name__
    return last, 0


def work(door, jh):
    say, bad = m.say, 0
    lock = {"X-JH-Rehearse": jh.value("pass")}
    phone = {**lock, "X-JH-App": door.APP, "Cookie": door.NAME + "=" + door.cookie_value()}
    docs = set()
    for f in (ROOT / "mobile/ui/src").rglob("*.js*"):
        docs |= set(re.findall(r"data/[A-Za-z0-9_./-]+\.json", f.read_text()))
    docs = sorted(docs)
    pages = ["", "index.html", "chart.html", "ai.html", "auctions.html", "repo.html", "sharadar.html", "app-return.html", "address-return.html"]
    quotes = ["yf-ohlc?symbol=SPY&range=3mo&nowarehouse=1", "ohlc?ticker=AAPL", "series?id=DGS10"]
    todo = [("stranger at the second address", TWO + "/" + p, lock, "shut") for p in pages[:7] + docs[:15]]
    todo += [("stranger at the second address", TWO + p, lock, "see") for p in ("/robots.txt", "/_two/shim.js", "/_door/", "/_two/a/ai/status")]
    todo += [("app key and cookie at the second address", TWO + "/chart.html", phone, "see")]
    todo += [("phone, site", SITE + "/" + p, phone, "open") for p in pages[:7] + docs]
    todo += [("phone, stored files", SITE + "/_door/b/" + p, phone, "open") for p in docs + ["data/desktop/phone/latest.json"]]
    todo += [("phone, quotes", SITE + "/_door/p/" + p, phone, "open") for p in quotes]
    todo += [("plain browser, needed by the phone", u, lock, "need") for u in (SITE + "/app-return.html", SITE + "/address-return.html", SITE + "/data/desktop/phone/JustHodl.apk", PROXY + "/data/desktop/phone/JustHodl.apk", BUCKET + "/data/desktop/phone/latest.json")]
    todo += [("phone before its sign-in, needed by the phone", u, {**lock, "X-JH-App": door.APP}, "need") for u in (SITE + "/_door/status", SITE + "/app-return.html", SITE + "/" + (docs or ["data/moves.json"])[0])]
    with ThreadPoolExecutor(6) as pool:
        got = list(pool.map(lambda t: ask(t[1], t[2]), todo))
        plain = list(pool.map(lambda t: ask(t[1]) if t[3] == "open" and "/_door/" not in t[1] else None, todo))
    count = {}
    for (who, url, _, want), (status, size), now in zip(todo, got, plain):
        ok = {"shut": not (status == 200 and size), "open": status == 200 and size > 0, "see": True, "need": status == 200 and size > 0}[want]
        if want == "open" and not ok and now and now[0] == status:
            ok = True                                   # the same as without the lock: not the lock's doing
        c = count.setdefault((who, want), [0, 0])
        c[0] += ok
        c[1] += 1
        if want in ("see", "need") or not ok:
            say(who, "|", want, "|", url, "|", status, size, "| without the lock", now)
        bad += (not ok) and want != "see"
    for k, v in count.items():
        say(k, v[0], "of", v[1])
    return bad


def main():
    import sealed_report
    import door_browser as door
    door.mask()
    with m.report("ops_16016_sign_in_lock_phone_and_second_address") as rep:
        rep.heading("16016 - the second address and the phone app, with the lock rehearsed")
        try:
            work(door, door.jh_pass)
            fault = False
        except Exception:  # noqa: BLE001
            fault = True
            m.say("stopped", traceback.format_exc()[-1500:])
        rep.lines.append("```\n" + sealed_report.seal("\n".join(m.out)) + "```\n")
        rep.log("rehearsed, findings sealed, the door is still off")
    sys.exit(1 if fault else 0)


if __name__ == "__main__":
    main()
