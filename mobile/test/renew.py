#!/usr/bin/env python3
"""The app keeps itself current without being closed: version 500 is open, 501 is published, and what happens is watched.
The same screens as released, only their number and the key they trust are the test's own (JH_NODE serves them on :8867)."""
import base64
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT, W = Path(__file__).resolve().parents[1], Path("/tmp/renew")
BASE, bad = "http://127.0.0.1:8867/", []
shutil.rmtree(W, ignore_errors=True)
W.mkdir()
run = lambda *a, **k: subprocess.run(a, check=True, capture_output=True, **k).stdout
own = __import__("re").search(r"KEY = '([^']+)'", (ROOT / "ui/src/lib/bundle.js").read_text()).group(1)
run("openssl", "genrsa", "-out", str(W / "k.pem"), "2048")
key = base64.b64encode(run("openssl", "rsa", "-in", str(W / "k.pem"), "-pubout", "-outform", "DER")).decode()


def build(v, spoil=None):
    run("node", "scripts/build.mjs", cwd=ROOT, env={**os.environ, "JH_UI_VERSION": str(v)})
    to = W / f"{v}{spoil or ''}"
    shutil.copytree(ROOT / "dist", to)
    for f in ("app.js", "boot.js"):
        t = (to / f).read_text()
        assert own in t, f
        (to / f).write_text("throw new Error('broken on purpose')" if spoil and f == "app.js" else t.replace(own, key))
    raw = json.dumps({f.name: base64.b64encode(f.read_bytes()).decode() for f in to.iterdir()}).encode()
    (W / "b").write_bytes(raw)
    run("openssl", "dgst", "-sha256", "-sign", str(W / "k.pem"), "-out", str(W / "s"), str(W / "b"))
    return {"v": v, "raw": raw, "sig": base64.b64encode((W / "s").read_bytes()).decode()}


old, new, broken = build(500), build(501), build(502, "x")
run("node", "scripts/build.mjs", cwd=ROOT)
srv = subprocess.Popen(["node", "scripts/dev.mjs"], cwd=ROOT, env={**os.environ, "PORT": "8867", "JH_DIST": str(W / "500")})
out = {"now": old, "sig": None}


def check(ok, w):
    print(("ok   " if ok else "FAIL ") + w, flush=True)
    if not ok:
        bad.append(w)


def answer(r):
    n = out["now"]
    if r.request.url.split("?")[0].endswith("latest.json"):
        return r.fulfill(json={"version": "2.0.15", "code": 1015, "ui": {"version": n["v"], "needs": 1, "url": f"data/desktop/phone/ui-{n['v']}.json", "sig": out["sig"] or n["sig"]}})
    return r.fulfill(body=n["raw"], content_type="application/json")


# Pauses are the page's own (wait_for_timeout): the answers above are given only while Playwright is being asked something.
def phone(b):
    c = b.new_context(viewport={"width": 412, "height": 892}, is_mobile=True, has_touch=True, locale="en-US", timezone_id="America/Chicago")
    c.route("**/data/desktop/phone/*", answer)
    c.add_init_script("""window.__hid=false;Object.defineProperty(document,'hidden',{get:()=>window.__hid});
      if(!localStorage.getItem('jh:me')){localStorage.setItem('jh:me',JSON.stringify({email:'test@example.com',role:'owner'}))}""")
    p = c.new_page()
    p.set_default_timeout(15000)
    p.goto(BASE)
    up(p)
    p.wait_for_timeout(1000)
    return p


version = lambda p: p.evaluate("()=>window.__jhup?window.__jhup():0")


def up(p):
    for _ in range(100):
        if version(p):
            return
        p.wait_for_timeout(100)


def away(p, back=True):
    p.evaluate("()=>{window.__hid=true;document.dispatchEvent(new Event('visibilitychange'))}")
    if back:
        p.wait_for_timeout(300)
        p.evaluate("()=>{window.__hid=false;document.dispatchEvent(new Event('visibilitychange'))}")


def comes(p, v, s=15):
    t = time.time()
    while time.time() - t < s:
        try:
            if version(p) == v:
                return True
        except Exception:
            pass                                                              # it is turning over right now
        p.wait_for_timeout(300)
    return False


tab = lambda p: p.locator("nav.bar .on").inner_text().strip()
press = lambda p, n: p.locator("nav.bar button", has_text=n).tap()
try:
    for _ in range(40):
        time.sleep(0.25)
        try:
            __import__("urllib.request").request.urlopen(BASE).read()
            break
        except OSError:
            pass
    with sync_playwright() as pw:
        b = pw.chromium.launch()
        p = phone(b)
        check(version(p) == 500, "version 500 is open")
        press(p, "Chart")
        p.wait_for_timeout(8000)                                                        # its first look finds nothing newer
        out["now"] = new
        p.evaluate("()=>{const d=Date.now;Date.now=()=>d()+70000}")          # a minute later
        away(p)
        check(comes(p, 501), "back at the front, it brings version 501 and starts it by itself")
        p.wait_for_timeout(1500)
        check(tab(p) == "Chart", "on the same screen as before: " + tab(p))
        check("Updated by itself" in p.locator(".toast").inner_text(), "and says so once")
        check(p.evaluate("()=>getComputedStyle(document.body).fontFamily").lower().startswith(("'geist", '"geist', "geist")) and p.evaluate("()=>[...document.fonts].some(f=>f.status==='loaded')"), "with its own letters")
        p.reload()
        up(p)
        check(version(p) == 501, "the next start opens version 501 at once")
        p.close()

        # something half made is never thrown away
        out["now"] = old
        p = phone(b)
        p.wait_for_timeout(8000)
        out["now"] = new
        press(p, "Chart")
        p.wait_for_timeout(4000)
        p.locator("button.sy").first.tap()
        p.locator(".sheet .find input").first.fill("half a word")
        p.evaluate("()=>{const d=Date.now;Date.now=()=>d()+70000}")
        away(p)
        p.wait_for_timeout(7000)
        says = p.locator(".sheet .find input").first.input_value() if p.locator(".sheet .find input").count() else "(nothing open)"
        check(version(p) == 500 and says == "half a word", f"with something half typed it waits (version {version(p)}, {says})")
        p.locator(".sheet .find input").first.fill("")
        p.evaluate("()=>window.__jhsay('back')")
        p.wait_for_timeout(500)
        away(p)
        check(comes(p, 501), "and turns over the next time he comes back")
        p.close()

        # a signature that does not fit
        out.update(now=old)
        p = phone(b)
        p.wait_for_timeout(4000)
        out.update(now=new, sig=base64.b64encode(os.urandom(256)).decode())
        p.evaluate("()=>{const d=Date.now;Date.now=()=>d()+70000}")
        away(p)
        p.wait_for_timeout(6000)
        check(version(p) == 500, "screens without our signature are refused")
        out["sig"] = None
        p.close()

        # signed, but they do not come up
        out["now"] = old
        p = phone(b)
        p.wait_for_timeout(4000)
        out["now"] = broken
        p.evaluate("()=>{const d=Date.now;Date.now=()=>d()+70000}")
        away(p)
        p.wait_for_timeout(16000)
        check(comes(p, 500, 6), "screens that do not come up are left, and the ones before are back")
        p.wait_for_timeout(7000)
        check(version(p) == 500, "and are not tried again and again")
        press(p, "More")
        p.get_by_label("Account and settings").tap()
        p.wait_for_timeout(600)
        line = p.locator("button.row", has_text="Version").inner_text()
        check("Version 500" in line and "last looked" in line, "the line in the account: " + " / ".join(line.split("\n")))
        (ROOT / "out/screens").mkdir(parents=True, exist_ok=True)
        p.screenshot(path=str(ROOT / "out/screens/renew-account.png"))
        out["now"] = new
        p.locator("button.row", has_text="Version").tap()
        check(comes(p, 501), "a tap on it looks at once and starts what it finds")
        b.close()
finally:
    srv.terminate()
print("\nPROBLEMS\n" + "\n".join(bad) if bad else "\nall good")
sys.exit(1 if bad else 0)
