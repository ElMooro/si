#!/usr/bin/env python3
"""The phone app's screens, pressed like a thumb would: the owner through every tab and tool on live data, then three new people
who sign up, join, chart, share, vote, answer, chat, report and leave. Pictures go to mobile/out/screens.
Needs scripts/dev.mjs on :8866 (JH_PEOPLE=1 JH_FLOOR=http://127.0.0.1:8899/) and justhodl-community/tests/serve.py on :8899."""
import faulthandler
import json
import re
import sys
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

OUT = Path(__file__).resolve().parents[1] / "out" / "screens"
OUT.mkdir(parents=True, exist_ok=True)
BASE, bad, notes = "http://127.0.0.1:8866/", [], []
only = sys.argv[1] if len(sys.argv) > 1 else ""


class Phone:
    def __init__(self, browser, who, size=(412, 892), zone="America/Chicago"):
        self.who, self.n = who, 0
        self.c = browser.new_context(viewport={"width": size[0], "height": size[1]}, device_scale_factor=2, is_mobile=True, has_touch=True, locale="en-US", timezone_id=zone)
        self.c.add_init_script("window.__floor='floor:';window.__join=true")
        self.p = self.c.new_page()
        self.p.set_default_timeout(20000)
        self.p.on("pageerror", lambda e: bad.append(f"{who}: script error {str(e)[:200]}"))
        self.p.on("console", lambda m: bad.append(f"{who}: console {m.text[:200]}") if m.type == "error" and "Failed to load resource" not in m.text else None)
        self.p.goto(BASE)
        self.bars()

    def bars(self):
        """The room a Samsung with three buttons at the bottom keeps for itself."""
        for _ in range(80):                                       # boot.js brings the app in a moment after the page itself
            if self.p.evaluate("()=>!!window.__jhsay&&!!window.__jhup"):
                break
            time.sleep(0.1)
        self.p.evaluate("()=>window.__jhsay('room',{top:30,bottom:48,keys:0})")

    def shot(self, name, wait=0.4):
        faulthandler.dump_traceback_later(75, exit=True)          # nothing here takes that long: say where it stands and stop
        print(f'     {self.who}: {name}', flush=True)
        time.sleep(wait)
        self.n += 1
        self.p.screenshot(path=str(OUT / f"{self.who}-{self.n:02d}-{name}.jpg"), type="jpeg", quality=72)
        wide = self.p.evaluate("()=>{const o=[];for(const e of document.querySelectorAll('.tab.on *,.sheet *,.low *')){const r=e.getBoundingClientRect();if(r.width&&r.right>innerWidth+2&&!e.closest('.hs,.strip,.pens,.scroll svg,canvas,.lw')&&getComputedStyle(e).position!=='fixed'&&!e.closest('svg'))o.push(e.tagName+'.'+e.className+' '+Math.round(r.right))}return o.slice(0,3)}")
        if wide:
            notes.append(f"{self.who} {name}: wider than the phone: {wide}")

    def tap(self, text, exact=False, last=False, **k):
        name = text if not exact else re.compile("^" + re.escape(text) + "$")
        l = self.p.get_by_role("button", name=name, **k).or_(self.p.get_by_role("tab", name=name, **k))
        (l.last if last else l.first).tap()

    def tab(self, name):
        self.clear()
        self.p.locator("nav.bar button", has_text=name).tap()
        time.sleep(0.3)

    def clear(self):
        """Every sheet closes with the back button; one that does not is a fault, and the page starts over."""
        for _ in range(6):
            if not self.p.locator(".sheet, .low").count():
                return
            self.back()
        bad.append(f"{self.who}: the back button does not close: " + self.p.locator(".sheet, .low").first.inner_text()[:80])
        self.shot("STUCK")
        self.p.reload()
        time.sleep(2)
        self.bars()

    def back(self):
        self.p.evaluate("()=>window.__jhsay('back')")
        time.sleep(0.35)

    def see(self, text, ms=20000):
        try:
            self.p.get_by_text(text).first.wait_for(timeout=ms)
            return True
        except Exception:
            bad.append(f"{self.who}: did not see {text!r}")
            self.shot("MISSING")
            return False

    def sign_in(self, email, new=False):
        self.tap("Create an account" if new else "Sign in", exact=True)
        self.shot("sign-in")
        self.tap("Use your e-mail")
        self.p.get_by_label("E-mail", exact=True).fill(email)
        self.p.get_by_label("Password", exact=True).fill("test-pass")
        self.tap("Create account" if new else "Sign in", exact=True, last=True)


def check(ok, words):
    print(("ok   " if ok else "FAIL ") + words, flush=True)
    if not ok:
        bad.append(words)


def phase(k, name, f):
    """One stumble does not hide the rest: it is noted with a picture, and the next part starts from its own tab."""
    try:
        f(k)
    except Exception as e:
        bad.append(f"{k.who} stopped in {name}: {str(e)[:420]}")
        k.shot("STOPPED-" + name)
        k.clear()


def owner(b, size=(412, 892), who="owner", parts="calendar chart share more small rough", zone="America/Chicago"):
    k = Phone(b, who, size, zone)
    today(k)
    for n, f in (("calendar", calendar), ("chart", chart), ("share", share), ("more", more), ("small", small), ("rough", rough)):
        if n in parts.split():
            phase(k, n, f)
    k.tab("More")
    k.p.get_by_label("Account and settings").tap()
    k.shot("account", 1)
    k.clear()
    return k


def scrolled(k, name, to, wait=1.0, box=".tab.on"):
    k.p.evaluate("([q,y])=>document.querySelector(q).scrollTo(0,y)", [box, to])
    k.shot(name, wait)


def today(k):
    k.shot("welcome", 1.6)
    k.sign_in("owner@example.com")
    k.p.locator(".hero .v").wait_for()
    t = time.time()
    while time.time() - t < 25 and k.p.locator(".hero .v").inner_text() == "–":
        time.sleep(0.5)
    got = k.p.locator(".hero .v").inner_text()
    check(re.match(r"^\d,\d{3}\.\d\d$", got) is not None, "today: the S&P 500 " + got)
    k.p.locator(".line canvas").wait_for()
    k.shot("today", 2.5)
    box = k.p.locator(".line").bounding_box()
    k.p.mouse.move(box["x"] + box["width"] * 0.4, box["y"] + 80)
    k.p.mouse.down()
    k.p.mouse.move(box["x"] + box["width"] * 0.5, box["y"] + 80)
    time.sleep(0.3)
    held = k.p.locator(".hero .v").inner_text()
    k.shot("today-held", 0.2)
    k.p.mouse.up()
    check(held != got or ":" in k.p.locator(".hero .c").inner_text(), f"today: a finger on the line reads it ({held})")
    for r in ("1Y", "All"):
        k.p.locator(".pills button", has_text=re.compile(f"^{r}$")).tap()
        k.p.wait_for_timeout(3000)
        k.shot("today-" + r)
        check("%" in k.p.locator(".hero .c").inner_text() and k.p.locator(".line canvas").count() == 1, f"today: {r} shows " + k.p.locator(".hero .c").inner_text())
    k.p.locator(".pills button", has_text="1D").tap()
    scrolled(k, "today-2", 420)
    scrolled(k, "today-3", 1020, 1.5)
    scrolled(k, "today-4", 9999, 1.5)
    check(k.p.locator(".mk button").count() == 6 and "–" not in k.p.locator(".mk").inner_text(), "today: six markets with prices")
    check(k.p.locator(".tab.on .row").first.inner_text().startswith("S&P 500"), "today: the S&P 500 stands first in the list")
    k.p.locator(".meter").tap()
    k.see("Other readings")
    k.p.wait_for_timeout(3500)
    k.shot("risk")
    check(k.p.locator(".sheet .row").count() >= 8, f"risk: {k.p.locator('.sheet .row').count()} other readings")
    k.clear()


def calendar(k):
    k.tab("Calendar")
    k.p.locator(".rel").first.wait_for()
    k.shot("calendar", 1.4)
    check("Today" in k.p.locator(".day h2").all_inner_texts()[1] or any("Today" in x for x in k.p.locator(".day h2").all_inner_texts()), "calendar: today stands by its name")
    top = k.p.evaluate("()=>{const b=document.querySelector('.scroller').getBoundingClientRect();for(const d of document.querySelectorAll('.day')){const r=d.getBoundingClientRect();if(r.bottom>b.top+30)return d.querySelector('h2').innerText}return ''}")
    check("Today" in top or "Tomorrow" in top, f"calendar: it opens on today ({top!r})")
    text = k.p.locator(".scroller").inner_text()
    check("7:30 AM" in text and "Weekly jobless claims" in text and "181K" in text, "calendar: 13:30 UTC is 7:30 AM in Chicago")
    check("exp" in text.lower() and "Better than expected" in text and "Weaker than expected" in text, "calendar: figures against what was expected")
    k.p.locator(".rel", has_text="Jobs report").tap()
    k.see("Unemployment rate")
    k.p.wait_for_timeout(1500)
    k.shot("release")
    check(k.p.locator(".tab3 tbody tr").count() == 4 and k.p.locator(".sheet canvas").count() == 1, "calendar: a release opens with its figures and its record")
    k.back()
    k.p.locator(".strip button").first.tap()
    k.shot("calendar-back", 1.2)
    for f in ("All US", "World", "Earnings"):
        k.p.locator(".calhead .chip", has_text=f).tap()
        k.p.wait_for_timeout(2500 if f == "Earnings" else 500)
        k.shot("calendar-" + f.split()[0].lower(), 0.8)
        check(k.p.locator(".day").count() >= 1, f"calendar: {f}, {k.p.locator('.day').count()} days")
    k.p.locator(".calhead .chip", has_text="Big ones").tap()
    k.p.wait_for_timeout(600)
    k.p.locator(".rel", has_text="Weekly jobless claims").tap()
    k.p.wait_for_timeout(1200)
    k.shot("release-out")
    k.p.locator(".sheet .btn.gold").tap()
    k.p.wait_for_timeout(5000)
    k.shot("release-chart")
    check(k.p.locator(".plot .wait").count() == 0, "calendar: a release opens its chart")
    said = k.p.evaluate("()=>[document.querySelector('.quote .v').innerText.replace(/[^0-9.]/g,''), window.__chart.bars.slice(-1)[0].close, document.querySelector('.quote .o').innerText]")
    check(float(said[0]) == round(said[1], 2), f"chart: opened by a tap it shows the latest figure, not one under the tap ({said})")
    k.back()
    check(k.p.locator(".sheet .tab3").count() == 1 and k.p.locator("nav.bar .on").inner_text().strip() == "Calendar", "back from the chart returns to the release")
    k.clear()


def chart(k):
    k.tab("Chart")
    k.p.wait_for_timeout(3500)
    k.shot("chart-spx")
    for q, name in (("NVDA", "NVDA"), ("bitcoin", "BTC")):
        k.p.locator(".ch .sy").tap()
        k.p.get_by_role("textbox", name="Search").fill(q)
        k.p.wait_for_timeout(2500)
        k.shot("search-" + q.lower())
        k.p.locator(".sheet .scroll .row").first.tap()
        k.p.wait_for_timeout(3500)
        k.shot("chart-" + q.lower())
        check(name in k.p.locator(".ch .sy").inner_text().upper() or name == "BTC" and "BITCOIN" in k.p.locator(".ch .sy").inner_text().upper(), f"chart: {q} opens ({k.p.locator('.ch .sy').inner_text()!r})")
    k.p.locator(".ch .sy").tap()
    k.p.get_by_role("textbox", name="Search").fill("NVDA")
    k.p.wait_for_timeout(2000)
    k.p.locator(".sheet .scroll .row").first.tap()
    k.p.wait_for_timeout(2500)
    for r in ("1D", "1M", "5Y", "All", "1Y"):
        k.p.locator(".rng button", has_text=re.compile(f"^{r}$")).tap()
        k.p.wait_for_timeout(2500)
        k.shot("range-" + r)
        check(k.p.locator(".plot .wait").count() == 0, f"chart: range {r} shows")
    k.p.locator(".ch .sy").tap()
    k.p.get_by_role("textbox", name="Search").fill("S&P 500")
    k.p.wait_for_timeout(2000)
    k.p.locator(".sheet .scroll .row").first.tap()
    k.p.locator(".rng button", has_text="1D").tap()
    k.p.wait_for_timeout(4000)
    k.shot("spx-1D")
    check(k.p.locator(".plot .wait").count() == 0 and k.p.evaluate("()=>{const b=window.__chart.bars;return b.length>50&&Math.abs(b[b.length-1].close/b[0].close-1)<0.2&&b[0].close>3000}"), "chart: the S&P 500 has hours of its own")
    k.p.evaluate("()=>{window.__n=0;const p=window.__chart.paint.bind(window.__chart);window.__chart.paint=(f)=>{window.__n++;p(f)}}")
    k.p.wait_for_timeout(4000)
    a = k.p.evaluate("()=>window.__n")
    k.p.wait_for_timeout(2000)
    check(k.p.evaluate("()=>window.__n") - a < 90, f"chart: it rests when nothing moves ({k.p.evaluate('()=>window.__n') - a} drawings in 2 s)")
    k.p.locator(".rng button", has_text="1Y").tap()
    k.p.wait_for_timeout(1500)
    k.p.locator(".ch .sy").tap()
    k.p.get_by_role("textbox", name="Search").fill("NVDA")
    k.p.wait_for_timeout(2000)
    k.p.locator(".sheet .scroll .row").first.tap()
    k.p.wait_for_timeout(2500)
    k.tap("Studies")
    for s in ("RSI", "Chart patterns", "Bollinger bands", "Strength vs S&P 500"):
        k.tap(s)
    k.shot("studies")
    k.back()
    k.shot("chart-studies", 2.5)
    k.tap("Studies")
    for s in ("RSI", "Bollinger bands", "Strength vs S&P 500"):
        k.tap(s)
    k.back()
    k.tap("Style")
    k.shot("style")
    k.tap("Change from a year ago")
    k.back()
    k.shot("chart-yoy", 1.5)
    k.tap("Style")
    k.tap("Price", exact=True)
    k.tap("Hollow candles")
    k.back()
    k.p.wait_for_timeout(1500)
    k.tap("Draw")
    k.p.wait_for_timeout(500)
    box = k.p.locator("canvas.ink").first.bounding_box()
    def drag(a, b_):
        k.p.mouse.move(box["x"] + a[0] * box["width"], box["y"] + a[1] * box["height"]); k.p.mouse.down()
        k.p.mouse.move(box["x"] + (a[0] + b_[0]) / 2 * box["width"], box["y"] + (a[1] + b_[1]) / 2 * box["height"]); k.p.mouse.move(box["x"] + b_[0] * box["width"], box["y"] + b_[1] * box["height"]); k.p.mouse.up()
    drag((0.1, 0.7), (0.7, 0.35))
    k.p.get_by_label("Zone").tap()
    k.p.get_by_label("Colour").nth(1).tap()
    drag((0.35, 0.6), (0.6, 0.72))
    k.p.get_by_label("Arrow with % move").tap()
    drag((0.62, 0.55), (0.8, 0.2))
    k.shot("drawn")
    check(len(k.p.evaluate("()=>JSON.parse(localStorage.getItem('jh:ink:NVDA')||'[]')")) == 3, "chart: three drawings kept")
    far = k.p.evaluate("([w, h]) => { const c = window.__chart, a = c.shapes[0].p.map((p) => c.xy(p)); return Math.max(Math.abs(a[0][0] - 0.1 * w), Math.abs(a[0][1] - 0.7 * h), Math.abs(a[1][0] - 0.7 * w), Math.abs(a[1][1] - 0.35 * h)); }", [box["width"], box["height"]])
    check(far < 3, f"chart: a drawing stays where the finger drew it ({far:.1f} px off)")
    k.tap("Done", exact=True)
    k.tap("NVDA in depth")
    k.p.wait_for_timeout(6000)
    k.shot("read")
    k.p.evaluate("()=>document.querySelector('.sheet .scroll').scrollTo(0,900)")
    k.shot("read-2")
    check(k.p.locator(".sheet .sec").count() >= 5, f"read: {k.p.locator('.sheet .sec').count()} sections on NVDA")
    k.back()
    k.p.get_by_label("Price alert").tap()
    k.shot("alert")
    k.p.locator(".low .chip").last.tap()
    k.p.wait_for_timeout(500)
    k.p.get_by_label("Add to watchlist").tap()


def hold(k, x, y, after):
    """A finger that stays on the glass, moves and lifts."""
    t = k.c.new_cdp_session(k.p)
    at = lambda a, b: [{"x": a, "y": b}]
    t.send("Input.dispatchTouchEvent", {"type": "touchStart", "touchPoints": at(x, y)})
    k.p.wait_for_timeout(500)
    t.send("Input.dispatchTouchEvent", {"type": "touchMove", "touchPoints": at(x + 25, y)})
    k.p.wait_for_timeout(250)
    after()
    t.send("Input.dispatchTouchEvent", {"type": "touchEnd", "touchPoints": []})
    k.p.wait_for_timeout(400)


def rough(k):
    """A bad day: a finger resting on the chart, no signal, a slow signal, and the way back from both."""
    k.tab("Chart")
    k.p.wait_for_timeout(2500)
    now = k.p.locator(".quote").inner_text()
    held = []
    b = k.p.locator(".plot").bounding_box()
    hold(k, b["x"] + b["width"] * 0.4, b["y"] + b["height"] * 0.5, lambda: (held.append(k.p.locator(".quote").inner_text()), k.shot("chart-held", 0.1)))
    check(held[0] != now and "High" in held[0], f"chart: a resting finger reads one bar ({held[0]!r})")
    check("High" not in k.p.locator(".quote").inner_text(), "chart: the reading goes when the finger lifts")
    k.p.evaluate("()=>{for(const x of Object.keys(sessionStorage))sessionStorage.removeItem(x)}")
    k.c.route("**/_jh/**", lambda r: r.abort())
    for tool in ("Best trades", "Heat map", "Alarms"):
        k.tab("More")
        k.p.locator(".tab.on .tool, .tab.on .row", has_text=tool).first.tap()
        k.p.wait_for_timeout(1500)
        check(len(k.p.locator(".sheet").inner_text()) > 40, f"no signal: {tool} still says something")
        k.shot("nosignal-" + tool.split()[0].lower())
    k.tab("Chart")
    k.p.locator(".rng button", has_text="1W").tap()
    k.p.wait_for_timeout(3000)
    k.shot("nosignal-chart")
    said = k.p.locator(".ch").inner_text()
    k.c.unroute("**/_jh/**")
    if k.p.locator(".plot .wait").count():
        check("Try again" in said, "no signal: the chart offers to try again")
        k.tap("Try again")
        k.p.wait_for_timeout(5000)
    check(k.p.locator(".plot .wait").count() == 0, "the chart is back when the signal is")
    k.p.locator(".rng button", has_text="1Y").tap()

    def slow(r):
        time.sleep(1.2)
        r.continue_()
    k.c.route("**/_jh/**", slow)
    k.p.locator(".ch .sy").tap()
    k.p.get_by_role("textbox", name="Search").fill("AMD")
    k.p.wait_for_timeout(5000)
    k.p.locator(".sheet .scroll .row").first.tap()
    k.p.wait_for_timeout(300)
    k.shot("slow-chart")
    check(k.p.evaluate("()=>window.__chart.bars.length===0||window.__chart.shapes.length===0"), "slow signal: the last stock's chart is gone at once")
    for t in ("Today", "Calendar", "Feed", "Chart"):
        k.tab(t)
    k.p.wait_for_timeout(9000)
    check(k.p.locator(".plot .wait").count() == 0 and "AMD" in k.p.locator(".ch .sy").inner_text(), "slow signal: the chart still comes")
    now = k.p.evaluate("()=>{const b=window.__chart.bars,l=b[b.length-1];return [l.close,l.low,b[b.length-2].close,window.__chart.shapes.length]}")
    check(abs(now[0] / now[2] - 1) < 0.25 and now[3] == 0, f"one stock's price and drawings never land on another's chart ({now})")
    k.c.unroute("**/_jh/**")


def share(k):
    k.tab("Chart")
    k.p.wait_for_timeout(1500)
    k.tap("Share", exact=True)
    k.p.wait_for_timeout(1200)
    k.p.get_by_label("Your view").fill("Holding above the zone I drew. I think it goes to the old high next.")
    k.shot("share")
    k.p.evaluate("()=>document.querySelector('.sheet .scroll').scrollTo(0,9999)")
    k.shot("share-2")
    k.tap("Bullish")
    k.tap("Post to the feed")
    k.see("Holding above the zone")
    k.shot("feed-own", 1.5)
    k.p.get_by_label("Who can join, reports").tap()
    k.shot("desk")
    k.tap("Anyone", exact=True)
    k.shot("desk-open")
    k.tap("Open it to anyone")
    k.see("Anyone who signs up can join")
    k.shot("desk-opened")


def more(k):
    k.tab("More")
    k.shot("more")
    scrolled(k, "more-2", 900)
    for name, least in (("Best trades", 3), ("Heat map", 0), ("Alarms", 4), ("Smart money", 5), ("Famous investors", 10), ("S&P 500 screens", 4), ("Industry leaders", 100), ("Market AI", 8), ("Final decisions", 10), ("World markets", 40), ("Yield curves", 5), ("News", 10), ("All tools", 100)):
        k.p.locator(".tab.on .tool, .tab.on .row", has_text=name).first.tap()
        k.p.wait_for_timeout(2600)
        k.shot("tool-" + re.sub(r"\W+", "-", name.lower()), 0.6)
        n = k.p.locator(".sheet .row, .sheet button.card, .sheet .scroll div>button, .sheet .pad").count()
        check(k.p.locator(".sheet .empty").count() == 0 and n >= least, f"tool: {name} ({n} items)")
        if name == "Heat map":
            k.p.locator(".sheet canvas").tap(position={"x": 60, "y": 120})
            k.shot("heat-tap")
            k.tap("Open the chart")
            k.p.wait_for_timeout(1500)
            k.back()
            check(k.p.locator(".sheet canvas").count() >= 1 and k.p.locator("nav.bar .on").inner_text().strip() == "More", "back from the chart returns to the heat map")
        if name in ("Famous investors", "Best trades"):
            (k.p.locator(".sheet button.card") if name[0] == "F" else k.p.locator(".sheet .card .row")).nth(1).tap()
            k.shot("inside-" + name[:4].lower(), 0.8)
            k.back()
        k.clear()


def small(k):
    """Nothing written on a screen is cut, and nothing to press is smaller than a thumb."""
    for t in ("Today", "Calendar", "Chart", "Feed", "More"):
        k.tab(t)
        k.p.wait_for_timeout(900)
        few = k.p.evaluate("()=>[...document.querySelectorAll('.tab.on button')].filter(b=>{const r=b.getBoundingClientRect();return r.width&&(r.height<34||r.width<34)}).map(b=>(b.innerText||b.ariaLabel||'?').slice(0,20)+' '+Math.round(b.getBoundingClientRect().width)+'x'+Math.round(b.getBoundingClientRect().height)).slice(0,5)")
        if few:
            notes.append(f"{k.who} {t}: small to press: {few}")


def newcomer(b, who, sym, view, answer=None):
    k = Phone(b, who)
    k.shot("welcome", 1.6)
    k.sign_in(who + "@example.com", new=True)
    k.see("Join the feed")
    k.shot("rules", 0.8)
    check(k.p.locator("nav.bar button").all_inner_texts() == ["Chart", "Feed", "You"], f"{who}: a member has only Chart, Feed and You")
    k.p.get_by_role("checkbox").tap()
    k.tap("Join the feed")
    k.see("Holding above the zone")
    k.shot("feed", 1.2)
    check(k.p.locator(".post img").count() == 0 and k.p.get_by_text("Stock prices can't be shown on this feed").count() == 1, f"{who}: the picture of licensed prices is held back, the words are there")
    k.tab("Chart")
    k.p.wait_for_timeout(1500)
    k.p.locator(".ch .sy").tap()
    k.see("Interest rates")
    k.shot("open-charts")
    k.p.locator(".sheet .row", has_text=sym).first.tap()
    k.p.wait_for_timeout(1200)
    k.p.locator(".rng button", has_text="5Y").tap()
    k.p.wait_for_timeout(1000)
    k.tap("Draw")
    k.p.wait_for_timeout(500)
    x = k.p.locator("canvas.ink").first.bounding_box()
    k.p.mouse.move(x["x"] + 60, x["y"] + 300); k.p.mouse.down(); k.p.mouse.move(x["x"] + 150, x["y"] + 200); k.p.mouse.move(x["x"] + 240, x["y"] + 130); k.p.mouse.up()
    check(k.p.evaluate("()=>window.__chart.shapes.length") == 1, f"{who}: a line drawn on the chart")
    k.tap("Done", exact=True)
    k.shot("own-chart")
    k.tap("Share", exact=True)
    k.p.wait_for_timeout(900)
    k.p.get_by_label("Your view").fill(view)
    k.shot("share")
    k.tap("Post to the feed")
    k.see(view)
    k.p.wait_for_timeout(2500)
    k.shot("posted")
    check(k.p.locator(".post img").count() >= 1, f"{who}: the shared chart is drawn on the feed")
    if who == "ana":
        k.tap("Share a chart")
        k.shot("what")
        k.tap("A view on a stock")
        k.p.get_by_label("Ticker").fill("aapl")
        k.tap("Next", exact=True)
        k.p.get_by_label("Your view").fill("I like the services growth.")
        k.shot("words")
        k.tap("Post to the feed")
        k.see("I like the services growth.")
        k.shot("words-posted", 1)
        k.p.locator(".post", has_text="services growth").get_by_label("More").tap()
        k.tap("Remove it")
        k.shot("words-remove")
        k.tap("Remove it")
        k.p.wait_for_timeout(1500)
        k.clear()
        check(k.p.get_by_text("I like the services growth.").count() == 0, "ana: her words on a stock went up and came down again")
    return k


def order(k):
    k.tab("More" if k.who == "owner" else "You")
    k.tab("Feed")
    k.p.wait_for_timeout(900)
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    return [re.sub(r"\s+", " ", x)[:20] for x in k.p.locator(".post .by .m b").all_inner_texts()]


def thumb(k, who):
    order(k)
    k.p.locator(".post", has=k.p.locator(".by .m b", has_text=re.compile(f"^{who}$"))).locator(".th").tap()
    k.p.wait_for_timeout(700)


def together(o, a, b_, c):
    check(order(c)[0] == "Cy", f"no thumbs yet: the newest is on top {order(c)}")
    thumb(o, "Ana"); thumb(b_, "Ana"); thumb(a, "Ana"); thumb(c, "Khalid"); thumb(a, "Khalid"); thumb(b_, "Ben")
    got = order(c)
    check(got == ["Ana", "Khalid", "Ben", "Cy"], f"most thumbs up on top, least at the bottom: {got}")
    c.shot("ranked", 2)
    thumb(b_, "Ana"); thumb(a, "Ana"); thumb(o, "Ana")
    got = order(c)
    check(got[0] == "Khalid" and got[-1] == "Ana", f"thumbs taken back move it down: {got}")
    # survey
    card = c.p.locator(".post", has=c.p.locator(".by .m b", has_text="Khalid"))
    card.locator(".sv button").nth(0).tap()
    c.p.wait_for_timeout(600)
    card.locator(".sv").scroll_into_view_if_needed()
    c.shot("survey")
    check("100%" in card.locator(".sv").inner_text() and "1 vote" in card.locator(".sv").inner_text(), "survey: an answer counts and shows the result")
    # chat between two phones
    for k, words in ((c, "Where is your stop?"), (o, "Under the zone, at the low of last week.")):
        k.tab("Feed")
        k.p.locator(".post", has=k.p.locator(".by .m b", has_text="Khalid")).get_by_label(re.compile("^Chat")).tap()
        k.p.get_by_label("Message", exact=True).fill(words)
        k.p.get_by_label("Send").tap()
        k.p.wait_for_timeout(700)
    c.see("Under the zone, at the low", 12000)
    c.shot("chat")
    c.p.locator(".bub", has_text="Under the zone").tap()
    c.shot("message-menu")
    c.tap("Report")
    c.tap("Something else")
    c.p.wait_for_timeout(500)
    o.tab("Feed")
    o.p.get_by_label("Who can join, reports").tap()
    o.see("reported Khalid")
    o.shot("reported")
    # block and leave
    c.tab("Feed")
    m = c.p.locator(".post", has=c.p.locator(".by .m b", has_text="Ben")).get_by_label("More")
    m.evaluate("(e) => e.scrollIntoView({ block: 'center' })")
    c.p.wait_for_timeout(500)
    m.tap()
    c.shot("post-menu")
    c.tap("Block Ben")
    c.p.wait_for_timeout(900)
    check("Ben" not in order(c), "a blocked person's chart is gone for the one who blocked")
    check("Ben" in order(a), "and still there for the others")
    c.tab("You")
    c.shot("you")
    c.tap("Delete my account")
    c.shot("delete")
    c.tap("Delete everything")
    c.see("Create an account")
    check("Cy" not in order(a), "a deleted account takes its charts with it")


with sync_playwright() as p:
    b = p.chromium.launch(args=["--enable-features=OverlayScrollbar"])
    try:
        o = owner(b)
        owner(b, (360, 720), "small", "calendar small", "Asia/Tokyo")    # a narrow phone whose clock stands elsewhere: the app speaks Central time all the same
        if only != "owner":
            a = newcomer(b, "ana", "Bitcoin", "Bitcoin holds its trend. I stay in.")
            n = newcomer(b, "ben", "US 10-year yield", "Yields look tired up here.")
            c = newcomer(b, "cy", "Ether", "Ether needs to clear the old high first.")
            together(o, a, n, c)
    except Exception as e:
        bad.append(f"stopped: {type(e).__name__} {str(e)[:600]}")
        for x in b.contexts:
            for q in x.pages:
                q.screenshot(path=str(OUT / f"STOPPED-{b.contexts.index(x)}.jpg"), type="jpeg", quality=60)
    import urllib.request
    log = json.loads(urllib.request.urlopen(BASE + "_log").read())
    print("reads:", log["asked"], "not answered:", json.dumps(sorted(set(log["bad"]))[:40], indent=1))
    b.close()
print("\nnotes:\n" + "\n".join(notes) if notes else "\nnothing wider than the phone")
print("\nPROBLEMS:\n" + "\n".join(dict.fromkeys(bad)) if bad else "\nall good")
sys.exit(1 if bad else 0)
