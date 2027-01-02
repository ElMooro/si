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
only = sys.argv[1] if len(sys.argv) > 1 else ""         # "" = everything, or one part so that parts run side by side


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
        if self.who in ("owner", "small", "abroad") and name in ("Chart", "Feed", "Share"):      # the owner reaches these from inside the five tabs
            self.p.evaluate("(t)=>window.__go(t)", name.lower())
            time.sleep(0.4)
            if name == "Feed":
                self.p.get_by_role("tab", name="My feed").tap()
        else:
            if self.p.locator("nav.bar").is_hidden():
                self.back()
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


PARTS = {"first": "today calendar small", "data": "markets treasuries maps numbers signs lists journal hot cash giants fed news ready", "fed": "fed", "signs": "signs markets", "lists": "lists journal", "hot": "hot", "cash": "cash", "giants": "giants", "pics": "pics", "chart": "chart rough", "": "today calendar markets treasuries maps numbers fed news ready chart share small rough", "owner": "today calendar markets treasuries maps numbers news ready chart share small rough", "people": "share"}


def owner(b, size=(412, 892), who="owner", parts=PARTS.get(only, only), zone="America/Chicago"):
    k = Phone(b, who, size, zone)
    k.shot("welcome", 1.6)
    k.sign_in("owner@example.com")
    price(k)
    for n, f in (("today", today), ("calendar", calendar), ("markets", markets), ("treasuries", treasuries), ("maps", maps), ("numbers", numbers), ("fed", fed), ("signs", signs), ("lists", lists), ("journal", journal), ("hot", hot), ("cash", cash), ("giants", giants), ("pics", pics), ("news", news), ("ready", ready), ("chart", chart), ("share", share), ("small", small), ("rough", rough)):
        if n in parts.split():
            phase(k, n, f)
    k.tab("Today")
    k.p.get_by_label("Account and settings").tap()
    k.shot("account", 1)
    k.clear()
    return k


def scrolled(k, name, to, wait=1.0, box=".tab.on"):
    k.p.evaluate("([q,y])=>document.querySelector(q).scrollTo(0,y)", [box, to])
    k.shot(name, wait)


def price(k):
    """The S&P 500 on Today, once it is there."""
    k.p.locator(".hero .v").wait_for()
    t = time.time()
    while time.time() - t < 25 and k.p.locator(".hero .v").inner_text() == "–":
        time.sleep(0.5)
    return k.p.locator(".hero .v").inner_text()


BLANK = re.compile(r"NaN|undefined|null|Invalid Date|\[object")


def clean(k, name, box=".tab.on"):
    t = k.p.locator(box).last.inner_text()
    check(not BLANK.search(t), f"{name}: no blank figure" + (f" ({BLANK.search(t).group()} near {t[max(0, BLANK.search(t).start() - 40):BLANK.search(t).end() + 20]!r})" if BLANK.search(t) else ""))
    return t


def today(k):
    got = price(k)
    check(re.match(r"^\d,\d{3}\.\d\d$", got) is not None, "today: the S&P 500 " + got)
    check(k.p.locator("nav.bar button").all_inner_texts() == ["Today", "Calendar", "Markets", "Maps", "Numbers", "News"], "six tabs: " + ", ".join(k.p.locator("nav.bar button").all_inner_texts()))
    k.p.locator(".next.lead").wait_for()
    k.p.locator(".heatg .ht").nth(11).wait_for()
    k.p.locator(".gauge.call").nth(3).wait_for()
    k.shot("today", 2.5)
    # his words, 2026-12-31: "It should have the economic calendar": in sight without a finger moved
    b, bar = k.p.locator(".next.lead").bounding_box(), k.p.locator("nav.bar").bounding_box()["y"]
    check(b["y"] + b["height"] < bar, f"today: the next big release is in sight at once ({b['y']:.0f} to {b['y'] + b['height']:.0f}, the bar at {bar:.0f})")
    check(k.p.locator(".row.cl").count() >= 2 and re.search(r"in \d|now", k.p.locator(".next .left").inner_text()) is not None, f"today: with the time left ({k.p.locator('.next .left').inner_text()}) and {k.p.locator('.row.cl').count()} more dates")
    # his AI, transcripts and seven colors, right underneath the chart (2026-12-27 and 28)
    d = k.p.locator(".tab.on .doors button")
    d.nth(18).wait_for()
    check([x.split("\n")[-1] for x in d.all_inner_texts()] == ["All", "Compare", "Pictures", "Brief", "Journal", "Money", "Fed lending", "Repo", "Fed buying", "My AI", "Coding AI", "YouTube", "All lists", "Red", "Blue", "Green", "Orange", "Purple", "Cyan", "Pink"] and d.first.bounding_box()["y"] < b["y"], "today: his AI, transcripts, lists and seven colors stand right under the chart")
    for _ in range(40):                                                  # the last price can take a few seconds to arrive
        if not any("–" in x for x in k.p.locator(".now b").all_inner_texts()):
            break
        k.p.wait_for_timeout(500)
    for s in ("GC=F", "CL=F", "HG=F"):
        print("     " + s, k.p.evaluate("async(s)=>{const r=await fetch('/_jh/p/yf-ohlc?symbol='+encodeURIComponent(s)+'&range=1mo&nowarehouse=1'),t=await r.text();let n=0;try{const d=JSON.parse(t);n=(d.bars||d.candles||d.data||d.rows||[]).length+' bars '+Object.keys(d).join()}catch(e){n='no json'}return r.status+' '+t.length+' '+n}", s))
    check(k.p.locator(".now button").first.is_visible() and sum("–" in x for x in k.p.locator(".now b").all_inner_texts()) == 0, "today: every market has its price: " + ", ".join(x.replace("\n", " ") for x in k.p.locator(".now button").all_inner_texts()[:9]))
    whole = k.p.evaluate("()=>document.querySelector('.tab.on').scrollHeight")
    for i, y in enumerate((640, 1280, 1920)):
        scrolled(k, f"today-{i + 2}", y)
    check(whole < 3000, f"today: a short first screen ({whole} tall)")
    clean(k, "today")
    hw = k.p.locator(".tab.on .wide2 .chip")
    hw.filter(has_text="Movers").first.evaluate("(e)=>e.click()")
    mv = k.p.locator(".tab.on .now.mv button")
    k.p.locator(".tab.on .brd").wait_for()
    check(mv.count() == 6 and all("%" in x for x in mv.all_inner_texts()), "today: the three largest rises and falls: " + ", ".join(x.replace("\n", " ") for x in mv.all_inner_texts()))
    for v in ("Yields", "The Fed", "Holding up", "Key numbers", "Sectors"):
        k.p.locator(".tab.on .wide .chip", has_text=re.compile("^" + v + "$")).tap()
        k.p.locator(".tab.on .sec:has(.wide) " + (".ht" if v == "Sectors" else ".now button")).nth(5).wait_for()
        k.p.locator(".tab.on .wide").scroll_into_view_if_needed()
        k.shot("glance-" + v.split()[-1].lower(), 0.5)
        clean(k, "today: at a glance, " + v)
    k.p.locator(".tab.on .doors button").first.tap()
    k.p.locator(".sheet .all button").nth(30).wait_for()
    k.shot("all-screens", 0.6)
    scrolled(k, "all-screens-2", 700, 0.5, ".sheet .scroll")
    k.p.locator(".sheet .all button", has_text="Auctions").tap()
    k.p.locator(".tab.on .sale").first.wait_for()
    check(k.p.locator(".sheet").count() == 0 and k.p.locator("nav.bar .on").inner_text().strip() == "Markets", "all screens: a picture opens its screen")
    k.tab("Today")
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    k.p.get_by_label("Search", exact=True).first.tap()
    k.p.locator(".find input").fill("discount")
    k.p.locator(".sheet .row", has_text="Fed lending").wait_for()
    k.shot("search-screen", 0.6)
    k.p.locator(".sheet .row", has_text="Fed lending").tap()
    k.p.wait_for_timeout(600)
    check(k.p.locator("nav.bar .on").inner_text().strip() == "Numbers", "search: a screen of the app is found by what stands on it")
    k.tab("Today")
    for i in range(4):
        k.p.locator(".gauge.call").nth(i).tap()
        k.p.wait_for_timeout(900)
        k.shot(f"lead-{i + 1}", 0.5)
        clean(k, f"today: call {i + 1} opens", ".sheet")
        k.back()
    k.p.locator(".ht").nth(1).tap()
    k.shot("tile", 0.6)
    check(k.p.locator(".low .spans div").count() == 6 and not BLANK.search(k.p.locator(".low").inner_text()), "today: a sector opens with every span")
    k.back()
    k.p.locator(".next.lead").tap()
    k.p.wait_for_timeout(700)
    check(k.p.locator(".sheet").count() == 1, "today: the next release opens")
    k.back()
    k.p.locator(".tab.on .doors button", has_text="Brief").tap()
    n, seen = 0, []
    while k.p.locator(".story").count() and n < 12:
        seen.append(k.p.locator(".story .body").inner_text())
        k.shot(f"minute-{n + 1}", 0.7)
        k.p.locator(".story .body").tap(position={"x": 300, "y": 300})
        k.p.wait_for_timeout(250)
        n += 1
    check(n >= 4 and not k.p.locator(".story").count() and not BLANK.search(" ".join(seen)), f"the day in a minute: {n} cards, and it closes after the last")
    k.p.locator("button.mood").tap()
    k.p.locator(".sheet .mvc").first.wait_for()
    k.shot("moves", 0.8)
    n = k.p.locator(".sheet .mvc").count()
    check(n >= 1 and k.p.locator(".sheet .mvc", has_text=re.compile("1 in|Record|First in|New ")).count() == n, f"moves: {n} rare moves, each with how rare it is")
    check(k.p.locator(".sheet .usl").first.inner_text().startswith("S&P 500"), "moves: the S&P 500 stands first among the markets")
    clean(k, "moves", ".sheet")
    k.p.locator(".sheet .mvc").first.tap()
    k.shot("move", 0.8)
    check(k.see("How rare") and not BLANK.search(k.p.locator(".sheet").last.inner_text()), "moves: one opens with how rare it is and what followed")
    k.back()
    k.p.locator(".sheet .usl").nth(1).tap()
    k.p.wait_for_timeout(3500)
    k.shot("move-chart")
    check(k.p.locator(".plot .wait").count() == 0 and k.p.locator("nav.bar").is_hidden(), "moves: a market opens its chart, with the room the buttons had")
    k.p.locator(".ch .head").get_by_label("Back").tap()
    k.p.wait_for_timeout(500)
    check(k.p.locator("nav.bar .on").inner_text().strip() == "Today" and k.p.locator(".sheet .usl").first.is_visible(), "the arrow on the chart returns to where it was opened")


def maps(k):
    k.tab("Maps")
    k.p.locator(".tab.on canvas").wait_for()
    k.shot("maps", 1.4)
    c = re.match(r"(\d+) up, (\d+) down", k.p.locator(".count span").last.inner_text().replace("\n", " "))
    check(c is not None and int(c.group(1)) + int(c.group(2)) > 450, "maps: the S&P 500's stocks, " + k.p.locator(".count").inner_text())
    seen = k.p.evaluate("()=>{const c=document.querySelector('.tab.on canvas'),d=c.getContext('2d').getImageData(0,0,c.width,c.height).data,s=new Set();for(let i=0;i<d.length;i+=4*997)s.add((d[i]>>4)+','+(d[i+1]>>4)+','+(d[i+2]>>4));return s.size}")
    check(seen > 12, f"maps: the map is drawn in {seen} shades")
    b = k.p.locator(".tab.on canvas").bounding_box()
    k.p.touchscreen.tap(b["x"] + 60, b["y"] + 60)                    # the largest company
    k.p.wait_for_timeout(500)
    k.shot("maps-stock", 0.5)
    check(k.p.locator(".low .spans div").count() == 6 and "%" in k.p.locator(".low").inner_text(), "maps: a stock opens with every span: " + k.p.locator(".low").inner_text().replace("\n", " ")[:90])
    k.back()
    k.p.touchscreen.tap(b["x"] + 14, b["y"] + 9)                     # the name of the first sector
    k.p.wait_for_timeout(500)
    k.shot("maps-sector", 0.6)
    check(k.p.get_by_role("button", name="All sectors").count() == 1, "maps: a sector's name goes into it")
    k.tap("All sectors")
    k.tap("1Y", exact=True)
    k.shot("maps-year", 0.7)
    scrolled(k, "maps-ends", 700)
    clean(k, "maps")
    for name, least in (("Sectors", 38), ("All markets", 30), ("World", 35), ("Themes", 35), ("Crypto", 0)):
        k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
        k.p.locator(".tab.on .hs .chip", has_text=re.compile("^" + name + "$")).tap()
        k.p.wait_for_timeout(400)
        k.shot("maps-" + name.split()[-1].lower(), 0.7)
        n = k.p.locator(".tab.on .ht").count()
        check(n >= least if least else k.p.locator(".tab.on canvas").count() == 1, f"maps: {name}, {n} tiles")
        if name in ("Sectors", "World", "Themes"):
            check(k.p.locator(".tab.on .ht").first.inner_text().split("\n")[0] in ("S&P 500", "United States"), f"maps: {name}, the S&P 500 first")
        clean(k, "maps: " + name)
    k.p.locator(".tab.on .hs .chip", has_text="S&P 500").tap()
    k.tap("1D", exact=True)
    k.p.locator(".tab.on .hs .chip", has_text="World").tap()
    k.p.locator(".tab.on .ht").nth(3).tap()
    k.tap("Open the chart")
    k.p.wait_for_timeout(3500)
    k.shot("maps-chart")
    check(k.p.locator(".plot .wait").count() == 0, "maps: a tile opens its chart")
    k.back()


def chip(k, name, row=0):
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    k.p.locator(".tab.on .hs").nth(row).locator(".chip", has_text=re.compile("^" + re.escape(name) + "$")).tap()
    k.p.wait_for_timeout(350)


def choices(k, label):
    """What a button of choices holds; the list stays open."""
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    k.p.locator(".tab.on .chip.pick[aria-label^='" + label + "']").tap()
    k.p.locator(".low .row.pk").first.wait_for()
    return k.p.locator(".low .row.pk").all_inner_texts()


def choose(k, label, name):
    choices(k, label)
    k.p.locator(".low .row.pk", has_text=re.compile("^" + re.escape(name) + "$")).tap()
    k.p.wait_for_timeout(350)


def first(k, name):
    """His rule: the S&P 500 stands at the top of every list."""
    t = k.p.locator(".tab.on .row").first.inner_text().split("\n")[0]
    check(t == "S&P 500", f"{name}: the S&P 500 first ({t})")


def treasuries(k):
    """His words, 2027-01-01: "Also add us treasury auctions and us treasury yields to my app"."""
    k.tab("Today")
    k.p.locator(".tab.on .wide .chip", has_text="Yields").tap()
    k.p.locator(".tab.on .now", has_text="10Y less 2Y").wait_for()
    k.p.locator(".tab.on .now", has_text="10Y less 2Y").scroll_into_view_if_needed()
    k.shot("tsy-today", 0.8)
    clean(k, "treasuries: first screen")
    k.tap("All yields")
    k.p.locator(".tab.on .io").nth(10).wait_for()
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    k.shot("yields", 0.9)
    n = k.p.locator(".tab.on .io").count()
    check(n == 11, f"treasuries: {n} maturities")
    clean(k, "treasuries: yields")
    for i, y in enumerate((620, 1240, 1900)):
        scrolled(k, f"yields-{i + 2}", y, 0.5)
    k.tap("A year ago", exact=True)
    k.shot("yields-curve", 0.6)
    k.p.locator(".tab.on .io").nth(8).tap()
    k.p.locator(".sheet .plt svg").wait_for()
    k.shot("yield", 0.8)
    check(k.see("Since 1996"), "treasuries: the 10-year goes back to 1996")
    k.tap("Change on a year", exact=True)
    k.shot("yield-year", 0.6)
    clean(k, "treasuries: one yield", ".sheet")
    scrolled(k, "yield-2", 700, 0.5, ".sheet .scroll")
    k.back()
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    chip(k, "Auctions", 1)
    k.p.locator(".sale").first.wait_for()
    k.shot("auctions", 0.9)
    check(k.p.locator(".sale").count() >= 3 and k.p.locator(".plt svg").count() >= 1, f"auctions: {k.p.locator('.sale').count()} results")
    clean(k, "treasuries: auctions")
    for i, y in enumerate((700, 1400, 1950)):
        scrolled(k, f"auctions-{i + 2}", y, 0.5)
    k.p.locator(".sale").first.tap()
    k.shot("sale", 0.8)
    check(k.see("Who took it"), "auctions: one opens with its own history")
    k.back()


def markets(k):
    """His words, 2027-01-01: "Global stock market performance. All different ice boa metrics to it. All different asset class performance.
    Asset classes that are holding against dumps. Which are dumping even harder", "institutional data such as inflows and outflows"."""
    k.tab("Markets")
    chip(k, "Movers")
    k.p.locator(".tab.on .io").nth(20).wait_for()
    k.shot("movers", 0.9)
    first(k, "markets: movers")
    for m in ("Down", "Most traded", "Unusual", "Up"):
        k.tap(m, exact=True)
        k.p.wait_for_timeout(300)
        k.shot("movers-" + m.split()[-1].lower() + m[0].lower(), 0.4)
        t = clean(k, "markets: movers, " + m)
        check(k.p.locator(".tab.on .io").count() > 12 and "US stocks" in t, f"markets: {m}, {k.p.locator('.tab.on .io').count() - 1} stocks")
    chip(k, "World")
    k.p.locator(".tab.on .globe path").first.wait_for()
    k.p.locator(".tab.on .io").nth(40).wait_for()
    k.shot("world", 0.9)
    first(k, "markets: world")
    n = k.p.locator(".tab.on .io").count()
    check(n >= 48, f"markets: {n} lines of countries and regions")
    clean(k, "markets: world")
    k.p.locator(".tab.on .hs").nth(1).locator(".chip", has_text="Europe").tap()
    k.tap("In dollars", exact=True)
    k.shot("world-europe", 0.7)
    k.p.locator(".tab.on .io").nth(2).tap()
    k.p.locator(".sheet .spans").first.wait_for()
    k.shot("country", 0.8)
    clean(k, "markets: a country", ".sheet")
    scrolled(k, "country-2", 800, 0.5, ".sheet .scroll")
    k.back()
    k.p.locator(".tab.on .hs").nth(1).locator(".chip", has_text="Everywhere").tap()
    k.tap("In its own money", exact=True)
    chip(k, "Asset classes")
    k.p.locator(".tab.on .io").nth(15).wait_for()
    k.shot("assets", 0.8)
    first(k, "markets: assets")
    clean(k, "markets: assets")
    scrolled(k, "assets-years", 1500, 0.6)
    k.tap("10Y", exact=True)
    k.shot("assets-10y", 0.6)
    k.tap("1M", exact=True)
    chip(k, "Bonds", 1)
    k.shot("assets-bonds", 0.6)
    k.p.locator(".tab.on .io").nth(1).tap()
    k.p.locator(".sheet .plt svg").first.wait_for()
    k.shot("asset", 0.8)
    clean(k, "markets: an asset", ".sheet")
    k.back()
    chip(k, "One of each", 1)
    chip(k, "In a fall")
    k.p.locator(".tab.on .io").nth(12).wait_for()
    k.shot("fall", 0.9)
    for i, y in enumerate((620, 1240)):
        scrolled(k, f"fall-{i + 2}", y, 0.5)
    first(k, "markets: the fall")
    clean(k, "markets: the fall")
    t = k.p.locator(".tab.on").inner_text()
    check("Up while stocks fell" in t and "Falling harder than the S&P 500" in t, "markets: what holds up and what falls harder stand apart")
    k.p.get_by_text("Hit hardest", exact=True).scroll_into_view_if_needed()
    k.shot("fall-names", 0.6)
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    k.tap("Worst days", exact=True)
    k.shot("fall-worst", 0.7)
    clean(k, "markets: the worst days")
    k.tap("Past falls", exact=True)
    k.p.locator(".tab.on .held").nth(10).wait_for()
    k.shot("fall-past", 0.7)
    k.p.locator(".tab.on .chip", has_text="Covid").tap()
    k.shot("fall-covid", 0.7)
    first(k, "markets: Covid")
    clean(k, "markets: past falls")
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    k.tap("This fall", exact=True)
    chip(k, "Stocks")
    k.p.locator(".tab.on .io").nth(30).wait_for()
    k.shot("stocks", 0.8)
    first(k, "markets: stocks")
    clean(k, "markets: stocks")
    marks = choices(k, "Rank by")
    k.shot("stocks-rank-by", 0.5)
    k.back()
    check(len(marks) == 19, f"markets: {len(marks)} measures of a stock")
    for m in marks[1:]:
        choose(k, "Rank by", m)
        k.p.wait_for_timeout(250)
        if m in ("Forward P/E", "Dividends", "Sold short", "Price targets", "Insiders", "Earnings growth"):
            k.shot("stocks-" + m.split()[-1].lower().replace("/", ""), 0.5)
        clean(k, "markets: stocks by " + m)
    choose(k, "Rank by", "Returns")
    choose(k, "Sector", "Energy")
    k.shot("stocks-energy", 0.5)
    k.p.locator(".tab.on .io").nth(1).tap()
    k.p.locator(".sheet .row").nth(12).wait_for()
    k.see("What your system says")
    k.p.locator(".sheet .line canvas").wait_for()
    k.shot("stock", 1.2)
    clean(k, "markets: one stock", ".sheet")
    scrolled(k, "stock-2", 620, 0.5, ".sheet .scroll")
    scrolled(k, "stock-3", 1300, 0.5, ".sheet .scroll")
    scrolled(k, "stock-4", 2000, 0.5, ".sheet .scroll")
    k.back()
    chip(k, "ETFs")
    k.p.locator(".tab.on .card .row").nth(30).wait_for()
    k.shot("etfs", 0.8)
    first(k, "markets: ETFs")
    for m in ("Returns", "Money in and out"):
        choose(k, "Rank by", m)
        k.shot("etfs-" + m.split()[0].lower(), 0.6)
        clean(k, "markets: ETFs by " + m)
    choose(k, "Kind of fund", "Bonds")
    k.shot("etfs-bonds", 0.5)
    chip(k, "Crypto")
    k.p.locator(".tab.on .io").nth(18).wait_for()
    k.shot("coins", 1)
    first(k, "markets: crypto")
    for i, y in enumerate((700, 1400, 2100)):
        scrolled(k, f"coins-{i + 2}", y, 0.4)
    clean(k, "markets: crypto")
    chip(k, "Economies")
    k.p.locator(".tab.on .io").nth(20).wait_for()
    k.shot("econ", 0.8)
    marks = k.p.locator(".tab.on .hs").nth(1).locator(".chip").all_inner_texts()
    for m in marks[1:]:
        chip(k, m, 1)
        k.shot("econ-" + m.split()[-1].lower(), 0.5)
        clean(k, "markets: economies by " + m)
        check(k.p.locator(".tab.on .card .row b").first.inner_text() == "United States", f"markets: {m}: the US stands first")
    chip(k, marks[0], 1)
    k.p.locator(".tab.on .io", has_text="Germany").first.tap()
    k.p.locator(".sheet .row").nth(6).wait_for()
    k.shot("economy", 0.7)
    clean(k, "markets: one economy", ".sheet")
    k.back()
    for i, t in enumerate(("Where the world economy is heading", "New orders, before they become sales", "How US private investors feel")):
        k.p.get_by_text(t, exact=True).scroll_into_view_if_needed()
        k.p.evaluate("()=>document.querySelector('.tab.on').scrollBy(0,520)")
        k.shot(f"econ-more-{i + 1}", 0.5)
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    chip(k, "Money in and out")
    k.p.locator(".tab.on .io").nth(12).wait_for()
    k.shot("flows", 0.8)
    scrolled(k, "flows-2", 760, 0.5)
    scrolled(k, "flows-3", 1900, 0.5)
    clean(k, "markets: funds")
    for name, sel in (("Big managers", ".io"), ("Insiders", ".row"), ("Cash", ".io"), ("From abroad", ".io"), ("Futures traders", ".nr"), ("Borrowed money", ".plt")):
        chip(k, name, 1)
        k.p.locator(".tab.on " + sel).first.wait_for()
        k.shot("flows-" + name.split()[-1].lower(), 0.8)
        scrolled(k, "flows-" + name.split()[-1].lower() + "-2", 760, 0.5)
        clean(k, "markets: " + name)
        if name == "Big managers":
            k.p.locator(".tab.on .row", has_text="Berkshire").first.scroll_into_view_if_needed()
            k.p.locator(".tab.on .row", has_text="Berkshire").first.tap()
            k.p.locator(".sheet .row").nth(5).wait_for()
            k.shot("manager", 0.7)
            clean(k, "markets: one manager", ".sheet")
            k.back()
    chip(k, "Funds", 1)
    chip(k, "ICE BofA bonds")
    k.p.locator(".tab.on .nr").nth(8).wait_for()
    k.shot("credit", 0.8)
    clean(k, "markets: ICE BofA")
    n = 0
    for g in k.p.locator(".tab.on .hs").nth(1).locator(".chip").all_inner_texts():
        chip(k, g, 1)
        n += k.p.locator(".tab.on button.nr").count()
    check(n == 61, f"markets: {n} ICE BofA indexes and gaps")
    chip(k, "US and euro", 1)
    for m in ("Yield", "To worst", "Return"):
        k.tap(m, exact=True)
        k.shot("credit-" + m.split()[-1].lower(), 0.6)
        clean(k, "markets: ICE BofA " + m)
    first(k, "markets: bond returns")
    k.tap("Spread", exact=True)
    k.p.locator(".tab.on button.nr", has_text="US junk bonds").tap()
    k.p.locator(".sheet .plt svg").wait_for()
    k.shot("index", 0.8)
    for m in ("Change on a year", "Yield", "Return"):
        k.p.locator(".sheet .seg button", has_text=re.compile("^" + m + "$")).first.tap()
        k.p.locator(".sheet .plt svg").wait_for()
        k.shot("index-" + m.split()[-1].lower(), 0.6)
        clean(k, "markets: one index, " + m, ".sheet")
    k.back()


def numbers(k):
    k.tab("Numbers")
    k.p.locator(".tab.on .gauge.call").nth(9).wait_for()
    k.shot("numbers", 1.2)
    n = k.p.locator(".tab.on .gauge.call").count()
    check(n == 10, f"numbers: {n} daily calls: " + ", ".join(x.split("\n")[0] + " " + x.split("\n")[1] for x in k.p.locator(".tab.on .gauge.call").all_inner_texts()))
    clean(k, "numbers: calls")
    for i in range(4, n):
        t = k.p.locator(".tab.on .gauge.call").nth(i)
        name = t.inner_text().split("\n")[0]
        if name == "Hottest themes":
            continue
        t.tap()
        k.p.locator(".sheet .row, .sheet .pick1").first.wait_for()
        k.shot("call-" + name.split()[0].lower() + f"-{i}", 0.8)
        clean(k, "numbers: " + name, ".sheet")
        k.p.evaluate("()=>document.querySelector('.sheet .scroll').scrollTo(0,650)")
        k.shot("call-" + name.split()[0].lower() + f"-{i}b", 0.5)
        k.back()
    k.p.locator(".tab.on .gauge.call", has_text="Hottest themes").tap()
    k.p.wait_for_timeout(600)
    check(k.p.locator("nav.bar .on").inner_text().strip() == "Maps" and k.p.locator(".tab.on .chip.on").first.inner_text() == "Themes", "numbers: the hottest themes open their map")
    k.p.evaluate("()=>localStorage.setItem('jh:mapKind','\"stocks\"')")
    k.tab("Numbers")
    k.p.locator(".tab.on .chip", has_text="Key numbers").tap()
    k.p.locator(".tab.on .nr").nth(30).wait_for()
    k.shot("key", 0.9)
    n = k.p.locator(".tab.on .nr").count()
    check(n >= 38, f"numbers: {n} key numbers")
    clean(k, "numbers: key")
    for i, y in enumerate((760, 1520, 2280)):
        scrolled(k, f"key-{i + 2}", y, 0.5)
    for i in (1, 9, 16):
        k.p.locator(".tab.on .nr").nth(i).tap()
        k.p.locator(".sheet .plt svg").wait_for()
        k.shot(f"number-{i}", 0.7)
        k.tap("Change on a year", exact=True)
        k.shot(f"number-{i}-year", 0.6)
        clean(k, "numbers: " + k.p.locator(".sheet h1").inner_text().split("\n")[0], ".sheet")
        k.back()
    for name, least in (("Balance sheet", 4),):
        k.p.locator(".tab.on .hs .chip", has_text=name).tap()
        k.p.wait_for_timeout(700)
        k.shot("money-" + name.split()[-1].lower(), 0.6)
        clean(k, name)
        check(k.p.locator(".tab.on .plt svg").count() >= least, f"{name}: {k.p.locator('.tab.on .plt svg').count()} charts")
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    b = k.p.locator(".tab.on h1").bounding_box()
    t = k.c.new_cdp_session(k.p)
    for kind, x in (("touchStart", 90), ("touchMove", 200), ("touchMove", 330)):
        t.send("Input.dispatchTouchEvent", {"type": kind, "touchPoints": [{"x": x, "y": b["y"] + 190}]})
    t.send("Input.dispatchTouchEvent", {"type": "touchEnd", "touchPoints": []})
    k.p.wait_for_timeout(500)
    check(k.p.locator(".tab.on .chip.on").first.inner_text() == "Fed holdings", "numbers: a swipe turns to the page before")


def pics(k):
    """The system's best pictures: every one of every shelf is drawn by the site's own kit, and none is cut off at the side."""
    k.tab("Maps")
    k.p.locator(".tab.on .hs .chip", has_text="Pictures").first.tap()
    k.p.locator(".pic").first.wait_for()
    chips = k.p.locator(".tab.on .jev").locator("xpath=preceding-sibling::*").locator(".chip")
    for n in range(chips.count()):
        name = chips.nth(n).inner_text()
        chips.nth(n).evaluate("(e)=>e.click()")
        time.sleep(0.3)
        for i in range(k.p.locator(".pic").count()):
            x = k.p.locator(".pic").nth(i)
            x.evaluate("(e)=>e.scrollIntoView({block:'start'})")
            for _ in range(60):
                if x.get_attribute("data-state") != "waiting":
                    break
                time.sleep(0.25)
            state, page = x.get_attribute("data-state"), x.get_attribute("data-pic")
            wide = x.evaluate("(e)=>[...e.querySelectorAll('.jev-plot')].filter(p=>p.scrollWidth>p.clientWidth+2).map(p=>p.scrollWidth-p.clientWidth).join()")
            big = k.p.evaluate("()=>performance.getEntriesByType('resource').filter(r=>r.decodedBodySize>4e5).map(r=>r.name.split('/').slice(-2).join('/').split('?')[0]+' '+Math.round(r.decodedBodySize/1024)+' KB in '+Math.round(r.duration)+' ms').join(', ')")
            kb = k.p.evaluate("()=>Math.round(performance.getEntriesByType('resource').splice(0).reduce((a,r)=>a+(r.encodedBodySize||0),0)/1024)")
            k.p.evaluate("()=>performance.clearResourceTimings()")
            print(f"     picture {name} / {page}: {state}, {x.locator('.jev-card').count()} cards, {kb} KB read" + (f", wider by {wide}" if wide else "") + (f"; large: {big}" if big else ""))
            x.evaluate("(e)=>e.scrollIntoView({block:'start'})")
            k.shot(f"pic-{page.replace('/', '-')}", 0.3)
            h = x.evaluate("(e)=>e.offsetHeight")
            for m in range(1, min(4, int(h // 560) + 1)):
                k.p.evaluate("()=>document.querySelector('.tab.on').scrollBy(0,560)")
                k.shot(f"pic-{page.replace('/', '-')}-{m + 1}", 0.2)
    clean(k, "pictures")
    chips.first.evaluate("(e)=>e.click()")
    k.p.locator('.pic[data-state="drawn"]').first.wait_for()
    b = k.p.locator('.pic[data-state="drawn"] [data-ev-tbl]').first
    b.evaluate("(e)=>e.click()")
    check(k.p.locator(".jev-tb").count() == 1, "pictures: Numbers shows the table behind a picture")
    k.shot("pic-table", 0.4)


def lists(k):
    """His watchlists: red first, a list in words with its gauge and every ticker, and its name in the one search."""
    k.tab("Today")
    k.p.locator('.doors button[aria-label="All your watchlists"]').evaluate("(e)=>e.click()")
    k.p.locator(".sheet .lst").nth(20).wait_for()
    k.shot("lists", 0.9)
    check("red" in k.p.locator(".sheet .lst").first.inner_text().lower() or k.p.locator(".sheet .lst").first.locator(".flg").evaluate("(e)=>getComputedStyle(e).color") == "rgb(242, 54, 69)", "lists: the red color tag stands first")
    k.p.evaluate("()=>document.querySelector('.sheet .scroll').scrollTo(0,620)")
    k.shot("lists-2", 0.4)
    clean(k, "lists", ".sheet")
    k.p.evaluate("()=>document.querySelector('.sheet .scroll').scrollTo(0,0)")
    for i, name in ((0, "red"), (6, "pink")):
        k.p.locator(".sheet .lst").nth(i).evaluate("(e)=>e.click()")
        k.p.locator(".sheet .tkr").nth(3).wait_for()
        k.p.locator(".sheet .plt svg").first.wait_for()
        k.shot(f"list-{name}", 1.0)
        check("S&P 500" in k.p.locator(".sheet .tkr").first.inner_text(), f"list {name}: the S&P 500 stands on top")
        k.p.locator(".sheet .tkr").first.evaluate("(e)=>e.scrollIntoView({block:'center'})")
        k.shot(f"list-{name}-2", 0.4)
        k.tap("Up most", exact=True)
        k.shot(f"list-{name}-up", 0.5)
        clean(k, f"list {name}", ".sheet")
        if name == "red":
            k.tap("As you made it", exact=True)
            k.p.locator('.sheet input[aria-label="Find a ticker"]').fill("walcl")
            k.p.locator(".sheet .tkr", has=k.p.locator("small", has_text=re.compile("^WALCL$"))).first.evaluate("(e)=>e.click()")
            k.p.locator(".sheet").last.locator(".plt svg").first.wait_for()
            k.shot("list-own", 0.9)
            k.tap("Change on a year", exact=True)
            k.shot("list-own-year", 0.6)
            k.back()
            time.sleep(0.4)
        k.back()
        time.sleep(0.4)
    k.back()


def hot(k):
    """What's hot (2027-01-01: "hottest themes, hottest etfs, hottest stocks ... biggest inflows and outflows ... biggest mentions"): the block on
    Today, every list with the S&P 500 on top, and one theme."""
    k.tab("Today")
    sec = k.p.locator(".tab.on .sec:has(.wide2)")
    sec.locator(".now.mv button").nth(5).wait_for()
    for v in ("Hottest", "Money in", "Money out", "Most mentioned"):
        sec.locator(".chip", has_text=re.compile("^" + v + "$")).evaluate("(e)=>e.click()")
        sec.scroll_into_view_if_needed()
        k.shot("hot-today-" + v.split()[-1].lower(), 0.6)
        check(sec.locator(".now.mv button").count() == 6, f"today: what's hot, {v}: " + ", ".join(x.replace("\n", " ") for x in sec.locator(".now.mv button").all_inner_texts()))
        clean(k, "today: what's hot, " + v)
    sec.locator("header .lnk").evaluate("(e)=>e.click()")
    for kind, views in (("Themes", ("Hottest", "Most mentioned", "Talk jumped")), ("ETFs", ("Hottest", "Money in", "Money out", "Most mentioned")), ("Stocks", ("Hottest", "Money in", "Money out", "Most mentioned", "Talk jumped"))):
        k.p.locator(".tab.on .seg button", has_text=re.compile("^" + kind + "$")).first.evaluate("(e)=>e.click()")
        for v in views:
            k.p.locator(".tab.on .chip", has_text=re.compile("^" + v + "$")).first.evaluate("(e)=>e.click()")
            k.p.locator(".tab.on .row.io").nth(2).wait_for()
            k.shot(f"hot-{kind.lower()}-{v.split()[-1].lower()}", 0.5)
            top = k.p.locator(".tab.on .row.io").first.inner_text()
            check("S&P 500" in top or v == "Talk jumped", f"what's hot, {kind}, {v}: {k.p.locator('.tab.on .row.io').count()} rows, first {top!r}")
            clean(k, f"what's hot, {kind}, {v}")
    k.p.locator(".tab.on .seg button", has_text=re.compile("^Themes$")).first.evaluate("(e)=>e.click()")
    k.p.locator(".tab.on .chip", has_text=re.compile("^Hottest$")).first.evaluate("(e)=>e.click()")
    k.p.locator(".tab.on .row.io").nth(1).evaluate("(e)=>e.click()")
    k.p.locator(".sheet .big2").wait_for()
    k.shot("hot-theme", 1.0)
    clean(k, "what's hot: one theme", ".sheet")
    k.p.evaluate("()=>document.querySelector('.sheet .scroll').scrollTo(0,560)")
    k.shot("hot-theme-2", 0.4)
    k.back()
    time.sleep(0.4)
    k.p.locator(".tab.on .seg button", has_text=re.compile("^Stocks$")).first.evaluate("(e)=>e.click()")
    k.p.locator(".tab.on .chip", has_text=re.compile("^Most mentioned$")).first.evaluate("(e)=>e.click()")
    k.p.locator(".tab.on .row.io").nth(1).evaluate("(e)=>e.click()")
    k.p.locator(".sheet .acts .btn").first.evaluate("(e)=>e.click()")
    t = k.p.locator(".sheet .sec", has_text="Talk and heat").last
    t.locator(".plt svg").wait_for()
    t.scroll_into_view_if_needed()
    k.shot("hot-stock", 0.8)
    clean(k, "what's hot: a stock's own page", ".sheet")
    k.back()
    time.sleep(0.4)
    k.back()


def cash(k):
    """Money markets (2027-01-01: "track money markets. And have that in my desktop app and phone app")."""
    k.tab("Today")
    k.p.locator(".tab.on .doors button", has_text=re.compile("^Money$")).evaluate("(e)=>e.click()")
    k.p.locator(".tab.on .row").nth(30).wait_for()
    k.shot("cash", 0.9)
    check("S&P 500" in k.p.locator(".tab.on .card .row").first.inner_text(), "money markets: the S&P 500 stands on top")
    for i, y in enumerate((700, 1500, 2250, 3000, 3750, 4500)):
        scrolled(k, f"cash-{i + 2}", y, 0.3)
    t = clean(k, "money markets")
    check("Overnight repo" in t and "Warning signs" in t and "Money funds, in and out" in t, "money markets: rates, signs and funds")
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    k.p.locator(".tab.on .card .row", has_text="3-month bill").first.evaluate("(e)=>e.click()")
    k.p.locator(".sheet .plt svg").wait_for()
    k.shot("cash-bill", 0.8)
    k.tap("Since 1996", exact=True)
    k.tap("Change on a year", exact=True)
    k.shot("cash-bill-year", 0.6)
    clean(k, "money markets: one rate", ".sheet")
    k.back()
    time.sleep(0.4)
    k.p.locator(".tab.on .card .row", has_text="Banks borrowing at the Fed").first.evaluate("(e)=>e.click()")
    k.p.locator(".sheet .plt svg").wait_for()
    k.shot("cash-sign", 0.8)
    clean(k, "money markets: one sign", ".sheet")
    k.back()


def giants(k):
    """Fallen giants (2027-01-01: "the biggest names in sp500 with the biggest declines and also how far are they from their all time low")."""
    k.tab("Markets")
    k.p.locator(".tab.on .chip", has_text="Fallen giants").first.evaluate("(e)=>e.click()")
    k.p.locator(".tab.on .row").nth(20).wait_for()
    k.shot("giants", 0.9)
    check("S&P 500" in k.p.locator(".tab.on .card .row").first.inner_text(), "fallen giants: the S&P 500 stands on top")
    falls = [float(re.search(r"[−-]([\d.]+)%", x).group(1)) for x in k.p.locator(".tab.on .card .row.io .r b").all_inner_texts()[1:12]]
    check(falls == sorted(falls, reverse=True) and falls[0] > 30, f"fallen giants: the deepest fall first {falls[:3]}")
    scrolled(k, "giants-2", 700, 0.3)
    scrolled(k, "giants-3", 2300, 0.3)
    clean(k, "fallen giants")
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    k.p.get_by_role("button", name=re.compile("^Rank by")).first.evaluate("(e)=>e.click()")
    k.p.locator(".sheet .row, .low .row, .pk", has_text="P/S").first.evaluate("(e)=>e.click()")
    k.shot("giants-ps", 0.7)
    k.p.locator(".tab.on .card .row").nth(1).evaluate("(e)=>e.click()")
    k.p.locator(".sheet .plt svg").wait_for()
    k.shot("giants-one", 0.8)
    k.p.locator(".sheet .seg button", has_text="Under its high").evaluate("(e)=>e.click()")
    k.shot("giants-one-high", 0.6)
    k.p.evaluate("()=>document.querySelector('.sheet .scroll').scrollTo(0,800)")
    k.shot("giants-one-2", 0.5)
    k.p.evaluate("()=>document.querySelector('.sheet .scroll').scrollTo(0,1600)")
    k.shot("giants-one-3", 0.5)
    clean(k, "fallen giants: one company", ".sheet")
    k.back()


def journal(k):
    """His trading journal on made-up trades: the totals beside the S&P 500, a new trade, selling half of it, and deleting it."""
    k.tab("Today")
    k.p.get_by_role("button", name="All screens").first.evaluate("(e)=>e.click()")
    k.p.locator(".sheet button", has_text="Journal").first.evaluate("(e)=>e.click()")
    top = k.p.locator(".sheet").last
    top.locator(".card .row").nth(3).wait_for()
    k.p.wait_for_function("()=>/S&P [+−]/.test([...document.querySelectorAll('.sheet')].pop().innerText)", timeout=40000)
    k.shot("journal", 1.0)
    check("against" in top.inner_text() and "Open" in top.inner_text() and "Closed" in top.inner_text(), "journal: what the trades made beside the S&P 500")
    clean(k, "journal", ".sheet")
    top.locator(".card .row").first.evaluate("(e)=>e.click()")
    k.shot("journal-trade", 1.0)
    clean(k, "journal: one trade", ".sheet")
    k.back()
    time.sleep(0.4)
    k.tap("Add a trade")
    k.shot("journal-add", 0.8)
    clean(k, "journal: the form", ".sheet")
    k.tap("Save this trade")
    check("Type the symbol" in k.p.locator(".sheet").last.inner_text(), "journal: an empty form says what is missing")
    k.p.get_by_label("Symbol", exact=True).fill("amd")
    k.p.get_by_label("Day", exact=True).fill("2026-12-01")
    k.p.get_by_label("How many", exact=True).fill("$500")
    k.tap("Use the price of now")
    k.shot("journal-add-2", 0.5)
    k.tap("Save this trade")
    k.p.locator(".sheet .card .row", has_text="AMD").first.wait_for()
    k.shot("journal-added", 1.2)
    k.p.locator(".sheet .card .row", has_text="AMD").first.evaluate("(e)=>e.click()")
    k.tap("I sold it")
    k.shot("journal-sell", 0.8)
    k.tap("Save the sale")
    k.p.wait_for_function("()=>/closed after/.test([...document.querySelectorAll('.sheet')].pop().innerText)")
    k.shot("journal-sold", 0.8)
    k.tap("Delete this trade")
    k.tap("Press again to delete it")
    k.p.wait_for_function("()=>{const t=[...document.querySelectorAll('.sheet')].pop().innerText;return /Add a trade/.test(t)&&!/AMD/.test(t)}")
    check(True, "journal: a trade goes in, is sold and is deleted")
    k.back()


def signs(k):
    """The gauges of his S&P 500 box: each with where it stands in its own past."""
    k.tab("Numbers")
    k.p.locator(".tab.on .hs .chip", has_text="S&P 500 signs").tap()
    k.p.locator(".tab.on .nr").nth(40).wait_for()
    k.shot("signs", 0.8)
    for i, y in enumerate((700, 1500)):
        scrolled(k, f"signs-{i + 2}", y, 0.4)
    clean(k, "signs")
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    k.p.locator(".tab.on .nr").first.tap()
    k.p.locator(".sheet .plt svg").first.wait_for()
    k.shot("sign", 0.9)
    k.tap("Change on a year", exact=True)
    k.shot("sign-year", 0.6)
    clean(k, "signs: one", ".sheet")
    k.back()


def fed(k):
    """The repo market, the Fed's loans, its buying and what it owns; each page opened from its icon or its name."""
    k.tab("Today")
    k.p.locator(".tab.on .wide .chip", has_text="The Fed").tap()
    k.p.locator(".tab.on .now button", has_text="Disc. window").wait_for()
    k.p.locator(".tab.on .wide").scroll_into_view_if_needed()
    k.shot("fed-today", 0.6)
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    k.p.locator(".tab.on .doors button", has_text="Fed lending").tap()
    k.p.locator(".tab.on .io").nth(3).wait_for()
    k.shot("fed-lending", 0.9)
    t = k.p.locator(".tab.on .say").first.inner_text()
    check("lent out now" in t and k.p.locator("nav.bar .on").inner_text().strip() == "Numbers", "fed: the icon opens the lending: " + t)
    clean(k, "fed: lending")
    for i, y in enumerate((700, 1400, 2200)):
        scrolled(k, f"fed-lending-{i + 2}", y, 0.5)
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
    for n, least in (("Repo loans", 3), ("Discount window", 2), ("Dollar swaps", 1), ("Emergency programs", 1)):
        k.p.locator(".tab.on .io", has_text=n).first.tap()
        k.p.locator(".sheet .plt svg").nth(least - 1).wait_for()
        tag = n.split()[0].lower()
        k.shot("fed-" + tag, 0.9)
        clean(k, "fed: " + n, ".sheet")
        for i, y in enumerate((700, 1400)):
            k.p.evaluate(f"()=>document.querySelector('.sheet .scroll').scrollTo(0,{y})")
            k.shot(f"fed-{tag}-{i + 2}", 0.5)
        k.tap("Change on a year", exact=True)
        k.p.wait_for_timeout(400)
        check(k.p.locator(".sheet .plt svg").count() >= least, f"fed: {n}, {k.p.locator('.sheet .plt svg').count()} charts")
        if n == "Emergency programs":
            k.p.locator(".sheet .io", has_text="Bank Term Funding").tap()
            k.p.locator(".sheet").nth(1).locator(".plt svg").first.wait_for()
            k.shot("fed-program", 0.7)
            k.back()
        k.back()
    chip(k, "Repo and SOFR")
    k.p.locator(".tab.on .plt svg").nth(6).wait_for()
    k.shot("fed-repo", 0.9)
    check(k.p.locator(".tab.on .io").count() == 8, "fed: eight jumps of the last year, " + k.p.locator(".tab.on .io").first.inner_text().replace("\n", " "))
    clean(k, "fed: repo")
    for i, y in enumerate((600, 1300, 2000, 2700, 3400)):
        scrolled(k, f"fed-repo-{i + 2}", y, 0.5)
    chip(k, "Fed buying")
    k.p.locator(".tab.on .plt svg").nth(1).wait_for()
    for n in ("Bought", "At auctions", "By the Treasury"):
        k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,0)")
        k.tap(n, exact=True)
        k.p.locator(".tab.on .plt svg").first.wait_for()
        tag = "fed-buy-" + n.split()[-1].lower()
        k.shot(tag, 1.0)
        clean(k, "fed: buying, " + n)
        check(k.p.locator(".tab.on .say").count() == 1 and k.p.locator(".tab.on .row").count() > 5, f"fed: {n}: " + k.p.locator(".tab.on .say").inner_text())
        scrolled(k, tag + "-2", 700, 0.5)
    chip(k, "Fed holdings")
    k.p.locator(".tab.on .nr").nth(3).wait_for()
    k.shot("fed-held", 0.9)
    clean(k, "fed: holdings")
    for g in ("Treasuries by kind", "Treasuries by time left", "Mortgage bonds"):
        chip(k, g, 1)
        check(k.p.locator(".tab.on .nr").count() >= 4, f"fed: {g}, {k.p.locator('.tab.on .nr').count()} lines")
    chip(k, "Treasuries by kind", 1)
    k.p.locator(".tab.on .nr").nth(1).tap()
    k.p.locator(".sheet .plt svg").nth(1).wait_for()
    k.shot("fed-held-one", 0.8)
    clean(k, "fed: one holding", ".sheet")
    k.back()
    k.tab("Markets")
    chip(k, "ICE BofA bonds")
    k.p.locator(".tab.on .lad button").nth(6).wait_for()
    k.shot("ice-rating", 0.7)
    scrolled(k, "ice-rating-2", 420, 0.5)
    k.tap("Maturity", exact=True)
    k.p.wait_for_timeout(300)
    check(k.p.locator(".tab.on .lad button").count() == 6, "ice: six maturities on the ladder")
    chip(k, "Gaps between them", 1)
    check(k.p.locator(".tab.on .nr").count() == 13, f"ice: {k.p.locator('.tab.on .nr').count()} gaps")
    scrolled(k, "ice-gaps", 760, 0.5)
    k.p.locator(".tab.on .nr").nth(7).tap()
    k.p.locator(".sheet .plt svg").first.wait_for()
    k.shot("ice-gap", 0.6)
    clean(k, "ice: a gap", ".sheet")
    k.back()
    k.p.evaluate("()=>document.querySelector('.tab.on').scrollTo(0,420)")
    k.p.locator(".tab.on .lad button").first.tap()
    k.p.locator(".sheet .row.cl.mut").wait_for()
    k.p.evaluate("()=>document.querySelector('.sheet .row.cl.mut').scrollIntoView()")
    k.shot("ice-years", 0.6)
    k.back()


def news(k):
    k.tab("News")
    k.p.locator(".hl").first.wait_for(timeout=40000)
    k.shot("news", 2.5)
    n = k.p.locator(".hl").count()
    check(n >= 8 and k.p.locator(".hl .bs button").count() >= n, f"news: {n} headlines, each beside its market")
    check(sum("%" in x or "+" in x or "−" in x for x in k.p.locator(".hl .bs button").all_inner_texts()) >= n * 0.6, "news: the markets show how far they went")
    scrolled(k, "news-2", 900)
    k.p.locator(".tab.on .chip").nth(1).tap()
    k.shot("news-one", 0.8)
    k.p.locator(".hl .t").first.tap()
    k.p.wait_for_timeout(300)
    check(k.p.evaluate("()=>((window.__opened||[]).slice(-1)[0]||{}).url||''").startswith("https://"), "news: a headline opens its article")


def ready(k):
    k.tab("Today")
    k.p.get_by_label("Post a chart to X").tap()
    k.p.locator(".rp").first.wait_for()
    k.shot("ready", 1)
    n = k.p.locator(".rp").count()
    check(n >= 8, f"share: {n} charts ready to post")
    scrolled(k, "ready-2", 800)
    for i in (0, 2, 3, 5):
        k.p.locator(".rp").nth(i).tap()
        k.p.locator(".sheet img.shot").wait_for()
        k.shot(f"post-{i}", 0.8)
        k.back()
    k.p.locator(".rp").first.tap()
    k.p.locator(".sheet img.shot").wait_for()
    k.p.get_by_label("Your words").fill("Demand holds up.")
    k.p.locator(".sheet .btn.x").tap()
    k.p.wait_for_timeout(400)
    sent = k.p.evaluate("()=>(window.__shared||[]).slice(-1)[0]")
    check(sent and sent["text"] == "Demand holds up." and sent["bytes"] > 20000, f"share: the phone's list gets the picture and his words ({sent and sent['bytes']} bytes)")
    k.back()
    # Khalid, 2027-01-01: "post charts directly on x and chat about them": what he sent is listed, each with its way back to X
    k.tap("My posts")
    k.p.locator(".xq").first.wait_for()
    k.p.get_by_label("Your X name").fill("@someone")
    k.tap("Save", exact=True)
    k.p.wait_for_timeout(300)
    k.tap("Open it and reply")
    url = k.p.evaluate("()=>((window.__opened||[]).slice(-1)[0]||{}).url||''")
    check("from%3Asomeone" in url and "Demand%20holds%20up" in url, f"my posts: the button finds his post on X ({url})")
    k.tap("Replies to you on X")
    check(k.p.evaluate("()=>((window.__opened||[]).slice(-1)[0]||{}).url||''") == "https://x.com/notifications/mentions", "my posts: replies to him open on X")
    k.shot("my-posts", 0.6)
    k.tap("To post")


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
    k.p.locator(".sheet .tab3", has_text="Unemployment rate").wait_for()
    k.p.wait_for_timeout(1500)
    k.shot("release")
    if k.p.locator(".gs .pick").count():
        was = k.p.locator(".gs .pick b").inner_text()
        k.p.get_by_label("Higher").tap()
        mine = k.p.locator(".gs .pick b").inner_text()
        k.tap("Lock it in")
        k.p.locator(".gs").scroll_into_view_if_needed()
        k.shot("guess", 0.5)
        check(mine != was and mine in k.p.locator(".gs").inner_text() and "Locked in" in k.p.locator(".gs").inner_text(), f"calendar: his own guess is kept ({was}, he says {mine})")
    else:
        check(False, "calendar: a coming release takes a guess")
    check(k.p.locator(".tab3 tbody tr").count() == 4 and k.p.locator(".sheet canvas").count() == 1, "calendar: a release opens with its figures and its record")
    k.back()
    k.p.locator(".strip button").first.tap()
    k.shot("calendar-back", 1.2)
    for f in ("All US", "World", "Earnings", "Dividends", "Splits", "New listings"):
        k.p.locator(".calhead .chip", has_text=f).tap()
        k.p.wait_for_timeout(2500 if f in ("Earnings", "Dividends") else 500)
        k.shot("calendar-" + f.split()[0].lower(), 0.8)
        check(k.p.locator(".day").count() >= 1, f"calendar: {f}, {k.p.locator('.day').count()} days")
        clean(k, "calendar: " + f)
    k.p.locator(".calhead .chip", has_text="Big ones").tap()
    k.p.wait_for_timeout(600)
    k.p.locator(".rel", has_text="Weekly jobless claims").tap()
    k.p.wait_for_timeout(1200)
    k.shot("release-out")
    k.p.locator(".sheet .btn.gold").tap()
    k.p.wait_for_timeout(3000)
    k.p.wait_for_function("()=>document.querySelector('.quote .v')&&!document.querySelector('.plot .wait')", timeout=30000)      # the figures come over the air: now and then they take longer
    k.p.wait_for_timeout(1000)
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
    k.tap("Coppock curve (Copp)")
    k.back()
    k.shot("chart-copp", 1.5)
    k.tap("Style")
    k.tap("Z-score vs own history", exact=True)
    k.back()
    k.shot("chart-zscore", 1.5)
    k.tap("Style")
    k.tap("Invert scale")
    k.back()
    k.shot("chart-inverted", 1.5)
    k.tap("Style")
    k.tap("Invert scale")
    k.back()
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
    # "make sure i can edit the name and once i do.it shoild change it even in my watchlist" (his words, 2026-12-28): given on a list page,
    # kept at the door, shown here on the chart, in the search and on the colors
    k.p.evaluate("""()=>localStorage.setItem('jh:names', JSON.stringify({v:1,m:{'t:NASDAQ:NVDA':{n:'My chip leader',at:Date.now()},'l:c:red':{n:'Danger',at:Date.now()}}}))""")
    k.p.reload()
    time.sleep(2)
    k.bars()
    k.tab("Today")
    k.p.locator(".tab.on .doors button", has_text="Danger").wait_for(timeout=30000)
    k.shot("names-colors")
    k.tab("Chart")
    k.p.locator(".ch .sy small", has_text="My chip leader").wait_for(timeout=30000)
    check(k.p.locator(".ch .sy b").inner_text().strip() == "NVDA", "chart: his own name stands under the ticker, the ticker stays")
    k.shot("names-chart")
    k.p.locator(".ch .sy").tap()
    k.p.get_by_role("textbox", name="Search").fill("chip leader")
    k.p.locator(".sheet .row", has_text="My chip leader").first.wait_for(timeout=20000)
    check("NVDA" in k.p.locator(".sheet .row", has_text="My chip leader").first.inner_text(), "search: his own name finds the ticker")
    k.back()
    k.p.evaluate("()=>localStorage.removeItem('jh:names')")
    k.p.reload()
    time.sleep(2)
    k.bars()
    k.tab("Chart")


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
    for t in ("Today", "Maps", "Numbers", "News"):
        k.tab(t)
        k.p.wait_for_timeout(1500)
        check(len(k.p.locator(".tab.on").inner_text()) > 40, f"no signal: {t} still says something")
        k.shot("nosignal-" + t.lower())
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
    for t in ("Today", "Calendar", "Share", "Chart"):
        k.tab(t)
    k.p.wait_for_timeout(9000)
    check(k.p.locator(".plot .wait").count() == 0 and "AMD" in k.p.locator(".ch .sy").inner_text(), "slow signal: the chart still comes")
    now = k.p.evaluate("()=>{const b=window.__chart.bars,l=b[b.length-1];return [l.close,l.low,b[b.length-2].close,window.__chart.shapes.length]}")
    check(abs(now[0] / now[2] - 1) < 0.25 and now[3] == 0, f"one stock's price and drawings never land on another's chart ({now})")
    k.c.unroute("**/_jh/**")


def share(k):
    k.tab("Chart")
    k.p.wait_for_timeout(1500)
    k.tap("Post to X", exact=True)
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


def small(k):
    """Nothing written on a screen is cut, and nothing to press is smaller than a thumb."""
    for t in ("Today", "Calendar", "Maps", "Numbers", "News", "Share", "Chart"):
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
    check(k.p.locator("nav.bar button").all_inner_texts() == ["Feed", "Chart", "You"], f"{who}: a member has only Feed, Chart and You")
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
    k.tap("Post to X", exact=True)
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
    k.tab("Today" if k.who == "owner" else "You")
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


SITE = ["compare-graphs.html#r=1y&g=px%3A%5EGSPC&g=sr%3AFRED%3AWALCL", "compare-graphs.html", "macro-maps.html", "market-calendar.html", "trade-journal.html", "fund-screener.html", "indicator-screener.html", "news-flow.html", "filing-words.html", "ai-progress.html", "barometers.html"]


def site(b):
    """The pages of the site that the app opens, as the app opens them (its key, the owner's cookie), on a screen of his phone's size."""
    import os
    c = b.new_context(viewport={"width": 384, "height": 720}, device_scale_factor=2, is_mobile=True, has_touch=True, timezone_id="America/Chicago", user_agent="Mozilla/5.0 (Linux; Android 14; SM-S911U) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Mobile Safari/537.36")
    c.add_cookies([{"name": "__Secure-jh_door", "value": os.environ["JH_COOKIE"], "domain": "justhodl.ai", "path": "/", "secure": True, "httpOnly": True, "sameSite": "Lax"}])
    ours = re.compile(r"^https://(?:(?:www\.|api\.)?justhodl\.ai|justhodl-(?:data|ai)-proxy\.raafouis\.workers\.dev)(?=[/?#]|$)", re.I)
    c.route("**/*", lambda r: r.continue_(headers={**r.request.headers, "x-jh-app": os.environ["JH_APP"]}) if ours.match(r.request.url) else r.continue_())
    for i, u in enumerate(SITE):
        g = c.new_page()
        name = f"site-{i:02d}-{u.split('.')[0]}"
        g.goto("https://justhodl.ai/" + u, wait_until="domcontentloaded", timeout=45000)
        g.wait_for_timeout(9000)
        g.screenshot(path=str(OUT / f"{name}.jpg"), type="jpeg", quality=80)
        g.evaluate("()=>window.scrollTo(0,640)")
        g.wait_for_timeout(700)
        g.screenshot(path=str(OUT / f"{name}-2.jpg"), type="jpeg", quality=80)
        wide = g.evaluate("()=>Math.max(document.documentElement.scrollWidth,document.body.scrollWidth)-innerWidth")
        check("Continue with Google" not in g.inner_text("body"), f"site: {u.split('#')[0]} opens for its owner")
        check(wide <= 2, f"site: {u.split('#')[0]} fits the phone's width (wider by {wide})")
        g.close()


with sync_playwright() as p:
    b = p.chromium.launch(args=["--enable-features=OverlayScrollbar"])
    if only == "site":
        try:
            site(b)
        finally:
            b.close()
        print("PROBLEMS" if bad else "all good", *bad, sep="\n")
        sys.exit(1 if bad else 0)
    try:
        o = owner(b)
        if only in ("", "owner", "first"):
            owner(b, (360, 720), "small", "calendar small", "Asia/Tokyo")    # a narrow phone whose clock stands elsewhere: the app speaks Central time all the same
        if only in ("", "people"):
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
