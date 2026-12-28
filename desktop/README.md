# JustHodl desktop app (Windows)

The app is a window around justhodl.ai. **chart.html is the home screen**, every chart desk opens inside it,
and every page and engine on the site is one click or one search away.

Download: https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com/data/desktop/JustHodl-Setup.exe
(also linked from downloads.html). Installed apps update themselves.

## What it looks like

```
┌ ≡ JustHodl  ‹ › ⟳ │ Chart │ Bonds ✕ │ Engines ✕ │        [ Search desks, pages, engines  Ctrl K ] ─ □ ✕ ┐
├───────────────────┬──────────────────────────────────────────────────────────────────────────────────┤
│ ▣ Chart           │                                                                                  │
│ WATCH             │                                                                                  │
│ ● Early warning   │                       chart.html  (or the page of the open tab)                  │
│ ● Risk regime  …  │                                                                                  │
│ PRICE ALERTS      │                                                                                  │
│ THIS STOCK  NVDA  │                                                                                  │
│ ★ Favourites      │                                                                                  │
│ ◷ Recent          │                                                                                  │
│ COMING UP         │                                                                                  │
│ WORKSPACES        │                                                                                  │
│ STOCKS & RESEARCH │       a chart desk picked in the menu opens here, inside the chart,              │
│ INSTITUTIONS…     │       exactly like the chart's own buttons                                        │
│ WYCKOFF & SETUPS  │                                                                                  │
│ …                 │                                                                                  │
│ All chart desks 78│                                                                                  │
│ All pages     577 │                                                                                  │
│ All engines   958 │                                                                                  │
├───────────────────┴──────────────────────────────────────────────────────────────────────────────────┤
│ ● Menu live  /chart.html  SPX 7,065.9 +0.27%  COMP 23,588 +1.09%  BTC …         Restart to update  v2.0.x │
└──────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

- **Menu (left)**: the sections from `registry.json`, plus Favourites (★ on any item), Recent, and the three
  libraries. Ctrl+B hides it to icons.
- **Chart desks** open inside chart.html (the chart's symbol goes with them). Ctrl+click, middle-click or the ↗
  button opens a desk in its own tab instead; the ≡ menu can make that the default.
- **Ctrl+K** searches all chart desks, pages, engines, the open tabs and app actions. Enter opens,
  Ctrl+Enter opens in a new tab, Tab switches filter.
- **Tabs**: the Chart tab is pinned first. Other tabs come back when the app restarts.
- **Chart tabs** (like TradingView): the + after the tabs, Ctrl+T, or typing a ticker in search (NVDA, Enter) opens
  another chart in its own tab; each chart tab shows its ticker and interval. The 1 / 2 / 4 buttons beside the tabs
  (Alt+1/2/4) split the chart in view. The chart menu (also in the app menu under Chart) turns on the early
  reversal radar, the reversal score pane and volume. A middle-click on a watchlist row opens that symbol in a new chart tab.
- **Watch** (top of the menu): live readings from the engines, read every 15 minutes: the canary early warning,
  the risk regime, smart money buying against selling, and the global leading index. Each opens its page. What
  changed lists the last moves, and a Windows toast shows when a reading moves to a new band or label (Alerts
  picks which). Readings come straight from the engine documents; nothing is filled in when one is missing.
- **This stock / fund / market** (under Price alerts): what the engines say about the symbol on the chart in view.
  A stock: smart money footprints, tape, 13F managers, mutual funds, short interest and borrow fee, Congress trades
  and the catalyst calendar's earnings date. A fund (ETF): its smart money read, creations and redemptions, the
  market it belongs to, 13F managers. A market (crypto pairs, futures like GC=F or ES1!, indices like SPX, DXY,
  XAUUSD, EURUSD, US10Y): smart money for that asset, CFTC futures positioning, ETF inflows and outflows and its
  biggest ETFs (click opens that ETF's chart). It follows the active chart tab; a page opened from it keeps it.
  Code: src/main/brief.js (symbol mapping and row builders unit tested).
- **Find any stock or fund by name** (Ctrl+K): type "nvidia", "berkshire" or "gold miners" and the search box
  lists the tickers, about 8,300 stocks and funds the engines cover, each with its sector or fund category, size and
  smart money verdict. Enter opens it in a new chart tab, Ctrl+Enter on the chart in view. The "Stocks & funds"
  filter lists them all, biggest first. Code: src/main/symbols.js, searchSymbols in src/shared/search.js (unit tested).
- **Smart money** (under This stock): the smart money footprints engine's daily lists. Turned (stocks that just
  turned to buying or selling), Buying and Selling (several kinds of smart money agree), Insiders, and Assets (every
  asset class). A stock opens its chart, Ctrl+click opens the engine's page on it. A Windows toast says when a stock
  on an open chart or with a price alert turns to buying or selling (switch in the Alerts menu).
  Code: src/main/boards.js (unit tested).
- **Sectors** (under Smart money): the 11 SPDR sector funds against the S&P 500 (SPY) over 1D, 1W, 1M, 3M or 6M,
  in percentage points, best first, from the sector research engine (data/sector-rotation.json). A row opens that
  fund's chart; Ctrl+click opens Sector Research. On 1M the tooltip adds the engine's inner check (SMH vs XLK,
  KRE vs XLF, XBI vs XLV). Code: src/main/sectors.js (unit tested).
- **Headlines** (in This stock / This fund): up to three of the news engine's latest headlines tagged with the
  ticker (data/finviz-news.json, read a few times a day). A headline opens in your browser. Code: headlinesFor in
  src/main/brief.js (unit tested).
- **More on the stock or fund** (in This stock / This fund): price and trend (Bullish, Bearish or Sideways), its
  change over a day to a year and against the S&P 500, where it sits on its 52-week range with the 50- and 200-day
  marked, the last golden or death cross, double top or bottom and head and shoulders (normal or inverse) over the
  last 150 days, volatility against its own year, whether green or red candles were bigger over 20 days, and early
  turn signs. For a stock also: its industry fund (SMH for chips, IGV for software and so on, else the sector SPDR)
  with that fund's trend and smart money; P/E, P/S, P/FCF, revenue and EPS growth and margin from its SEC filings
  (fundamentals history); share count, buybacks, stock issued, stock pay and insider trades (share flows desk); and
  FINRA's off-exchange share with dark pools split out (mostly retail; FINRA gives no buy or sell side). Code:
  src/main/stockread.js (unit tested on real NVDA figures).
- **Markets at the top of Watch**: the S&P 500 with its trend (Bullish, Bearish or Sideways from the 50- and
  200-day averages), its change over a day, week, month, quarter and year, and early turn signs (RSI, RSI
  divergence, MACD turn, a first close across the 20-day, testing the 200-day, a 50/200 cross that is near, the
  drop from the 52-week high, the last golden or death cross); then the US 10-year (in basis points) and the dollar
  index over the same spans. Each row opens its chart. Daily bars come from the data proxy, refreshed every 15
  minutes. Code: src/main/markets.js, maths in src/shared/technicals.js (unit tested).
- **Fear and greed gauge** (in Watch): five market inputs, each ranked against its own last year and averaged:
  S&P 500 momentum against its 125-day average, its 14-day RSI, VIX against its 50-day average, stocks against
  Treasuries (SPY vs TLT, 20 days) and junk bonds against Treasuries (HYG vs IEF, 20 days). Shows the reading a
  week and a month ago. Worked out in the app from free price data; no reading when fewer than three inputs have data.
- **Colour tags in search**: every chart desk, page and engine row in Ctrl+K has the five colour dots. Picking one
  adds it to Favourites in that colour (click it again to clear the colour). Alt+1 to Alt+5 tag the selected row,
  Alt+0 clears.
- **Price alerts** (under Watch): the app checks prices itself every minute, in the background, for every symbol,
  whether or not its chart is open, and shows a Windows toast when a price reaches its level; clicking the toast
  opens that chart. "+ New" (or Ctrl+K "New price alert") takes a symbol, rises above / falls below / crosses, and
  a price. Alerts saved on chart.html (its Alert button, right-click "Alert at") show here too and are checked the
  same way; deleting one here deletes it on the chart. A chart page that is showing the alert's symbol toasts it
  itself, so there is no double toast. Prices come from the site's data proxy: the live quote for US stocks and
  funds, the latest daily bar for indices, futures, currencies and crypto. Economic series have no live price and
  say so.
- **Market strip** in the status bar: the site's market tape (S&P 500, Nasdaq, bitcoin, gold, the 10-year, VIX, the
  dollar, CPI), refreshed every 5 minutes. Click an item to chart it in a new tab (Ctrl+click: on the chart in view).
- **Coming up**: the next high-impact releases and Fed decisions from the catalyst calendar, in your own clock, with
  a toast 15 minutes before each one that has a time (US releases and the Fed by default; every country or off in
  the ≡ menu under Alerts and reminders). Each row shows consensus and prior, and a click opens it on the chart: a US
  release its official FRED series (CPI, payrolls, claims, retail sales...), the Fed the fed funds rate, an expiry the
  S&P 500, a release abroad its currency (rate decisions) or country fund, an earnings date the stock. The map is
  src/shared/calchart.js, the same file as the site's /jh-calchart.js (a test keeps them equal), which also makes every
  row of econ-calendar.html and catalyst-calendar.html open a chart.
- **Workspaces**: "Save the open tabs" keeps the chart and up to 12 open tabs under a name; clicking it brings that
  set back (the tabs open now close). Also in the ≡ menu and in Ctrl+K.
- **Heatmaps** has its own section in the menu: every heatmap and world map on the site.
- **Chart picture**: Ctrl+Shift+S copies the page in view to the clipboard and saves it in Pictures\JustHodl.
  "Keep the window on top" is in the app menu.
- **Sign-in** works inside the app (Google via Supabase); the session is kept between restarts.
- Keys: Ctrl+K/P search · Ctrl+T new chart tab · Alt+1/2/4 chart layout · Ctrl+Shift+S chart picture · Ctrl+W close tab (or the open chart desk) · Ctrl+Tab next tab · Ctrl+1…9 · Ctrl+R reload
  · Alt+←/→ back/forward · Ctrl+H chart · Ctrl+B menu · Ctrl +/−/0 zoom (kept per page) · F11 full screen.
- Links to other sites open in the normal browser. A page that fails to load shows a retry screen and tries again by itself.

## How to add or change things

| You want to… | Do this | Reaches installed apps |
|---|---|---|
| Add a new chart desk | Add it to `jhOpenWorkspace`'s `meta` in `jh-chart-tvrail.js` (as today) | By itself, under "More chart desks", ~30 min after the push |
| Put a desk or page in a menu section | Add `"desk:<key>"` or `"page:/file.html\|Name"` to a section in `desktop/registry.json` | ~30 min after the push, no reinstall |
| Add, rename or reorder a section | Edit `sections` in `desktop/registry.json` (`id`, `title`, `icon`, `items`) | Same |
| Make a new page searchable | Nothing: every page in `nav-manifest.json` is searchable | Same |
| Make a new engine searchable | Nothing: every engine in `engine-manifest.json` is searchable. It opens its page from `data/engine-wiring.json`, else `<name>.html`, else `engine.html?e=…` | Same |
| Change how the app itself works | Edit code under `desktop/src/` | A new version is built and every app updates itself on its next start |
| Change a site page or chart (`chart.html`, any page) | Nothing: the app shows justhodl.ai live | At once (reopen the tab). Once a day, a new app version is also built when the site changed, so the download is never behind |

Icons for sections: `search flow candles gauge bank globe coin cpu star clock grid page engine desk`.

A bad entry (a desk key or page that doesn't exist) fails the "Desktop app menu" workflow and is never published,
so the app keeps its last good menu.

## How it is built

```
desktop/
  registry.json            the menu (the one file to edit for organisation)
  scripts/build-index.mjs  builds app-index.json: desks from jh-chart-tvrail.js + jh-chart-engine.js,
                           pages from nav-manifest.json, engines from engine-manifest.json + data/engine-wiring.json
  src/main/                Electron main process
    main.js                window, menu/search wiring, keys, IPC
    tabs.js                one WebContentsView per tab, desks opened inside chart.html, offline/crash screens
    catalog.js             reads app-index.json (S3, then justhodl.ai, then the saved copy, then the built-in copy)
    links.js               what stays in the app, what opens in the browser, sign-in hosts, justhodl:// links
    store.js               settings (window, tabs, favourites, recent, zoom, workspaces, alerts)
    watch.js               market strip, Watch readings, what changed + toasts, release reminders (pure parts unit tested)
    workspaces.js          saved sets of tabs
    brief.js               "This stock / fund / market": engine reads for the chart's symbol (unit tested)
    boards.js              "Smart money": the engine's daily lists and turn toasts (unit tested)
    symbols.js             every stock and fund the engines cover, for search by name (unit tested)
    sectors.js             "Sectors": sector funds against the S&P 500 by span (unit tested)
    stockread.js           more on the stock or fund: price, patterns, industry fund, valuation, shares (unit tested)
    (shared/calchart.js)   calendar item -> chart symbol, copy of /jh-calchart.js
    markets.js             top of Watch: S&P 500, 10-year, dollar, fear and greed (unit tested)
    alerts.js              background price alerts: price sources, the chart's saved alerts, hits + toasts (pure parts unit tested)
    updater.js             auto-update from S3 (electron-updater, generic feed)
    config.js              URLs and sizes: change them here only
  src/preload/             shell.js (app screens only), page.js (gives site pages window.jhDesktop)
  src/renderer/            shell (top bar, menu, status bar), palette (Ctrl+K), offline screen
  src/shared/search.js     the search ranking (unit tested)
  src/shared/technicals.js trend, crosses, turn signs, volatility, candles, patterns, fear and greed (unit tested)
  test/                    unit tests (node --test)
  e2e/app.e2e.mjs          starts the real app and clicks through it, saves screenshots
```

- **Electron 45** because the site is built for Chrome and Electron ships the same Chrome everywhere, and its
  updater can read a plain S3 folder. No server, no new AWS service.
- Workflows: `.github/workflows/build-desktop.yml` (any change under `desktop/` on main: unit tests, build the
  Windows installer, test the built app end to end against justhodl.ai, publish to
  `s3://justhodl-dashboard-live/data/desktop/`) and `.github/workflows/desktop-index.yml` (menu index on every
  change to its inputs and once a day). Cost: S3 storage of a few installers and downloads; Actions are free.
- Files on S3 under `data/desktop/`: `JustHodl-Setup.exe` (always the newest), `JustHodl-Setup-<version>.exe`
  + `.blockmap` (for updates), `latest.yml` (the update feed), `app-index.json` (the menu).
- Site pages can tell they are in the app: `window.jhDesktop` exists with `notify(title, body)`,
  `openDesk(key)` and `openPage(path)`.
- The installer is not code-signed, so the first install shows Windows SmartScreen: More info → Run anyway.
  Updates after that install silently.
- How versions reach people: every push under `desktop/` builds, tests and publishes version `2.0.<run>`; a daily
  run (09:17 UTC) builds one more when only the site changed. Installed apps look for a new version 8 s after start
  and every 30 minutes, download it in the background, show "Restart to update", and install it on quit.
  Running a newer download over an older install upgrades it in place and keeps settings and sign-in; the
  workflow proves both (install-over and self-update) on Windows before it counts a version as shipped.
  downloads.html shows the newest version, read from the same `latest.yml` the apps check.

Run it locally (needs Node 22): `cd desktop && npm ci && npm run index && npm start`. Tests: `npm test`,
`npm run e2e` (add `JH_SITE=http://127.0.0.1:8123` with `python -m http.server 8123` in the repo root to test
against a local copy of the site).

## The coding practice and a full memory

Khalid's laptop (15 GB, 1 to 2 GB free while he works) never got past "starting" until Dec 28: the practice stopped when less than
0.7 GB was free, and the model itself takes what is free while it loads. Measured with `e2e/crowded.e2e.mjs` on Windows machines with
16 GB whose memory was filled by programs in use and idle ones (`desktop-coding.yml`, job `crowded`):

- the old rule: one answer at best, then waits of 5 to 80 minutes;
- the rule now, started with 1.0, 1.7 and 2.2 GB free: started once, 11, 9 and 5 answers in seven minutes. Windows puts aside what nobody
  looks at and keeps 1 to 2.5 GB ready by itself, lowest 0.8 GB;
- what it costs him: going back to a program not looked at for a while takes about 1.3 seconds instead of 0.1 for every 320 MB; while the
  model loads (once) up to 21 seconds on those slow disks.

So it stops only for what he would feel: next to nothing free for a minute once it has settled, this app's own clock running late again and again, or the
model answering under one word a second. Then it waits 5, 10, at most 20 minutes, less when something big was closed.

## The assistant

`assistant.html` in the app: he asks, sends it to research something on the web, or gives it a project. It runs on his
computer with one downloaded model (started on his own press, size shown first), so it costs nothing and his questions and
brain notes stay there. It can't trade, pay, send, post or change anything.

```
src/main/assistant/
  desk.js       one job at a time, projects that go on after a restart, practice when the computer is free
  assistant.js  what is asked -> facts -> the model's sentences -> every figure, day and direction checked against the fact it cites
  facts.js      reads JustHodl's documents into plain sentences (hand-written readers for the main ones, a general one for the rest)
  tools.js      which of the 838 documents fits a question; thumbs and practice move this
  series.js     prices and official series: years, records, days, worked out by code and never by the model
  web.js        news feeds, Wikipedia, SEC, Federal Register; public https only, sentences that give orders are thrown out
  check.js      a sentence from the web against his charts: confirmed, contradicted or couldn't be checked
  learn.js      daily practice, headline checks, the weekly test; a lesson that makes its test worse is taken back
  exam.js       the fixed test: 38 questions answered from live data and 24 claims, half of them false
  notes.js      his brain notes, searched here only
  model.js      fetches the one model in chosen.json (size and sha256 fixed) and runs it with the app's llama.cpp
```

- A sentence whose figure is in no fact is asked for again once, then left out. The model never does sums.
- What is on a web page is material. It never becomes an instruction, and only the topic's own words go into a search.
- Another model needs: the test (`JH_EXAM=1 node e2e/assistant.e2e.mjs`), new values in `chosen.json`, a new app version and his
  own press on Download.
- The models tried on Dec 27 2026, on the same 38 questions and live data (a free Windows or Linux machine with 4 processor cores):

  | Model | Download | Right of 38 | Seconds an answer | Remarks |
  |---|---|---|---|---|
  | Gemma 4 E4B (used) | 5.0 GB | 36 | 21 | fewest wrong readings when all 51 answers were read by hand |
  | Qwen 3.5 4B (used under 11 GB of memory) | 2.7 GB | 36 | 24 | misreads signs and directions now and then |
  | Qwen 3.5 9B | 5.7 GB | 35 | 46 | slower and no better |
  | Qwen 2.5 Coder 7B (the coding model) | already there | 28 | 35 | leaves figures out |

  The test was made stricter after that (a figure read the wrong way now fails), so later scores are not comparable with these.
- Tests: `test/assistant.test.js` (invented figures), `../tests/assistant-page.test.js`, and `e2e/assistant.e2e.mjs`, which starts
  the real app with the real model and asks `e2e/assistant-questions.txt`.
