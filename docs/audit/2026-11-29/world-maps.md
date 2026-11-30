# The world map on eleven more pages (2026-11-29)

Khalid, 2026-11-29 13:17 ET: "i really liked the world map it made the data a lot easier to digest and understand. what
other engines in my system should we add it to to enhance them?" - and at 13:21 ET, of the nine suggested: "add it to
all these".

## What was built

One shared kit and one adapter per desk, so every map behaves the same way.

- `jh-world-map.js` (UMD `JHWorldMap`, carries `jh-reskin-skip`): the outlines of Global Markets and the Dollar desk
  (`assets/cds-world.json`), 231 countries by code, two letters and the names sources use, layers / windows / modes, a
  country's sheet, boards that open whole, a table of every country sorting both ways with CSV, two palettes, five
  views, "Hide the map" (remembered), deep links `?map=&mw=&mm=&mv=&mc=`. Dots for ports and chokepoints
  (`model.dots`), a layer of dots only (`dotsOnly`), a place for a desk's own chooser (`model.pick`) and `setModel`.
- `jh-world-map-desks.js` (UMD `JHWorldMapDesks`): a page asks with
  `<section data-jwm-desk="KEY" data-jh-chrome="1">` and the two scripts; `boot()` fetches the desk's documents and
  mounts. A desk can instead read the page's own rendered table (`desk.page`) or start asynchronously (`desk.start`).

| # | Page | Desk key | Reads | Engine added |
|---|---|---|---|---|
| 1 | global-cycle.html, global-recession.html | cycle, recession | data/global-business-cycle.json, data/global-recession.json, data/oecd-cli.json | none |
| 2 | global-flow-desk.html | flows | data/global-flow-map.json | none |
| 3 | capital-inflows.html | capital | data/capital-inflows-countries.json | justhodl-capital-inflows-countries (23:41 UTC) |
| 4 | port-cargo.html, physical-trade.html | trade, physical | data/trade-map.json | justhodl-trade-map (13:10 UTC) |
| 5 | data.html | worlddata | data/world-data/index.json, list.json, {wb,imf}/<id>.json | justhodl-world-data (04:40 UTC) |
| 6 | geo-risk.html | georisk | the page's own table (no second download of the 8 MB document) | none |
| 7 | bis-crossborder.html, eurodollar.html | bis, eurodollar | data/bis-crossborder.json | none |
| 8 | global-macro.html | macro | data/global-macro.json | none |
| 9 | dollar-indexes.html (the Dollar map) | layer `cot` of jh-dollar-map.js | data/cot-desk.json, read when the layer is chosen | none |

No existing engine was edited. The research engines (global recession, capital inflows, port cargo, PortWatch,
geopolitical news) are shown under their own labels and never a figure they withhold: the recession map carries the
legacy score as "diagnostic output, not a probability"; the geo map draws headline counts and ranks nothing.

## The three engines

Each reads the bucket only, asks no provider, starts no engine, writes only when its content changed, and was run once
by hand at first light (disclosed to Khalid).

- **justhodl-capital-inflows-countries** 1.0.0 (1024 MB, 180 s): reads the Treasury file the capital-inflows research
  engine keeps (`data/evidence/tic/`), writes 81 countries with flows and holdings by security. Refuses to publish when
  its grand total differs from the research engine's verified one. Ops 7055 dry run, 7056 first light 19:42:38 UTC.
- **justhodl-trade-map** 1.0.0 (512 MB, 120 s): cuts `data/portwatch.json` (9 MB) and `data/port-cargo.json` (15 MB)
  into `data/trade-map.json` (256 KB): 2,071 ports with their place, 180 countries, 28 chokepoints, 90 call ports, 40
  notices. Chokepoints are placed by name from a table in `tm_build.STRAITS`; an unknown name is listed, not drawn.
  Ops 7057 audit, 7058 dry run, 7059 first light 20:36:29 UTC.
- **justhodl-world-data** 1.0.0 (3008 MB, 900 s): one document per World Bank indicator (`data/warm/worldbank-full/`
  zips) and per IMF World Economic Outlook indicator (`data/warm/imf-full/src/WEO.xml.gz`), an index and a list.
  28,052 + 44 documents, 0.18 GB, gzip-encoded `.json`; ledger `data/world-data/_state/converted.json.gz`. Converts only
  the indicators whose file the bank changed (by the bank's own sha). Ops 7060 audit, 7061 dry run, 7062 first light
  21:04:33 UTC (415 s).

## Proof

- `ops_7054_world_maps_live_proof.py` (read-only, re-runnable, one entry per desk): in a real browser, against the
  engines' documents read from the bucket - the page is served with the map's place and the tagged scripts; the map is
  on top and the page's own content is all there; every layer, window and mode colours exactly the countries (and
  draws exactly the dots) the document has; pointer, sheet, boards, table sort both ways, hide and show, a phone.
  Rehearsal: `WM_PROOF_REHEARSAL=<local site>`, `WM_PROOF_DESKS=a,b`.
- `ops_7042_dollar_map_live_proof.py` section 5b: the Positioning layer.
- `ops_7064_map_engines_own_runs_check.py` (read-only, never invokes): the three engines' own runs.
- `ops_7065_map_pages_served_probe.py`: the site build stamps each script's `?v=` with a hash of its content, so a page
  always asks for the current copy; the tag in the repo's file is only a placeholder.
- `ops_7063_data_page_width_probe.py`: data.html was already wider than the window (the site's right-hand side panel,
  `aside.jhr-panel` of jh-right-rail.js: 177 px at 1440, 521 px on a phone), with or without the map. Not changed.
- Final runs, 2026-11-29 UTC: ops 7054 on all eleven desks at 23:23 (162 checks, 0 failed, every page serving the
  repo's kit to the byte); ops 7042 at 22:59 (63 checks, 0 failed; Positioning: 11 currency futures, 40 countries);
  ops 7064 at 23:00 (each engine holds the repo's code, schedule enabled, retry 0, no error in its log; own runs due
  23:41, 04:40 and 13:10).
- Found by looking at the live screenshot of data.html, and fixed: two Pacific figures were cut by the right edge of
  the frame and a few figures touched. The kit now measures a figure at the width a bold fixed-width figure takes,
  keeps air around it and moves a figure at the edge inside the frame; ops 7054 measures both in the browser on every
  desk, at desktop width and on a phone.

## The chart's buttons (the same evening)

Khalid, 18:45 ET: "now add an icon for every single of these engines on chart.html". Money flow (Flow) and the Dollar
map (Dollar) had a button. The other ten got one, right after Global markets and in the order of his list, each
opening its own page in the chart's workspace:

| Button | Name on the bar | Opens |
|---|---|---|
| Cyc | Global cycle | global-cycle.html |
| Rec | Global recession | global-recession.html |
| TIC | Capital inflows | capital-inflows.html |
| anchor | Port cargo | port-cargo.html |
| ship | Physical trade | physical-trade.html |
| WB | Data | data.html |
| Geo | Geo risk | geo-risk.html |
| BIS | Cross-border | bis-crossborder.html |
| euro-dollar | Eurodollar | eurodollar.html |
| Mac | Global macro | global-macro.html |

- Nothing renamed, moved or removed: the 48 buttons that were there keep their order; the older side-list entry
  `wei` ("World equity indices" -> global-cycle.html) is as it was.
- Files: `jh-chart-engine.js` (ten buttons, ten clicks), `jh-chart-tvrail.js` (ten workspace entries), `chart.html`
  (`&wd=20261129` on its two script addresses). Byte ledger: `peelWorldDesksEngine / Rail / Html`, taken off first
  inside `peelGlobalMarkets*`. Tests: `tests/chart-world-desk-buttons.test.js`; the four older chart tests set the ten
  aside as they do Global markets.
- Proof: `ops_7066_world_desk_buttons_live_proof.py` (read-only, re-runnable), 2026-11-30 00:14 UTC: 23 checks, 0
  failed. A real click on each of the twelve opened its desk inside the chart with its map drawn; the cross closed it;
  no script error. The bar holds 58 desk buttons: three rows of them at 1600 px and at 1366 px (the whole bar is one
  row taller at 1366 px than with 48), twelve short rows on a phone (two more than before).
- Rehearsal of anything on the chart from the sandbox: the chart will not start without its charting library, which it
  takes from unpkg (not reachable from the sandbox). Take the same version from the npm registry and hand it to the
  browser with a route (`WD_PROOF_LIB`), then the bar builds and the desks open from a local copy of the site.
- Taking it back: revert the commit "Chart: a button for every desk that carries the world map"; the ledger's
  before-hashes are the chart as the Global markets button left it.

## Found and not changed (his to decide)

- The IMF bank's `WEO.xml.gz` is the April 2026 edition (kept 2026-08-25). The bank itself stored
  `WEO_2026_APR_VINTAGE` on 2026-11-09, so a newer edition exists and the bank's main file was not re-read.
- data.html's own width (above).
- About 1,400 World Bank files have no figure for any economy (sub-national rows, aggregates only, headings that are
  not periods): they have no document and are not offered.

## Taking it back

- A page: remove its `<section data-jwm-desk=...>` and the two script tags; nothing else on a page was changed.
- The Dollar map's layer: page state before = commit 23c30797's `jh-dollar-map.js` (`?v=20261129d`).
- An engine: disable its schedule (`justhodl-capital-inflows-countries-daily`, `justhodl-trade-map-daily`,
  `justhodl-world-data-daily`); its documents stay where they are (nothing is deleted). The deployed schedule manifest's
  backups are under `backups/schedule-manifest/20261129T194237Z/`, `.../20261129T203628Z/`, `.../20261129T210433Z/` in
  the private bucket.
