# Engine views: the one visual that answers an engine page's question

Kit `jh-engine-view.js` (`window.JHEngineView`), views in `jh-ev-<bundle>.js`, tests `tests/engine-view.test.js`, live proof
`aws/ops/checks/engine_view_proof.py`. The hook in `jh-engine-pages.js` loads the kit on every page; a page gets a view when
`PAGES` names it. A page opts out with `data-jh-no-view` on `<body>`. Page HTML is never edited.

## Choosing
1. What question does the engine answer, and what would the reader do differently after seeing the answer?
2. Which figures in its document answer it? Pick the form from their job:

| Job | Form |
|---|---|
| Two measures decide together (cheap and growing, size and score) | `quad` |
| Who leads, who lags; today against a year ago or the usual level | `rank` (ring = the comparison) |
| Several measures or tests for the same names | `matrix` |
| Today against its own past | `hist` (year change is drawn under it) |
| How a whole market is spread | `dist` |
| Many gauges in different units | `strips` (each on its own range, worst first) |
| Which regime ruled when | `states` |
| What happens when | `events` |
| What makes up the whole | `tree`, `split` |
| Parts that add to a total | `water` |
| Flows or counts by period | `cols` |
| How many pass each test | `funnel` |
| The same measure for many countries or US states | `map` |
| Only a handful of figures | `kpi`, with sparks where there is history |

3. If nearly every bar has the same length, the form is wrong: show what separates the names instead.
4. Leave the page out, with a written reason, when it already opens on the right visual, or is not an engine page.

## Rules
- Only the engine's own published figures (or arithmetic on them that the words name). Never fill a gap; drop rows without a figure.
- S&P 500 first and amber, then leaders. `E.spxFirst(rows)`; quads take `spx: true`.
- History as far back as the document has it (1996 or before where it exists) and a year change. The kit writes "This record
  starts in ..." when a record starts after 1996. A public FRED series or Yahoo symbol may be added as `FRED:<ID>` / `YF:<SYM>`
  when it IS the measure on the page; the view must still work when it does not load. `YF:` series are monthly bars, never daily.
- `read` is one or two plain sentences with the finding and its figures, true for whatever the document says tomorrow: build it
  from the data, handle zero, one and many. `sub` holds a warning about the data. No field names, no jargon left unexplained,
  no dashes as punctuation, no advice to buy or sell.
- 1 to 3 panels. The first answers the question. `asOf` is the document's own stamp; `sla` in days (default 5; monthly data 45,
  quarterly 120, weekly 10) so an old document says its age.
- A view returns `null` when there is nothing true to show.
- Text from other people (headlines, notes, posts) never goes in a view beyond a name or title. Brain notes are private: counts only.

## API
```js
E.add('page.html', { docs: ['data/x.json', 'FRED:DGS10'], view: function (x, dgs10) { return { read, sub, asOf, sla, panels: [ ... ] }; } });
```
A missing document arrives as `null`; `FRED:`/`YF:` arrive as `[[date, value], ...]`. Panel keys common to all: `type, w (3..12), title,
read, note, legend: [[name, tone]], f (formatter)`. Tones: `up dn warn acc spx mute` or a hex. Row keys common to all: `n` name,
`sub` small second label, `tk` ticker (click opens it), `href`, `t` hover text (lines split by \n), `c` tone.

- `quad` `{x:{label,f,ref,lo,hi,log}, y:{...}, s:{label,f}, good:'tl|tr|bl|br', bad, corners:[tl,tr,bl,br], pts:[{n,x,y,s,l,c,spx}]}`; `l` = label priority (0 = unlabelled).
- `rank` `{rows:[{n,v,p}], ringLabel, unitLabel, ref, refLabel, base, min, max, noCut, color}`; at most about 28 rows.
- `matrix` `{cols:[{n,full,f,span,mid,lo,hi,bad,scale:'div|seq|hot'}], shared, rows:[{n,v:[..],x:[text when null],c:[tone]}]}`; at most about 28 rows, 12 columns.
- `hist` `{series:[{n,p:[[date,v]],spx,thin,c}], yoy: true|'pct'|false, bad (a rise is bad), neutral, band, log, lines:[{v,n,c}], zones:[{lo,hi,n,c}], lo, hi, mh}`; the year change is of the first series. Up to 4 lines in one unit; never two units.
- `dist` `{values, label, noun, cuts:[{v,n}], zones, marks:[{n,v,spx}]}`.
- `strips` `{rows:[{n,pos:0..100,p,text}], ends:[low,high], lowBad, tone:'none', unit, ringLabel}`; `E.pctile(series, v)` gives `pos`.
- `states` `{lanes:[{n, s:E.runs(points, fn(v)->[name,tone])}]}`.
- `events` `{events:[{d,lane,n,l,s,t,c}], lanes, now, from, to}`.
- `tree` `{items:[{n,s,v}], span, label, sizeLabel, sf}`; `split` `{parts:[{n,v}]}` up to 6; `water` `{legs:[{n,v}]}`.
- `map` `{geo, codes, rows:[{id|n,v,t}], mid, span, bad, scale:'seq', lo, hi, f, label, ends}`: the world (`geo` = document `assets/cds-world.json`, `codes` = `assets/world-codes.json`) or the US states (`geo` = `assets/us-states.json`). Without its outlines the panel is left out. A country's mark that isn't the S&P 500 takes `spx: true, us: true`, so the label is its own name.
- `cols` `{cats:[date], series:[{n,v:[..],sign,c}], group, line}`; `funnel` `{steps:[{n,v}], log}`; `kpi` `{items:[{n,v (text),sub,c,spark}]}`.

Helpers on `E`: `F.n F.s F.pct F.spct F.x F.usd F.susd F.bp F.sbp F.big` (each called with decimals), `num fmt sgn money big nice words cap
engine(name) list plural rowsOf get(o,'a.b') q median pctile byDesc byAsc count uniq pts(rows,dateKey,valueKey) runs spxFirst isSpx leadRank`.

## The site's small buttons
Post to X, Page explanation, All engine data and the research notes stand in the view's head (`.jev-tools`), or in one row under the title on a page without a view (`jh-tool-row.js`). They never float over a chart: Khalid, Jan 1, 2027, "it blocks the most current data". A page that wants them elsewhere gives its own spot `data-jhpx-home`.
On a phone the two side handles (GO at the left, his watchlists at the right) draw back to a sliver while he reads down, and come out on the way up (`jh-tool-row.js`, `away`). The old `jh-enhance.js` bar card stands under the view, never above the title. A bar or heat-table name too long for its column stands on two lines; a matrix cell with a word instead of a number needs both `x` (the word) and `c` (its tone).
