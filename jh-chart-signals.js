/* jh-chart-signals.js -- jh-reskin-skip (keeps the chart's own green and red) -- the Signals tab beside the chart, and the engines'
 * price lines and dated marks on the chart itself.
 *
 * Khalid (Dec 15 2026, 16:39 UTC): "You should analyze and audit chart-pro bcs you will find a lot of things that would improve my
 * system exponentially". chart-pro's best part the main chart lacked: for the stock on screen, what every JustHodl engine says
 * about it, drawn on the chart (fair value band, analysts' target, Congress buys, insider buys) and listed beside it. chart-pro
 * loads ~40 MB of engine files for that on every open; here one small file per stock is read, written daily by
 * justhodl-stock-signals:
 *   /data/stock-signals/t/<T>.json   the stock's card (signals, price lines, dated marks, upcoming events)
 *   /data/stock-signals.json         index: lists of stocks (S&P 500 first, leaders, then market value) and which feeds are dark
 *
 * Every figure is the named engine's own published reading, with its time. The upside figures here are worked out against the
 * last bar on the chart, so they are current even when the engine read an older price. Nothing paid, no AI text.
 *
 * Hooks used by jh-chart-engine.js (both optional, both cheap and synchronous):
 *   window.jhSignalLines(active, tf, kind)        -> [{px,color,title,dash}]   price lines on the main series (price view only)
 *   window.jhSignalMarks(display, active, tf, kind) -> markers                 Congress and insider buys on the bar of that day
 */
(function (root) {
  "use strict";
  if (!root || !root.document || root.__jhSignals) return;
  root.__jhSignals = true;
  var doc = root.document;
  var UP = "#089981", DN = "#f23645", AMB = "#F0B429", BLUE = "#5b9cf6", MUT = "#6a6455", FG = "#b5ad99", DASH = "—", MINUS = "−";
  var LKEY = "jh-sig-layers";
  var LAYERS = [
    ["fv", "Fair value", "the valuation engine's fair value"],
    ["band", "Fair value range", "the low and high of the valuation engine's range"],
    ["analyst", "Analysts' target", "the median 12-month analyst target"],
    ["setup", "Setup levels", "entry, stop and target from Best setups"],
    ["congress", "Congress buys", "a mark on the day a member of Congress bought"],
    ["insider", "Insider buys", "marks on the first and last day of an insider buying run"]
  ];
  var DEF = { fv: 1, band: 0, analyst: 1, setup: 0, congress: 1, insider: 0 };

  // ---------------------------------------------------------------- helpers (exported for the tests)
  function fin(v) { return typeof v === "number" && isFinite(v); }
  function esc(v) { return String(v == null ? "" : v).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;"); }
  function plain(sym) {
    var t = String(sym || "").trim().toUpperCase();
    if (t.indexOf(":") >= 0) t = t.split(":").pop();
    return /^[A-Z][A-Z0-9]{0,6}([.\-][A-Z0-9]{1,3})?$/.test(t) ? t : null;
  }
  function variants(t) { var v = [t]; if (t.indexOf(".") > 0) v.push(t.replace(".", "-")); if (t.indexOf("-") > 0) v.push(t.replace("-", ".")); return v; }
  function px(v) { return fin(v) ? "$" + (Math.abs(v) >= 1000 ? v.toLocaleString("en-US", { maximumFractionDigits: 0 }) : v.toFixed(2)) : DASH; }
  function pc(v, d) { return fin(v) ? (v < 0 ? MINUS : v > 0 ? "+" : "") + Math.abs(v).toFixed(d == null ? 1 : d) + "%" : DASH; }
  function money(v) {
    if (!fin(v)) return DASH;
    var a = Math.abs(v), u = [[1e12, "T"], [1e9, "B"], [1e6, "M"], [1e3, "K"]];
    for (var i = 0; i < u.length; i++) if (a >= u[i][0]) return "$" + (a / u[i][0]).toFixed(a / u[i][0] >= 100 ? 0 : 1) + u[i][1];
    return "$" + Math.round(a);
  }
  function upside(target, last) { return fin(target) && fin(last) && last > 0 ? (target / last - 1) * 100 : null; }
  function ago(iso) {
    var t = Date.parse(iso || "");
    if (!isFinite(t)) return "";
    var h = (Date.now() - t) / 3600000;
    return h < 1 ? "under an hour ago" : h < 36 ? Math.round(h) + " h ago" : Math.round(h / 24) + " days ago";
  }
  function loadLayers() {
    var o = {}, k;
    for (k in DEF) o[k] = DEF[k];
    try { var s = JSON.parse(root.localStorage.getItem(LKEY) || "{}"); for (k in s) if (k in DEF) o[k] = s[k] ? 1 : 0; } catch (e) {}
    return o;
  }
  var layers = loadLayers();
  function saveLayers() { try { root.localStorage.setItem(LKEY, JSON.stringify(layers)); } catch (e) {} }

  // the bar a dated event belongs to: the last bar on or before that day (weekends fall on Friday), on daily or slower bars only
  function medGap(d) {
    var g = [], i, n = Math.min(d.length - 1, 80);
    for (i = d.length - n; i < d.length; i++) if (i > 0 && d[i].time > d[i - 1].time) g.push(d[i].time - d[i - 1].time);
    g.sort(function (a, b) { return a - b; });
    return g.length ? g[Math.floor(g.length / 2)] : 0;
  }
  function barOf(d, date, step) {
    var t = Date.parse(String(date).slice(0, 10) + "T23:59:59Z") / 1000, lo = 0, hi = d.length - 1, best = -1;
    if (!isFinite(t) || !d.length || d[0].time > t) return null;
    while (lo <= hi) { var mid = (lo + hi) >> 1; if (d[mid].time <= t) { best = mid; lo = mid + 1; } else hi = mid - 1; }
    if (best < 0) return null;
    if (t - d[best].time > Math.max(step * 1.6, 4 * 86400)) return null; // a gap in the bars: no honest place for it
    return d[best].time;
  }
  // last close on the chart for the card's stock, and whether the card's prices fit it (a different share class or a split
  // since the engine ran would put the lines in the wrong place, so they are left off)
  function fits(card, last) {
    var ref = null;
    (card.signals || []).forEach(function (s) { var p = s.detail && s.detail.price_then; if (ref == null && fin(p)) ref = p; });
    if (!fin(last) || last <= 0) return false;
    if (ref == null) return true;
    var r = last / ref;
    return r > 0.5 && r < 2;
  }
  function linesFor(card, ly, last) {
    if (!card || !fits(card, last)) return [];
    var out = [];
    (card.lines || []).forEach(function (l) {
      if (!fin(l.px) || l.px <= 0) return;
      if (l.kind === "fv_mid" && ly.fv) out.push({ px: l.px, color: AMB, title: "Fair value", dash: 2 });
      else if ((l.kind === "fv_low" || l.kind === "fv_high") && ly.band) out.push({ px: l.px, color: "rgba(240,180,41,.55)", title: l.kind === "fv_low" ? "FV low" : "FV high", dash: 3 });
      else if (l.kind === "analyst" && ly.analyst) out.push({ px: l.px, color: BLUE, title: "Analyst target", dash: 2 });
      else if (l.kind === "entry" && ly.setup) out.push({ px: l.px, color: FG, title: "Setup entry", dash: 1 });
      else if (l.kind === "stop" && ly.setup) out.push({ px: l.px, color: DN, title: "Setup stop", dash: 1 });
      else if (l.kind === "target" && ly.setup) out.push({ px: l.px, color: UP, title: "Setup target", dash: 1 });
    });
    return out;
  }
  function marksFor(card, ly, d) {
    if (!card || !d || d.length < 2) return [];
    var step = medGap(d);
    if (step < 18 * 3600) return []; // intraday bars: a filing date has no single bar
    var out = [], seen = {};
    (card.marks || []).forEach(function (m) {
      var on = m.kind === "congress_buy" ? ly.congress : m.kind === "insider_buy" ? ly.insider : 0;
      if (!on) return;
      var t = barOf(d, m.date, step);
      if (t == null) return;
      var key = t + m.kind;
      if (seen[key]) return;
      seen[key] = 1;
      out.push(m.kind === "congress_buy" ? { time: t, position: "belowBar", color: "#ab47bc", shape: "circle", text: "Congress" }
        : { time: t, position: "belowBar", color: UP, shape: "arrowUp", text: "Insiders" });
    });
    return out;
  }

  // ---------------------------------------------------------------- data
  var cards = {}, waiting = {}, index = null;
  function getJSON(path) {
    return root.fetch("/" + path, { cache: "no-cache" }).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; });
  }
  function card(t) {
    if (t in cards) return Promise.resolve(cards[t]);
    if (waiting[t]) return waiting[t];
    var v = variants(t), i = 0;
    function next() {
      if (i >= v.length) return Promise.resolve(null);
      return getJSON("data/stock-signals/t/" + encodeURIComponent(v[i++]) + ".json").then(function (j) { return j || next(); });
    }
    waiting[t] = next().then(function (j) { cards[t] = j; delete waiting[t]; return j; });
    return waiting[t];
  }
  function getIndex() { if (!index) index = getJSON("data/stock-signals.json"); return index; }
  function lastClose(sym) {
    var b = root.lastBars;
    if (!b || !b.length || String(root.jhActive || "") !== String(sym || "")) return null;
    var c = b[b.length - 1] && b[b.length - 1].close;
    return fin(c) ? c : null;
  }
  // the engine asks while painting; a stock not yet read is fetched and the chart is drawn again once, when it arrives
  var asked = {};
  function want(active) {
    var t = plain(active);
    if (!t) return null;
    if (t in cards) return cards[t];
    if (!asked[t]) {
      asked[t] = 1;
      card(t).then(function (c) {
        if (c && (c.lines || []).length + (c.marks || []).length && String(root.jhActive || "") === active) repaint();
      });
    }
    return null;
  }
  function repaint() { try { if (root.paint && root.lastBars && root.lastBars.length) root.paint(root.lastBars); } catch (e) {} }
  root.jhSignalLines = function (active, tf, kind) {
    var c = want(active);
    return c ? linesFor(c, layers, lastClose(active)) : [];
  };
  root.jhSignalMarks = function (display, active, tf, kind) {
    var c = want(active);
    return c ? marksFor(c, layers, display) : [];
  };

  // ---------------------------------------------------------------- the tab
  function dot(tone) { return "<i class=sg-dot style='background:" + (tone > 0 ? UP : tone < 0 ? DN : MUT) + "'></i>"; }
  function tile(label, value, color, title) {
    return "<div class=dp-c" + (title ? " title='" + esc(title) + "'" : "") + "><span>" + esc(label) + "</span><i" + (color ? " style='color:" + color + "'" : "") + ">" + value + "</i></div>";
  }
  function symLink(t) { return "<a href='#' data-dr-sym='" + esc(t) + "' title='Open " + esc(t) + " on the chart'>" + esc(t) + "</a>"; }
  function band(d, last) {
    if (!fin(d.fv_low) || !fin(d.fv_high) || d.fv_high <= d.fv_low) return "";
    var lo = Math.min(d.fv_low, last || d.fv_low, d.price_then || d.fv_low), hi = Math.max(d.fv_high, last || d.fv_high, d.price_then || d.fv_high);
    var span = hi - lo || 1;
    function at(v) { return ((v - lo) / span * 100).toFixed(1) + "%"; }
    var h = "<div class=sg-band><u style='left:" + at(d.fv_low) + ";width:" + ((d.fv_high - d.fv_low) / span * 100).toFixed(1) + "%'></u>";
    if (fin(d.fv_mid)) h += "<b style='left:" + at(d.fv_mid) + ";background:" + AMB + "' title='Fair value " + px(d.fv_mid) + "'></b>";
    if (fin(last)) h += "<b style='left:" + at(last) + ";background:#e8e0cc;height:14px;top:-4px' title='Price now " + px(last) + "'></b>";
    return h + "</div><div class=row2><span>" + px(lo) + "</span><span>range " + px(d.fv_low) + " to " + px(d.fv_high) + (fin(last) ? " · price now " + px(last) : "") + "</span><span>" + px(hi) + "</span></div>";
  }
  function detailHtml(s, last) {
    var d = s.detail || {}, h = "";
    if (s.key === "valuation") {
      if (fin(d.fv_mid)) h += "<div class=sg-kv>Fair value " + px(d.fv_mid) + (fin(last) ? ", <b style='color:" + (upside(d.fv_mid, last) >= 0 ? UP : DN) + "'>" + pc(upside(d.fv_mid, last), 0) + "</b> from the price now" : "") +
        (d.confidence ? " · confidence " + esc(d.confidence) : "") + (fin(d.score) ? " · score " + d.score : "") + "</div>";
      h += band(d, last);
      if (d.methods) h += "<div class=sg-kv>" + Object.keys(d.methods).map(function (k) { return esc(k) + " " + px(d.methods[k]); }).join(" · ") + "</div>";
      if (d.scores) h += "<div class=sg-kv>" + Object.keys(d.scores).map(function (k) { return esc(k) + " " + esc(d.scores[k]); }).join(" · ") + "</div>";
      if (d.vs_industry && d.vs_industry.length) h += "<table><tr><th>Against its sector</th><th>It</th><th>Median</th></tr>" + d.vs_industry.map(function (r) {
        return "<tr><td>" + esc(r.metric) + "</td><td style='color:" + (r.good ? UP : DN) + "'>" + (fin(r.value) ? r.value.toFixed(1) : DASH) + "</td><td>" + (fin(r.median) ? r.median.toFixed(1) : DASH) + "</td></tr>";
      }).join("") + "</table>";
      if (d.bottom_line) h += "<div class=note>The engine's words: " + esc(d.bottom_line) + "</div>";
    } else if (s.key === "analysts") {
      h += "<div class=sg-kv>Median target " + px(d.target_median) + (fin(last) ? ", <b style='color:" + (upside(d.target_median, last) >= 0 ? UP : DN) + "'>" + pc(upside(d.target_median, last), 0) + "</b> from the price now" : "") +
        (d.rec ? " · " + esc(d.rec) : "") + (d.n_analysts ? " · " + esc(d.n_analysts) + " analysts" : "") + "</div>";
      var bits = [];
      if (fin(d.net_buy_pct)) bits.push("net buy " + d.net_buy_pct.toFixed(0) + "%");
      if (fin(d.upgrades_30d) || fin(d.downgrades_30d)) bits.push((d.upgrades_30d || 0) + " up / " + (d.downgrades_30d || 0) + " down in 30 days");
      if (fin(d.beat_pct_8q)) bits.push("beat " + d.beat_pct_8q.toFixed(0) + "% of the last 8 quarters");
      if (fin(d.last_surprise_pct)) bits.push("last surprise " + pc(d.last_surprise_pct));
      if (bits.length) h += "<div class=sg-kv>" + bits.join(" · ") + "</div>";
      if (d.grades && d.grades.length) h += "<table><tr><th>Recent calls</th><th>From</th><th>To</th><th>Day</th></tr>" + d.grades.map(function (g) {
        return "<tr><td>" + esc(g.firm) + "</td><td>" + esc(g.prev || DASH) + "</td><td>" + esc(g.new || DASH) + "</td><td>" + esc(g.date || "") + "</td></tr>";
      }).join("") + "</table>";
    } else if (s.key === "congress") {
      if (d.buyers && d.buyers.length) h += "<table><tr><th>Bought by</th><th></th><th>Amount</th><th>Day</th></tr>" + d.buyers.map(function (b) {
        return "<tr><td>" + esc(b.member) + (b.committee_match ? " <span title='Sits on a committee that covers this company' style='color:" + AMB + "'>◆</span>" : "") + "</td><td>" + esc((b.party || "") + (b.state ? "-" + b.state : "")) +
          "</td><td>" + esc(b.amount || DASH) + "</td><td>" + esc(b.date || "") + "</td></tr>";
      }).join("") + "</table>";
      if (d.n_sells) h += "<div class=note>" + esc(d.n_sells) + " sale" + (d.n_sells === 1 ? "" : "s") + " too; the engine lists buyers by name only.</div>";
    } else if (s.key === "insiders") {
      if (d.insiders && d.insiders.length) h += "<table><tr><th>Insider</th><th>Role</th><th>Bought</th></tr>" + d.insiders.map(function (i) {
        return "<tr><td>" + esc(i.name) + "</td><td>" + esc(i.role || "") + "</td><td>" + money(i.value) + "</td></tr>";
      }).join("") + "</table>";
      else if (d.roles && d.roles.length) h += "<div class=sg-kv>" + esc(d.roles.join(", ")) + "</div>";
    } else if (s.key === "dislocation") {
      var b2 = [];
      if (fin(d.cheapness)) b2.push("cheapness " + d.cheapness);
      if (fin(d.quality)) b2.push("quality " + d.quality);
      if (fin(d.pe)) b2.push("P/E " + d.pe);
      if (fin(d.ev_sales)) b2.push("EV/sales " + d.ev_sales);
      if (d.cohort_size) b2.push(esc(d.cohort_size) + " peers");
      if (b2.length) h += "<div class=sg-kv>" + b2.join(" · ") + "</div>";
      if (d.caveats && d.caveats.length) h += "<div class=note>Caveats: " + esc(d.caveats.join("; ")) + "</div>";
    } else if (s.key === "deep_value") {
      if (d.lenses && d.lenses.length) h += "<div class=sg-kv>Value lenses: " + esc(d.lenses.join(", ")) + "</div>";
      if (d.catalysts && d.catalysts.length) h += "<div class=sg-kv>Catalysts: " + esc(d.catalysts.join(", ")) + "</div>";
      if (d.inflection && d.inflection.length) h += "<div class=sg-kv>Turning: " + esc(d.inflection.join(", ")) + "</div>";
      if (d.distress) h += "<div class=note style='color:" + DN + "'>The engine flags financial distress.</div>";
    } else if (s.key === "setup") {
      if (d.why) h += "<div class=sg-why>" + esc(d.why) + "</div>";
      var lv = [];
      if (fin(d.entry)) lv.push("entry " + px(d.entry));
      if (fin(d.stop)) lv.push("stop " + px(d.stop));
      if (fin(d.target)) lv.push("target " + px(d.target));
      if (fin(d.rr)) lv.push("reward/risk " + d.rr.toFixed(1));
      if (lv.length) h += "<div class=sg-kv>" + lv.join(" · ") + "</div>";
      if (d.red_flags && d.red_flags.length) h += "<div class=note style='color:" + DN + "'>Red flags: " + esc(d.red_flags.join("; ")) + "</div>";
    } else if (s.key === "alerts") {
      if (fin(d.n_engines)) h += "<div class=sg-kv>" + esc(d.n_engines) + " engines in the convergence model" + (fin(d.convergence) ? " · score " + d.convergence : "") + "</div>";
    }
    return h;
  }
  function layersHtml(ok) {
    return "<h4>On the chart</h4><div class=sg-ly>" + LAYERS.map(function (l) {
      return "<button type=button data-sig-layer='" + l[0] + "' class='" + (layers[l[0]] ? "on" : "") + "' title='" + esc(l[2]) + "'>" + esc(l[1]) + "</button>";
    }).join("") + "</div>" + (ok ? "" : "<div class=note>The engines' prices do not fit the price on the chart (another share class, or a split since they ran), so no lines are drawn.</div>") +
      "<div class=note>Lines show in the price view; marks show on candles at daily or slower bars.</div>";
  }
  function listHtml(ix, t) {
    if (!ix || !ix.lists) return "";
    var L = ix.lists.many_agree;
    if (!L || !L.tickers || !L.tickers.length) return "";
    var n = 24, rows = L.tickers.slice(0, n);
    return "<h4>" + esc(L.label) + " · " + L.n + " stocks</h4><div class=sg-list>" + rows.map(function (x) {
      var c = ix.tickers && ix.tickers[x];
      return "<span" + (x === t ? " class=on" : "") + ">" + symLink(x) + (c ? " <small style='color:" + UP + "'>" + c[0] + "</small>" + (c[1] ? "<small style='color:" + DN + "'>/" + c[1] + "</small>" : "") : "") + "</span>";
    }).join("") + "</div><div class=note>S&amp;P 500 members first, then industry leaders, then by market value. Green is how many engines lean bullish" +
      ", red how many lean bearish.</div>";
  }
  function darkHtml(ix) {
    if (!ix || !ix.sources) return "";
    var names = { theme_cascade: "theme cascade", polygon_options_flow: "options flow", retail_sentiment: "retail chatter", trade_tickets: "trade tickets",
      executive_intel: "White House officials' trades", capital_flow: "capital flow by stock", backlog: "order backlog", finra_short: "short squeeze list" };
    var dark = Object.keys(ix.sources).filter(function (k) { var s = ix.sources[k]; return s && s.status !== "ok"; });
    if (!dark.length) return "";
    return "<div class=note>Not counted today because the feed published no rows or is late: " + esc(dark.map(function (k) { return (names[k] || k.replace(/_/g, " ")) + " (" + ix.sources[k].status + ")"; }).join(", ")) + ".</div>";
  }
  function tabHtml(t, c, ix, last) {
    var h = "";
    if (!c || !(c.signals || []).length && !(c.upcoming || []).length) {
      h += "<div class=note>No JustHodl engine has a reading on " + esc(t) + " today. The engines cover about " + (ix && ix.n_stocks ? ix.n_stocks.toLocaleString("en-US") : "2,000") + " stocks.</div>";
      return h + listHtml(ix, t) + darkHtml(ix);
    }
    var n = c.count || { bull: 0, bear: 0, info: 0 }, tags = [];
    if (c.sp500) tags.push("S&amp;P 500");
    if (c.leader) tags.push("Leader");
    h += "<div class=dp-grid>" + tile("Engines bullish", String(n.bull), n.bull ? UP : "") + tile("Engines bearish", String(n.bear), n.bear ? DN : "") +
      tile("Information", String(n.info)) + tile(tags.length ? tags.join(" · ") : "Market value", tags.length ? (fin(c.cap_musd) ? money(c.cap_musd * 1e6) : DASH) : (fin(c.cap_musd) ? money(c.cap_musd * 1e6) : DASH)) + "</div>";
    if (c.name || c.sector) h += "<div class=note>" + esc([c.name, c.sector, c.industry].filter(Boolean).join(" · ")) + "</div>";
    (c.signals || []).forEach(function (s, i) {
      var open = i < 3;
      h += "<details class=sg-s" + (open ? " open" : "") + "><summary>" + dot(s.tone) + "<b>" + esc(s.label) + "</b><span>" + esc(s.line) + "</span><em>" + esc(ago(s.src_as_of)) + "</em></summary>" + detailHtml(s, last) + "</details>";
    });
    if ((c.upcoming || []).length) h += "<h4>Coming up</h4><table><tr><th>Day</th><th>What</th><th></th></tr>" + c.upcoming.map(function (u) {
      return "<tr><td>" + esc(u.date) + "</td><td>" + esc(u.title || u.type) + "</td><td>" + (fin(u.eps_est) ? "EPS est " + u.eps_est.toFixed(2) : esc(u.impact || "")) + "</td></tr>";
    }).join("") + "</table>";
    h += layersHtml(fits(c, last));
    h += listHtml(ix, t) + darkHtml(ix);
    h += "<div class=note>Each row is the named engine's own reading, joined by ticker once a day (" + esc(ago(c.as_of)) + "). Upside figures use the last bar on the chart.</div>";
    return h;
  }
  var CSS = "#jh-dp .sg-dot{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:6px;flex:none}" +
    "#jh-dp details.sg-s{border-top:1px solid var(--line,#12110C);padding:5px 0}#jh-dp details.sg-s summary{display:flex;align-items:baseline;gap:6px;cursor:pointer;list-style:none}" +
    "#jh-dp details.sg-s summary::-webkit-details-marker{display:none}#jh-dp details.sg-s summary b{flex:none;font-weight:600;color:#e8e0cc;min-width:92px}" +
    "#jh-dp details.sg-s summary span{flex:1;min-width:0}#jh-dp details.sg-s summary em{flex:none;font-style:normal;font-size:10px;color:" + MUT + "}" +
    "#jh-dp .sg-kv{margin:4px 0 2px 14px;font-size:11px;color:" + FG + "}#jh-dp .sg-why{margin:4px 0 2px 14px;font-size:11px;line-height:1.45;color:" + FG + "}" +
    "#jh-dp details.sg-s table,#jh-dp details.sg-s .note,#jh-dp details.sg-s .sg-band,#jh-dp details.sg-s .row2{margin-left:14px;width:calc(100% - 14px)}" +
    "#jh-dp .sg-band{position:relative;height:6px;border-radius:3px;background:var(--raised,#0C0B09);margin:8px 0 2px}" +
    "#jh-dp .sg-band u{position:absolute;top:0;bottom:0;background:rgba(240,180,41,.28);border-radius:3px}#jh-dp .sg-band b{position:absolute;top:-3px;width:3px;height:12px;border-radius:1px}" +
    "#jh-dp .sg-ly{display:flex;flex-wrap:wrap;gap:4px}#jh-dp .sg-ly button{height:24px;padding:0 9px;border-radius:4px;border:1px solid var(--line,#12110C);background:none;color:" + MUT + ";cursor:pointer;font:inherit;font-size:11px}" +
    "#jh-dp .sg-ly button.on{color:#e8e0cc;border-color:" + AMB + ";background:rgba(240,180,41,.1)}" +
    "#jh-dp .sg-list{display:flex;flex-wrap:wrap;gap:3px 10px;font-size:12px}#jh-dp .sg-list span.on a{color:" + AMB + "}#jh-dp .sg-list small{font-size:10px}" +
    "@media (max-width:700px){#jh-dp details.sg-s summary{flex-wrap:wrap}#jh-dp details.sg-s summary span{flex-basis:100%;order:3;margin-left:14px}}";
  function addCss() {
    if (doc.getElementById("jh-sig-css")) return;
    var s = doc.createElement("style");
    s.id = "jh-sig-css";
    s.textContent = CSS;
    (doc.head || doc.documentElement).appendChild(s);
  }
  function render(sym, api, ok) {
    var t = plain(sym);
    if (!t) return "<div class=note>Engine signals are for stocks. " + esc(sym) + " is not a stock ticker.</div>";
    return Promise.all([card(t), getIndex()]).then(function (x) { return ok() ? tabHtml(t, x[0], x[1], lastClose(sym)) : null; });
  }
  doc.addEventListener("click", function (e) {
    var b = e.target && e.target.closest ? e.target.closest("#jh-dp [data-sig-layer]") : null;
    if (!b) return;
    e.preventDefault();
    var k = b.getAttribute("data-sig-layer");
    layers[k] = layers[k] ? 0 : 1;
    saveLayers();
    b.classList.toggle("on", !!layers[k]);
    repaint();
  });
  function addMenu() {
    var M = root.JHDockMore && root.JHDockMore.MENU;
    if (!M) return false;
    for (var i = 0; i < M.length; i++) if (M[i][0] === "ANALYSIS") {
      if (!M[i][1].some(function (it) { return it[0] === "sig"; })) M[i][1].splice(1, 0, ["sig", "Engine signals", "dp"]);
      return true;
    }
    return false;
  }
  function boot(n) {
    var dp = root.jhDockPlus;
    if (dp && dp.add && dp.api) {
      addCss();
      dp.add("sig", "Signals", render, "over");
      var m = 0;
      (function menu() { if (!addMenu() && m++ < 40) setTimeout(menu, 500); })();
      if (root.jhActive) want(String(root.jhActive)); // the first chart may have painted before this file loaded
      return;
    }
    if ((n || 0) < 120) setTimeout(function () { boot((n || 0) + 1); }, 300);
  }
  root.JHSignals = { linesFor: linesFor, marksFor: marksFor, barOf: barOf, fits: fits, tabHtml: tabHtml, plain: plain, upside: upside, layers: function () { return layers; }, DEF: DEF };
  boot(0);
})(typeof window !== "undefined" ? window : this);
