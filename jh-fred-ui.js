/* jh-fred-ui.js -- FRED-style "Units" and "Modify frequency" beside the ticker on both charts.
 *
 * Khalid, 2026-12-16: "On my main chart right next to the ticker name and time frame add: value, yoy%, and all these in units from
 * the picture (make sure they actually work and they actually transform the data just like in fred chart) and below it add frequency
 * just like in the picture and again make sure they work just like in fred. Add them to both my main chart and second chart".
 *
 * The math is jh-fred-units.js (window.JHFredUnits), checked against FRED's own output (ops 8114). This file only draws the two
 * menus and hands the choice to each chart:
 *   - main chart (chart.html): registers "fu_<unit>" change modes in JHChartTransforms.DEF and routes them through
 *     JHFredUnits.compute, then calls window.jhSetMode. The engine draws them like its other change views.
 *   - second chart (chart-pro.html): wraps NativeChart.createChart, keeps each pane's main series and its data, and while a unit or
 *     frequency other than Levels/native is picked, hides the price series and draws the transformed line on the same axis.
 * Khalid, 2026-12-17: "On the main chart next to the ticker next value add icons for change from a year ago, % change from a year ago,
 * and in frequency: add W: for Weekly ending Monday, B : for Biweekly ending Monday, M: for Monthly, Q: Quarterly, S: Semiannual,
 * A : Annual . Also keep both drop menu". So the main chart's ticker line also carries one-click icons (QUICK_UNITS, QUICK_FREQS)
 * beside the Units menu; a second click on a lit icon goes back to Levels / the native frequency. Both menus stay as they were.
 * FRED's order: the frequency is rolled up first (Average by default, Sum or End of Period), then the unit is applied.
 */
(function () {
  "use strict";
  if (typeof window === "undefined" || window.__jhFredUi) return;
  window.__jhFredUi = "1.1.0";
  var W = window, D = document;
  var PRO = /chart-pro\.html/i.test(location.pathname || "");

  /* shared choice for this page: unit, frequency ("" = native), roll-up method, index date (day number) */
  var sel = { unit: "lin", freq: "", method: "avg", indexDay: null }, baseDay = null;
  var PCT = { pch: 1, pc1: 1, pca: 1, cch: 1, cca: 1 }, SIGNED = { chg: 1, ch1: 1, pch: 1, pc1: 1, pca: 1, cch: 1, cca: 1 };
  var ENGINE_LABEL = { price: "Value", dod: "DoD %", wow: "WoW %", mom: "MoM %", qoq: "QoQ %", yoy: "YoY %", yoyd: "Chg from yr ago", pch: "% Chg", chg: "Change", ytd: "YTD %", fromhigh: "From high", fromlow: "From low", vsspy: "vs SPX" };

  /* one-click icons on the main chart's ticker line (2026-12-17) */
  var QUICK_UNITS = [["ch1", "\u0394YoY", "Change from a year ago"], ["pc1", "%YoY", "Percent change from a year ago"]];
  var QUICK_FREQS = [["wem", "W", "Weekly, ending Monday"], ["bwem", "B", "Biweekly, ending Monday"], ["m", "M", "Monthly"], ["q", "Q", "Quarterly"],
    ["sa", "S", "Semiannual"], ["a", "A", "Annual"]];

  function U() { return W.JHFredUnits || null; }
  function isDefault() { return (sel.unit || "lin") === "lin" && !sel.freq; }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function methodLabel(m) { var M = U() ? U().METHODS : []; for (var i = 0; i < M.length; i++) if (M[i][0] === m) return M[i][1]; return "Average"; }
  function selFor(points) {
    var s = { unit: sel.unit, freq: sel.freq, method: sel.method };
    if (sel.unit === "idx" && sel.indexDay != null) s.indexTime = sel.indexDay * 86400;
    return s;
  }
  /* the period the index really rests on (after a roll-up it is the period holding the chosen date) */
  function noteBase(r) { var p = r && r.points && r.points[0]; baseDay = sel.unit === "idx" && p && p.base_time != null && U() ? U().dayOf(p.base_time) : null; }
  function shortLabel() {
    var fu = U(); if (!fu) return "Value";
    var t = fu.shortLabel(sel.unit);
    if (sel.unit === "idx" && sel.indexDay != null) t = "Index " + fu.iso(baseDay != null ? baseDay : sel.indexDay) + "=100";
    return t;
  }
  function fmtNum(v, unit) {
    if (v == null || !isFinite(v)) return "";
    if (Math.abs(v) < 1e-9) v = 0;
    var a = Math.abs(v), t = a >= 1e6 ? v.toLocaleString("en-US", { maximumFractionDigits: 0 }) : a >= 1000 ? v.toLocaleString("en-US", { maximumFractionDigits: 2 }) : a >= 1 ? v.toFixed(2) : a >= 0.01 ? v.toFixed(4) : String(+v.toPrecision(4));
    return (SIGNED[unit] && v > 0 ? "+" : "") + t + (PCT[unit] ? "%" : "");
  }

  /* ---------------- styles + popup menu ---------------- */
  function css() {
    if (D.getElementById("jhfu-css")) return;
    var st = D.createElement("style"); st.id = "jhfu-css";
    st.textContent =
      ".jhfu-u{display:inline-flex;align-items:center;gap:4px;margin-left:8px;vertical-align:middle;pointer-events:auto}" +
      ".jhfu-b{all:unset;box-sizing:border-box;cursor:pointer;pointer-events:auto;display:inline-flex!important;align-items:center;gap:3px;font:600 11px/1.5 'IBM Plex Mono',ui-monospace,monospace;color:#e8e8e8;background:#0c0c0c;border:1px solid #2c2c2c;border-radius:4px;padding:0 6px!important;white-space:nowrap}" +
      ".jhfu-b:hover,.jhfu-b.open{border-color:#22d3ee;color:#fff}.jhfu-b.on{color:#22d3ee;border-color:#0e7490}" +
      ".jhfu-b i{font-style:normal;opacity:.6;font-size:9px}" +
      ".jhfu-q{display:inline-flex;align-items:center;gap:2px;margin-left:4px;flex-wrap:wrap;pointer-events:auto}" +
      ".jhfu-q .jhfu-b{padding:0 4px!important;min-width:18px;justify-content:center;font-weight:600;font-size:10.5px}" +
      ".jhfu-q .jhfu-sep{width:1px;height:12px;background:#2c2c2c;margin:0 3px}" +
      ".jhfu-q .jhfu-b.off{opacity:.3;cursor:default}.jhfu-q .jhfu-b.off:hover{border-color:#2c2c2c;color:#e8e8e8}" +
      ".jhfu-f{display:flex;align-items:center;gap:6px;margin-top:3px;font:500 10.5px/1.5 'IBM Plex Mono',ui-monospace,monospace;color:#8a8a8a;pointer-events:auto;flex-wrap:wrap}" +
      ".jhfu-f .jhfu-b{font-weight:500;font-size:10.5px}.jhfu-v{color:#cfcfcf;font-weight:600}" +
      ".jhfu-m{position:fixed;z-index:2147483000;min-width:230px;max-width:min(92vw,380px);max-height:70vh;overflow:auto;background:#050505;border:1px solid #2f2f2f;border-radius:6px;box-shadow:0 10px 30px rgba(0,0,0,.7);padding:4px;font:12px/1.4 'IBM Plex Sans',system-ui,sans-serif;color:#e6e6e6}" +
      ".jhfu-m .h{font:600 10px/1 'IBM Plex Mono',monospace;letter-spacing:.06em;text-transform:uppercase;color:#7a7a7a;padding:8px 8px 4px}" +
      ".jhfu-m button{all:unset;box-sizing:border-box;display:block;width:100%;cursor:pointer;padding:6px 8px;border-radius:4px;color:#e6e6e6}" +
      ".jhfu-m button:hover{background:#151515}.jhfu-m button.on{color:#22d3ee}.jhfu-m button.on:before{content:'\\2713  '}" +
      ".jhfu-m .note{padding:6px 8px;color:#8a8a8a;font-size:11px}.jhfu-m input{background:#0d0d0d;color:#eee;border:1px solid #333;border-radius:4px;padding:3px 6px;font:12px 'IBM Plex Mono',monospace}";
    (D.head || D.documentElement).appendChild(st);
  }
  var menuEl = null, menuBtn = null;
  function closeMenu() { if (menuEl) { menuEl.remove(); menuEl = null; } if (menuBtn) { menuBtn.classList.remove("open"); menuBtn = null; } }
  function openMenu(btn, html, onPick) {
    closeMenu(); css();
    menuEl = D.createElement("div"); menuEl.className = "jhfu-m"; menuEl.setAttribute("data-jh-findbar", "1"); menuEl.innerHTML = html;
    D.body.appendChild(menuEl); menuBtn = btn; btn.classList.add("open");
    var r = btn.getBoundingClientRect(), mw = menuEl.offsetWidth, mh = menuEl.offsetHeight;
    var left = Math.max(6, Math.min(r.left, W.innerWidth - mw - 6)), top = r.bottom + 4;
    if (top + mh > W.innerHeight - 6) top = Math.max(6, r.top - mh - 4);
    menuEl.style.left = left + "px"; menuEl.style.top = top + "px";
    menuEl.addEventListener("click", function (e) {
      var b = e.target.closest("button[data-v]"); if (!b) return;
      e.preventDefault(); e.stopPropagation();
      var k = b.getAttribute("data-k"), v = b.getAttribute("data-v"); closeMenu(); onPick(k, v);
    });
    menuEl.addEventListener("change", function (e) {
      var inp = e.target; if (!inp || inp.getAttribute("data-k") !== "indexDate" || !inp.value) return;
      var d = U().dayOf(inp.value); if (isFinite(d)) { closeMenu(); onPick("indexDate", d); }
    });
  }
  D.addEventListener("mousedown", function (e) { if (menuEl && !menuEl.contains(e.target) && !(menuBtn && menuBtn.contains(e.target))) closeMenu(); }, true);
  D.addEventListener("keydown", function (e) { if (e.key === "Escape") closeMenu(); });

  function unitsMenu() {
    var fu = U(), h = "<div class=h>Units</div>";
    fu.UNITS.forEach(function (u) { h += "<button data-k=unit data-v='" + u[0] + "' class='" + (u[0] === sel.unit ? "on" : "") + "'>" + esc(u[1]) + "</button>"; });
    if (sel.unit === "idx") h += "<div class=note>Index date <input type=date data-k=indexDate value='" + (sel.indexDay != null ? fu.iso(sel.indexDay) : "") + "'></div>";
    return h;
  }
  function freqMenu(native) {
    var fu = U(), ch = fu.choices(native), h = "<div class=h>Modify frequency</div>";
    h += "<button data-k=freq data-v='' class='" + (!sel.freq ? "on" : "") + "'>" + esc(native.label) + " (native)</button>";
    ch.forEach(function (c) { h += "<button data-k=freq data-v='" + c.id + "' class='" + (c.id === sel.freq ? "on" : "") + "'>" + esc(c.label) + "</button>"; });
    if (!ch.length) h += "<div class=note>" + (native.intraday ? "Pick a daily or longer time frame to roll this series up." : "This is the lowest frequency; FRED only rolls a series up.") + "</div>";
    return h;
  }
  function methodMenu() {
    var h = "<div class=h>Aggregation method</div>";
    U().METHODS.forEach(function (m) { h += "<button data-k=method data-v='" + m[0] + "' class='" + (m[0] === sel.method ? "on" : "") + "'>" + esc(m[1]) + "</button>"; });
    return h;
  }
  /* a quick frequency icon only rolls up: it is live when FRED would list it for this series */
  function freqOk(id, native) {
    var fu = U(); if (!fu || !native) return false;
    var ch = fu.choices(native); for (var i = 0; i < ch.length; i++) if (ch[i].id === id) return true;
    return false;
  }
  function pick(k, v, points) {
    if (k === "unit") {
      sel.unit = v;
      if (v === "idx" && sel.indexDay == null) {
        /* FRED asks for a date; the first point of the plotted series is the default, the date box moves it */
        var fu = U(), first = points && points.length ? fu.dayOf(points[0].time) : null; sel.indexDay = isFinite(first) ? first : null;
      }
    } else if (k === "freq") sel.freq = v;
    else if (k === "method") sel.method = v;
    else if (k === "indexDate") sel.indexDay = v;
  }

  /* DOM writes only when something changed, so the legend's MutationObserver never feeds itself */
  function set(el, html) { if (el.__h !== html) { el.__h = html; el.innerHTML = html; } }
  function cls(el, c, on) { if (el.classList.contains(c) !== !!on) el.classList.toggle(c, !!on); }
  /* builds the two controls; get() returns {points, native, last, engineMode} for the series on screen */
  function controls(get, apply, quick) {
    var wrap = D.createElement("span"); wrap.className = "jhfu-u"; wrap.setAttribute("data-jhfu", "1");
    var ub = D.createElement("button"); ub.type = "button"; ub.className = "jhfu-b"; ub.title = "Units (FRED): Levels, Change, Percent Change, from Year Ago, annual rates, Index";
    wrap.appendChild(ub);
    var qs = null, qb = [];
    if (quick) {
      qs = D.createElement("span"); qs.className = "jhfu-q"; qs.setAttribute("data-jhfu", "1");
      var mk = function (kind, q) {
        var b = D.createElement("button"); b.type = "button"; b.className = "jhfu-b"; b.title = q[2]; b.textContent = q[1];
        b.setAttribute("data-q", kind + ":" + q[0]); b.__q = { kind: kind, id: q[0] };
        qs.appendChild(b); qb.push(b); return b;
      };
      QUICK_UNITS.forEach(function (q) { mk("unit", q); });
      var sep = D.createElement("span"); sep.className = "jhfu-sep"; qs.appendChild(sep);
      QUICK_FREQS.forEach(function (q) { mk("freq", q); });
      wrap.appendChild(qs);
    }
    var row = D.createElement("div"); row.className = "jhfu-f"; row.setAttribute("data-jhfu", "1");
    row.innerHTML = "<span>Frequency</span>";
    var fb = D.createElement("button"); fb.type = "button"; fb.className = "jhfu-b"; fb.title = "Modify frequency (FRED): roll the series up to a lower frequency";
    var mb = D.createElement("button"); mb.type = "button"; mb.className = "jhfu-b"; mb.title = "Aggregation method";
    var vv = D.createElement("span"); vv.className = "jhfu-v";
    row.appendChild(fb); row.appendChild(mb); row.appendChild(vv);
    function stop(e) { e.preventDefault(); e.stopPropagation(); }
    ["mousedown", "pointerdown", "touchstart", "dblclick"].forEach(function (ev) { [ub, fb, mb].concat(qb).forEach(function (b) { b.addEventListener(ev, function (e) { e.stopPropagation(); }, { passive: true }); }); });
    qb.forEach(function (b) {
      b.addEventListener("click", function (e) {
        stop(e); closeMenu();
        var q = b.__q, g = get();
        if (q.kind === "unit") {
          /* a lit icon goes back to Levels; from an engine change view (YoY %, DoD...) it switches to the FRED unit */
          var eng = g.engineMode && g.engineMode !== "price" && !/^fu_/.test(g.engineMode);
          pick("unit", !eng && sel.unit === q.id ? "lin" : q.id, g.points);
        } else {
          if (!freqOk(q.id, g.native)) return;
          pick("freq", sel.freq === q.id ? "" : q.id, g.points);
        }
        apply();
      });
    });
    ub.addEventListener("click", function (e) { stop(e); if (menuBtn === ub) return closeMenu(); var g = get(); openMenu(ub, unitsMenu(), function (k, v) { pick(k, v, g.points); apply(); }); });
    fb.addEventListener("click", function (e) { stop(e); if (menuBtn === fb) return closeMenu(); var g = get(); openMenu(fb, freqMenu(g.native), function (k, v) { pick(k, v, g.points); apply(); }); });
    mb.addEventListener("click", function (e) { stop(e); if (menuBtn === mb) return closeMenu(); var g = get(); openMenu(mb, methodMenu(), function (k, v) { pick(k, v, g.points); apply(); }); });
    function paint() {
      var g = get(), fu = U(); if (!fu) return;
      var eng = g.engineMode && g.engineMode !== "price" && !/^fu_/.test(g.engineMode);
      set(ub, esc(eng ? (ENGINE_LABEL[g.engineMode] || g.engineMode) : shortLabel()) + " <i>&#9662;</i>");
      cls(ub, "on", eng || sel.unit !== "lin");
      var nat = g.native, f = sel.freq && fu.FREQS[sel.freq] && nat && fu.FREQS[sel.freq][1] > nat.rank ? sel.freq : "";
      set(fb, esc(f ? fu.FREQS[f][0] : (nat ? nat.label : "Native")) + " <i>&#9662;</i>");
      cls(fb, "on", !!f);
      if (mb.style.display !== (f ? "" : "none")) mb.style.display = f ? "" : "none";
      set(mb, esc(methodLabel(sel.method)) + " <i>&#9662;</i>");
      var vt = !eng && !isDefault() && g.last != null ? fmtNum(g.last, sel.unit) : "";
      if (vv.textContent !== vt) vv.textContent = vt;
      qb.forEach(function (b) {
        var q = b.__q;
        if (q.kind === "unit") { cls(b, "on", !eng && sel.unit === q.id); return; }
        var ok = freqOk(q.id, nat);
        cls(b, "off", !ok); cls(b, "on", ok && f === q.id);
        var t = q.id && fu.FREQS[q.id] ? fu.FREQS[q.id][0] : "";
        var tt = ok ? t.replace(", Ending", ", ending") : t + " (not available: " + (nat && nat.intraday ? "pick a daily or longer time frame" : "this series is already " + (nat ? nat.label.toLowerCase() : "at this frequency") + " or lower") + ")";
        if (b.title !== tt) b.title = tt;
      });
    }
    return { unit: wrap, row: row, paint: paint, quick: qs };
  }

  /* ================= main chart (chart.html) ================= */
  function mainChart() {
    var TX = W.JHChartTransforms, fu = U();
    if (!TX || !TX.DEF || !fu || typeof W.jhSetMode !== "function") return false;
    fu.UNITS.forEach(function (u) {
      TX.DEF["fu_" + u[0]] = { fred: true, pct: !!PCT[u[0]], signed: !!SIGNED[u[0]], zero: u[0] === "idx" ? 100 : u[0] === "lin" ? null : 0, compare: u[0] === "idx", label: u[2] };
    });
    var change = TX.change, lastRes = null;
    TX.change = function (points, mode) {
      if (typeof mode === "string" && mode.indexOf("fu_") === 0) {
        var s = selFor(points); s.unit = mode.slice(3);
        var r = fu.compute(points, s); lastRes = r; noteBase(r); return r.points;
      }
      return change.apply(this, arguments);
    };
    function bars() { var b = W.lastBars; return b && b.length ? b : []; }
    function points() { return bars().map(function (b) { return { time: b.time, value: b.close != null ? b.close : b.value }; }); }
    function view() { try { return W.jhGetView ? W.jhGetView() : {}; } catch (e) { return {}; } }
    var cache = { n: -1, t: null, native: null };
    function get() {
      var p = points(), lt = p.length ? p[p.length - 1].time : null;
      if (cache.n !== p.length || cache.t !== lt) { cache = { n: p.length, t: lt, native: p.length > 1 ? fu.nativeOf(p) : null }; }
      var v = view(), last = null;
      if (/^fu_/.test(v.mode || "") && lastRes && lastRes.points.length) last = lastRes.points[lastRes.points.length - 1].value;
      return { points: p, native: cache.native, last: last, engineMode: v.mode };
    }
    function label() {
      var lab = shortLabel();
      if (sel.freq && fu.FREQS[sel.freq]) lab += " · " + fu.FREQS[sel.freq][0] + (sel.method !== "avg" ? " (" + methodLabel(sel.method) + ")" : "");
      return lab;
    }
    function apply() {
      if (isDefault()) { W.jhSetMode("price"); }
      else { TX.DEF["fu_" + sel.unit].label = label(); W.jhSetMode("fu_" + sel.unit); }
      setTimeout(ensure, 0);
    }
    var C = controls(get, apply, true);
    function ensure() {
      var host = D.getElementById("legend"); if (!host) return;
      var sym = host.querySelector(".leg-sym");
      if (sym) {
        if (C.unit.parentNode !== sym) sym.appendChild(C.unit);
        if (C.row.parentNode !== host || C.row.previousSibling !== sym) sym.parentNode.insertBefore(C.row, sym.nextSibling);
      } else {
        /* plain-text legend (FRED and other observation series): the text is the ticker line */
        if (C.unit.parentNode !== host) host.appendChild(C.unit);
        if (C.row.parentNode !== host || C.row.previousSibling !== C.unit) host.insertBefore(C.row, C.unit.nextSibling);
      }
      C.paint();
    }
    var busy = false;
    var mo = new MutationObserver(function () { if (busy) return; busy = true; try { ensure(); } finally { busy = false; } });
    function watch() { var host = D.getElementById("legend"); if (host) { mo.observe(host, { childList: true, characterData: true, subtree: true }); ensure(); return true; } return false; }
    if (!watch()) { var tries = 0, iv = setInterval(function () { if (watch() || ++tries > 60) clearInterval(iv); }, 500); }
    setInterval(function () { if (!menuEl) ensure(); }, 2000); /* time frame or symbol switches that leave the legend text alone */
    W.jhFredUnits = { get: function () { return JSON.parse(JSON.stringify(sel)); }, set: function (s) { Object.assign(sel, s || {}); apply(); }, last: function () { return lastRes; },
      quick: function () { return C.quick ? Array.prototype.map.call(C.quick.querySelectorAll(".jhfu-b"), function (b) { return { q: b.getAttribute("data-q"), on: b.classList.contains("on"), off: b.classList.contains("off") }; }) : []; } };
    return true;
  }

  /* ================= second chart (chart-pro.html) ================= */
  function proChart() {
    var N = null; try { N = typeof NativeChart !== "undefined" ? NativeChart : null; } catch (e) { N = null; } // eslint-disable-line no-undef
    var fu = U(); if (!N || !fu || typeof N.createChart !== "function") return false;
    var panes = {}, building = false;
    function paneOf(el) {
      var c = el && el.closest ? el.closest("[id^='tv-container-']") : null;
      return c ? c.id.replace("tv-container-", "") : (el && el.id ? el.id.replace(/^nch-chart-/, "") : "0");
    }
    var make = N.createChart;
    N.createChart = function (el, opts) {
      var ch = make.call(N, el, opts);
      try { track(el, ch); } catch (e) {}
      return ch;
    };
    var KINDS = ["addCandlestickSeries", "addBarSeries", "addLineSeries", "addAreaSeries", "addBaselineSeries", "addHistogramSeries"];
    function track(el, ch) {
      if (!ch) return;
      var p = paneOf(el), H = { el: el, ch: ch, main: null, data: null, all: [], fu: null };
      panes[p] = H;
      KINDS.forEach(function (k) {
        var add = ch[k]; if (typeof add !== "function") return;
        ch[k] = function (o) {
          var s = add.apply(ch, arguments);
          if (building || !s) return s;
          var scale = o && o.priceScaleId, onRight = !scale || scale === "right";
          H.all.push({ s: s, k: k, right: onRight });
          var mainKind = k === "addCandlestickSeries" || k === "addBarSeries" || k === "addLineSeries" || k === "addAreaSeries" || k === "addBaselineSeries";
          if (!H.main && mainKind && onRight) {
            H.main = s;
            var setData = s.setData;
            s.setData = function (rows) {
              var r = setData.apply(s, arguments);
              try { H.data = rows; H.fu = null; schedule(p); } catch (e) {}
              return r;
            };
          }
          return s;
        };
      });
    }
    var timers = {};
    function schedule(p) { clearTimeout(timers[p]); timers[p] = setTimeout(function () { applyPane(p); }, 30); }
    function points(H) {
      return (H.data || []).map(function (b) { return { time: b.time, value: b.close != null ? b.close : b.value }; }).filter(function (q) { return q.value != null && isFinite(q.value); });
    }
    function restore(H) {
      if (!H.fu) return;
      try { H.ch.removeSeries(H.fu.s); } catch (e) {}
      H.fu.hidden.forEach(function (h) { try { h.s.applyOptions(h.pf ? { visible: true, priceFormat: h.pf } : { visible: true }); } catch (e) {} });
      try { if (H.fu.mode != null) H.ch.priceScale("right").applyOptions({ mode: H.fu.mode }); } catch (e) {}
      H.fu = null;
    }
    function applyPane(p) {
      var H = panes[p]; if (!H || !H.main || !H.el || !H.el.isConnected) return;
      restore(H);
      if (!isDefault()) {
        var pts = points(H); if (pts.length < 2) return;
        var res = fu.compute(pts, selFor(pts)), unit = sel.unit; noteBase(res);
        var hidden = [], pfFU = { type: "custom", minMove: 0.0001, formatter: function (v) { return fmtNum(v, unit); } };
        // the axis labels follow the first series on the scale, which is the hidden price series, so it borrows the unit's format
        H.all.forEach(function (x) { if (x.right) { var pf = null; try { pf = JSON.parse(JSON.stringify(x.s.options().priceFormat || null)); } catch (e) {}
          try { x.s.applyOptions({ visible: false, priceFormat: pfFU }); hidden.push({ s: x.s, pf: pf }); } catch (e) { try { x.s.applyOptions({ visible: false }); hidden.push({ s: x.s, pf: null }); } catch (e2) {} } } });
        var mode = null; try { mode = H.ch.priceScale("right").options().mode; } catch (e) {}
        building = true;
        var s;
        try {
          s = H.ch.addLineSeries({ color: "#22d3ee", lineWidth: 2, priceScaleId: "right", lastValueVisible: true, priceLineVisible: false, pointMarkersVisible: res.points.length <= 80,
            priceFormat: pfFU });
        } finally { building = false; }
        s.setData(res.points.map(function (q) { return { time: q.time, value: q.value }; }));
        var zero = unit === "idx" ? 100 : unit === "lin" ? null : 0;
        if (zero != null) try { s.createPriceLine({ price: zero, color: "rgba(160,160,160,.5)", lineWidth: 1, lineStyle: 2, axisLabelVisible: false }); } catch (e) {}
        try { H.ch.priceScale("right").applyOptions({ mode: 0 }); } catch (e) {}
        H.fu = { s: s, hidden: hidden, mode: mode, res: res };
        if (!res.points.length) H.fu.empty = true;
      }
      paintHead(p);
    }
    var ctl = {};
    function headOf(p) { var c = D.getElementById("tv-container-" + p); return c ? c.querySelector(".native-chart-head") : null; }
    function paintHead(p) {
      var head = headOf(p); if (!head) return;
      var C = ctl[p];
      if (!C) {
        C = ctl[p] = controls(function () {
          var H = panes[p], pts = H ? points(H) : [];
          var last = H && H.fu && H.fu.res.points.length ? H.fu.res.points[H.fu.res.points.length - 1].value : null;
          return { points: pts, native: pts.length > 1 ? fu.nativeOf(pts) : null, last: last, engineMode: "" };
        }, function () {
          Object.keys(panes).forEach(function (q) {
            var H = panes[q];
            if (H && H.main && H.data) applyPane(q);
            else if (H && H.el && H.el.isConnected && !reRendered[q]) { reRendered[q] = 1; try { N.render(State.activeTicker); } catch (e) {} } // eslint-disable-line no-undef
          });
          Object.keys(ctl).forEach(paintHead);
        });
      }
      var sym = head.querySelector(".nch-sym"), meta = head.querySelector(".nch-meta");
      if (sym && C.unit.parentNode !== sym) sym.appendChild(C.unit);
      var after = meta || sym;
      if (after && (C.row.parentNode !== head || C.row.previousSibling !== after)) head.insertBefore(C.row, after.nextSibling);
      C.paint();
    }
    var reRendered = {};
    function sweep() {
      D.querySelectorAll("[id^='tv-container-']").forEach(function (c) {
        if (!c.querySelector(".native-chart-head")) return;
        var p = c.id.replace("tv-container-", "");
        paintHead(p);
      });
    }
    setInterval(function () { if (!menuEl) sweep(); }, 800);
    sweep();
    /* a chart drawn before this file loaded has no captured data: draw the symbol again once so the choice can apply */
    setTimeout(function () {
      var active = null; try { active = State.activeTicker; } catch (e) {} // eslint-disable-line no-undef
      var any = Object.keys(panes).some(function (q) { return panes[q].main; });
      if (active && !any) { try { N.render(active); } catch (e) {} }
    }, 1500);
    W.jhFredUnits = { get: function () { return JSON.parse(JSON.stringify(sel)); }, set: function (s) { Object.assign(sel, s || {}); Object.keys(panes).forEach(applyPane); },
      pane: function (p) { var H = panes[p == null ? Object.keys(panes)[0] : p]; return H && H.fu ? H.fu.res : null; }, panes: function () { return Object.keys(panes); } };
    return true;
  }

  function loadUnits(cb) {
    if (U()) return cb();
    var s = D.querySelector("script[src*='jh-fred-units']");
    if (!s) { s = D.createElement("script"); s.src = "/jh-fred-units.js?v=20261216b"; (D.head || D.documentElement).appendChild(s); }
    s.addEventListener("load", function () { cb(); });
    var n = 0, iv = setInterval(function () { if (U() || ++n > 100) { clearInterval(iv); if (U()) cb(); } }, 100);
  }
  var started = false;
  function start() {
    if (started) return; css();
    var ok = PRO ? proChart() : mainChart();
    if (ok) started = true;
    return ok;
  }
  loadUnits(function () {
    if (start()) return;
    var n = 0, iv = setInterval(function () { if (start() || ++n > 120) clearInterval(iv); }, 250);
  });
})();
