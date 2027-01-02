/* jh-chart-indyoy.js -- change from a year ago and year-over-year % on every indicator window of the main chart.
 *
 * Khalid, 2026-12-21: "Add change from a year ago and year over year percentage change to Rs line vs SPy (rollover) indicator and all
 * the other indicators".
 *
 * Every indicator that the main chart draws in its own window below the price (RS line vs SPY (rollover), RS Line, RSI, MACD, the core
 * six, beta vs leaders, the quant tools, ...) gets two buttons in its window header, the same words as the ticker line icons:
 *   ΔYoY  each line becomes its value minus its value on the same date a year earlier (in the indicator's own units)
 *   %YoY  each line becomes the percent change from that year-ago value
 * A second click on a lit button goes back to the indicator as it was. The pick is kept per indicator (localStorage jh-ind-yoy).
 *
 * How: every indicator window is its own lightweight-charts chart inside #oscwrap .osc[data-oid]. This file patches the chart class's
 * add*Series methods once (through the main chart's prototype, so the engine's code is untouched) and, for series whose chart sits in an
 * indicator window, passes setData/update through the transform below. Fixed guide lines (overbought/oversold bands, 0/50/100 lines,
 * support/resistance rails: every value the same) are hidden in a year-ago view and one zero line is drawn instead. Histogram bars are
 * coloured by the sign of the change.
 *
 * Year ago = the last point on or before the same calendar date one year earlier (Feb 29 -> Feb 28). No point within 31 days of that
 * date (a hole in the data, or the record is younger than a year) leaves the point blank. %YoY needs a year-ago value above zero: a line
 * that is ever at or below zero a year back (MACD, CCI, ROC ...) is shown as the change from a year ago instead, and the header says so,
 * the same rule the site's other year-ago views follow.
 *
 * Indicators drawn on the price chart itself (moving averages, bands) follow the price, so the ticker line's own ΔYoY / %YoY icons cover
 * them; turn marks are dates, not lines, and stay as they are.
 *
 * 1.5.0 (2026-12-28, Khalid: "I should be able to make indicators fit by expanding them and contracting them in side numbers"): every
 * indicator window's numbers on the right can be dragged up or down to stretch or squeeze that window (mouse or finger; down puts
 * more numbers on the scale, up stretches the line), and a
 * double-click (double tap on a phone) on them fits the whole line again. Each window keeps the scale it was given while the chart moves
 * and through repaints, live updates and reloads in the same browser session, for the same ticker, frequency and view; a new ticker
 * starts fitted. In a year-ago view a window that pins its own range (a 0 to 100 gauge) fits its changes instead, so the line no longer
 * vanishes below zero (Blood Indicator's year change looked cut off).
 *
 * 1.6.0 (2027-01-01, Khalid: "there has to be a better way to see early trend reversal on these indicators"): a Turns button. The line
 * is colored by where it is heading instead of by the side of zero, with a mark when a turn is likely and another when it has turned
 * (jh-chart-indturn.js, which holds the rules and their test). On by itself in the S&P 500 box's windows and the Khalid indicators.
 */
(function () {
  "use strict";
  var W = typeof window !== "undefined" ? window : this;
  if (W.JHIndYoY && W.JHIndYoY.version) return;
  var VERSION = "1.7.1", KEY = "jh-ind-yoy", DAY = 86400, GAP_DAYS = 31;

  /* ---------- pure math (tested in tests/chart-ind-yoy.test.js) ---------- */
  function tsec(t) {
    if (typeof t === "number") return t;
    if (typeof t === "string") { var ms = Date.parse(t.length <= 10 ? t + "T00:00:00Z" : t); return isFinite(ms) ? ms / 1000 : NaN; }
    if (t && typeof t === "object" && t.year) return Date.UTC(t.year, (t.month || 1) - 1, t.day || 1) / 1000;
    return NaN;
  }
  function yearBack(sec) {
    var d = new Date(sec * 1000), y = d.getUTCFullYear(), m = d.getUTCMonth(), dd = d.getUTCDate();
    var last = new Date(Date.UTC(y - 1, m + 1, 0)).getUTCDate();
    return Date.UTC(y - 1, m, Math.min(dd, last), d.getUTCHours(), d.getUTCMinutes(), d.getUTCSeconds()) / 1000;
  }
  function num(v) { return typeof v === "number" && isFinite(v); }
  function isConstant(pts) {
    var first = null, n = 0;
    for (var i = 0; i < pts.length; i++) {
      var v = pts[i] && pts[i].value; if (!num(v)) continue;
      if (first === null) first = v; else if (Math.abs(v - first) > 1e-12 * Math.max(1, Math.abs(first))) return false;
      n++;
    }
    return n > 0;
  }
  /* -> {pts:[{time,value?}...], mode:"chg"|"pct", fell:bool}; pts keep every input time (blank where no year-ago value) */
  function yoy(pts, mode) {
    pts = pts || [];
    var T = [], V = [], i;
    for (i = 0; i < pts.length; i++) { var p = pts[i]; if (p && num(p.value)) { var s = tsec(p.time); if (isFinite(s)) { T.push(s); V.push(p.value); } } }
    function back(s) {
      var target = yearBack(s), lo = 0, hi = T.length - 1, k = -1;
      while (lo <= hi) { var mid = (lo + hi) >> 1; if (T[mid] <= target) { k = mid; lo = mid + 1; } else hi = mid - 1; }
      if (k < 0 || T[k] < target - GAP_DAYS * DAY) return -1;
      return k;
    }
    var fell = false;
    if (mode === "pct") {
      for (i = 0; i < T.length; i++) { var kk = back(T[i]); if (kk >= 0 && !(V[kk] > 0)) { fell = true; break; } }
    }
    var m = fell ? "chg" : mode, out = [], base = null;
    for (i = 0; i < pts.length; i++) {
      var q = pts[i]; if (!q) continue;
      var o = { time: q.time };
      if (num(q.value)) {
        var k2 = back(tsec(q.time));
        if (k2 >= 0) { o.value = m === "pct" ? (q.value / V[k2] - 1) * 100 : q.value - V[k2]; base = { raw: q.value, rawTime: q.time, ago: V[k2], agoTime: T[k2] }; }
      }
      if (q.color && o.value != null) o.color = o.value >= 0 ? "#089981" : "#f23645";
      out.push(o);
    }
    return { pts: out, mode: m, fell: fell, base: base };
  }

  /* Top marks on a year-ago line (2026-12-21, tuned on Bitcoin's cycle tops, see TOPS). Two ways a top shows in a year-ago line:
     A blow-off roll: the line made a peak in the top (1-q) of its last W days within the last L days, and has since fallen f of it,
       while price is still within zA of its 365-day high (2011, 2013, 2017 kind: year-ago change peaks with price, then breaks).
     B divergence: price is within zB of its 365-day high but the line is at most d of its own 365-day high, made at least 60 days ago,
       and lower than 30 days ago (2021, 2025 kind: price makes a new high on a weaker year-ago change).
     For the divergence the %YoY line is read as log(1 + %/100), so a +1,000% year and a +100% year compare. No mark within `cool` days of the last one.
     Windows are counted in calendar days, so daily and weekly bars read the same. Nothing looks ahead. */
  function lg(v, isPct) { return isPct ? (v > -99.999 ? Math.log(1 + v / 100) : -12) : v; }
  function rankWin(T, V, W) { /* share of the last W days' values at or below each value (no look-ahead) */
    var out = new Array(V.length), lo = 0;
    for (var i = 0; i < V.length; i++) {
      while (lo < i && T[lo] < T[i] - W * DAY) lo++;
      var n = i - lo; if (n < 150) { out[i] = null; continue; }
      var c = 0; for (var k = lo; k < i; k++) if (V[k] <= V[i]) c++;
      out[i] = c / n;
    }
    return out;
  }
  function prep(line, bars, isPct) {
    var close = {}, i, BT = [], BC = [], T = [], V = [], VL = [];
    for (i = 0; i < bars.length; i++) { var b = bars[i]; if (b && num(b.close)) { var tb = tsec(b.time); BT.push(tb); BC.push(b.close); close[tb] = b.close; } }
    for (i = 0; i < line.length; i++) { var x = line[i]; if (x && num(x.value)) { var tt = tsec(x.time); if (close[tt] != null) { T.push(tt); V.push(x.value); VL.push(lg(x.value, isPct)); } } }
    var C = T.map(function (t) { return close[t]; }), H = new Array(T.length), q = [], bj = 0;
    for (i = 0; i < T.length; i++) {
      while (bj < BT.length && BT[bj] <= T[i]) { while (q.length && BC[q[q.length - 1]] <= BC[bj]) q.pop(); q.push(bj); bj++; }
      while (q.length && BT[q[0]] < T[i] - 365 * DAY) q.shift();
      H[i] = q.length ? BC[q[0]] : null;
    }
    return { T: T, V: V, VL: VL, C: C, H: H, R: {} };
  }
  function tops(line, bars, p, pre) {
    p = p || {};
    var P = pre || prep(line || [], bars || [], !!p.pct), T = P.T, V = P.V, VL = P.VL, C = P.C, H = P.H;
    var W = p.W || 1460; if (!P.R[W]) P.R[W] = rankWin(T, V, W); var R = P.R[W];
    var L = (p.L || 60) * DAY, cool = (p.cool || 240) * DAY, out = [], last = -Infinity, dq = [], yq = [], i, k;
    for (i = 0; i < T.length; i++) {
      while (dq.length && V[dq[dq.length - 1]] <= V[i]) dq.pop(); dq.push(i);
      while (dq.length && T[dq[0]] < T[i] - L) dq.shift();
      while (yq.length && VL[yq[yq.length - 1]] <= VL[i]) yq.pop(); yq.push(i);
      while (yq.length && T[yq[0]] < T[i] - 365 * DAY) yq.shift();
      if (T[i] - last < cool || !(H[i] > 0)) continue;
      var why = null;
      if (p.A !== false) {
        k = dq[0]; var pk = V[k];
        if (pk > 0 && R[k] != null && R[k] >= (p.q != null ? p.q : 0.95) && pk - V[i] >= (p.f != null ? p.f : 0.25) * pk && C[i] >= H[i] * (1 - (p.zA != null ? p.zA : 0.3))) why = "roll";
      }
      if (!why && p.d != null) {
        k = yq[0]; var m30 = null;
        for (var b = i; b >= 0 && T[b] >= T[i] - 30 * DAY; b--) m30 = VL[b];
        if (VL[k] > 0 && VL[i] > 0 && VL[i] <= p.d * VL[k] && T[i] - T[k] >= 60 * DAY && m30 != null && VL[i] < m30 && C[i] >= H[i] * (1 - (p.zB != null ? p.zB : 0.05))) why = "div";
      }
      if (!why) continue;
      last = T[i];
      out.push({ time: T[i], price: C[i], high: H[i], kind: why });
    }
    return out;
  }

  /* Divergence between price and the RS line (2026-12-21, Khalid: "In the RS line vs SPY (rollover) the big divergence between price on
     chart and rs line should be highlighted in red"). Over the last N calendar days price rose while the RS line fell; strength =
     the smaller of the two moves (log), in units of the S&P 500's N-day volatility over the last year (price / RS line gives the
     S&P 500 itself; the gap between a stock and the index can only be as big as the index's own move, so this reads the same on a calm
     fund and on Bitcoin).
     A day is shaded when strength >= k. Tuned by scripts/rs_divergence_study.js, see DIV. Nothing looks ahead. */
  function divergence(rs, bars, p) {
    p = p || {}; var N = (p.N || 60) * DAY, k = p.k != null ? p.k : 0.5, off = k * (p.off != null ? p.off : 1), was = false, i;
    var close = {}; for (i = 0; i < (bars || []).length; i++) { var b = bars[i]; if (b && num(b.close) && b.close > 0) close[tsec(b.time)] = b.close; }
    var T = [], P = [], S = [], orig = [];
    for (i = 0; i < (rs || []).length; i++) { var x = rs[i]; if (!x || !num(x.value) || !(x.value > 0)) continue; var t = tsec(x.time); if (close[t] == null) continue; T.push(t); P.push(Math.log(close[t])); S.push(Math.log(x.value)); orig.push(x.time); }
    var out = [], j = 0, v0 = 0, r1 = 0, r2 = 0, rn = 0, lo = 0;
    for (i = 0; i < T.length; i++) {
      while (j + 1 < i && T[j + 1] <= T[i] - N) j++;
      if (i > 0) { var d = (P[i] - S[i]) - (P[i - 1] - S[i - 1]); r1 += d; r2 += d * d; rn++; }
      while (lo + 1 < i && T[lo + 1] < T[i] - 365 * DAY) { var d0 = (P[lo + 1] - S[lo + 1]) - (P[lo] - S[lo]); r1 -= d0; r2 -= d0 * d0; rn--; lo++; }
      if (T[j] > T[i] - N || T[i] - T[0] < 365 * DAY || rn < 40) { was = false; out.push({ time: orig[i], s: null }); continue; }
      var sd = Math.sqrt(Math.max(1e-12, (r2 - r1 * r1 / rn) / (rn - 1))), perYear = rn / ((T[i] - T[lo]) / (365 * DAY)), sigN = sd * Math.sqrt(perYear * (T[i] - T[j]) / (365 * DAY));
      var dp = P[i] - P[j], dr = S[i] - S[j], st = Math.min(dp, -dr) / sigN;
      was = was ? st >= off : st >= k; /* switches on at k and stays on until it drops under off (no flicker) */
      out.push({ time: orig[i], s: st, on: was, dp: dp, dr: dr });
    }
    return out;
  }

  /* Tuned by scripts/yoy_tops_study.js on Bitcoin vs SPY daily (bars as the chart reads them, ops 8888, Dec 21 2026); record in
     docs/audit/2026-12-21/yoy-tops-study.json. Rules picked on the 2011, 2013, 2017 and 2019 tops only, then checked on 2021 and 2025.
     A top counts as caught when a mark lands from 90 days before to 30 days after it; a false mark is one near no top that was not
     followed by a 40% fall before a 20% rise within a year. */
  var TOPS = {
    chg: { L: 30, q: 0.85, W: 1460, f: 0.1, zA: 0.15, d: 0.8, zB: 0.1, cool: 300,
      record: "Top marks (red: the year-ago change rolls over from a peak; amber: price at a new high on a weaker year-ago change), tested on Bitcoin vs S&P 500. Set on the 2011, 2013, 2017 and 2019 tops: caught 3 of 4 (1 to 7 days after the top; missed 2011), 3 false marks. Checked on the later tops: caught 2 of 2 (18 days before the Nov 8 2021 top, 28 days after the Oct 6 2025 top), 3 false marks (Nov 2020, Mar 2024, Jan 2025). Ether, not used to set it: 3 of 4 tops, 2 false marks. A mark is a warning, not a sure top." },
    pct: { L: 30, q: 0.98, W: 730, f: 0.15, zA: 0.3, d: null, zB: 0.03, cool: 180,
      record: "Top marks (red: the year-ago % change rolls over from a peak), tested on Bitcoin vs S&P 500. Set on the 2011, 2013, 2017 and 2019 tops: caught 2 of 4 (5 days after the 2013 and 2017 tops; missed 2011 and 2019), 1 false mark. Checked on the later tops: caught neither 2021 nor 2025, 2 false marks (Nov 2020, Dec 2023): the % view only marks blow-off tops, so use the change view for Bitcoin tops. Ether, not used to set it: 2 of 4 tops, 3 false marks. A mark is a warning, not a sure top." }
  };
  var TOPS_PANES = { rsline: 1, rsl: 1 };
  /* Tuned by scripts/rs_divergence_study.js on 84 stocks, funds and coins vs SPY (ops 8011 + 8888 bars): picked on 1996-2010,
     checked on 2011-2026; record in docs/audit/2026-12-21/rs-divergence-study.json. */
  var DIV = { N: 120, k: 0.4, off: 0,
    record: "Red shading: over the last 4 months price rose while the RS line vs the S&P 500 fell, both by more than 0.4 of the S&P 500's own usual 4-month move. It switches on there and stays until price stops rising or the RS line stops falling over those 4 months. Tested on 84 stocks, funds and coins: set on 1996-2010 (4.9% of days shaded), the asset then lagged the S&P 500 over the next 3 months 49.2% of the time, against 46.0% on other days; checked on 2011-2026 (7.0% of days shaded): 52.8% against 51.0%. A small edge that held up, not a sell signal; a 10% price fall within 3 months came less often after it (25.3% against 30.7%), so it is not a crash warning." };
  function dailyish(bars) {
    var n = bars.length; if (n < 300) return false;
    var g = []; for (var i = Math.max(1, n - 60); i < n; i++) g.push(tsec(bars[i].time) - tsec(bars[i - 1].time));
    g.sort(function (a, b) { return a - b; }); return g[g.length >> 1] >= 0.9 * DAY;
  }

  /* ---------- page side ---------- */
  function modes() { try { var m = JSON.parse(localStorage.getItem(KEY) || "{}"); return m && typeof m === "object" ? m : {}; } catch (e) { return {}; } }
  function modeOf(id) { var m = modes()[id]; return m === "chg" || m === "pct" ? m : ""; }
  function setMode(id, m) {
    var all = modes(); if (m) all[id] = m; else delete all[id];
    try { localStorage.setItem(KEY, JSON.stringify(all)); } catch (e) {}
  }
  function fmtV(v, m) { if (!num(v)) return "n/a"; var a = Math.abs(v), s = v >= 0 ? "+" : "\u2212"; var t = a >= 1e9 ? (a / 1e9).toFixed(2) + "B" : a >= 1e6 ? (a / 1e6).toFixed(2) + "M" : a >= 1e4 ? (a / 1e3).toFixed(1) + "K" : a >= 100 ? a.toFixed(1) : a.toFixed(a >= 1 ? 2 : 3); return s + t + (m === "pct" ? "%" : ""); }

  var paneOfChart = typeof WeakMap === "function" ? new WeakMap() : null;
  var state = {}, divState = {}; /* oid -> {mode, fell, main:{raw last, value, yearAgoTime}} for checks */
  function paneOf(api) {
    if (paneOfChart && paneOfChart.has(api)) return paneOfChart.get(api);
    var el = null; try { el = api.chartElement && api.chartElement(); } catch (e) {}
    var pane = el && el.closest ? el.closest("#oscwrap .osc[data-oid]") : null;
    if (paneOfChart && el) paneOfChart.set(api, pane || null);
    return pane || null;
  }
  function repaint(id) { try { if (typeof W.jhToggleIndicator === "function") W.jhToggleIndicator(id, true); } catch (e) {} }

  function css() {
    if (document.getElementById("jhiy-css")) return;
    var st = document.createElement("style"); st.id = "jhiy-css";
    /* the chart library puts its logo on every window, over the line; the price chart above keeps the one its licence asks for */
    st.textContent = "#oscwrap .osc-host #tv-attr-logo{display:none}.osc-head .jhiy-b{font:700 10px/16px ui-monospace,SFMono-Regular,Menlo,monospace;color:#9598a1;background:transparent;border:1px solid #2a2e39;border-radius:3px;padding:0 5px;margin:0 0 0 4px;cursor:pointer;white-space:nowrap}" +
      ".osc-head .jhiy-b:hover{color:#e0e3eb;border-color:#5d606b}.osc-head .jhiy-b.on{color:#000;background:#f0b429;border-color:#f0b429}" +
      ".osc-head .jhiy-r{color:#ff1744;border-color:#ff1744;font-weight:800}.osc-head .jhiy-r:hover{color:#fff;background:#ff1744;border-color:#ff1744}" +
      ".osc-head .jhiy-dvb.on{color:#fff;background:rgba(255,23,68,.55);border-color:#ff1744}" +
      ".osc-head .jhiy-dv{font:700 10px ui-monospace,SFMono-Regular,Menlo,monospace;color:#ff1744;margin-left:6px;white-space:nowrap;cursor:help}" +
      ".osc-head .jhiy-v{font:600 11px ui-monospace,SFMono-Regular,Menlo,monospace;color:#f0b429;margin-left:6px;white-space:nowrap}" +
      "@media (max-width:760px){.osc-head .jhiy-b{padding:0 3px;font-size:9px;margin-left:2px}.osc-head .jhiy-v{font-size:10px;margin-left:3px}}";
    (document.head || document.documentElement).appendChild(st);
  }
  /* 2026-12-22, Khalid: "On RS line vs SPY (rollover) you should bring back the indicator. The divergence is just an add on to the
     indicator exactly as the YOY". The window opens as the indicator it always was (line, rollover arrows with their words, readout);
     the red divergence shading is off until its Div button is pressed, like the year-ago buttons, and the choice is kept. */
  var DIVKEY = "jh-ind-div", markState = {};
  function divWanted(id) { try { var m = JSON.parse(localStorage.getItem(DIVKEY) || "{}"); return !!(m && m[id]); } catch (e) { return false; } }
  function setDiv(id, on) { try { var m = JSON.parse(localStorage.getItem(DIVKEY) || "{}") || {}; if (on) m[id] = 1; else delete m[id]; localStorage.setItem(DIVKEY, JSON.stringify(m)); } catch (e) {} }
  function headFor(pane) {
    if (pane.__jhiyHead) return pane.__jhiyHead;
    var head = pane.querySelector(".osc-head"); if (!head) return null;
    var id = pane.getAttribute("data-oid"), cur = modeOf(id);
    css();
    var tag = document.createElement("span"); tag.className = "jhiy-v";
    var nm = head.querySelector(".osc-n");
    if (nm && nm.nextSibling) head.insertBefore(tag, nm.nextSibling); else head.appendChild(tag);
    var anchor = head.querySelector("[data-act]");
    [["chg", "\u0394YoY", "Change from a year ago, in this indicator's own units. Click again for the indicator as it was."],
     ["pct", "%YoY", "Percent change from a year ago. Click again for the indicator as it was."]].forEach(function (b) {
      var btn = document.createElement("button"); btn.type = "button"; btn.className = "jhiy-b" + (cur === b[0] ? " on" : "");
      btn.setAttribute("data-jhiy", b[0]); btn.textContent = b[1]; btn.title = b[2];
      btn.addEventListener("mousedown", function (ev) { ev.stopPropagation(); });
      btn.addEventListener("click", function (ev) {
        ev.preventDefault(); ev.stopPropagation();
        setMode(id, modeOf(id) === b[0] ? "" : b[0]);
        repaint(id);
      });
      if (anchor) head.insertBefore(btn, anchor); else head.appendChild(btn);
    });
    /* 2026-12-21, Khalid: "The rsline vs spy shoild have a R icon for Reset just like in the chart": R puts this window back as it was */
    var rb = document.createElement("button"); rb.type = "button"; rb.className = "jhiy-b jhiy-r"; rb.setAttribute("data-jhiy", "reset"); rb.textContent = "R";
    rb.title = "Reset: this indicator back as it was before the year-ago buttons";
    rb.addEventListener("mousedown", function (ev) { ev.stopPropagation(); });
    rb.addEventListener("click", function (ev) { ev.preventDefault(); ev.stopPropagation(); if (modeOf(id)) { setMode(id, ""); repaint(id); } });
    if (anchor) head.insertBefore(rb, anchor); else head.appendChild(rb);
    if (!REBASE[id]) {
      var tb = document.createElement("button"); tb.type = "button"; tb.className = "jhiy-b jhiy-t"; tb.setAttribute("data-jhiy", "turns"); tb.textContent = "Turns";
      tb.title = "Early turns: colors the year-ago line by where it is heading, and marks above the plot, over its date, when a turn is likely (amber) and when it has turned (red or green). Click again to hide it.";
      tb.addEventListener("mousedown", function (ev) { ev.stopPropagation(); });
      tb.addEventListener("click", function (ev) { ev.preventDefault(); ev.stopPropagation(); var T = W.JHIndTurn; if (!T) return; T.want(id, !T.wanted(id)); repaint(id); });
      tb.__light = function () { var T = W.JHIndTurn; tb.style.display = T ? "" : "none"; tb.classList.toggle("on", !!(T && T.wanted(id))); };
      tb.__light(); head.insertBefore(tb, rb);
    }
    if (id === "rsline") {
      var db = document.createElement("button"); db.type = "button"; db.className = "jhiy-b jhiy-dvb" + (divWanted(id) ? " on" : ""); db.setAttribute("data-jhiy", "div"); db.textContent = "Div";
      db.title = "Red shading where price rose while the RS line fell by more than the S&P 500's usual 4-month move. An add-on: the line stays as it is. Click again to hide it.\n\n" + DIV.record;
      db.addEventListener("mousedown", function (ev) { ev.stopPropagation(); });
      db.addEventListener("click", function (ev) { ev.preventDefault(); ev.stopPropagation(); setDiv(id, !divWanted(id)); repaint(id); });
      head.insertBefore(db, rb);
    }
    pane.__jhiyHead = { head: head, tag: tag, id: id };
    return pane.__jhiyHead;
  }
  function note(pane, mode, res, origAdd, api, tm) {
    var h = headFor(pane); if (!h) return;
    var pts = res.pts, last = null;
    for (var i = pts.length - 1; i >= 0; i--) if (num(pts[i].value)) { last = pts[i]; break; }
    if (!pane.__jhiyMain) {
      pane.__jhiyMain = true;
      h.tag.textContent = (res.mode === "pct" ? "%YoY " : "\u0394YoY ") + (last ? fmtV(last.value, res.mode) : "n/a");
      h.tag.title = res.fell ? "This line is at or below zero a year back, so a percent change has no meaning: shown as the change from a year ago." :
        res.mode === "pct" ? "Percent change from the same date a year earlier." : "Change from the same date a year earlier, in this indicator's own units.";
      if (res.fell) h.tag.textContent += " (change: line goes below zero)";
      if (tm) {
        var lm = tm.marks.length ? tm.marks[tm.marks.length - 1] : null;
        h.tag.title += "\n\n" + tm.record + (lm ? "\nLast mark on this chart: " + lm.date + "." : "\nNo mark on this chart.");
        h.tag.style.cursor = "help";
        if (lm && Date.now() / 1000 - tsec(lm.date) < 45 * DAY) h.tag.textContent += " \u00b7 top mark " + lm.date;
      }
      var b = res.base || {};
      state[h.id] = { mode: res.mode, asked: mode, fell: res.fell, value: last ? last.value : null, time: last ? last.time : null,
        raw: b.raw != null ? b.raw : null, agoValue: b.ago != null ? b.ago : null, agoTime: b.agoTime != null ? b.agoTime : null,
        tops: tm ? tm.marks : null };
    }
    if (!pane.__jhiyZero && origAdd) {
      pane.__jhiyZero = true;
      try {
        var z = origAdd.call(api, { color: "rgba(120,123,134,.55)", lineWidth: 1, lineStyle: 2, lastValueVisible: false, priceLineVisible: false, crosshairMarkerVisible: false, autoscaleInfoProvider: function () { return null; } });
        z.setData(pts.filter(function (p) { return p.time != null; }).map(function (p) { return { time: p.time, value: 0 }; }));
      } catch (e) {}
    }
  }
  /* 2026-12-21 (Khalid's photo, BTC-USD: "Your RS line vs spy indicator is off"): the engine's RS line starts at 100 on the first shared
     day, so Bitcoin (first day 2010, $0.06) read 832,236,797. The RS line windows now read 100 = where the line stood a year before the
     last bar, so the number says how far the asset is ahead of (above 100) or behind (below) the S&P 500 over the last year. Rebasing
     multiplies the whole line by one number, so its shape, the rollover marks, the year-ago % view, the top marks and the divergence
     shading are unchanged (each is a ratio or a rank). */
  function rebase(data) {
    var n = data.length, last = null, i;
    for (i = n - 1; i >= 0; i--) if (data[i] && num(data[i].value) && data[i].value > 0) { last = data[i]; break; }
    if (!last) return { pts: data, f: 1 };
    var target = yearBack(tsec(last.time)), base = null;
    for (i = 0; i < n; i++) { var x = data[i]; if (!x || !num(x.value) || !(x.value > 0)) continue; if (tsec(x.time) <= target) base = x.value; else break; }
    if (base == null) for (i = 0; i < n; i++) if (data[i] && num(data[i].value) && data[i].value > 0) { base = data[i].value; break; }
    var f = 100 / base;
    if (!isFinite(f) || f === 1) return { pts: data, f: 1 };
    return { pts: data.map(function (x) { if (!x || !num(x.value)) return x; var o = {}; for (var k in x) o[k] = x[k]; o.value = x.value * f; return o; }), f: f };
  }
  var REBASE = { rsline: 1, rsl: 1 };
  function fmtLevel(v) { return Math.abs(v) >= 100 ? v.toLocaleString("en-US", { maximumFractionDigits: 2, minimumFractionDigits: 2 }) : v.toFixed(2); }
  var SAY100 = "RS line = 100 where it stood a year before the last bar: above 100 means ahead of the S&P 500 over the last year.";
  /* runs as a microtask: after the engine has written its own readout and hover in the same paint, and before the screen is drawn, so
     the raw number never shows for a frame (a setTimeout could let one paint through on a fast repaint) */
  function soon(fn) { try { Promise.resolve().then(fn); } catch (e) { setTimeout(fn, 0); } }
  function fixReadout(pane, v) {
    soon(function () {
      var ve = pane.querySelector(".osc-v"); if (!ve || !num(v)) return;
      var t = ve.textContent || "", m = t.match(/^[\s\d.,\u2212-]+/);
      ve.textContent = fmtLevel(v) + (m ? t.slice(m[0].length).replace(/^\s*/, t.slice(m[0].length) ? " " : "") : (t ? " " + t : ""));
      /* in front of the engine's own words, which hold the market top warning (until Dec 21 this replaced them) */
      var was = String(ve.title || ""); if (was.indexOf(SAY100) !== 0) ve.title = SAY100 + (was ? " " + was : "");
    });
  }
  function thinMarks(api, s) {
    var mk0 = s.setMarkers.bind(s), all = [], lastKey = "", got = false; /* the dashed 100 line shares the window and gets no arrows: only the RS line reports */
    function apply() {
      /* the window follows the price chart, so before it has a range of its own the price chart's range is the one it will show */
      var span = 0, w = 0;
      [api, W.jhDeskChart].forEach(function (c) { if (span || !c) return; try { var v = c.timeScale().getVisibleRange(); if (v) span = (tsec(v.to) - tsec(v.from)) / 86400; } catch (e) {} });
      [api, W.jhDeskChart].forEach(function (c) { if (w || !c) return; try { w = c.timeScale().width(); } catch (e) {} });
      /* about 70 px of room per word */
      var gap = span && w ? span * 70 / Math.max(200, w) : 0, prev = -Infinity, key = Math.round(gap);
      if (key === lastKey) return; lastKey = key;
      var out = all.map(function (x) {
        var o = {}; for (var k in x) o[k] = x[k];
        var t = tsec(x.time) / 86400;
        if (x.text) { if (t - prev >= gap) prev = t; else o.text = ""; }
        return o;
      });
      try { mk0(out); } catch (e) {}
      if (got) markState.rsline = { arrows: out.length, words: out.filter(function (x) { return !!x.text; }).length, spanDays: Math.round(span) };
    }
    s.setMarkers = function (m) { got = true; all = (m || []).slice().sort(function (a, b) { return tsec(a.time) - tsec(b.time); }); lastKey = ""; apply(); };
    try { api.timeScale().subscribeVisibleLogicalRangeChange(function () { clearTimeout(s.__jhthin); s.__jhthin = setTimeout(apply, 80); }); } catch (e) {}
    s.__jhThinMarks = function () { return all.length; };
  }
  function shadeDiv(api, pane, data) {
    var bars = W.lastBars || [], h = headFor(pane); if (!h || !dailyish(bars) || !ORIG.addHistogramSeries) return;
    var dv = divergence(data, bars, DIV), on = dv.filter(function (x) { return x.on; });
    var sh = ORIG.addHistogramSeries.call(api, { priceScaleId: "jhdiv", lastValueVisible: false, priceLineVisible: false, base: 0 });
    try { api.priceScale("jhdiv").applyOptions({ scaleMargins: { top: 0, bottom: 0 }, visible: false }); } catch (e) {}
    /* shade every bar of the window from each shaded day to the next RS day, weekends and holidays included, so a stretch reads as one
       red band (the RS line only has days the S&P 500 traded, the window has every bar of the chart) */
    var BT = bars.map(function (b) { return b.time; }), k2 = 0, onAt = null, dense = [];
    for (var bi = 0; bi < BT.length; bi++) {
      var tb = tsec(BT[bi]);
      while (k2 < dv.length && tsec(dv[k2].time) <= tb) { onAt = dv[k2].on; k2++; }
      dense.push(onAt ? { time: BT[bi], value: 1, color: "rgba(255,23,68,0.24)" } : { time: BT[bi] });
    }
    sh.setData(dense);
    var spans = [], cur = null;
    dv.forEach(function (x) { if (x.on) { if (!cur) { cur = { from: x.time, to: x.time }; spans.push(cur); } else cur.to = x.time; } else cur = null; });
    var day = function (t) { return new Date(tsec(t) * 1000).toISOString().slice(0, 10); };
    var lastOn = dv.length && dv[dv.length - 1].on, ls = spans.length ? spans[spans.length - 1] : null;
    var chip = pane.querySelector(".jhiy-dv"); if (!chip) { chip = document.createElement("span"); chip.className = "jhiy-dv"; h.head.insertBefore(chip, h.tag.nextSibling); }
    chip.textContent = "\u25fc divergence" + (lastOn ? " now" : "");
    chip.title = DIV.record + (ls ? "\nLast shaded stretch on this chart: " + day(ls.from) + " to " + day(ls.to) + (lastOn ? " (still on)" : "") + "." : "\nNo shaded stretch on this chart.");
    divState[h.id] = { on: !!lastOn, stretches: spans.length, days: on.length, last: ls ? { from: day(ls.from), to: day(ls.to) } : null };
  }
  function turnsOn(id) { try { return !!(W.JHIndTurn && W.JHIndTurn.wanted(id)); } catch (e) { return false; } }
  function turns(api, pane, id, s, pts, raw, mode, add) {
    if (REBASE[id] || !turnsOn(id)) return null;
    try { return W.JHIndTurn.apply({ api: api, pane: pane, id: id, series: s, pts: pts, raw: raw, mode: mode, info: function (k, p) { return info(api, k, p); }, add: add ? function (o) { var l = add.call(api, o); try { paneScale(api, pane, l); } catch (e) {} return l; } : null }); } catch (e) { return null; }
  }
  /* 2027-01-01, Khalid: "All the arrow you put in the indicators are inconvenient bcs they hide the indicator". Nothing is drawn on an
     indicator's line any more: every arrow and dot an indicator window gets, from whichever file, stands in a thin strip between the
     window's title and its plot, over its own date; the pointer or a tap says what it is. The strip also holds the few words that used
     to lie on the plot (a window's own record, the names of two lines). Only the squeeze dots of TTM Squeeze stay on their zero line. */
  var LANE = 12, TONE = "#868b99";
  function laneFor(api, pane) {
    var L = pane.__jhlane; if (L && L.api === api) return L;
    L = pane.__jhlane = { api: api, sets: [], info: {}, el: null, cv: null, row: null, tip: null, raf: 0, seen: [] };
    return L;
  }
  function laneEl(L, pane) {
    if (L.el) return L.el;
    var host = pane.querySelector(".osc-host"); if (!host) return null;
    if (!document.getElementById("jhlane-css")) {
      var st = document.createElement("style"); st.id = "jhlane-css";
      st.textContent = "#oscwrap .jhlane{flex:none;position:relative;overflow:hidden}#oscwrap .jhlane-i{display:flex;gap:10px;height:15px;padding:0 10px;font:11px/15px ui-monospace,SFMono-Regular,Menlo,monospace;color:" + TONE + ";white-space:nowrap;overflow:hidden}" +
        "#oscwrap .jhlane-i span{flex:none}#oscwrap .jhlane-i span:last-child{flex:0 1 auto;min-width:0;overflow:hidden;text-overflow:ellipsis}#oscwrap .jhlane canvas{display:block;height:" + LANE + "px;cursor:help}" +
        "#oscwrap .jhlane-t{position:absolute;top:2px;z-index:8;display:none;padding:2px 7px;border-radius:3px;background:#2a2e39;color:#fff;font:600 11px/16px ui-monospace,SFMono-Regular,Menlo,monospace;white-space:nowrap;pointer-events:none}" +
        "#oscwrap .osc.osc-hid .jhlane{display:none}@media(max-width:760px){#oscwrap .jhlane-i{font-size:10px;padding:0 6px;gap:7px}}";
      (document.head || document.documentElement).appendChild(st);
    }
    var el = document.createElement("div"), row = document.createElement("div"), cv = document.createElement("canvas"), tip = document.createElement("div"), off = 0;
    el.className = "jhlane"; row.className = "jhlane-i"; tip.className = "jhlane-t"; row.style.display = cv.style.display = "none";
    el.appendChild(row); el.appendChild(cv); pane.insertBefore(el, host); pane.appendChild(tip);
    L.el = el; L.row = row; L.cv = cv; L.tip = tip;
    function at(ev, keep) {
      var x = ev.clientX - cv.getBoundingClientRect().left, best = null;
      L.seen.forEach(function (m) { if (!best || Math.abs(m.x - x) < Math.abs(best.x - x)) best = m; });
      clearTimeout(off);
      if (!best || Math.abs(best.x - x) > (keep ? 16 : 9)) { tip.style.display = "none"; return; }
      tip.textContent = best.say; tip.style.display = "block";
      tip.style.left = Math.max(2, Math.min(best.x - tip.offsetWidth / 2, pane.clientWidth - tip.offsetWidth - 4)) + "px";
      if (keep) off = setTimeout(function () { tip.style.display = "none"; }, 3500);
    }
    cv.addEventListener("mousemove", function (ev) { at(ev, false); });
    cv.addEventListener("mouseleave", function () { off = setTimeout(function () { tip.style.display = "none"; }, 50); });
    cv.addEventListener("click", function (ev) { ev.stopPropagation(); at(ev, true); });
    try { L.api.timeScale().subscribeVisibleLogicalRangeChange(function () { laneSoon(L); }); } catch (e) {}
    try { L.api.timeScale().subscribeSizeChange(function () { laneSoon(L); }); } catch (e) {}
    return el;
  }
  function laneSoon(L) { if (L.raf || !L.cv) return; L.raf = requestAnimationFrame(function () { L.raf = 0; laneDraw(L); }); }
  function laneSay(m) {
    if (m.tip) return m.tip;
    var d = ""; try { d = new Date(tsec(m.time) * 1000).toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" }); } catch (e) {}
    return (m.text ? m.text + ", " : m.shape === "arrowUp" ? "Up, " : m.shape === "arrowDown" ? "Down, " : "") + d;
  }
  function laneDraw(L) {
    var cv = L.cv, all = [], ts = null, w = 0; if (!cv || !cv.isConnected) return;
    L.sets.forEach(function (q) { all = all.concat(q.m); });
    cv.style.display = all.length ? "" : "none"; L.seen = []; if (!all.length) return;
    try { ts = L.api.timeScale(); w = ts.width(); if (!(w > 0)) w = L.api.paneSize().width; } catch (e) { return; }      // a window without the date axis says width 0
    if (!(w > 0)) return;
    var r = W.devicePixelRatio || 1, g = cv.getContext("2d"); if (!g) return;
    cv.style.width = w + "px"; cv.width = Math.round(w * r); cv.height = Math.round(LANE * r); g.setTransform(r, 0, 0, r, 0, 0); g.clearRect(0, 0, w, LANE);
    all.forEach(function (m) { var x = null; try { x = ts.timeToCoordinate(m.time); } catch (e) {} if (num(x) && x >= 0 && x <= w) L.seen.push({ x: x, m: m, say: laneSay(m) }); });
    L.seen.sort(function (a, b) { return a.x - b.x; });
    g.font = "600 9px ui-monospace,SFMono-Regular,Menlo,monospace"; g.textBaseline = "middle";
    L.seen.forEach(function (q, i) {
      var m = q.m, h = (m.size || 1) > 1 ? 4.5 : 3.5, y = LANE / 2, nx = L.seen[i + 1]; g.fillStyle = m.color || TONE; g.beginPath();
      if (m.shape === "arrowUp") { g.moveTo(q.x - h, y + h); g.lineTo(q.x + h, y + h); g.lineTo(q.x, y - h); }
      else if (m.shape === "arrowDown") { g.moveTo(q.x - h, y - h); g.lineTo(q.x + h, y - h); g.lineTo(q.x, y + h); }
      else if (m.shape === "square") g.rect(q.x - h + 1, y - h + 1, 2 * h - 2, 2 * h - 2);
      else g.arc(q.x, y, h - 0.5, 0, 2 * Math.PI);
      g.fill();
      if (m.text) { var tw = g.measureText(m.text).width; if (q.x + h + 3 + tw < (nx ? nx.x - 7 : w)) g.fillText(m.text, q.x + h + 3, y + 0.5); }      // a word only where it has room
    });
  }
  function toLane(api, pane, s) {
    if (!s.setMarkers || s.__jhlane) return;
    s.__jhlane = true;
    var raw = s.setMarkers.bind(s), L = laneFor(api, pane), q = null;
    s.setMarkers = function (list) {
      var on = [], off = []; (Array.isArray(list) ? list : []).forEach(function (m) { if (m) (m.position === "inBar" ? on : off).push(m); });
      if (on.length || s.__jhon) { s.__jhon = true; raw(on); }
      if (!q) { if (!off.length) return; q = { m: [] }; L.sets.push(q); }
      q.m = off; if (off.length) laneEl(L, pane); laneDraw(L); laneSoon(L);
    };
  }
  /* a few words in a window's strip: parts = [[text, color], ...]; an empty list takes them away */
  function info(api, key, parts) {
    var pane = paneOf(api); if (!pane) return false;
    var L = laneFor(api, pane); L.info[key] = parts || []; if (!laneEl(L, pane)) return false;
    L.row.textContent = ""; if (pane.__jhkey) L.row.appendChild(pane.__jhkey);      // the key of names (jh-chart-labels.js) shares this row
    ["names", "ahead", "record"].forEach(function (k) { (L.info[k] || []).forEach(function (p) { if (!p[0]) return; var e = document.createElement("span"); e.textContent = p[0]; if (p[1]) e.style.color = p[1]; L.row.appendChild(e); }); });
    L.row.style.display = L.row.childNodes.length ? "" : "none";
    return true;
  }
  function wrapSeries(api, s, origAdd) {
    var pane = paneOf(api); if (!pane || !s || s.__jhiy) return s;
    try { toLane(api, pane, s); } catch (e) {}
    /* the name on a line's own value tag covers the line's last months and only repeats the window's title */
    try { var tl = String(s.options().title || "").toLowerCase(), nm = String((pane.querySelector(".osc-n") || {}).textContent || "").toLowerCase(); if (tl && nm && (nm.indexOf(tl) === 0 || tl.indexOf(nm) === 0)) s.applyOptions({ title: "" }); } catch (e) {}
    try { paneScale(api, pane, s); } catch (e) {}
    oscApis.add(api); bindAlign(); alignSoon();
    var id = pane.getAttribute("data-oid"), mode = modeOf(id);
    headFor(pane);
    var divOn = id === "rsline";
    function divHook(data) {
      if (!divOn || pane.__jhdv || !Array.isArray(data) || isConstant(data)) return;
      if (!divWanted(id)) { divState[id] = { off: true }; return; }
      var n = 0; for (var q = 0; q < data.length; q++) if (data[q] && num(data[q].value)) n++;
      if (n < 300) return;
      pane.__jhdv = true; try { shadeDiv(api, pane, data); } catch (e) {}
    }
    if (!mode) {
      delete state[id];
      if (!REBASE[id] && turnsOn(id) && !s.__jhtl) {
        s.__jhtl = true;
        var setL = s.setData.bind(s), mkL = s.setMarkers ? s.setMarkers.bind(s) : null, own = [], mine = [];
        var putL = function () { if (mkL) try { mkL(own.concat(mine).sort(function (a, b) { return tsec(a.time) - tsec(b.time); })); } catch (e) {} };
        if (mkL) s.setMarkers = function (m) { own = Array.isArray(m) ? m.slice() : []; putL(); };
        s.setData = function (d) {
          var r = setL(d), t = Array.isArray(d) && !isConstant(d) ? turns(api, pane, id, s, d, d, "", null) : null;
          if (t) { mine = t.marks; putL(); }
          return r;
        };
      }
      if ((divOn || REBASE[id]) && !s.__jhdvw) {
        s.__jhdvw = true; var set0 = s.setData.bind(s);
        s.setData = function (d) {
          if (REBASE[id] && Array.isArray(d) && !isConstant(d)) {
            var rb = rebase(d), lv = null;
            for (var q = rb.pts.length - 1; q >= 0; q--) if (rb.pts[q] && num(rb.pts[q].value)) { lv = rb.pts[q].value; break; }
            var r = set0(rb.pts); divHook(rb.pts);
            if (rb.f !== 1 && lv != null) { s.__jhRebased = true; fixReadout(pane, lv); }
            return r;
          }
          var r2 = set0(d); divHook(d); return r2;
        };
        /* the level view's rollover arrows keep their words; on long views, where they would sit on top of each other, a word goes on
           an arrow only when the last worded arrow is far enough back (arrows themselves all stay) */
        if (id === "rsline" && s.setMarkers) thinMarks(api, s);
      }
      return s;
    }
    s.__jhiy = true;
    /* 2026-12-28: a window that pins its own range (the Khalid gauges pin 0 to 100) would cut every change below zero off: in a year-ago
       view the window fits the changes instead */
    try { var ao = s.options && s.options(); if (ao && typeof ao.autoscaleInfoProvider === "function") s.applyOptions({ autoscaleInfoProvider: function (base) { return base(); } }); } catch (e) {}
    var setRaw = s.setData.bind(s), updRaw = s.update ? s.update.bind(s) : null, raw = [], pctFmt = false;
    var mkRaw = s.setMarkers ? s.setMarkers.bind(s) : null, engineMk = [], topMk = [], topOn = false, turnMk = null;
    /* in a year-ago view the tested top marks stand alone: the level view's own "RS roll" marks belong to the line as it was */
    function marks() { if (!mkRaw) return; var all = (topOn || turnMk ? [] : engineMk).concat(topMk, turnMk || []); all.sort(function (a, b) { return tsec(a.time) - tsec(b.time); }); try { mkRaw(all); } catch (e) {} }
    if (mkRaw) s.setMarkers = function (m) { engineMk = Array.isArray(m) ? m.slice() : []; marks(); };
    function topMarks(res) {
      topMk = [];
      var cfg = TOPS[res.mode], bars = W.lastBars || [];
      if (!TOPS_PANES[id] || !cfg || isConstant(raw) || !dailyish(bars)) return null;
      /* on an S&P 500 chart the RS Line is the broad market vs the S&P 500, not a stock or coin vs it: the Bitcoin rules don't apply */
      var sym = ""; try { sym = String((W.jhGetView && W.jhGetView().symbol) || ""); } catch (e) {}
      if (id === "rsl" && /^(SPY|\^?GSPC|\^?SPX|SP500|\^?INX|VOO|IVV|SPLG|ES=F|ES1!)$/i.test(sym)) return null;
      var orig = {}; res.pts.forEach(function (p) { orig[tsec(p.time)] = p.time; });
      var tp = tops(res.pts, bars, Object.assign({ pct: res.mode === "pct" }, cfg));
      topOn = true;
      topMk = tp.map(function (m) { return { time: orig[m.time], position: "aboveBar", shape: "arrowDown", color: m.kind === "div" ? "#ffab00" : "#ff1744", text: "" }; });
      marks();
      return { record: cfg.record, marks: tp.map(function (m) { return { date: new Date(m.time * 1000).toISOString().slice(0, 10), kind: m.kind, price: m.price }; }) };
    }
    function draw() {
      divHook(raw);
      if (!raw.length || !raw.some(function (p) { return p && num(p.value); })) return setRaw(raw);
      if (isConstant(raw)) return setRaw(raw.map(function (p) { return { time: p.time }; }));
      var res = yoy(raw, mode);
      if (res.mode === "pct" && !pctFmt) { pctFmt = true; try { s.applyOptions({ priceFormat: { type: "custom", minMove: 0.01, formatter: function (v) { return (v >= 0 ? "+" : "") + v.toFixed(1) + "%"; } } }); } catch (e) {} }
      var tn = turns(api, pane, id, s, res.pts, raw, res.mode, ORIG.addLineSeries || origAdd);
      setRaw(tn ? tn.pts : res.pts);
      if (tn) { turnMk = tn.marks; marks(); }
      var tm = topMarks(res);
      if (!s.jhTurnSkip) note(pane, mode, res, origAdd, api, tm);      /* the header's number belongs to the window's main line, not its second one */
    }
    s.setData = function (data) { raw = Array.isArray(data) ? data.slice() : []; if (REBASE[id] && raw.length && !isConstant(raw)) raw = rebase(raw).pts; return draw(); };
    if (updRaw) s.update = function (pt) {
      if (!pt) return;
      var t = tsec(pt.time), n = raw.length, lt = n ? tsec(raw[n - 1].time) : NaN;
      if (n && t === lt) raw[n - 1] = pt; else raw.push(pt);
      return draw();
    };
    return s;
  }
  /* 2026-12-21 (same photo): the indicator windows follow the price chart by bar number. When the price chart shows other points than the
     bars the windows are drawn from (a W / B / M / Q / S / A frequency on the ticker line, a line view that drops days), bar number 600 on
     the price chart is a week in 2026 but a day in 2011 in the windows, so the windows showed other years than the chart. After every move
     of the price chart each window is set to the same dates instead. Second cause (ops 8891): in long views the price chart lets bars be
     thinner than lightweight-charts' 0.5 px floor; the windows kept the floor, so on All they could show only the last few years. */
  var aligning = false;
  function lowerIdx(T, t) { var lo = 0, hi = T.length - 1, k = 0; while (lo <= hi) { var m = (lo + hi) >> 1; if (T[m] <= t) { k = m; lo = m + 1; } else hi = m - 1; } return k; }
  function alignPanes() {
    if (aligning) return;
    var ch = W.jhDeskChart, B = W.lastBars || [];
    if (!ch || B.length < 2) return;
    var hosts = []; oscApis.forEach(function (a) { var el = null; try { el = a.chartElement(); } catch (e) {} if (el && el.isConnected) hosts.push(a); else oscApis.delete(a); });
    if (!hosts.length) return;
    var ts = ch.timeScale(), lr = null, vr = null;
    try { lr = ts.getVisibleLogicalRange(); vr = ts.getVisibleRange(); } catch (e) {}
    if (!lr || !vr) return;
    var BT = B.map(function (x) { return tsec(x.time); }), tf = tsec(vr.from), tt = tsec(vr.to);
    function lg(t) { try { var c = ts.timeToCoordinate(t); return c == null ? null : ts.coordinateToLogical(c); } catch (e) { return null; } }
    function pidx(t) { var k = lowerIdx(BT, t); if (k < BT.length - 1 && BT[k] < t) k += (t - BT[k]) / Math.max(1, BT[k + 1] - BT[k]); return k; }
    var Lf = lg(vr.from), Lt = lg(vr.to);
    if (Lf == null || Lt == null) return;
    var pf = pidx(tf), pt = pidx(tt), k = Lt > Lf ? (pt - pf) / (Lt - Lf) : 1;
    var to = { from: pf - (Lf - lr.from) * k, to: pt + (lr.to - Lt) * k };
    if (!(to.to > to.from)) return;
    aligning = true;
    for (var i = 0; i < hosts.length; i++) try {
      var pts = hosts[i].timeScale(), w = 0; try { w = pts.width(); } catch (e) {}
      /* the price chart lets a bar be thinner than lightweight-charts' 0.5 px floor in long views (fitBarFloor); a window that keeps the
         floor can't show as many bars, so it showed only the last few years */
      var need = (w || 600) / (to.to - to.from), cur = pts.options().minBarSpacing;
      if (need < cur) pts.applyOptions({ minBarSpacing: Math.max(0.001, need * 0.9) });
      pts.setVisibleLogicalRange(to);
    } catch (e) {}
    aligning = false;
    alignState = { main: { from: iso(tf), to: iso(tt) }, panes: { from: iso(BT[Math.max(0, Math.min(BT.length - 1, Math.round(to.from)))]), to: iso(BT[Math.max(0, Math.min(BT.length - 1, Math.round(to.to)))]) }, k: k };
  }
  function iso(t) { return new Date(t * 1000).toISOString().slice(0, 10); }
  var alignState = null, alignBound = null, alignTimer = null, alignTimer2 = null, oscApis = typeof Set === "function" ? new Set() : { forEach: function () {}, add: function () {}, delete: function () {} };
  function alignSoon() { clearTimeout(alignTimer); clearTimeout(alignTimer2); alignTimer = setTimeout(alignPanes, 60); alignTimer2 = setTimeout(alignPanes, 500); }
  function bindAlign() {
    var ch = W.jhDeskChart; if (!ch || alignBound === ch) return;
    alignBound = ch;
    try { ch.timeScale().subscribeVisibleLogicalRangeChange(function () { alignPanes(); }); } catch (e) {}
  }
  /* ---------- 1.5.0: stretch and squeeze each window by its numbers on the right ---------- */
  var SCALEKEY = "jh-pane-scale", scaleState = {};
  function scaleKey(id) {
    var v = {}; try { v = (W.jhGetView && W.jhGetView()) || {}; } catch (e) {}
    return [id, v.symbol || "", v.tf || "", modeOf(id) || "", v.mode || ""].join("|");
  }
  function scales() { try { var m = JSON.parse(sessionStorage.getItem(SCALEKEY) || "{}"); return m && typeof m === "object" ? m : {}; } catch (e) { return {}; } }
  function putScale(k, r) { var m = scales(); if (r) m[k] = r; else delete m[k]; try { sessionStorage.setItem(SCALEKEY, JSON.stringify(m)); } catch (e) {} }
  function rightOf(api) { try { return api.priceScale("right"); } catch (e) { return null; } }
  /* the window's visible numbers: read from a series on the right scale that has points (top and bottom of the window) */
  function visible(api) {
    var st = api.__jhps; if (!st) return null;
    var h = 0; try { h = api.paneSize().height; } catch (e) {}
    if (!(h > 10)) return null;
    for (var i = 0; i < st.series.length; i++) {
      var s = st.series[i], o = {}; try { o = s.options(); } catch (e) {}
      if (o.priceScaleId && o.priceScaleId !== "right") continue;
      try { var a = s.coordinateToPrice(0), b = s.coordinateToPrice(h); if (num(a) && num(b) && a !== b) return { top: a, bot: b }; } catch (e) {}
    }
    return null;
  }
  function remember(api) {
    var st = api.__jhps; if (!st) return;
    var k = scaleKey(st.id);
    if (!st.manual) { putScale(k, null); scaleState[st.id] = { fitted: true }; return; }
    putScale(k, { top: st.manual.hi, bot: st.manual.lo }); scaleState[st.id] = { fitted: false, top: st.manual.hi, bot: st.manual.lo };
  }
  /* the window shows lo..hi: every series in it reports that range to the scale, which fits it edge to edge. lightweight-charts 4 has no
     call that sets a price range, and its own axis drag stays off in these windows (the engine turns every gesture off), so this file
     does the drag itself */
  function rangeFn(st) { return function () { return st.manual ? { priceRange: { minValue: st.manual.lo, maxValue: st.manual.hi } } : null; }; }
  function setRange(api, lo, hi) {
    var st = api.__jhps, ps = rightOf(api); if (!st || !ps || !num(lo) || !num(hi) || !(hi > lo)) return;
    if (!st.orig) {
      st.orig = st.series.map(function (s) { var o = {}; try { o = s.options(); } catch (e) {} return o.autoscaleInfoProvider; });
      try { st.margins = ps.options().scaleMargins; } catch (e) {}
      st.fn = rangeFn(st);
      st.series.forEach(function (s) { try { s.applyOptions({ autoscaleInfoProvider: st.fn }); } catch (e) {} });
      try { ps.applyOptions({ autoScale: true, scaleMargins: { top: 0, bottom: 0 } }); } catch (e) {}
    }
    st.manual = { lo: lo, hi: hi };
    /* a fresh provider makes the scale read the range again at once */
    st.fn = rangeFn(st);
    st.series.forEach(function (s) { try { s.applyOptions({ autoscaleInfoProvider: st.fn }); } catch (e) {} });
    try { ps.applyOptions({ autoScale: true }); } catch (e) {}
  }
  function fit(api) {
    var st = api.__jhps, ps = rightOf(api); if (!st) return;
    if (st.orig) {
      st.series.forEach(function (s, i) { try { s.applyOptions({ autoscaleInfoProvider: st.orig[i] || function (base) { return base(); } }); } catch (e) {} });
      try { if (st.margins) ps.applyOptions({ scaleMargins: st.margins }); ps.applyOptions({ autoScale: true }); } catch (e) {}
    }
    st.orig = null; st.manual = null;
    remember(api);
  }
  function restore(api) {
    var st = api.__jhps; if (!st || st.restored) return;
    st.restored = true;
    var r = scales()[scaleKey(st.id)];
    if (!r || !num(r.top) || !num(r.bot)) { scaleState[st.id] = { fitted: true }; return; }
    setRange(api, Math.min(r.top, r.bot), Math.max(r.top, r.bot));
    scaleState[st.id] = { fitted: false, top: r.top, bot: r.bot, restored: true };
  }
  function onAxis(el, x) { var r = el.getBoundingClientRect(), w = 56; try { w = Math.max(40, el.querySelector("td:last-child") ? el.querySelector("td:last-child").getBoundingClientRect().width : 56); } catch (e) {} return x >= r.right - w; }
  function bindDrag(api, el) {
    var drag = null, lastTap = 0;
    function start(x, y) {
      if (!onAxis(el, x)) return false;
      var r = api.__jhps.manual ? { top: api.__jhps.manual.hi, bot: api.__jhps.manual.lo } : visible(api); if (!r) return false;
      var lo = Math.min(r.top, r.bot), hi = Math.max(r.top, r.bot);
      drag = { y: y, mid: (lo + hi) / 2, half: (hi - lo) / 2, moved: false };
      return true;
    }
    function move(y) {
      if (!drag) return;
      var dy = y - drag.y; if (Math.abs(dy) > 2) drag.moved = true;
      var half = drag.half * Math.exp(dy / 120);   /* down: more numbers on the scale, the line squeezes; up: it stretches */
      setRange(api, drag.mid - half, drag.mid + half);
    }
    function end() { if (!drag) return; var m = drag.moved; drag = null; if (m) remember(api); }
    el.addEventListener("mousedown", function (ev) { if (ev.button !== 0 || !start(ev.clientX, ev.clientY)) return; ev.preventDefault(); ev.stopPropagation();
      var mv = function (e) { move(e.clientY); }, up = function () { document.removeEventListener("mousemove", mv, true); document.removeEventListener("mouseup", up, true); end(); };
      document.addEventListener("mousemove", mv, true); document.addEventListener("mouseup", up, true); }, true);
    el.addEventListener("dblclick", function (ev) { if (!onAxis(el, ev.clientX)) return; ev.preventDefault(); ev.stopPropagation(); fit(api); }, true);
    el.addEventListener("touchstart", function (ev) {
      var t = ev.touches && ev.touches[0]; if (!t || ev.touches.length > 1) return;
      if (!onAxis(el, t.clientX)) return;
      var now = Date.now(); if (now - lastTap < 350) { lastTap = 0; drag = null; ev.preventDefault(); fit(api); return; } lastTap = now;
      if (start(t.clientX, t.clientY)) ev.stopPropagation();
    }, { capture: true, passive: false });
    el.addEventListener("touchmove", function (ev) { if (!drag) return; var t = ev.touches && ev.touches[0]; if (!t) return; ev.preventDefault(); ev.stopPropagation(); move(t.clientY); }, { capture: true, passive: false });
    el.addEventListener("touchend", function () { end(); }, { capture: true, passive: true });
    el.addEventListener("touchcancel", function () { drag = null; }, { capture: true, passive: true });
  }
  function paneScale(api, pane, s) {
    var st = api.__jhps;
    if (!st) {
      st = api.__jhps = { series: [], id: pane.getAttribute("data-oid") };
      var el = null; try { el = api.chartElement(); } catch (e) {}
      if (el) { bindDrag(api, el); el.setAttribute("data-jhps", "1"); }
      setTimeout(function () { restore(api); }, 0);
    }
    st.series.push(s);
    if (st.orig) { var o = {}; try { o = s.options(); } catch (e) {} st.orig.push(o.autoscaleInfoProvider); try { s.applyOptions({ autoscaleInfoProvider: st.fn }); } catch (e) {} }
  }
  var patched = false, ORIG = {};
  function patch(proto) {
    if (patched || !proto) return false;
    var names = ["addLineSeries", "addHistogramSeries", "addAreaSeries", "addBaselineSeries"], n = 0;
    names.forEach(function (nm) {
      var orig = proto[nm]; if (typeof orig !== "function" || orig.__jhiy) return;
      ORIG[nm] = orig;
      var f = function (opts) { var s = orig.apply(this, arguments); try { return wrapSeries(this, s, orig); } catch (e) { return s; } };
      f.__jhiy = true;
      try { proto[nm] = f; n++; } catch (e) {}
    });
    patched = n > 0;
    return patched;
  }
  function boot() {
    var ch = W.jhDeskChart; if (!ch) return false;
    bindAlign();
    var proto = Object.getPrototypeOf(ch);
    if (!patch(proto)) return false;
    /* indicator windows painted before this file loaded: draw again the ones with a year-ago pick */
    var m = modes();
    var on = Array.prototype.slice.call(document.querySelectorAll("#oscwrap .osc[data-oid]")).map(function (p) { return p.getAttribute("data-oid"); });
    var need = on.filter(function (id) { return m[id]; });
    if (need.length) repaint(need[0]);
    else on.forEach(function (id) { var p = document.querySelector('#oscwrap .osc[data-oid="' + id + '"]'); if (p) headFor(p); });
    return true;
  }

  /* jh-chart-indturn.js came after windows were painted: light their Turns buttons and draw them again */
  function turnsReady() {
    Array.prototype.forEach.call(document.querySelectorAll(".osc-head .jhiy-t"), function (b) { if (b.__light) b.__light(); });
    var on = Array.prototype.map.call(document.querySelectorAll("#oscwrap .osc[data-oid]"), function (p) { return p.getAttribute("data-oid"); }).filter(function (id) { return !REBASE[id] && turnsOn(id); });
    if (on.length) repaint(on[0]);
  }

  W.JHIndYoY = { version: VERSION, info: info, lane: function (id) { var p = document.querySelector('#oscwrap .osc[data-oid="' + id + '"]'), L = p && p.__jhlane; return L && L.el ? { marks: L.seen.map(function (q) { return { x: Math.round(q.x), say: q.say, color: q.m.color }; }), words: L.row.textContent } : null; }, turnsReady: turnsReady, fixReadout: fixReadout, yoy: yoy, yearBack: yearBack, isConstant: isConstant, tops: tops, prep: prep, TOPS: TOPS, divergence: divergence, DIV: DIV, align: function () { alignPanes(); return alignState; },
    paneRange: function (id) {
      var out = null;
      oscApis.forEach(function (a) { var el = null; try { el = a.chartElement(); } catch (e) {} var p = el && el.closest && el.closest("#oscwrap .osc[data-oid]");
        if (!p || p.getAttribute("data-oid") !== id || !el.isConnected) return;
        try { var v = a.timeScale().getVisibleRange(); if (v) out = { from: iso(tsec(v.from)), to: iso(tsec(v.to)) }; } catch (e) {} });
      return out;
    }, rebase: rebase, divWanted: divWanted, setDiv: setDiv, marks: function (id) { return markState[id] || null; }, divState: function (id) { return id ? divState[id] || null : JSON.parse(JSON.stringify(divState)); }, modes: modes, setMode: function (id, m) { setMode(id, m); repaint(id); },
    state: function (id) { return id ? state[id] || null : JSON.parse(JSON.stringify(state)); }, patched: function () { return patched; },
    scale: function (id) {   /* for checks: whether a window is fitted, the numbers it shows, its saved scale, and whether its numbers can be dragged */
      var out = null;
      oscApis.forEach(function (a) { var el = null; try { el = a.chartElement(); } catch (e) {} var p = el && el.closest && el.closest("#oscwrap .osc[data-oid]");
        if (!p || p.getAttribute("data-oid") !== id || !el.isConnected) return;
        var st = a.__jhps || {};
        out = { fitted: !st.manual, range: visible(a), saved: scales()[scaleKey(id)] || null, drag: el.getAttribute("data-jhps") === "1", last: scaleState[id] || null };
      });
      return out;
    }, fit: function (id) { oscApis.forEach(function (a) { var el = null; try { el = a.chartElement(); } catch (e) {} var p = el && el.closest && el.closest("#oscwrap .osc[data-oid]"); if (p && p.getAttribute("data-oid") === id && el.isConnected) fit(a); }); } };
  if (typeof document === "undefined" || !document.getElementById) return;
  if (!boot()) { var tries = 0, iv = setInterval(function () { if (boot() || ++tries > 240) clearInterval(iv); }, 250); }
})();
