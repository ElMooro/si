/* jh-news-tape.js 1.0.0 - News tape page (Bloomberg TOP / N / NL): today's market headlines newest first, with a filter
 * by company, source and words, the busiest names, headlines by hour, news attention by company (GDELT) and the tone
 * of world business news.
 * Reads data/finviz-news.json (justhodl-finviz-news), data/news-velocity.json (justhodl-news-velocity) and
 * data/gdelt-news.json (justhodl-gdelt-sentiment). Only the headlines document is needed; the other two add sections. */
(function (root, factory) {
  if (typeof module === "object" && module.exports) module.exports = factory();
  else root.JHNewsTape = factory();
}(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var DOCS = { news: "data/finviz-news.json", vel: "data/news-velocity.json", gdelt: "data/gdelt-news.json" };

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(x) { return typeof x === "number" && isFinite(x); }
  function safeUrl(u) { return typeof u === "string" && /^https?:\/\/[^\s"'<>]+$/i.test(u) ? u : null; }
  function tickers(s) {
    return String(s || "").split(/[,\s]+/).map(function (t) { return t.trim().toUpperCase(); }).filter(function (t) { return /^[A-Z][A-Z0-9.\-]{0,9}$/.test(t); });
  }
  function ago(iso, now) {
    var t = Date.parse(iso); if (!isFinite(t)) return "";
    var h = ((now || Date.now()) - t) / 36e5;
    return h < 1 ? Math.max(1, Math.round(h * 60)) + " min old" : h < 48 ? Math.round(h) + " h old" : Math.round(h / 24) + " days old";
  }

  /* every headline, news and blogs, newest first; the date is Finviz's own stamp (New York time) */
  function rows(doc) {
    var out = [];
    ["news", "blogs"].forEach(function (kind) {
      ((doc && doc[kind]) || []).forEach(function (r) {
        if (!r || !r.title) return;
        out.push({ kind: kind, title: String(r.title), source: String(r.source || ""), date: String(r.date || ""), url: safeUrl(r.url), tickers: tickers(r.ticker) });
      });
    });
    out.sort(function (a, b) { return a.date < b.date ? 1 : a.date > b.date ? -1 : 0; });
    return out;
  }

  function filter(list, f) {
    f = f || {};
    var q = String(f.q || "").trim().toLowerCase();
    return list.filter(function (r) {
      if (f.kind && f.kind !== "all" && r.kind !== f.kind) return false;
      if (f.source && r.source !== f.source) return false;
      if (f.ticker && r.tickers.indexOf(f.ticker) < 0) return false;
      if (q && (r.title + " " + r.source + " " + r.tickers.join(" ")).toLowerCase().indexOf(q) < 0) return false;
      return true;
    });
  }

  function busiest(list, n) {
    var c = {};
    list.forEach(function (r) { r.tickers.forEach(function (t) { c[t] = (c[t] || 0) + 1; }); });
    return Object.keys(c).map(function (t) { return { ticker: t, n: c[t] }; }).sort(function (a, b) { return b.n - a.n || (a.ticker < b.ticker ? -1 : 1); }).slice(0, n || 15);
  }
  function sources(list) {
    var c = {};
    list.forEach(function (r) { if (r.source) c[r.source] = (c[r.source] || 0) + 1; });
    return Object.keys(c).map(function (s) { return { source: s, n: c[s] }; }).sort(function (a, b) { return b.n - a.n || (a.source < b.source ? -1 : 1); });
  }
  function byHour(list) {
    var c = {};
    list.forEach(function (r) { var m = /^(\d{4}-\d{2}-\d{2}) (\d{2})/.exec(r.date); if (m) { var k = m[1] + " " + m[2]; c[k] = (c[k] || 0) + 1; } });
    return Object.keys(c).sort().map(function (k) { return { hour: k, n: c[k] }; });
  }

  function hbars(items, label, val, opts) {
    opts = opts || {};
    if (!items.length) return '<p class="ws-note">' + esc(opts.empty || "Nothing to show.") + "</p>";
    var W = 560, rowH = 20, top = 4, left = opts.left || 70, right = 44, H = top + items.length * rowH + 4;
    var m = 0; items.forEach(function (it) { m = Math.max(m, Math.abs(val(it))); }); m = m || 1;
    var neg = items.some(function (it) { return val(it) < 0; });
    var zero = neg ? left + (W - left - right) / 2 : left, span = neg ? (W - left - right) / 2 : W - left - right;
    var o = ['<svg class="nt-chart" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(opts.aria || "chart") + '">'];
    o.push('<line x1="' + zero + '" x2="' + zero + '" y1="1" y2="' + (H - 1) + '" stroke="#6a6455"/>');
    items.forEach(function (it, i) {
      var y = top + i * rowH, v = val(it), w = Math.max(1, Math.abs(v) / m * span), x = v >= 0 ? zero : zero - w;
      var fill = opts.color ? opts.color(it) : "#c98500";
      o.push('<text class="nt-ax" x="4" y="' + (y + 14) + '">' + esc(label(it)) + "</text>");
      o.push('<rect x="' + x.toFixed(1) + '" y="' + (y + 4) + '" width="' + w.toFixed(1) + '" height="12" rx="2" fill="' + fill + '"' +
        (opts.data ? ' data-nt-tk="' + esc(opts.data(it)) + '" style="cursor:pointer"' : "") + "><title>" + esc(label(it) + ": " + (opts.fmt ? opts.fmt(v) : v)) + "</title></rect>");
      o.push('<text class="nt-ax" x="' + (v >= 0 ? Math.min(W - 4, x + w + 4) : Math.max(left, x - 4)) + '" y="' + (y + 14) + '" text-anchor="' + (v >= 0 ? "start" : "end") + '">' + esc(opts.fmt ? opts.fmt(v) : v) + "</text>");
    });
    o.push("</svg>");
    return o.join("");
  }

  function hourSvg(hours) {
    if (!hours.length) return '<p class="ws-note">No time stamps in today\'s headlines.</p>';
    var W = 560, H = 170, L = 30, R = 8, T = 10, B = 34, n = hours.length, m = 0;
    hours.forEach(function (h) { m = Math.max(m, h.n); });
    var bw = (W - L - R) / n, o = ['<svg class="nt-chart" viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="Headlines by hour">'];
    [0, 0.5, 1].forEach(function (f) {
      var y = T + (H - T - B) * (1 - f);
      o.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + y.toFixed(1) + '" y2="' + y.toFixed(1) + '" stroke="#2B2820"/>');
      o.push('<text class="nt-ax" x="' + (L - 4) + '" y="' + (y + 4).toFixed(1) + '" text-anchor="end">' + Math.round(m * f) + "</text>");
    });
    var step = Math.max(1, Math.ceil(n / 8));
    hours.forEach(function (h, i) {
      var bh = (H - T - B) * h.n / (m || 1), x = L + i * bw;
      o.push('<rect x="' + (x + 1).toFixed(1) + '" y="' + (H - B - bh).toFixed(1) + '" width="' + Math.max(1, bw - 2).toFixed(1) + '" height="' + bh.toFixed(1) + '" fill="#c98500"><title>' + esc(h.hour + ":00 · " + h.n + " headlines") + "</title></rect>");
      if (i % step === 0) o.push('<text class="nt-ax" x="' + (x + bw / 2).toFixed(1) + '" y="' + (H - B + 14) + '" text-anchor="middle">' + esc(h.hour.slice(11) + ":00") + "</text>");
      if (i === 0 || h.hour.slice(0, 10) !== hours[i - 1].hour.slice(0, 10)) o.push('<text class="nt-ax" x="' + (x + 2).toFixed(1) + '" y="' + (H - 4) + '">' + esc(h.hour.slice(5, 10)) + "</text>");
    });
    o.push("</svg>");
    return o.join("");
  }

  function tapeHtml(list, max) {
    if (!list.length) return '<p class="ws-note">No headline matches. Clear the filter to see them all.</p>';
    var o = ['<ol class="nt-tape">'];
    list.slice(0, max || 160).forEach(function (r) {
      var tk = r.tickers.map(function (t) { return '<a class="nt-tk" href="/chart.html?s=' + encodeURIComponent(t) + '" data-nt-tk="' + esc(t) + '">' + esc(t) + "</a>"; }).join(" ");
      var head = r.url ? '<a class="nt-hl" href="' + esc(r.url) + '" target="_blank" rel="noopener noreferrer">' + esc(r.title) + "</a>" : '<span class="nt-hl">' + esc(r.title) + "</span>";
      o.push('<li><span class="nt-time">' + esc(r.date.slice(5, 16)) + '</span><span class="nt-body">' + (tk ? '<span class="nt-tks">' + tk + "</span> " : "") + head +
        ' <span class="nt-src">' + esc(r.source) + (r.kind === "blogs" ? " · blog" : "") + "</span></span></li>");
    });
    o.push("</ol>");
    return o.join("");
  }

  function spark(vals) {
    var v = vals.filter(num); if (v.length < 2) return "";
    var W = 90, H = 22, mx = Math.max.apply(null, v), mn = Math.min.apply(null, v), sp = mx - mn || 1;
    var pts = vals.map(function (x, i) { return num(x) ? (i * W / (vals.length - 1)).toFixed(1) + "," + (H - 2 - (x - mn) / sp * (H - 4)).toFixed(1) : null; }).filter(Boolean);
    return '<svg class="nt-spark" viewBox="0 0 ' + W + " " + H + '" width="' + W + '" height="' + H + '" aria-hidden="true"><polyline fill="none" stroke="#c98500" stroke-width="1.5" points="' + pts.join(" ") + '"/></svg>';
  }

  function attention(vel) {
    var by = (vel && vel.by_ticker) || {};
    return Object.keys(by).map(function (k) { return by[k]; }).filter(function (r) { return r && r.ticker && num(r.z_score_30d); })
      .sort(function (a, b) { return b.z_score_30d - a.z_score_30d; });
  }
  function attentionTable(list) {
    if (!list.length) return "";
    var o = ['<div class="ws-scroll"><table class="ws-table"><thead><tr><th class="l">Company</th><th>Versus its usual (z)</th><th>Change vs 30-day average</th><th class="l">Reading</th><th class="l">Last 7 days</th><th>Days counted</th></tr></thead><tbody>'];
    list.forEach(function (r) {
      var tl = (r.timeline_last_7 || []).map(function (p) { return p && num(p.value) ? p.value : null; });
      o.push('<tr><td class="l"><a href="/chart.html?s=' + encodeURIComponent(r.ticker) + '">' + esc(r.ticker) + "</a></td><td>" + r.z_score_30d.toFixed(2) + "</td><td>" +
        (num(r.velocity_pct) ? (r.velocity_pct > 0 ? "+" : "") + r.velocity_pct.toFixed(0) + "%" : "–") + '</td><td class="l">' + esc(String(r.velocity_flag || "").toLowerCase()) +
        '</td><td class="l">' + spark(tl) + "</td><td>" + (num(r.n_days) ? r.n_days : "–") + "</td></tr>");
    });
    o.push("</tbody></table></div>");
    return o.join("");
  }

  function toneHtml(g) {
    if (!g || !g.headlines_by_tone) return "";
    var t = g.headlines_by_tone, o = [];
    [["most_negative", "Most negative"], ["most_positive", "Most positive"]].forEach(function (p) {
      var items = t[p[0]] || [];
      if (!items.length) return;
      o.push('<div class="ws-chartwrap"><h4 class="ws-h4">' + p[1] + ' world business headlines</h4><ol class="nt-tape nt-small">');
      items.slice(0, 6).forEach(function (h) {
        var u = safeUrl(h.url);
        o.push('<li><span class="nt-time">' + (num(h.tone) ? (h.tone > 0 ? "+" : "") + h.tone.toFixed(1) : "") + '</span><span class="nt-body">' +
          (u ? '<a class="nt-hl" href="' + esc(u) + '" target="_blank" rel="noopener noreferrer">' + esc(h.headline) + "</a>" : esc(h.headline)) + ' <span class="nt-src">' + esc(h.source || "") + "</span></span></li>");
      });
      o.push("</ol></div>");
    });
    return o.length ? '<div class="nt-grid">' + o.join("") + "</div>" : "";
  }

  function tilesHtml(doc, list, vel, g) {
    var b = busiest(list, 1)[0], src = sources(list), att = attention(vel)[0], st = (g && g.stats) || {};
    var t = [
      ["Headlines in the latest read", String(list.length), (doc.n_news || 0) + " news, " + (doc.n_blogs || 0) + " blog posts, from " + src.length + " sources"],
      ["Companies named", String(busiest(list, 9999).length), "each name opens its chart"],
      ["Most in the news", b ? b.ticker : "–", b ? b.n + " headlines in this read" : "no company named"]
    ];
    if (att) t.push(["Biggest jump in news attention", att.ticker, "z " + att.z_score_30d.toFixed(2) + " against its own last 30 days (GDELT)" + (vel && vel.composite_signal ? ". " + vel.composite_signal : "")]);
    if (num(st.avg_tone)) t.push(["Tone of world business news", (st.avg_tone > 0 ? "+" : "") + st.avg_tone.toFixed(2), (st.financial_articles || 0) + " finance articles of " + (st.articles_total || 0) + " read (GDELT, below 0 is negative)"]);
    return t.map(function (x) { return '<div class="ws-tile"><div class="ws-tl">' + esc(x[0]) + '</div><div class="ws-tv">' + esc(x[1]) + '</div><div class="ws-ts">' + esc(x[2]) + "</div></div>"; }).join("");
  }

  function statusHtml(doc, vel, g, now) {
    var p = ["<b>Headlines</b> read " + esc(String(doc.generated_at || "").slice(0, 16).replace("T", " ")) + " UTC (" + esc(ago(doc.generated_at, now)) + ")"];
    if (vel && vel.generated_at) p.push("<b>news attention</b> " + esc(ago(vel.generated_at, now)));
    if (g && g.generated_at) p.push("<b>world tone</b> " + esc(ago(g.generated_at, now)));
    return p.join(" · ") + ". Each source is read once a day.";
  }

  function getJson(path) {
    return fetch("/" + path + "?t=" + Math.floor(Date.now() / 6e4), { credentials: "omit" }).then(function (r) { if (!r.ok) throw new Error(path + " " + r.status); return r.json(); });
  }

  function mount(host) {
    if (!host) return;
    function q(s) { return host.querySelector(s); }
    var st = { kind: "all", source: "", ticker: "", q: "" }, all = [], doc = null;
    function draw() {
      var list = filter(all, st);
      q("#nt-count").textContent = list.length + " of " + all.length + " headlines" + (st.ticker ? " naming " + st.ticker : "");
      q("#nt-tape").innerHTML = tapeHtml(list);
      var clr = q("#nt-clear"); if (clr) clr.hidden = !(st.ticker || st.source || st.q || st.kind !== "all");
    }
    function pickTicker(t) { st.ticker = st.ticker === t ? "" : t; draw(); var s = q("#s-tape"); if (s && s.scrollIntoView) s.scrollIntoView({ block: "start" }); }
    host.addEventListener("click", function (e) {
      var el = e.target.closest ? e.target.closest("[data-nt-tk],[data-nt-kind],#nt-clear") : null;
      if (!el) return;
      if (el.id === "nt-clear") { st = { kind: "all", source: "", ticker: "", q: "" }; q("#nt-q").value = ""; q("#nt-src").value = ""; setKind("all"); draw(); return; }
      if (el.hasAttribute("data-nt-kind")) { setKind(el.getAttribute("data-nt-kind")); draw(); return; }
      if (el.tagName === "A" && (e.ctrlKey || e.metaKey || e.shiftKey || e.button === 1)) return;
      e.preventDefault();
      pickTicker(el.getAttribute("data-nt-tk"));
    });
    function setKind(k) {
      st.kind = k;
      host.querySelectorAll("[data-nt-kind]").forEach(function (b) { b.setAttribute("aria-pressed", String(b.getAttribute("data-nt-kind") === k)); });
    }
    getJson(DOCS.news).then(function (d) {
      doc = d; all = rows(d);
      return Promise.all([getJson(DOCS.vel).catch(function () { return null; }), getJson(DOCS.gdelt).catch(function () { return null; })]);
    }).then(function (xs) {
      var vel = xs[0], g = xs[1];
      q("#nt-status").innerHTML = statusHtml(doc, vel, g);
      q("#nt-tiles").innerHTML = tilesHtml(doc, all, vel, g);
      var srcSel = q("#nt-src");
      srcSel.innerHTML = '<option value="">Every source</option>' + sources(all).map(function (s) { return '<option value="' + esc(s.source) + '">' + esc(s.source) + " (" + s.n + ")</option>"; }).join("");
      srcSel.addEventListener("change", function () { st.source = srcSel.value; draw(); });
      var qi = q("#nt-q"); qi.addEventListener("input", function () { st.q = qi.value; draw(); });
      q("#nt-busy").innerHTML = hbars(busiest(all, 15), function (it) { return it.ticker; }, function (it) { return it.n; }, { aria: "Companies with the most headlines", data: function (it) { return it.ticker; } }) +
        '<p class="ws-fine">A click on a bar shows only that company\'s headlines.</p>';
      q("#nt-hours").innerHTML = hourSvg(byHour(all));
      q("#nt-sources").innerHTML = hbars(sources(all).slice(0, 12), function (it) { return it.source.length > 22 ? it.source.slice(0, 21) + "…" : it.source; }, function (it) { return it.n; }, { aria: "Headlines by source", left: 150 });
      var att = attention(vel);
      var as = q("#s-attention");
      if (att.length) {
        q("#nt-att-chart").innerHTML = hbars(att, function (r) { return r.ticker; }, function (r) { return Math.round(r.z_score_30d * 100) / 100; }, {
          aria: "News attention versus its own usual", fmt: function (v) { return (v > 0 ? "+" : "") + v.toFixed(2); },
          color: function (r) { return r.z_score_30d >= 1.5 ? "#e07a6a" : r.z_score_30d <= -1 ? "#6a6455" : "#c98500"; } });
        q("#nt-att-table").innerHTML = attentionTable(att);
      } else if (as) as.hidden = true;
      var tone = toneHtml(g), ts = q("#s-tone");
      if (tone) q("#nt-tone").innerHTML = tone; else if (ts) ts.hidden = true;
      draw();
    }).catch(function (e) {
      var s = q("#nt-status"); if (s) s.innerHTML = '<span class="ws-warn">Today\'s headlines could not be read (' + esc(e.message) + ").</span>";
    });
  }

  return { rows: rows, filter: filter, busiest: busiest, sources: sources, byHour: byHour, hbars: hbars, hourSvg: hourSvg, tapeHtml: tapeHtml, attention: attention, attentionTable: attentionTable, toneHtml: toneHtml, tilesHtml: tilesHtml, statusHtml: statusHtml, safeUrl: safeUrl, mount: mount };
}));
