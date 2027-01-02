/* jh-go-cards.js 1.0.0 -- GO's own card, its star, its colour stripe and its colour filters, in one place. GO (bb-go.html) and
   the pages of his watchlists (jh-barometers.js) draw with it, so the two stay alike (Khalid, 2026-12-28: "Make the items on my
   color watchlist show up like this like the go icon and same for my different watchlists"). A page sets the colours as CSS
   variables: --card --line --amber --mut --fg, --go-r the corner.
   jh-reskin-skip */
(function (root) {
  "use strict";
  var CSS = ".grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(170px,1fr));gap:8px}\n" +
    ".fn{position:relative;background:var(--card);border:1px solid var(--line);padding:9px 30px 9px 11px;cursor:pointer;min-height:66px;text-align:left;color:inherit;font:inherit}\n" +
    ".fn .st{position:absolute;top:5px;right:5px;width:24px;height:24px;display:flex;align-items:center;justify-content:center;font-style:normal;font-size:15px;line-height:1;color:#4d4a44;border-radius:4px}\n" +
    ".fn .st:hover{color:var(--amber);background:#000}\n" +
    ".fn.on .st{color:var(--tag,var(--amber))}\n" +
    ".fn.tagged{box-shadow:inset 3px 0 0 var(--tag)}\n" +
    ".fchips{display:flex;gap:6px;flex-wrap:wrap;margin:-2px 0 8px}\n" +
    ".fchips button{display:inline-flex;align-items:center;gap:5px;background:var(--card);border:1px solid var(--line);color:var(--mut);font:11px \"IBM Plex Mono\",monospace;padding:3px 9px;border-radius:20px;cursor:pointer}\n" +
    ".fchips button.on{border-color:var(--amber);color:var(--fg)}\n" +
    ".dot{display:inline-block;width:9px;height:9px;border-radius:50%}\n" +
    ".fn:hover,.fn:focus{border-color:var(--amber);outline:none}\n" +
    ".fn b{display:block;color:var(--amber);font-family:\"IBM Plex Mono\",monospace;letter-spacing:.08em;font-size:13px}\n" +
    ".fn span{display:block;color:var(--mut);font-size:11px;margin-top:4px;line-height:1.35}\n" +
    "@media (max-width:640px){.grid{grid-template-columns:repeat(2,minmax(0,1fr));gap:6px}.fn{min-height:60px;padding:8px 9px}.fn span{font-size:10.5px}}\n";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  /* o: code, name, cls, attrs (already escaped), tag (the colour of its stripe and star), on (starred), star (what the star's title says; null = none), extra (html after the name) */
  function card(o) {
    return "<button class='fn" + (o.cls ? " " + o.cls : "") + (o.on ? " on" : "") + (o.tag ? " tagged" : "") + "' type=button" + (o.attrs ? " " + o.attrs : "") + (o.tag ? " style='--tag:" + esc(o.tag) + "'" : "") + "><b>" + esc(o.code) + "</b><span>" + esc(o.name) + "</span>" + (o.extra || "") +
      (o.star === null ? "" : "<i class=st title='" + esc(o.star || "Star or colour-tag") + "' aria-label='" + esc((o.star || "Star or colour-tag") + " " + o.code) + "'>" + (o.on ? "\u2605" : "\u2606") + "</i>") + "</button>";
  }
  /* the row of filters above the cards: All, then a dot and a count for each colour. L: [key, hex, count, title] */
  function chips(L, all, on, attr) {
    attr = attr || "data-ff";
    return (all == null ? "" : "<button type=button " + attr + "='' class='" + (on ? "" : "on") + "'>All " + all + "</button>") +
      L.map(function (c) { return "<button type=button " + attr + "='" + esc(c[0]) + "' class='" + (on === c[0] ? "on" : "") + "' title='" + esc(c[3]) + "'><i class=dot style='background:" + esc(c[1]) + "'></i>" + c[2] + "</button>"; }).join("");
  }
  var api = { version: "1.0.0", CSS: CSS, card: card, chips: chips, esc: esc };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHGoCards = api;
  if (root.document && root.document.head) { var s = root.document.createElement("style"); s.id = "jh-go-cards"; s.textContent = CSS; root.document.head.appendChild(s); }
})(typeof window !== "undefined" ? window : globalThis);
