/* jh-world-map.js - the world map every desk shares.  jh-reskin-skip
 *
 * Khalid, 2026-11-29: "i really liked the world map it made the data a lot easier to digest and understand. what other
 * engines in my system should we add it to" ... "add it to all these".
 *
 * One kit.  It draws the outlines the CDS, Global Markets and Dollar desks draw (/assets/cds-world.json), with layers,
 * windows, five views, two palettes, a hatch for what has no figure, labels, dots for small places and for ports, a
 * tooltip, a sheet per country, boards that open whole, and a table of every country that sorts both ways on every
 * column.  A desk hands it a model (JHWorldMap.mount(host, model)) and the kit draws; the kit holds no figure of its own.
 * The three desks that had a map before this file keep their own scripts.
 *
 * On a page the map goes on top, the page's own content stays under it exactly as it was, and "Hide the map" puts the
 * page back the way it looked, one click each way (kept in the browser).
 */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  if (root) root.JHWorldMap = api;
})(typeof window !== "undefined" ? window : null, function () {
  "use strict";
  var PALETTES = {
    rg: { name: "Red / green", neg: "#f23645", pos: "#089981", mid: "#363a45", none: "#1b1a15", steady: "#7d7663" },
    cb: { name: "Orange / blue", neg: "#e8623a", pos: "#3b82f6", mid: "#363a45", none: "#1b1a15", steady: "#7d7663" }
  };
  var INK = { txt: "#e8e2d4", mute: "#b5ad99", dim: "#8a836f", line: "#2B2820", sea: "#0C0B09", edge: "#0C0B09", amber: "#F0B429" };
  var VIEWS = { world: ["World", [0, 0, 960, 415]], europe: ["Europe", [450, 27, 144, 110]], asia: ["Asia Pacific", [616, 74, 300, 215]], americas: ["Americas", [133, 54, 282, 361]],
                mea: ["Middle East and Africa", [427, 119, 219, 235]] };
  var REGION = { na: "North America", latam: "Latin America", eur: "Europe", apac: "Asia Pacific", mea: "Middle East and Africa" };
  /* ISO3 -> [name, two-letter code, region] and the places the outlines are too coarse to draw (longitude, latitude) */
  var C = {"AFG":["Afghanistan","AF","apac"],"AGO":["Angola","AO","mea"],"ALB":["Albania","AL","eur"],"ARE":["United Arab Emirates","AE","mea"],"ARG":["Argentina","AR","latam"],"ARM":["Armenia","AM","eur"],"AUS":["Australia","AU","apac"],"AUT":["Austria","AT","eur"],"AZE":["Azerbaijan","AZ","eur"],"BDI":["Burundi","BI","mea"],"BEL":["Belgium","BE","eur"],"BEN":["Benin","BJ","mea"],"BFA":["Burkina Faso","BF","mea"],"BGD":["Bangladesh","BD","apac"],"BGR":["Bulgaria","BG","eur"],"BHS":["Bahamas","BS","latam"],"BIH":["Bosnia and Herzegovina","BA","eur"],"BLR":["Belarus","BY","eur"],"BLZ":["Belize","BZ","latam"],"BOL":["Bolivia","BO","latam"],"BRA":["Brazil","BR","latam"],"BRN":["Brunei","BN","apac"],"BTN":["Bhutan","BT","apac"],"BWA":["Botswana","BW","mea"],"CAF":["Central African Republic","CF","mea"],"CAN":["Canada","CA","na"],"CHE":["Switzerland","CH","eur"],"CHL":["Chile","CL","latam"],"CHN":["China","CN","apac"],"CIV":["Ivory Coast","CI","mea"],"CMR":["Cameroon","CM","mea"],"COD":["DR Congo","CD","mea"],"COG":["Republic of the Congo","CG","mea"],"COL":["Colombia","CO","latam"],"CRI":["Costa Rica","CR","latam"],"CUB":["Cuba","CU","latam"],"CYP":["Cyprus","CY","eur"],"CZE":["Czechia","CZ","eur"],"DEU":["Germany","DE","eur"],"DJI":["Djibouti","DJ","mea"],"DNK":["Denmark","DK","eur"],"DOM":["Dominican Republic","DO","latam"],"DZA":["Algeria","DZ","mea"],"ECU":["Ecuador","EC","latam"],"EGY":["Egypt","EG","mea"],"ERI":["Eritrea","ER","mea"],"ESH":["Western Sahara","EH","mea"],"ESP":["Spain","ES","eur"],"EST":["Estonia","EE","eur"],"ETH":["Ethiopia","ET","mea"],"FIN":["Finland","FI","eur"],"FJI":["Fiji","FJ","apac"],"FLK":["Falkland Islands","FK","latam"],"FRA":["France","FR","eur"],"GAB":["Gabon","GA","mea"],"GBR":["United Kingdom","GB","eur"],"GEO":["Georgia","GE","eur"],"GHA":["Ghana","GH","mea"],"GIN":["Guinea","GN","mea"],"GMB":["Gambia","GM","mea"],"GNB":["Guinea-Bissau","GW","mea"],"GNQ":["Equatorial Guinea","GQ","mea"],"GRC":["Greece","GR","eur"],"GRL":["Greenland","GL","na"],"GTM":["Guatemala","GT","latam"],"GUY":["Guyana","GY","latam"],"HND":["Honduras","HN","latam"],"HRV":["Croatia","HR","eur"],"HTI":["Haiti","HT","latam"],"HUN":["Hungary","HU","eur"],"IDN":["Indonesia","ID","apac"],"IND":["India","IN","apac"],"IRL":["Ireland","IE","eur"],"IRN":["Iran","IR","mea"],"IRQ":["Iraq","IQ","mea"],"ISL":["Iceland","IS","eur"],"ISR":["Israel","IL","mea"],"ITA":["Italy","IT","eur"],"JAM":["Jamaica","JM","latam"],"JOR":["Jordan","JO","mea"],"JPN":["Japan","JP","apac"],"KAZ":["Kazakhstan","KZ","apac"],"KEN":["Kenya","KE","mea"],"KGZ":["Kyrgyzstan","KG","apac"],"KHM":["Cambodia","KH","apac"],"KOR":["South Korea","KR","apac"],"KWT":["Kuwait","KW","mea"],"LAO":["Laos","LA","apac"],"LBN":["Lebanon","LB","mea"],"LBR":["Liberia","LR","mea"],"LBY":["Libya","LY","mea"],"LKA":["Sri Lanka","LK","apac"],"LSO":["Lesotho","LS","mea"],"LTU":["Lithuania","LT","eur"],"LUX":["Luxembourg","LU","eur"],"LVA":["Latvia","LV","eur"],"MAR":["Morocco","MA","mea"],"MDA":["Moldova","MD","eur"],"MDG":["Madagascar","MG","mea"],"MEX":["Mexico","MX","latam"],"MKD":["North Macedonia","MK","eur"],"MLI":["Mali","ML","mea"],"MMR":["Myanmar","MM","apac"],"MNE":["Montenegro","ME","eur"],"MNG":["Mongolia","MN","apac"],"MOZ":["Mozambique","MZ","mea"],"MRT":["Mauritania","MR","mea"],"MWI":["Malawi","MW","mea"],"MYS":["Malaysia","MY","apac"],"NAM":["Namibia","NA","mea"],"NCL":["New Caledonia","NC","apac"],"NER":["Niger","NE","mea"],"NGA":["Nigeria","NG","mea"],"NIC":["Nicaragua","NI","latam"],"NLD":["Netherlands","NL","eur"],"NOR":["Norway","NO","eur"],"NPL":["Nepal","NP","apac"],"NZL":["New Zealand","NZ","apac"],"OMN":["Oman","OM","mea"],"PAK":["Pakistan","PK","apac"],"PAN":["Panama","PA","latam"],"PER":["Peru","PE","latam"],"PHL":["Philippines","PH","apac"],"PNG":["Papua New Guinea","PG","apac"],"POL":["Poland","PL","eur"],"PRI":["Puerto Rico","PR","latam"],"PRK":["North Korea","KP","apac"],"PRT":["Portugal","PT","eur"],"PRY":["Paraguay","PY","latam"],"PSE":["Palestine","PS","mea"],"QAT":["Qatar","QA","mea"],"ROU":["Romania","RO","eur"],"RUS":["Russia","RU","eur"],"RWA":["Rwanda","RW","mea"],"SAU":["Saudi Arabia","SA","mea"],"SDN":["Sudan","SD","mea"],"SEN":["Senegal","SN","mea"],"SLB":["Solomon Islands","SB","apac"],"SLE":["Sierra Leone","SL","mea"],"SLV":["El Salvador","SV","latam"],"SOM":["Somalia","SO","mea"],"SRB":["Serbia","RS","eur"],"SSD":["South Sudan","SS","mea"],"SUR":["Suriname","SR","latam"],"SVK":["Slovakia","SK","eur"],"SVN":["Slovenia","SI","eur"],"SWE":["Sweden","SE","eur"],"SWZ":["Eswatini","SZ","mea"],"SYR":["Syria","SY","mea"],"TCD":["Chad","TD","mea"],"TGO":["Togo","TG","mea"],"THA":["Thailand","TH","apac"],"TJK":["Tajikistan","TJ","apac"],"TKM":["Turkmenistan","TM","apac"],"TLS":["Timor-Leste","TL","apac"],"TTO":["Trinidad and Tobago","TT","latam"],"TUN":["Tunisia","TN","mea"],"TUR":["Turkey","TR","eur"],"TWN":["Taiwan","TW","apac"],"TZA":["Tanzania","TZ","mea"],"UGA":["Uganda","UG","mea"],"UKR":["Ukraine","UA","eur"],"URY":["Uruguay","UY","latam"],"USA":["United States","US","na"],"UZB":["Uzbekistan","UZ","apac"],"VEN":["Venezuela","VE","latam"],"VNM":["Vietnam","VN","apac"],"VUT":["Vanuatu","VU","apac"],"XKX":["Kosovo","XK","eur"],"YEM":["Yemen","YE","mea"],"ZAF":["South Africa","ZA","mea"],"ZMB":["Zambia","ZM","mea"],"ZWE":["Zimbabwe","ZW","mea"],"HKG":["Hong Kong","HK","apac"],"SGP":["Singapore","SG","apac"],"BHR":["Bahrain","BH","mea"],"MLT":["Malta","MT","eur"],"MUS":["Mauritius","MU","mea"],"MDV":["Maldives","MV","apac"],"SYC":["Seychelles","SC","mea"],"CPV":["Cape Verde","CV","mea"],"COM":["Comoros","KM","mea"],"BRB":["Barbados","BB","latam"],"MAC":["Macau","MO","apac"],"CYM":["Cayman Islands","KY","latam"],"BMU":["Bermuda","BM","na"],"VGB":["British Virgin Islands","VG","latam"],"GGY":["Guernsey","GG","eur"],"JEY":["Jersey","JE","eur"],"IMN":["Isle of Man","IM","eur"],"CUW":["Curaçao","CW","latam"],"ABW":["Aruba","AW","latam"],"MHL":["Marshall Islands","MH","apac"],"MCO":["Monaco","MC","eur"],"LIE":["Liechtenstein","LI","eur"],"AND":["Andorra","AD","eur"],"SMR":["San Marino","SM","eur"],"TCA":["Turks and Caicos Islands","TC","latam"],"AIA":["Anguilla","AI","latam"],"KNA":["Saint Kitts and Nevis","KN","latam"],"LCA":["Saint Lucia","LC","latam"],"VCT":["Saint Vincent and the Grenadines","VC","latam"],"GRD":["Grenada","GD","latam"],"DMA":["Dominica","DM","latam"],"ATG":["Antigua and Barbuda","AG","latam"],"GIB":["Gibraltar","GI","eur"],"GUM":["Guam","GU","apac"],"ASM":["American Samoa","AS","apac"],"PYF":["French Polynesia","PF","apac"],"WSM":["Samoa","WS","apac"],"TON":["Tonga","TO","apac"],"KIR":["Kiribati","KI","apac"],"FSM":["Micronesia","FM","apac"],"PLW":["Palau","PW","apac"],"STP":["São Tomé and Príncipe","ST","mea"],"REU":["Réunion","RE","mea"],"GLP":["Guadeloupe","GP","latam"],"MTQ":["Martinique","MQ","latam"],"GUF":["French Guiana","GF","latam"],"MYT":["Mayotte","YT","mea"],"FRO":["Faroe Islands","FO","eur"],"BES":["Bonaire, Sint Eustatius and Saba","BQ","latam"],"SXM":["Sint Maarten","SX","latam"],"COK":["Cook Islands","CK","apac"],"VIR":["United States Virgin Islands","VI","latam"],"MNP":["Northern Mariana Islands","MP","apac"],"BLM":["Saint Barthélemy","BL","latam"],"MAF":["Saint Martin","MF","latam"],"MSR":["Montserrat","MS","latam"],"NRU":["Nauru","NR","apac"],"TUV":["Tuvalu","TV","apac"]};
  var DOT = {"HKG":[114.17,22.32],"SGP":[103.82,1.35],"BHR":[50.56,26.07],"MLT":[14.4,35.9],"MUS":[57.55,-20.3],"MDV":[73.5,4.2],"SYC":[55.5,-4.6],"CPV":[-23.6,15.1],"COM":[43.3,-11.7],"BRB":[-59.5,13.2],"MAC":[113.55,22.17],"CYM":[-81.25,19.31],"BMU":[-64.78,32.3],"VGB":[-64.62,18.43],"GGY":[-2.58,49.45],"JEY":[-2.13,49.21],"IMN":[-4.55,54.24],"CUW":[-68.99,12.17],"ABW":[-69.97,12.52],"MHL":[171.2,7.1],"MCO":[7.42,43.73],"LIE":[9.55,47.16],"AND":[1.52,42.51],"SMR":[12.46,43.94],"TCA":[-71.8,21.75],"AIA":[-63.05,18.22],"KNA":[-62.75,17.3],"LCA":[-60.98,13.9],"VCT":[-61.2,13.25],"GRD":[-61.68,12.1],"DMA":[-61.37,15.42],"ATG":[-61.8,17.07],"GIB":[-5.35,36.14],"GUM":[144.79,13.44],"ASM":[-170.7,-14.3],"PYF":[-149.4,-17.65],"WSM":[-172.1,-13.8],"TON":[-175.2,-21.15],"KIR":[173.0,1.4],"FSM":[158.2,6.9],"PLW":[134.5,7.5],"STP":[6.6,0.3],"REU":[55.5,-21.1],"GLP":[-61.55,16.25],"MTQ":[-61.0,14.65],"GUF":[-53.1,3.9],"MYT":[45.15,-12.8],"FRO":[-6.9,62.0],"BES":[-68.27,12.18],"SXM":[-63.05,18.03],"COK":[-159.8,-21.2],"VIR":[-64.9,18.34],"MNP":[145.7,15.2],"BLM":[-62.83,17.9],"MAF":[-63.07,18.09],"MSR":[-62.19,16.74],"NRU":[166.93,-0.53],"TUV":[179.2,-8.52]};
  /* how sources spell a country when they do not give a code */
  var ALIAS = {
    "china mainland": "CHN", "china proxy": "CHN", "peoples republic of china": "CHN", "korea south": "KOR", "south korea": "KOR", "korea": "KOR", "republic of korea": "KOR", "s korea": "KOR", "skorea": "KOR",
    "korea north": "PRK", "north korea": "PRK", "n korea": "PRK", "nkorea": "PRK", "uk": "GBR", "united kingdom": "GBR", "britain": "GBR", "great britain": "GBR", "us": "USA", "usa": "USA", "united states": "USA",
    "united states of america": "USA", "saudi": "SAU", "russia": "RUS", "russian federation": "RUS", "iran": "IRN", "islamic republic of iran": "IRN", "syria": "SYR", "syrian arab republic": "SYR",
    "taiwan": "TWN", "taiwan province of china": "TWN", "chinese taipei": "TWN", "hong kong": "HKG", "hong kong sar": "HKG", "macao": "MAC", "macao sar": "MAC", "macau": "MAC", "vietnam": "VNM", "viet nam": "VNM",
    "netherlands": "NLD", "the netherlands": "NLD", "czech republic": "CZE", "czechia": "CZE", "slovak republic": "SVK", "slovakia": "SVK", "kyrgyz republic": "KGZ", "kyrgyzstan": "KGZ", "lao pdr": "LAO", "laos": "LAO",
    "turkey": "TUR", "turkiye": "TUR", "cote divoire": "CIV", "ivory coast": "CIV", "congo kinshasa": "COD", "democratic republic of the congo": "COD", "dr congo": "COD", "congo brazzaville": "COG",
    "republic of congo": "COG", "congo": "COG", "gambia": "GMB", "the gambia": "GMB", "bahamas": "BHS", "the bahamas": "BHS", "brunei": "BRN", "brunei darussalam": "BRN", "cabo verde": "CPV", "cape verde": "CPV",
    "curacao": "CUW", "reunion": "REU", "sao tome and principe": "STP", "st vincent and the grenadines": "VCT", "saint vincent and the grenadines": "VCT", "st kitts and nevis": "KNA", "st lucia": "LCA",
    "micronesia": "FSM", "federated states of micronesia": "FSM", "egypt": "EGY", "arab republic of egypt": "EGY", "yemen": "YEM", "republic of yemen": "YEM", "venezuela": "VEN", "bolivia": "BOL", "tanzania": "TZA",
    "moldova": "MDA", "north macedonia": "MKD", "macedonia": "MKD", "eswatini": "SWZ", "swaziland": "SWZ", "myanmar": "MMR", "burma": "MMR", "east timor": "TLS", "timor leste": "TLS", "palestine": "PSE",
    "west bank and gaza": "PSE", "uae": "ARE", "emirates": "ARE", "bosnia": "BIH", "bosnia and herzegovina": "BIH", "trinidad": "TTO", "trinidad and tobago": "TTO", "virgin islands british": "VGB",
    "british virgin islands": "VGB", "us virgin islands": "VIR", "united states virgin islands": "VIR", "st martin": "MAF", "saint martin french part": "MAF", "st barthelemy": "BLM", "saint barthelemy": "BLM", "sint maarten": "SXM", "sint maarten dutch part": "SXM", "bonaire": "BES"
  };
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function isNum(v) { return typeof v === "number" && isFinite(v); }
  function clamp(v, lo, hi) { return Math.max(lo, Math.min(hi, v)); }
  function hex(c) { c = c.replace("#", ""); return [parseInt(c.slice(0, 2), 16), parseInt(c.slice(2, 4), 16), parseInt(c.slice(4, 6), 16)]; }
  function mix(a, b, t) { var x = hex(a), y = hex(b); t = clamp(t, 0, 1); return "#" + [0, 1, 2].map(function (i) { return ("0" + Math.round(x[i] + (y[i] - x[i]) * t).toString(16)).slice(-2); }).join(""); }
  function plain(s) {
    return String(s == null ? "" : s).normalize("NFD").replace(/\p{M}+/gu, "").toLowerCase().replace(/[.']/g, "").replace(/[^a-z0-9]+/g, " ").trim();
  }
  var BY2 = null, BYNAME = null;
  function index() {
    if (BY2) return;
    BY2 = {}; BYNAME = {};
    Object.keys(C).forEach(function (iso) { if (C[iso][1]) BY2[C[iso][1]] = iso; BYNAME[plain(C[iso][0])] = iso; });
  }
  /* a country by its three-letter code, its two-letter code or its name as a source spells it; null when it is not one */
  function iso3Of(x) {
    if (x == null) return null;
    index();
    var s = String(x).trim(), u = s.toUpperCase();
    if (/^[A-Z]{3}$/.test(u) && C[u]) return u;
    if (/^[A-Z]{2}$/.test(u) && BY2[u]) return BY2[u];
    var p = plain(s);
    return ALIAS[p] || BYNAME[p] || BYNAME[p.replace(/^the /, "")] || null;
  }
  function nameOf(iso) { return C[iso] ? C[iso][0] : iso; }
  function regionOf(iso) { return C[iso] ? C[iso][2] : ""; }

  /* Natural Earth I, the projection the outlines were drawn in */
  function neRaw(lon, lat) {
    var l = lon * Math.PI / 180, p = lat * Math.PI / 180, p2 = p * p, p4 = p2 * p2;
    return [l * (0.8707 - 0.131979 * p2 + p4 * (-0.013791 + p4 * (0.003971 * p2 - 0.001529 * p4))), p * (1.007226 + p2 * (0.015085 + p4 * (-0.044475 + 0.028874 * p2 - 0.005916 * p4)))];
  }
  var NE_SCALE = null;
  function project(lon, lat) {
    if (NE_SCALE == null) NE_SCALE = 960 / (2 * neRaw(180, 0)[0]);
    var a = neRaw(lon, lat), top = neRaw(0, 84)[1];
    return [480 + NE_SCALE * a[0], NE_SCALE * (top - a[1])];
  }

  /* ------------------------------------------------------------------------------------------------ numbers as words */
  function sign(v) { return v > 0 ? "+" : v < 0 ? "−" : ""; }
  function fmtNum(v, d) { return isNum(v) ? Math.abs(v).toLocaleString("en-US", { minimumFractionDigits: d || 0, maximumFractionDigits: d || 0 }) : "–"; }
  function fmtPct(v, d) { return isNum(v) ? sign(v) + fmtNum(v, d == null ? 1 : d) + "%" : "–"; }
  function fmtSigned(v, d) { return isNum(v) ? sign(v) + fmtNum(v, d == null ? 1 : d) : "–"; }
  /* dollars in the unit that reads: $1.2 tn, $340 bn, $56 m */
  function fmtUsd(v, signed) {
    if (!isNum(v)) return "–";
    var a = Math.abs(v), s = signed ? sign(v) : (v < 0 ? "−" : "");
    if (a >= 1e12) return s + "$" + fmtNum(a / 1e12, a >= 1e13 ? 1 : 2) + " tn";
    if (a >= 1e9) return s + "$" + fmtNum(a / 1e9, a >= 1e11 ? 0 : 1) + " bn";
    if (a >= 1e6) return s + "$" + fmtNum(a / 1e6, a >= 1e8 ? 0 : 1) + " m";
    if (a >= 1e3) return s + "$" + fmtNum(a / 1e3, 0) + " k";
    return s + "$" + fmtNum(a, 0);
  }
  function monthOf(d) { var p = String(d || ""); return p.length >= 7 ? MON[+p.slice(5, 7) - 1] + " " + p.slice(0, 4) : p; }
  function dayOf(d) { var p = String(d || ""); return p.length >= 10 ? MON[+p.slice(5, 7) - 1] + " " + (+p.slice(8, 10)) + ", " + p.slice(0, 4) : p; }

  /* ------------------------------------------------------------------------------------------------ a layer's colours */
  function layerOf(model, S) { var L = model.layers || [], i; for (i = 0; i < L.length; i++) if (L[i].key === S.layer) return L[i]; return L[0]; }
  function winOf(layer, S) {
    var W = layer.windows || [], i;
    if (!W.length) return null;
    for (i = 0; i < W.length; i++) if (W[i][0] === S.win) return S.win;
    return layer.window || W[0][0];
  }
  /* a layer may offer a second choice beside its window (which security, which side): its mode */
  function modeOf(layer, S) {
    var Md = layer.modes || [], i;
    if (!Md.length) return null;
    for (i = 0; i < Md.length; i++) if (Md[i][0] === S.mode) return S.mode;
    return layer.mode || Md[0][0];
  }
  function spanOf(layer, win, mode) { var s = layer.span; if (typeof s === "function") s = s(win, mode); else if (s && typeof s === "object") s = s[win]; return isNum(s) && s > 0 ? s : 1; }
  /* what a layer says about one place, with the tone (-1..1 or 0..1) its colour is made from */
  function read(layer, raw, win, mode) {
    if (!raw) return { t: null, text: "", note: "" };
    var out = { v: raw.v, text: raw.text || "", note: raw.note || "", kind: layer.kind || "div", t: null };
    if (raw.t != null) out.t = raw.t;
    else if (out.kind === "cat") {
      var cats = layer.cats || [], i;
      out.cat = raw.cat;
      for (i = 0; i < cats.length; i++) if (cats[i].k === raw.cat) { out.t = cats[i].t; out.label = cats[i].label; out.flat = !!cats[i].flat; }
      if (out.t == null) return { t: null, text: "", note: raw.note || "" };
    } else if (isNum(raw.v)) {
      var x = raw.v / spanOf(layer, win, mode);
      if (layer.scale === "sqrt") x = (x < 0 ? -1 : 1) * Math.sqrt(Math.abs(x));             // dollars span four orders of magnitude: the root keeps the small ones visible
      out.t = out.kind === "seq" ? clamp(x, 0, 1) : clamp(x, -1, 1);
    }
    return out;
  }
  function fill(val, palette) {
    var p = PALETTES[palette] || PALETTES.rg;
    if (!val || val.t == null) return p.none;
    if (val.kind === "seq") return mix(p.none, INK.amber, 0.18 + 0.82 * clamp(val.t, 0, 1));
    if (val.flat) return p.steady;
    if (val.t === 0) return p.mid;
    return val.t > 0 ? mix(p.mid, p.pos, Math.pow(val.t, 0.8)) : mix(p.mid, p.neg, Math.pow(-val.t, 0.8));
  }
  function legendOf(layer, win, mode) {
    var s0 = spanOf(layer, win, mode), root = layer.scale === "sqrt", s = s0, f0 = layer.legend || function (v) { return fmtSigned(v, s0 < 10 ? 1 : 0) + (layer.unit || ""); };
    var f = root ? function (v) { return f0(v * Math.abs(v) / s0); } : f0;                    // on a root scale the stop at half the colour is a quarter of the span
    if (layer.kind === "cat") return (layer.cats || []).map(function (c) { return { t: c.t, kind: "cat", flat: !!c.flat, label: c.label }; });
    if (layer.kind === "seq") return [0.15, 0.5, 1].map(function (t) { return { t: t, kind: "seq", label: f(s * t) + (t === 1 ? " or more" : "") }; });
    return [-1, -0.5, 0, 0.5, 1].map(function (t) { return { t: t, kind: "div", label: f(s * t) + (Math.abs(t) === 1 ? (t > 0 ? " or more" : " or less") : "") }; });
  }

  /* ------------------------------------------------------------------------------------------------ the picture
     paint() is pure: a model, a state and the outlines in, the drawing and what it says out.  Tests read it. */
  function paint(model, S, world) {
    var layer = layerOf(model, S), win = winOf(layer, S), mode = modeOf(layer, S), St = { layer: layer.key, win: win, mode: mode, palette: S.palette, view: S.view, sel: S.sel };
    var vb = (VIEWS[S.view] || VIEWS.world)[1], k = 960 / vb[2], h = "", labels = [], n = 0, hatched = 0, iso, raw, val, why;
    var title = typeof layer.title === "function" ? layer.title(St) : (layer.title || layer.label);
    var rows = null;                                                                          // on a layer of dots only, a country with a row still opens its sheet
    if (layer.dotsOnly && model.countries) { rows = {}; (model.countries(St) || []).forEach(function (i) { rows[i] = 1; }); }
    function one(iso2) {
      raw = layer.value ? layer.value(iso2, St) : null;
      val = read(layer, raw, win, mode);
      why = val.t == null && model.blank && !layer.dotsOnly ? model.blank(iso2, St) : "";
      if (val.t != null) n++; else if (why) hatched++;
      return val;
    }
    h += "<svg viewBox='" + vb.join(" ") + "' role='img' aria-label='" + esc(title) + "' preserveAspectRatio='xMidYMid meet'><rect x='0' y='0' width='960' height='415' fill='" + INK.sea + "'/>";
    for (iso in (world.paths || {})) {
      one(iso);
      h += "<path d='" + world.paths[iso] + "' data-iso='" + iso + "' class='jwm-land" + (val.t != null || why || (rows && rows[iso]) ? " has" : "") + (S.sel === iso ? " sel" : "") + "' fill='" + (val.t == null && why ? "url(#jwm-hatch-" + model.key + ")" : fill(val, S.palette)) +
        "' stroke='" + INK.edge + "' stroke-width='" + (0.5 / k).toFixed(3) + "'/>";
      if (val.t != null && val.text && layer.labels !== false && world.centroids && world.centroids[iso]) labels.push({ x: world.centroids[iso][0], y: world.centroids[iso][1], text: val.text, iso: iso, w: Math.abs(val.t) });
    }
    Object.keys(DOT).forEach(function (d) {                                                   // places the outlines cannot show
      if (world.paths && world.paths[d]) return;
      one(d);
      if (val.t == null && !why) return;                                                      // a dot with nothing to say would only be noise
      var p = project(DOT[d][0], DOT[d][1]);
      h += "<circle cx='" + p[0].toFixed(1) + "' cy='" + p[1].toFixed(1) + "' r='" + (4.2 / Math.sqrt(k)).toFixed(2) + "' data-iso='" + d + "' class='jwm-land has" + (S.sel === d ? " sel" : "") + "' fill='" +
        (val.t == null ? PALETTES[S.palette || "rg"].none : fill(val, S.palette)) + "' stroke='" + INK.txt + "' stroke-width='" + (0.8 / k).toFixed(3) + "'/>";
      if (val.t != null && val.text && layer.labels !== false) labels.push({ x: p[0], y: p[1] - 7.5 / Math.sqrt(k), text: val.text, iso: d, w: Math.abs(val.t) });      // a small place can be the largest figure on the map
    });
    var marks = model.dots ? (model.dots(St) || []) : [], shown = 0;
    marks.slice().sort(function (a, b) { return (b.size || 0) - (a.size || 0); }).forEach(function (m) {     // the large ones under the small ones
      if (!isNum(m.lon) || !isNum(m.lat)) return;
      var p = project(m.lon, m.lat), v = read(layer.dotLayer || { kind: m.kind || "div", span: m.span || 1 }, m.val, win, mode), r = (1.6 + 5.4 * Math.sqrt(clamp(m.size || 0, 0, 1))) / Math.sqrt(k);
      shown++;
      h += "<circle cx='" + p[0].toFixed(1) + "' cy='" + p[1].toFixed(1) + "' r='" + r.toFixed(2) + "' data-dot='" + esc(m.id) + "' class='jwm-dot" + (m.ring ? " ring" : "") + (S.dot === m.id ? " sel" : "") + "' fill='" +
        (v.t == null ? "#5b5546" : fill(v, S.palette)) + "' fill-opacity='" + (m.ring ? 0.95 : 0.82) + "' stroke='" + (m.ring ? INK.amber : INK.sea) + "' stroke-width='" + ((m.ring ? 1.3 : 0.5) / k).toFixed(3) + "'/>";
      if (m.label) labels.push({ x: p[0], y: p[1] - r - 2 / k, text: m.label, dot: m.id, w: 2 + (m.size || 0) });
    });
    h += "<defs><pattern id='jwm-hatch-" + model.key + "' width='3' height='3' patternUnits='userSpaceOnUse' patternTransform='rotate(45)'><rect width='3' height='3' fill='" + PALETTES[S.palette || "rg"].none +
      "'/><line x1='0' y1='0' x2='0' y2='3' stroke='" + INK.dim + "' stroke-width='0.8'/></pattern></defs>";
    var fs = 9.5 / k, placed = [];
    labels.sort(function (a, b) { return b.w - a.w; }).forEach(function (L) {                 // the largest first; a label that would sit on another is left to the pointer
      if (L.x < vb[0] || L.x > vb[0] + vb[2] || L.y < vb[1] || L.y > vb[1] + vb[3]) return;
      var w = L.text.length * fs * 0.62, pad = fs * 0.3, i;                                    // the width a bold fixed-width figure really takes, and air around it
      L.x = Math.min(Math.max(L.x, vb[0] + w / 2 + pad), vb[0] + vb[2] - w / 2 - pad);         // a figure at the edge of the frame is moved inside it, never cut
      L.y = Math.min(Math.max(L.y, vb[1] + fs * 0.6 + pad), vb[1] + vb[3] - fs * 0.6 - pad);
      var box = [L.x - w / 2 - pad, L.y - fs * 0.6, L.x + w / 2 + pad, L.y + fs * 0.6];
      for (i = 0; i < placed.length; i++) if (box[0] < placed[i][2] && box[2] > placed[i][0] && box[1] < placed[i][3] && box[3] > placed[i][1]) return;
      placed.push(box);
      h += "<text x='" + L.x.toFixed(1) + "' y='" + (L.y + fs * 0.35).toFixed(1) + "' font-size='" + fs.toFixed(2) + "' text-anchor='middle' class='jwm-lbl'" + (L.iso ? " data-iso='" + L.iso + "'" : " data-dot='" + esc(L.dot) + "'") + ">" + esc(L.text) + "</text>";
    });
    h += "</svg>";
    return { svg: h, coloured: n, hatched: hatched, dots: shown, title: title, win: win, mode: mode, layer: layer.key, legend: legendOf(layer, win, mode),
             note: typeof layer.note === "function" ? layer.note(St) : (layer.note || "") };
  }
  /* every country the desk speaks of, as rows of its table */
  function tableRows(model, S) {
    var layer = layerOf(model, S), win = winOf(layer, S), St = { layer: layer.key, win: win, mode: modeOf(layer, S), palette: S.palette, view: S.view }, cols = model.columns ? model.columns(St) : [];
    var rows = (model.countries ? model.countries(St) : []).map(function (iso) {
      var r = { iso: iso, name: nameOf(iso), region: REGION[regionOf(iso)] || "", cells: {} };
      cols.forEach(function (c) { r.cells[c.k] = c.get(iso, St); });
      return r;
    });
    return { cols: cols, rows: rows };
  }
  /* both ways on any column; what has no figure always goes last */
  function sortRows(rows, key, dir) {
    var get = key === "name" ? function (r) { return r.name; } : key === "region" ? function (r) { return r.region; } : function (r) { return r.cells[key]; };
    return rows.slice().sort(function (a, b) {
      var x = get(a), y = get(b), ex = x == null || x === "" || (typeof x === "number" && !isFinite(x)), ey = y == null || y === "" || (typeof y === "number" && !isFinite(y));
      if (ex || ey) return ex && ey ? a.name.localeCompare(b.name) : ex ? 1 : -1;
      var c = typeof x === "number" && typeof y === "number" ? x - y : String(x).localeCompare(String(y));
      return (dir === "asc" ? c : -c) || a.name.localeCompare(b.name);
    });
  }
  function csvOf(model, S) {
    var t = tableRows(model, S), q = function (v) { v = v == null ? "" : String(v); return /[",\n]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v; };
    return [["Country", "ISO3", "Region"].concat(t.cols.map(function (c) { return c.label; })).map(q).join(",")].concat(sortRows(t.rows, "name", "asc").map(function (r) {
      return [r.name, r.iso, r.region].concat(t.cols.map(function (c) { return r.cells[c.k]; })).map(q).join(",");
    })).join("\n");
  }

  var CSS = ".jwm{background:#0C0B09;color:#e8e2d4;border:1px solid #2B2820;border-radius:12px;padding:16px 18px 18px;margin:0 0 22px;font:13px/1.5 Inter,system-ui,-apple-system,'Segoe UI',sans-serif;text-align:left;box-sizing:border-box;max-width:100%;min-width:0}" +
    ".jwm *{box-sizing:border-box}.jwm button{font:inherit;min-height:0;cursor:pointer}.jwm table{border-collapse:collapse;width:100%}.jwm th,.jwm td{min-width:0;border:0}" +
    ".jwm-head{display:flex;align-items:baseline;gap:12px;flex-wrap:wrap;margin:0 0 6px}.jwm-head h2{font:700 17px/1.2 Inter,system-ui,sans-serif;margin:0;color:#e8e2d4;letter-spacing:0}.jwm-head .jwm-src{color:#8a836f;font-size:12px;flex:1 1 240px}" +
    ".jwm-hide{background:transparent;color:#b5ad99;border:1px solid #3A3628;border-radius:6px;padding:4px 10px;font-size:12px}.jwm-hide:hover{color:#F0B429;border-color:#F0B429}" +
    ".jwm[data-jwm-first] .jwm-head{padding-left:38px}" +                                       // the site's menu button sits over the top-left corner of a page
    ".jwm.is-hidden{padding:9px 14px}.jwm.is-hidden .jwm-body{display:none}.jwm.is-hidden .jwm-head{margin:0}" +
    ".jwm-status{color:#b5ad99;margin:0 0 10px}.jwm-status b{color:#e8e2d4}" +
    ".jwm-bar{display:flex;gap:14px 18px;flex-wrap:wrap;align-items:center;margin:0 0 10px}.jwm-seg{display:flex;align-items:center;gap:8px;min-width:0}.jwm-seg>small{font:600 10px/1 ui-monospace,Menlo,monospace;letter-spacing:.09em;text-transform:uppercase;color:#8a836f;white-space:nowrap}" +
    ".jwm-seg>span{display:inline-flex;border:1px solid #2B2820;border-radius:6px;overflow:auto hidden;max-width:100%}.jwm-seg button{background:#12110C;color:#b5ad99;border:0;border-right:1px solid #2B2820;padding:5px 10px;font:600 11.5px/1.3 ui-monospace,Menlo,monospace;white-space:nowrap}" +
    ".jwm-seg button:last-child{border-right:0}.jwm-seg button:hover{color:#e8e2d4}.jwm-seg button[aria-pressed=true]{background:#F0B429;color:#12110C}" +
    ".jwm-mapwrap{border:1px solid #2B2820;border-radius:10px;background:#0C0B09;padding:10px 12px 8px}.jwm-title{margin:0 0 4px;color:#e8e2d4}.jwm-title span{color:#8a836f}" +
    ".jwm-map svg{display:block;width:100%;height:auto;max-height:78vh}.jwm-land.has{cursor:pointer}.jwm-land.has:hover{stroke:#e8e2d4;stroke-width:1.1px;vector-effect:non-scaling-stroke}.jwm-land.sel{stroke:#F0B429;stroke-width:1.6px;vector-effect:non-scaling-stroke}" +
    ".jwm-dot{cursor:pointer}.jwm-dot:hover,.jwm-dot.sel{stroke:#e8e2d4;stroke-width:1.2px;vector-effect:non-scaling-stroke}.jwm-lbl{fill:#e8e2d4;font-family:ui-monospace,Menlo,monospace;font-weight:700;paint-order:stroke;stroke:#0C0B09;stroke-width:2.6px;stroke-linejoin:round;vector-effect:non-scaling-stroke;pointer-events:none}" +
    ".jwm-legend{display:flex;gap:6px 14px;flex-wrap:wrap;margin:8px 0 2px;color:#b5ad99;font-size:11.5px}.jwm-legend span{display:inline-flex;align-items:center;gap:6px}.jwm-legend i{width:14px;height:10px;border-radius:2px;display:inline-block;border:1px solid #2B2820}" +
    ".jwm-note{color:#8a836f;font-size:12px;margin:4px 0 0}" +
    ".jwm-tip{position:fixed;z-index:9000;pointer-events:none;background:#17150E;border:1px solid #3A3628;border-radius:8px;padding:8px 10px;color:#e8e2d4;font:12px/1.45 Inter,system-ui,sans-serif;max-width:300px;box-shadow:0 8px 24px rgba(0,0,0,.5);display:none}" +
    ".jwm-tip b{display:block;font-size:13px}.jwm-tip div{color:#b5ad99}.jwm-tip div span{color:#e8e2d4}" +
    ".jwm-sheet{border:1px solid #3A3628;border-radius:10px;background:#12110C;padding:14px 16px;margin:12px 0 0}.jwm-sheet>header{display:flex;align-items:baseline;gap:10px;margin:0 0 8px}.jwm-sheet>header h3{margin:0;font:700 16px/1.2 Inter,system-ui,sans-serif;color:#e8e2d4}" +
    ".jwm-sheet>header span{color:#8a836f;flex:1}.jwm-tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:10px;margin:8px 0}.jwm-tile{border:1px solid #2B2820;border-radius:8px;padding:9px 11px;background:#0C0B09;min-width:0}" +
    ".jwm-tile small{display:block;font:600 10px/1.3 ui-monospace,Menlo,monospace;letter-spacing:.08em;text-transform:uppercase;color:#8a836f}.jwm-tile b{display:block;font:700 16px/1.3 ui-monospace,Menlo,monospace;color:#e8e2d4}.jwm-tile em{display:block;font-style:normal;color:#b5ad99;font-size:12px}" +
    ".jwm-pos{color:#2bb89f}.jwm-neg{color:#f7525f}.jwm-dim{color:#8a836f}" +
    ".jwm-boards{display:grid;grid-template-columns:repeat(auto-fit,minmax(250px,1fr));gap:12px;margin:14px 0 0}.jwm-board{border:1px solid #2B2820;border-radius:10px;padding:10px 12px;background:#12110C;min-width:0}.jwm-board h4{margin:0 0 6px;font:700 13px/1.3 Inter,system-ui,sans-serif;color:#e8e2d4}" +
    ".jwm-board h4 span{color:#8a836f;font-weight:500}.jwm-board ol{list-style:none;margin:0;padding:0}.jwm-board li{display:flex;gap:8px;justify-content:space-between;padding:4px 0;border-top:1px solid #1d1b14;cursor:pointer}.jwm-board li:first-child{border-top:0}" +
    ".jwm-board li:hover b{color:#F0B429}.jwm-board li b{font-weight:600;color:#e8e2d4;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.jwm-board li span{font:600 12px/1.5 ui-monospace,Menlo,monospace;white-space:nowrap}" +
    ".jwm-board li small{display:block;color:#8a836f;font-weight:400;font-size:11px;white-space:normal}.jwm-more{background:transparent;border:0;color:#F0B429;padding:6px 0 0;font-size:12px}" +
    ".jwm-extra{margin:14px 0 0}.jwm-extra:empty{display:none}.jwm-extra h4{margin:0 0 6px;font:700 13px/1.3 Inter,system-ui,sans-serif;color:#e8e2d4}.jwm-extra h4 span{color:#8a836f;font-weight:500}.jwm-fold{display:flex;align-items:center;gap:10px;width:100%;background:#12110C;color:#e8e2d4;border:1px solid #2B2820;border-radius:8px;padding:9px 12px;margin:14px 0 0;font-weight:600;text-align:left}.jwm-fold span{color:#8a836f;font-weight:400;flex:1}.jwm-fold i{font-style:normal;color:#F0B429}" +
    ".jwm-tools{display:flex;gap:10px;flex-wrap:wrap;align-items:center;margin:10px 0 6px}.jwm-tools input{background:#12110C;color:#e8e2d4;border:1px solid #2B2820;border-radius:6px;padding:6px 9px;font:inherit;min-width:180px}.jwm-tools button{background:#12110C;color:#b5ad99;border:1px solid #2B2820;border-radius:6px;padding:6px 10px}" +
    ".jwm-scroll{overflow:auto;max-height:520px;border:1px solid #2B2820;border-radius:8px}.jwm-t th{position:sticky;top:0;background:#17150E;color:#b5ad99;font:600 10.5px/1.3 ui-monospace,Menlo,monospace;letter-spacing:.06em;text-transform:uppercase;padding:8px 10px;text-align:right;cursor:pointer;white-space:nowrap;user-select:none}" +
    ".jwm-t th.l,.jwm-t td.l{text-align:left}.jwm-t th[aria-sort]{color:#F0B429}.jwm-t td{padding:6px 10px;border-top:1px solid #1d1b14;text-align:right;font:12px/1.4 ui-monospace,Menlo,monospace;color:#e8e2d4;white-space:nowrap}.jwm-t td.l{font-family:Inter,system-ui,sans-serif}" +
    ".jwm-t tbody tr{cursor:pointer}.jwm-t tbody tr:hover td{background:#17150E}" +
    "@media (max-width:640px){.jwm{padding:12px 10px 14px;border-radius:8px}.jwm-seg{width:100%}.jwm-seg>span{flex:1}.jwm-tools input{min-width:0;flex:1}}";

  /* ------------------------------------------------------------------------------------------------ on a page */
  function mount(host, model, opts) {
    opts = opts || {};
    var doc = host.ownerDocument, win = doc.defaultView, STORE = "jh.world-map." + model.key, world = null, tip = null;
    var S = { layer: (model.layers[0] || {}).key, win: null, mode: null, view: "world", palette: "rg", sel: null, dot: null, hidden: false, sort: { k: null, dir: "desc" }, find: "", fold: false, open: {} };
    try { var kept = JSON.parse(win.localStorage.getItem(STORE) || "{}"); ["layer", "win", "mode", "view", "palette", "hidden"].forEach(function (k) { if (kept[k] != null) S[k] = kept[k]; }); } catch (e) { /* a browser that keeps nothing still draws */ }
    try {
      var qs = new win.URLSearchParams(win.location.search);
      if (qs.get("map")) S.layer = qs.get("map");
      if (qs.get("mw")) S.win = qs.get("mw");
      if (qs.get("mm")) S.mode = qs.get("mm");
      if (qs.get("mv") && VIEWS[qs.get("mv")]) S.view = qs.get("mv");
      if (qs.get("mc") && iso3Of(qs.get("mc"))) { S.sel = iso3Of(qs.get("mc")); S.hidden = false; }
    } catch (e2) { /* no address to read */ }
    if (!layerOf(model, S) || layerOf(model, S).key !== S.layer) S.layer = model.layers[0].key;
    if (!VIEWS[S.view]) S.view = "world";
    if (!PALETTES[S.palette]) S.palette = "rg";
    function keep() { try { win.localStorage.setItem(STORE, JSON.stringify({ layer: S.layer, win: S.win, mode: S.mode, view: S.view, palette: S.palette, hidden: S.hidden })); } catch (e) { /* private window */ } }
    if (!doc.getElementById("jwm-css")) { var st = doc.createElement("style"); st.id = "jwm-css"; st.textContent = CSS; doc.head.appendChild(st); }
    host.classList.add("jwm");
    host.setAttribute("data-jwm-key", model.key);
    host.setAttribute("data-jh-chrome", "1");                                                 // the page's own sections keep their numbers: the map is not one of them
    host.innerHTML = "<div class='jwm-head'><h2>" + esc(model.title) + "</h2><span class='jwm-src'></span><button type='button' class='jwm-hide' data-jhide></button></div>" +
      "<div class='jwm-body'><p class='jwm-status'></p><div class='jwm-pick'></div><div class='jwm-bar'></div><div class='jwm-mapwrap'><p class='jwm-title'></p><div class='jwm-map'></div><div class='jwm-legend'></div><p class='jwm-note'></p></div>" +
      "<div class='jwm-sheet-slot'></div><div class='jwm-boards'></div><div class='jwm-extra'></div><button type='button' class='jwm-fold' data-jfold></button><div class='jwm-table' hidden></div></div>";
    function q(sel) { return host.querySelector(sel); }
    function St() { var L = layerOf(model, S); return { layer: L.key, win: winOf(L, S), mode: modeOf(L, S), palette: S.palette, view: S.view, sel: S.sel }; }
    function seg(label, items, cur, attr) {
      return "<div class='jwm-seg'><small>" + esc(label) + "</small><span>" + items.map(function (it) { return "<button type='button' data-" + attr + "='" + esc(it[0]) + "' aria-pressed='" + (it[0] === cur) + "'>" + esc(it[1]) + "</button>"; }).join("") + "</span></div>";
    }
    function bar() {
      var L = layerOf(model, S), W = L.windows || [], h = "";
      if (model.layers.length > 1) h += seg("Show on the map", model.layers.map(function (x) { return [x.key, x.label]; }), L.key, "jl");
      if ((L.modes || []).length) h += seg(L.modeLabel || "Of", L.modes, modeOf(L, S), "jm");
      if (W.length) h += seg(L.windowLabel || "Over", W, winOf(L, S), "jw");
      h += seg("Look at", Object.keys(VIEWS).map(function (v) { return [v, VIEWS[v][0]]; }), S.view, "jv");
      h += seg("Colours", Object.keys(PALETTES).map(function (p) { return [p, PALETTES[p].name]; }), S.palette, "jp");
      q(".jwm-bar").innerHTML = h;
    }
    function draw() {
      var mapEl = q(".jwm-map");
      if (!world) { mapEl.innerHTML = "<p class='jwm-dim'>Reading the outlines…</p>"; return; }
      if (!world.paths) { mapEl.innerHTML = "<p class='jwm-dim'>The map's outlines could not be read; every figure is in the table below.</p>"; return; }
      var P = paint(model, S, world);
      mapEl.innerHTML = P.svg;
      mapEl.setAttribute("data-coloured", P.coloured); mapEl.setAttribute("data-hatched", P.hatched); mapEl.setAttribute("data-dots", P.dots); mapEl.setAttribute("data-maplayer", P.layer); mapEl.setAttribute("data-mapwin", P.win || ""); mapEl.setAttribute("data-mapmode", P.mode || "");
      var L = layerOf(model, S), said = (L.counts ? L.counts(P, St()) : P.coloured + " countries coloured" + (P.dots ? " · " + P.dots + " " + (model.dotWord || "points") : ""));
      q(".jwm-title").innerHTML = "<b>" + esc(P.title) + "</b><span> · " + esc(said) + " · click " + (P.dots && !P.coloured ? "a dot" : P.dots ? "a country or a dot" : "a country") + " for its sheet</span>";
      q(".jwm-legend").innerHTML = P.legend.map(function (s) { return "<span><i style='background:" + fill(s, S.palette) + "'></i>" + esc(s.label) + "</span>"; }).join("") +
        (P.dots && !P.coloured ? "<span><i style='background:" + PALETTES[S.palette].none + ";border-radius:50%'></i>no change defined</span>" : "<span><i style='background:" + PALETTES[S.palette].none + "'></i>" + esc(model.noneWord || "no figure") + "</span>") +
        (P.hatched ? "<span><i style='background:repeating-linear-gradient(45deg," + PALETTES[S.palette].none + " 0 2px," + INK.dim + " 2px 3px)'></i>" + esc(model.blankWord || "named, no figure") + " (" + P.hatched + ")</span>" : "");
      q(".jwm-note").textContent = P.note;
    }
    function status() { q(".jwm-status").innerHTML = model.status ? model.status(St()) : ""; q(".jwm-src").innerHTML = model.source ? (typeof model.source === "function" ? model.source(St()) : model.source) : ""; }
    function sheet() {
      var slot = q(".jwm-sheet-slot"), h = S.sel && model.sheet ? model.sheet(S.sel, St()) : S.dot && model.dotSheet ? model.dotSheet(S.dot, St()) : null;
      if (!h) { slot.innerHTML = ""; return; }
      slot.innerHTML = "<section class='jwm-sheet' data-sheet='" + esc(S.sel || S.dot) + "'><header><h3>" + esc(S.sel ? nameOf(S.sel) : (model.dotName ? model.dotName(S.dot) : S.dot)) + "</h3><span>" + esc(S.sel ? (REGION[regionOf(S.sel)] || "") + " · " + S.sel : "") +
        "</span><button type='button' class='jwm-hide' data-jclose>Close</button></header>" + h + "</section>";
    }
    function boards() {
      var B = model.boards ? (model.boards(St()) || []) : [];
      q(".jwm-boards").innerHTML = B.map(function (b, i) {
        var all = !!S.open[i], rows = all ? b.rows : b.rows.slice(0, b.show || 5);
        return "<div class='jwm-board' data-board='" + i + "'><h4>" + esc(b.title) + " <span>" + esc(b.sub || (b.rows.length + "")) + "</span></h4><ol>" + (rows.length ? rows.map(function (r) {
          return "<li " + (r.iso ? "data-iso='" + r.iso + "'" : r.dot ? "data-dot='" + esc(r.dot) + "'" : "") + "><b>" + esc(r.name) + (r.sub ? "<small>" + esc(r.sub) + "</small>" : "") + "</b><span class='" + (r.tone > 0 ? "jwm-pos" : r.tone < 0 ? "jwm-neg" : "") + "'>" + esc(r.text) + "</span></li>";
        }).join("") : "<li><b class='jwm-dim'>None</b></li>") + "</ol>" + (b.rows.length > (b.show || 5) ? "<button type='button' class='jwm-more' data-jall='" + i + "'>" + (all ? "Show fewer" : "Show all " + b.rows.length) + "</button>" : "") + "</div>";
      }).join("");
    }
    function table() {
      var T = tableRows(model, S), box = q(".jwm-table"), fold = q("[data-jfold]"), key = S.sort.k || (T.cols[0] ? T.cols[0].k : "name");
      fold.innerHTML = "<i>" + (S.fold ? "▾" : "▸") + "</i>Every country in a table <span>" + T.rows.length + " countries · sorts both ways on every column · CSV</span>";
      box.hidden = !S.fold;
      if (!S.fold) return;
      var f = plain(S.find), rows = sortRows(T.rows.filter(function (r) { return !f || plain(r.name).indexOf(f) >= 0 || r.iso.toLowerCase() === f || plain(r.region).indexOf(f) >= 0; }), key, S.sort.dir);
      function th(k, label, left) { return "<th data-jsort='" + esc(k) + "'" + (left ? " class='l'" : "") + (key === k ? " aria-sort='" + (S.sort.dir === "asc" ? "ascending" : "descending") + "'" : "") + ">" + esc(label) + (key === k ? (S.sort.dir === "asc" ? " ▲" : " ▼") : "") + "</th>"; }
      var had = box.querySelector("input"), focus = had && doc.activeElement === had;
      box.innerHTML = "<div class='jwm-tools'><input type='search' data-jfind placeholder='Find a country or a region' value='" + esc(S.find) + "' aria-label='Find a country'><button type='button' data-jcsv>Download CSV</button><span class='jwm-dim'>" + rows.length + " of " + T.rows.length + "</span></div>" +
        "<div class='jwm-scroll'><table class='jwm-t'><thead><tr>" + th("name", "Country", true) + th("region", "Region", true) + T.cols.map(function (c) { return th(c.k, c.label, c.left); }).join("") + "</tr></thead><tbody>" +
        rows.map(function (r) {
          return "<tr data-iso='" + r.iso + "'><td class='l'>" + esc(r.name) + "</td><td class='l jwm-dim'>" + esc(r.region) + "</td>" + T.cols.map(function (c) {
            var v = r.cells[c.k], t = c.text ? c.text(v, r.iso) : (v == null ? "–" : String(v));
            return "<td class='" + (c.left ? "l " : "") + (c.tone && isNum(v) ? (v > 0 ? "jwm-pos" : v < 0 ? "jwm-neg" : "") : "") + "'>" + esc(t) + "</td>";
          }).join("") + "</tr>";
        }).join("") + "</tbody></table></div>";
      if (focus) { var inp = box.querySelector("input"); inp.focus(); inp.setSelectionRange(inp.value.length, inp.value.length); }
    }
    function head() {
      host.classList.toggle("is-hidden", !!S.hidden);
      q("[data-jhide]").textContent = S.hidden ? "Show the map" : "Hide the map";
      q("[data-jhide]").setAttribute("aria-expanded", String(!S.hidden));
    }
    function extra() { q(".jwm-extra").innerHTML = model.extra ? (model.extra(St()) || "") : ""; }
    function render() { head(); status(); bar(); draw(); sheet(); boards(); extra(); table(); }
    function bring(el) { if (el && el.scrollIntoView) el.scrollIntoView({ block: "nearest", behavior: "smooth" }); }
    function open(iso, scroll) { S.sel = iso; S.dot = null; draw(); sheet(); if (scroll !== false) bring(q(".jwm-sheet")); }
    function tipFor(target) {
      var iso = target.getAttribute && target.getAttribute("data-iso"), dot = target.getAttribute && target.getAttribute("data-dot"), L = layerOf(model, S), w = winOf(L, S), md = modeOf(L, S), s = St(), h = "";
      if (iso) {
        var v = read(L, L.value ? L.value(iso, s) : null, w, md), why = v.t == null && model.blank ? model.blank(iso, s) : "";
        h = "<b>" + esc(nameOf(iso)) + "</b>" + (v.t != null ? "<div><span>" + esc(v.label || v.text) + "</span>" + (v.note ? " " + esc(v.note) : "") + "</div>" : (L.dotsOnly ? "" : "<div>" + esc(why || (model.noneWord || "no figure") + " here") + "</div>"));
        (model.tip ? model.tip(iso, s) || [] : []).forEach(function (ln) { h += "<div>" + esc(ln[0]) + " <span>" + esc(ln[1]) + "</span></div>"; });
      } else if (dot && model.dotTip) {
        var d = model.dotTip(dot, s);
        if (d) { h = "<b>" + esc(d.name) + "</b>"; (d.lines || []).forEach(function (ln) { h += "<div>" + esc(ln[0]) + " <span>" + esc(ln[1]) + "</span></div>"; }); }
      }
      return h;
    }
    function untip() { if (tip) tip.style.display = "none"; }
    win.addEventListener("scroll", untip, { passive: true, capture: true });                // a tooltip never outlives the pointer's place
    host.addEventListener("click", function (e) {
      var t = e.target, b;
      untip();
      if ((b = t.closest("[data-jhide]"))) { S.hidden = !S.hidden; keep(); head(); if (!S.hidden) draw(); return; }
      if ((b = t.closest("[data-jl]"))) { S.layer = b.getAttribute("data-jl"); S.sort.k = null; keep(); render(); return; }
      if ((b = t.closest("[data-jw]"))) { S.win = b.getAttribute("data-jw"); keep(); render(); return; }
      if ((b = t.closest("[data-jm]"))) { S.mode = b.getAttribute("data-jm"); S.sort.k = null; keep(); render(); return; }
      if ((b = t.closest("[data-jv]"))) { S.view = b.getAttribute("data-jv"); keep(); bar(); draw(); return; }
      if ((b = t.closest("[data-jp]"))) { S.palette = b.getAttribute("data-jp"); keep(); bar(); draw(); return; }
      if ((b = t.closest("[data-jclose]"))) { S.sel = null; S.dot = null; draw(); sheet(); return; }
      if ((b = t.closest("[data-jfold]"))) { S.fold = !S.fold; table(); return; }
      if ((b = t.closest("[data-jall]"))) { var i = b.getAttribute("data-jall"); S.open[i] = !S.open[i]; boards(); return; }
      if ((b = t.closest("[data-jcsv]"))) {
        var a = doc.createElement("a"); a.href = win.URL.createObjectURL(new win.Blob([csvOf(model, S)], { type: "text/csv" })); a.download = model.key + "-world-map.csv"; doc.body.appendChild(a); a.click(); a.remove(); return;
      }
      if ((b = t.closest("th[data-jsort]"))) { var k = b.getAttribute("data-jsort"); S.sort = { k: k, dir: S.sort.k === k && S.sort.dir === "desc" ? "asc" : "desc" }; table(); return; }
      if ((b = t.closest("[data-dot]")) && model.dotSheet) { S.dot = b.getAttribute("data-dot"); S.sel = null; draw(); sheet(); bring(q(".jwm-sheet")); return; }
      if ((b = t.closest("[data-iso]"))) { var iso = b.getAttribute("data-iso"); if (b.tagName.toLowerCase() === "path" || b.tagName.toLowerCase() === "circle" || b.tagName.toLowerCase() === "text") { if (!b.classList.contains("has") && b.tagName.toLowerCase() !== "text") return; } open(iso); }
    });
    host.addEventListener("input", function (e) { if (e.target.matches && e.target.matches("[data-jfind]")) { S.find = e.target.value; table(); } });
    host.addEventListener("mousemove", function (e) {
      var t = e.target.closest ? e.target.closest(".jwm-map [data-iso],.jwm-map [data-dot]") : null;
      if (!tip) { tip = doc.createElement("div"); tip.className = "jwm-tip"; tip.id = "jwm-tip-" + model.key; doc.body.appendChild(tip); }
      var h = t ? tipFor(t) : "";
      if (!h) { tip.style.display = "none"; return; }
      tip.innerHTML = h; tip.style.display = "block";
      var x = e.clientX + 14, y = e.clientY + 14, r = tip.getBoundingClientRect();
      if (x + r.width > win.innerWidth - 8) x = e.clientX - r.width - 12;
      if (y + r.height > win.innerHeight - 8) y = e.clientY - r.height - 12;
      tip.style.left = Math.max(4, x) + "px"; tip.style.top = Math.max(4, y) + "px";
    });
    host.addEventListener("mouseleave", untip);
    render();
    var get = opts.world ? Promise.resolve(opts.world) : win.fetch((opts.base || "/") + "assets/cds-world.json").then(function (r) { if (!r.ok) throw new Error("outlines " + r.status); return r.json(); });
    get.then(function (w) { world = w; render(); if (S.sel) sheet(); }, function () { world = {}; render(); });
    var ctl = { state: S, render: render, open: open, host: host, model: function () { return model; }, paint: function () { return world && world.paths ? paint(model, S, world) : null; },
                // a desk that lets the reader choose what is drawn hands over a new model; the reader's layer, view and open country stay
                setModel: function (m) { model = m; if (!layerOf(model, S) || layerOf(model, S).key !== S.layer) S.layer = model.layers[0].key; S.sort.k = null; S.open = {}; host.setAttribute("data-jwm-key", model.key); render(); } };
    if (model.pick) model.pick(q(".jwm-pick"), ctl);                                          // the desk's own chooser, built once, above the map's controls
    return ctl;
  }

  return { mount: mount, paint: paint, read: read, fill: fill, legendOf: legendOf, modeOf: modeOf, winOf: winOf, layerOf: layerOf, tableRows: tableRows, sortRows: sortRows, csvOf: csvOf, iso3Of: iso3Of, nameOf: nameOf, regionOf: regionOf, project: project,
           fmtNum: fmtNum, fmtPct: fmtPct, fmtSigned: fmtSigned, fmtUsd: fmtUsd, monthOf: monthOf, dayOf: dayOf, esc: esc, isNum: isNum, clamp: clamp, mix: mix, plain: plain,
           COUNTRIES: C, DOTS: DOT, VIEWS: VIEWS, PALETTES: PALETTES, REGION: REGION, CSS: CSS };
});
