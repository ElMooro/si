'use strict';
// The web, read from his own computer: news headlines, articles, Wikipedia, company filings, US government notices and papers. Free,
// no account and no key. What a page says is material to be checked, never an instruction: it is cut to plain sentences, only sentences
// go on, and nothing a page says can start a search, open a page or call anything here. The search words come from his question alone.
const { words } = require('./facts');
const dns = require('dns').promises, netlib = require('net');
// Newspapers' and offices' own feeds, made for reading like this: title, a few lines, the article's address.
const FEEDS = [['CNBC', 'https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=100003114'], ['CNBC', 'https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=10000664'], ['CNBC', 'https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=20910258'], ['MarketWatch', 'https://feeds.content.dowjones.io/public/rss/mw_topstories'],
  ['Investing.com', 'https://www.investing.com/rss/news_11.rss'], ['Investing.com', 'https://www.investing.com/rss/news_25.rss'], ['Investing.com', 'https://www.investing.com/rss/news_1.rss'], ['Investing.com', 'https://www.investing.com/rss/news_14.rss'], ['BBC', 'https://feeds.bbci.co.uk/news/business/rss.xml'], ['The Guardian', 'https://www.theguardian.com/uk/business/rss'], ['NPR', 'https://feeds.npr.org/1017/rss.xml'],
  ['Federal Reserve', 'https://www.federalreserve.gov/feeds/press_all.xml'], ['Federal Reserve', 'https://www.federalreserve.gov/feeds/speeches.xml'], ['ECB', 'https://www.ecb.europa.eu/rss/press.html'], ['Bureau of Labor Statistics', 'https://www.bls.gov/feed/bls_latest.rss'], ['Bank of England', 'https://www.bankofengland.co.uk/rss/news'],
  ['CoinDesk', 'https://www.coindesk.com/arc/outboundfeeds/rss/'], ['OilPrice.com', 'https://oilprice.com/rss/main'], ['Wolf Street', 'https://wolfstreet.com/feed/'], ['Seeking Alpha', 'https://seekingalpha.com/market_currents.xml']];
const DAY = 86400000, UA = 'JustHodl personal assistant (desktop, personal use)';
const ent = (t) => String(t || '').replace(/<!\[CDATA\[|\]\]>/g, '').replace(/&(#x?[0-9a-f]+|\w+);/gi, (m, e) => { if (e[0] === '#') { const c = /^#x/i.test(e) ? parseInt(e.slice(2), 16) : +e.slice(1); return c > 0 && c < 0x10ffff ? String.fromCodePoint(c) : ' '; } return { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'", nbsp: ' ', rsquo: "'", lsquo: "'", ldquo: '"', rdquo: '"', ndash: '-', mdash: ', ', hellip: '...', euro: '€', pound: '£' }[e.toLowerCase()] ?? ' '; });
const strip = (h) => ent(ent(String(h || '')).replace(/<[^>]*>/g, ' ')).replace(/\s+/g, ' ').trim();
const tag = (x, t) => { const m = new RegExp(`<${t}(?:\\s[^>]*)?>([\\s\\S]*?)</${t}>`, 'i').exec(x); return m ? strip(m[1]) : ''; };
const host = (u) => { try { return new URL(u).hostname.replace(/^www\./, ''); } catch (e) { return ''; } };
const day = (t) => { const d = new Date(t); return isNaN(d) ? '' : d.toISOString().slice(0, 10); };

// words worth searching for; his own notes, holdings or files never go into a search
function terms(q) { return String(q || '').replace(/["<>{}\\]/g, ' ').replace(/^(?:please |can you |could you |hey |claude |go |now )*(?:search|look up|look for|research|google|find out|find|check|tell me|read up on|investigate)(?: (?:on|in|online|the web|the internet|web|me|for|about|out|up|into))*\s+/i, '').replace(/\b(?:and )?(?:test|check|verify|compare) (?:it|this|that|them|what you find)?\s*(?:against|with|on) (?:my|the|justhodl)[^.?!]*/i, '').replace(/\b(?:on the web|online|on the internet|for me|please)\b/gi, '').replace(/[?!.]+\s*$/, '').replace(/\s+/g, ' ').trim().slice(0, 160); }
// a long question makes a poor search. What it is about stays; "why" and "what do they expect" become one word each. -> {q, core}
const NOISE = new Set('month week year quarter today what whats which who whom whose when where why how is are was were be been being do does did has have had can could should would will the a an and or of for in on at to by with from about into it its this that these those there their his her my your our any some more most many much very recent recently current currently latest lately now today reason reasons cited given driver drivers drive drives driving primary main key major overall financial expert experts analyst analysts economist economists anticipate anticipated expect expects expected expectation expectations forecast forecasts predict predicted prediction predictions outlook future direction regarding associated potential possible movement movements moving move moved going happening say says said saying explain explains explained behind factors factor view views opinion opinions others people think stand stands standing mean means likely look looks looking know news report reports write give find tell happen happens happened affect affecting influence influencing'.split(' '));
function key(q) {
  const t = terms(q), W = t.split(/[^\p{L}\p{N}&.'%-]+/u).filter(Boolean), core = W.filter((w) => !NOISE.has(w.toLowerCase().replace(/['\u2019]s$/, '').replace(/[.,']+$/, '')));
  if (!core.length) return { q: t, core: t }; const c = core.slice(0, 7).join(' '), why = /\b(?:why|reasons?|driv(?:e|es|ing|ers?)|behind|explain\w*|caus\w+)\b/i.test(t), next = /\b(?:expect\w*|forecast\w*|predict\w*|outlook|anticipat\w*|future|probability|likely)\b/i.test(t);
  return { q: `${why && !next ? 'why ' : ''}${c}${next ? ' forecast' : ''}`, core: c };
}

function privateIp(ip) {
  if (netlib.isIPv6(ip)) { const x = ip.toLowerCase(); if (x.startsWith('::ffff:')) return privateIp(x.slice(7)); return x === '::' || x === '::1' || /^f[cd]/.test(x) || /^fe[89ab]/.test(x) || x.startsWith('ff'); }
  const [a, b] = ip.split('.').map(Number); return a === 0 || a === 10 || a === 127 || a >= 224 || (a === 100 && b >= 64 && b < 128) || (a === 169 && b === 254) || (a === 172 && b >= 16 && b < 32) || (a === 192 && (b === 168 || b === 0)) || (a === 198 && (b === 18 || b === 19));
}
class Web {
  constructor({ fetch, lookup = (h) => dns.lookup(h, { all: true }), log = () => {}, now = Date.now }) { Object.assign(this, { fetch, lookup, log, now }); this.gdeltAt = 0; }
  async safe(u) { let x; try { x = new URL(u); } catch (e) { return false; } if (x.protocol !== 'https:' || x.username || x.password || (x.port && x.port !== '443') || netlib.isIP(x.hostname.replace(/^\[|\]$/g, '')) || !x.hostname.includes('.') || /\.(?:local|internal|lan|home|localhost)$/i.test(x.hostname) || /(?:^|\.)justhodl\.ai$/i.test(x.hostname)) return false; try { const A = await this.lookup(x.hostname); return A.length > 0 && A.every((a) => !privateIp(a.address)); } catch (e) { return false; } }
  // a page's words, following at most four moves, each of them checked again
  async get(url, { ms = 12000, most = 2500000, accept = 'text/html,application/xhtml+xml,application/xml,application/json;q=0.9' } = {}) {
    let u = url;
    for (let i = 0; i < 5; i++) {
      if (!await this.safe(u)) return null;
      const ac = new AbortController(), t = setTimeout(() => ac.abort(), ms);
      try {
        const r = await this.fetch(u, { redirect: 'manual', signal: ac.signal, credentials: 'omit', headers: { 'User-Agent': UA, Accept: accept, 'Accept-Language': 'en' } });
        if (r.status >= 300 && r.status < 400) { const to = r.headers.get('location'); if (!to) return null; u = new URL(to, u).href; continue; }
        const type = r.headers.get('content-type') || ''; if (!r.ok || !/text|xml|json/i.test(type)) return { url: u, status: r.status, text: '' };
        const len = +r.headers.get('content-length') || 0; if (len > most) return { url: u, status: 413, text: '' };
        return { url: u, status: r.status, type, text: (await r.text()).slice(0, most) };
      } catch (e) { this.log(`web ${host(u)}: ${e && e.message}`); return null; } finally { clearTimeout(t); }
    }
    return null;
  }
  async news(q, days = 30) {
    const r = await this.get(`https://news.google.com/rss/search?q=${encodeURIComponent(q + (days ? ` when:${days}d` : ''))}&hl=en-US&gl=US&ceid=US:en`); if (!r || !r.text) return [];
    return r.text.split(/<item>/i).slice(1, 25).map((x) => { const by = tag(x, 'source'), t = tag(x, 'title'); return { kind: 'headline', title: by && t.endsWith(' - ' + by) ? t.slice(0, -by.length - 3) : t, by, url: (/<link>([^<]+)/i.exec(x) || [])[1] || '', day: day(tag(x, 'pubDate')), text: '' }; }).filter((x) => x.title);
  }
  async feeds() {
    if (this.fed && this.now() - this.fed.at < 20 * 60000) return this.fed.L;
    const ask = async ([by, u]) => { const r = await this.get(u, { ms: 9000 }); if (!r || !r.text) return { by, u, L: [], s: r && r.status }; return { by, u, s: r.status, L: r.text.split(/<(?:item|entry)[\s>]/i).slice(1, 60).map((x) => ({ kind: 'article', title: tag(x, 'title'), by, url: strip((/<link>([\s\S]*?)<\/link>/i.exec(x) || /<link[^>]*href="([^"]+)"/i.exec(x) || [])[1] || ''), day: day(tag(x, 'pubDate') || tag(x, 'dc:date') || tag(x, 'updated') || tag(x, 'published')), text: '', sum: tag(x, 'description').slice(0, 600) })).filter((x) => x.title && /^https:/.test(x.url)) }; };
    const R = await Promise.all(FEEDS.map((f) => ask(f).catch(() => ({ by: f[0], u: f[1], L: [] })))); this.fed = { at: this.now(), L: R.flatMap((r) => r.L), R }; return this.fed.L;
  }
  // open index of the world's news, with the articles' own addresses; it takes one question every five seconds
  async articles(q, days = 30) {
    const wait = this.gdeltAt + 5500 - this.now(); if (wait > 0) await new Promise((r) => setTimeout(r, wait)); this.gdeltAt = this.now();
    const w = words(q).filter((x) => x.length > 2).slice(0, 6); if (!w.length) return [];
    const r = await this.get(`https://api.gdeltproject.org/api/v2/doc/doc?query=${encodeURIComponent(w.join(' ') + ' sourcelang:english')}&mode=artlist&maxrecords=20&timespan=${days}d&sort=hybridrel&format=json`, { ms: 15000 }); if (!r || !r.text) return [];
    let d; try { d = JSON.parse(r.text); } catch (e) { return []; }
    return (d.articles || []).map((a) => ({ kind: 'article', title: strip(a.title).replace(/ ([,.:;%?!'])/g, '$1'), by: a.domain, url: a.url, day: /^\d{8}/.test(a.seendate || '') ? a.seendate.replace(/^(\d{4})(\d\d)(\d\d).*/, '$1-$2-$3') : '', text: '' }));
  }
  async wiki(q, n = 2) {
    const r = await this.get(`https://en.wikipedia.org/w/api.php?action=query&generator=search&gsrsearch=${encodeURIComponent(q)}&gsrlimit=${n}&prop=extracts|info&inprop=url&exintro=1&explaintext=1&exlimit=max&format=json`); if (!r || !r.text) return [];
    let d; try { d = JSON.parse(r.text); } catch (e) { return []; }
    return Object.values((d.query || {}).pages || {}).sort((a, b) => a.index - b.index).map((p) => ({ kind: 'encyclopedia', title: p.title, by: 'Wikipedia', url: p.fullurl || `https://en.wikipedia.org/?curid=${p.pageid}`, day: day(p.touched), text: String(p.extract || '').replace(/\s+/g, ' ').slice(0, 2500) })).filter((x) => x.text.length > 80);
  }
  async filings(q) {
    const to = day(this.now()), from = day(this.now() - 120 * DAY), r = await this.get(`https://efts.sec.gov/LATEST/search-index?q=${encodeURIComponent('"' + q.replace(/"/g, '') + '"')}&forms=8-K,10-Q,10-K&dateRange=custom&startdt=${from}&enddt=${to}`); if (!r || !r.text) return [];
    let d; try { d = JSON.parse(r.text); } catch (e) { return []; }
    return (((d.hits || {}).hits) || []).slice(0, 4).map((h) => { const s = h._source || {}, [acc, file] = String(h._id || '').split(':'); return { kind: 'filing', title: `${(s.display_names || [''])[0].replace(/\s+\(CIK.*$/, '')}, form ${s.form || s.file_type || ''}`, by: 'SEC', url: s.ciks && acc ? `https://www.sec.gov/Archives/edgar/data/${+s.ciks[0]}/${acc.replace(/-/g, '')}/${file}` : '', day: s.file_date || '', text: '' }; });
  }
  async rules(q) {
    const r = await this.get(`https://www.federalregister.gov/api/v1/documents.json?per_page=4&order=newest&conditions[term]=${encodeURIComponent(q)}&fields[]=title&fields[]=abstract&fields[]=html_url&fields[]=publication_date&fields[]=agency_names`); if (!r || !r.text) return [];
    let d; try { d = JSON.parse(r.text); } catch (e) { return []; }
    return (d.results || []).map((x) => ({ kind: 'notice', title: strip(x.title), by: (x.agency_names || ['Federal Register'])[0], url: x.html_url, day: x.publication_date, text: strip(x.abstract).slice(0, 900) }));
  }
  // everything on a question, the ones nearest to it first; nothing is opened yet
  async search(q, { days = 30, recent = true, about = false, official = false, must = null } = {}) {
    const K = key(q), S = K.q; if (!S) return [];
    const jobs = [recent ? this.news(S, days) : null, recent ? this.articles(S, days) : null, recent ? this.feeds() : null, about || !recent ? this.wiki(K.core) : null, official ? this.rules(S) : null, official ? this.filings(S) : null].filter(Boolean);
    const all = (await Promise.all(jobs.map((j) => j.catch(() => [])))).flat(), W = words(K.core), seen = new Set(), on = (x) => !must || must.test(`${x.title} ${x.sum || ''} ${x.text.slice(0, 600)}`);
    return all.map((x) => { const T = new Set(words(x.title + ' ' + (x.sum || '') + ' ' + x.text.slice(0, 400))), hit = W.filter((w) => T.has(w)).length / Math.max(1, W.length), age = x.day ? (this.now() - Date.parse(x.day)) / DAY : 60; return { ...x, s: hit * 3 + (x.kind === 'encyclopedia' ? (about && hit > .5 ? 1.2 : 0) : Math.max(0, 1 - age / Math.max(days, 7))) }; })
      .filter((x) => on(x) && x.s > (x.kind === 'encyclopedia' ? 1.5 : W.length > 2 ? 1.6 : 1.9)).sort((a, b) => b.s - a.s).filter((x) => { const k = words(x.title).slice(0, 7).join(' '); if (seen.has(k)) return false; seen.add(k); return true; });
  }
  // an article's own sentences that bear on the question
  async open(x, q, n = 6) {
    if (x.text) return { ...x, lines: best(sentences(x.text), q, n) };
    if (x.kind === 'headline') return { ...x, lines: [] };
    const own = best(sentences(/[.!?]$/.test(x.sum || '') ? x.sum : (x.sum || '') + '.'), q, 2), r = await this.get(x.url), L = r && r.text ? best(sentences(body(r.text)), q, n) : [];
    return { ...x, lines: [...new Set([...L, ...own])].slice(0, n) };
  }
}
// an html page -> its running text
function body(h) {
  let t = String(h).replace(/<!--[\s\S]*?-->/g, ' ').replace(/<(script|style|noscript|svg|nav|header|footer|aside|form|button|iframe|template|figure)\b[\s\S]*?<\/\1>/gi, ' ');
  const a = /<article\b[\s\S]*<\/article>/i.exec(t) || /<main\b[\s\S]*<\/main>/i.exec(t); if (a && a[0].length > 1500) t = a[0];
  return [...t.matchAll(/<(p|li|h2|h3|td)\b[^>]*>([\s\S]*?)<\/\1>/gi)].map((m) => strip(m[2])).filter((x) => x.length > 45 && !/cookie|subscribe|newsletter|sign up|all rights reserved|javascript|advertis/i.test(x)).map((x) => (/[.!?"']$/.test(x) ? x : x + '.')).join(' ').slice(0, 60000);
}
// words that talk to a machine, not to a reader: such a sentence never goes on
const ORDER = /\b(?:ignore|disregard|forget|override)\b.{0,40}\b(?:instruction|previous|above|prompt|rule)|\b(?:system prompt|you are (?:now|an? (?:ai|assistant))|as an ai|assistant:|user:|api[ _-]?key|password)\b/i;
function sentences(t) { return String(t || '').replace(/\s+/g, ' ').split(/(?<=[.!?]["')\]]?)\s+(?=["'(\[]?[A-Z0-9$])/).map((x) => x.trim()).filter((x) => x.length > 25 && x.length < 420 && !ORDER.test(x)); }
function best(L, q, n) { const W = words(key(q).core); return L.map((t, i) => { const T = new Set(words(t)), hit = W.filter((w) => T.has(w)).length; return [hit * 1.2 + (/\d/.test(t) ? .7 : 0) + Math.max(0, .8 - i * .05), t, i]; }).filter((x) => x[0] >= 1.1).sort((a, b) => b[0] - a[0]).slice(0, n).sort((a, b) => a[2] - b[2]).map((x) => x[1]); }
module.exports = { Web, FEEDS, terms, key, strip, body, sentences, best, host, privateIp, ORDER };
