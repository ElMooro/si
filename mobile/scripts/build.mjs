// Builds the phone app's own screens into mobile/dist (copied into the APK, and published on their own as the UI update).
import { build } from 'esbuild';
import { cp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const HERE = path.dirname(fileURLToPath(import.meta.url)), ROOT = path.join(HERE, '..'), REPO = path.join(ROOT, '..');
const OUT = path.join(ROOT, 'dist');

// Two of the site's plain browser scripts run here as they are, each against a window of its own: the series search
// (jh-search-lib.js) and the rules on which charts may be shown to others (jh-post-x-rules.js with the judge in jh-post-x.js).
const read = (f) => readFile(path.join(REPO, f), 'utf8');
const searchLib = {
  name: 'site-scripts',
  setup(b) {
    b.onResolve({ filter: /^site:/ }, (a) => ({ path: a.path.slice(5), namespace: 'site' }));
    b.onLoad({ filter: /^search-lib$/, namespace: 'site' }, async () => ({ contents: `export function searchLib(window){\n${await read('jh-search-lib.js')}\n;return window.JHSearchLib;}`, loader: 'js' }));
    // the names he gave his tickers and lists: the pure part of jh-names.js, given no window of its own
    b.onLoad({ filter: /^names$/, namespace: 'site' }, async () => ({ contents: `const module={exports:{}},window={};\n${await read('jh-names.js')}\n;export const names=module.exports;`, loader: 'js' }));
    // the S&P 500 box of the chart: what each gauge is called and means, taken from its own file, so both say the same
    b.onLoad({ filter: /^spx-gauges$/, namespace: 'site' }, async () => ({ contents: `export const gauges=${JSON.stringify(spxGauges())};`, loader: 'js' }));
    // the arithmetic of his trading journal, one copy for the site and the phone
    b.onLoad({ filter: /^trade-core$/, namespace: 'site' }, async () => ({ contents: `const module={exports:{}},window={};\n${await read('jh-trade-core.js')}\n;export const core=module.exports;`, loader: 'js' }));
    // the crisis alarm's own rules on what may be shown, one copy for the site and the phone
    b.onLoad({ filter: /^crisis-alarm$/, namespace: 'site' }, async () => ({ contents: `const module={exports:{}},window={};\n${await read('jh-crisis-alarm.js')}\n;export const alarm=module.exports;`, loader: 'js' }));
    // his buy rule (Copp of the S&P 500, the sector, the name itself and the dollar), one copy for the site and the phone
    b.onLoad({ filter: /^copp-gate$/, namespace: 'site' }, async () => ({ contents: `const module={exports:{}},window={};\n${await read('jh-copp-gate.js')}\n;export const gate=module.exports;`, loader: 'js' }));
    b.onLoad({ filter: /^rights$/, namespace: 'site' }, async () => ({ contents: `const window={document:{readyState:'loading',addEventListener(){}},location:{pathname:'/'}};\n${await read('jh-post-x-rules.js')}\n;${await read('jh-post-x.js')}\n;export const judge=window.JHPostX.pure,rules=window.JHPostXRules;`, loader: 'js' }));
  },
};
export function spxGauges() {
  const x = createRequire(import.meta.url)(path.join(REPO, 'jh-chart-spx.js')), out = {};
  for (const [g, ids] of x.groups) for (const id of ids) { const f = x.def(id); if (f && f.lite && !out[id]) out[id] = { n: f.n, g, u: f.u || '', d: f.d || 0, pre: f.pre || '', post: f.post || '', bad: f.bad, what: f.what || '', every: f.every || '', src: f.src || '' }; }
  return out;
}
// the reading scripts that the Windows app runs in a page of YouTube, carried as text: the phone runs the same ones
const asText = { name: 'as-text', setup(b) { b.onResolve({ filter: /^text:/ }, (a) => ({ path: a.path.slice(5), namespace: 'text' })); b.onLoad({ filter: /.*/, namespace: 'text' }, async (a) => ({ contents: await read(a.path), loader: 'text' })); } };
const alias = { name: 'desk', setup(b) { b.onResolve({ filter: /^desk\// }, (a) => ({ path: path.join(REPO, 'desktop/src', a.path.slice(5) + '.js') })); } };

export async function buildUi({ version = process.env.JH_UI_VERSION || '0', dev = false, api = process.env.JH_COMMUNITY_URL || '' } = {}) {
  await rm(OUT, { recursive: true, force: true });
  await mkdir(OUT, { recursive: true });
  await build({
    entryPoints: { app: path.join(ROOT, 'ui/src/main.jsx'), boot: path.join(ROOT, 'ui/src/boot.js') },
    bundle: true, outdir: OUT, format: 'iife', target: ['chrome100'], minify: !dev, sourcemap: false, legalComments: 'none',
    jsx: 'automatic', jsxImportSource: 'preact', loader: { '.woff2': 'file' }, assetNames: '[name]',
    define: { 'process.env.JH_E2E': '""', 'process.env.JH_SITE': '""', 'process.env.JH_PROXY': '""', 'process.env': '{}', __UI_VERSION__: JSON.stringify(String(version)), __COMMUNITY__: JSON.stringify(api) },
    plugins: [searchLib, asText, alias], logLevel: 'warning',
  });
  await cp(path.join(ROOT, 'ui/index.html'), path.join(OUT, 'index.html'));
  await writeFile(path.join(OUT, 'ui.json'), JSON.stringify({ version: String(version) }));
  return OUT;
}
if (process.argv[1] === fileURLToPath(import.meta.url)) { console.log(await buildUi()); }
