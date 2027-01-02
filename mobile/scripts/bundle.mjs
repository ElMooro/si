// The screens as one file for phones that have the app: {name: base64}. The workflow signs it with the app's own key, and a
// phone uses it only when that signature fits (android/.../Update.java).
import { readdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const dist = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'dist'), out = process.argv[2], all = {};
for (const n of (await readdir(dist)).sort()) all[n] = (await readFile(path.join(dist, n))).toString('base64');
await writeFile(out, JSON.stringify(all));
console.log(Object.keys(all).join(' '));
