// Parakeet with ONNX Runtime for Node: the files come from the publisher once and stay in ./models
import fs from 'node:fs';
import path from 'node:path';
import ort from 'onnxruntime-node';
import { make } from '../src/writer/parakeet.js';
export async function open(name) {
  let bytes = 0;
  const load = async (f) => {
    const at = path.join('models', name, f); fs.mkdirSync(path.dirname(at), { recursive: true });
    if (!fs.existsSync(at)) { const r = await fetch(`https://huggingface.co/${name}/resolve/main/${f}`); if (!r.ok) throw new Error(f + ' HTTP ' + r.status); fs.writeFileSync(at, Buffer.from(await r.arrayBuffer())); }
    bytes += fs.statSync(at).size;
    return f.endsWith('.txt') ? fs.readFileSync(at, 'utf8') : ort.InferenceSession.create(at);
  };
  const m = await make({ ort, load });
  return { ...m, bytes };
}
