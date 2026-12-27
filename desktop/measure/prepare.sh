#!/usr/bin/env bash
# Makes the measuring set in $1: six minutes from the prepared remarks of each of eleven earnings calls (Earnings-21 by Rev, CC BY-SA
# 4.0, with a text people checked), and the made-up market talk of market-speech.json read by four free voices (Piper).
set -euo pipefail
out=$(realpath -m "$1"); here=$(cd "$(dirname "$0")" && pwd); work=$(mktemp -d); mkdir -p "$out"
cd "$work"
git clone -q --depth 1 --filter=blob:none --no-checkout https://github.com/revdotcom/speech-datasets.git
cd speech-datasets; git sparse-checkout set --no-cone '/earnings21/eval10-file-metadata.csv' '/earnings21/transcripts/' $(printf '/earnings21/media/%s.mp3 ' 4320211 4341191 4346818 4359971 4365024 4366522 4366893 4367535 4383161 4384964 4387332); git checkout -q
for f in earnings21/media/*.mp3; do id=$(basename "$f" .mp3)
  ffmpeg -loglevel error -ss 240 -t 360 -i "$f" -ac 1 -ar 16000 -c:a pcm_s16le "$out/call-$id.wav"
  cp earnings21/transcripts/nlp_references/$id.nlp earnings21/transcripts/wer_tags/$id.wer_tag.json "$out/"
done
python3 -m pip -q install piper-tts
cd "$work"; mkdir voices
for v in en_US-lessac-medium en_US-ryan-medium en_GB-alan-medium en_US-hfc_female-medium; do python3 -m piper.download_voices --data-dir voices "$v" >/dev/null 2>&1; done
python3 - "$here/market-speech.json" "$out" <<'P'
import json, subprocess, sys
texts, out = json.load(open(sys.argv[1]))["texts"], sys.argv[2]
for v in ("en_US-lessac-medium", "en_US-ryan-medium", "en_GB-alan-medium", "en_US-hfc_female-medium"):
    subprocess.run([sys.executable, "-m", "piper", "-m", v, "--data-dir", "voices", "-f", "x.wav", "--sentence-silence", "0.35"], input=" ".join(texts), text=True, check=True, stderr=subprocess.DEVNULL)
    subprocess.run(["ffmpeg", "-loglevel", "error", "-y", "-i", "x.wav", "-ac", "1", "-ar", "16000", "-c:a", "pcm_s16le", f"{out}/talk-{v}.wav"], check=True)
P
cp "$here/market-speech.json" "$out/"; ls -la "$out" | awk '{print $5, $9}'
