#!/bin/sh
# The test pictures show the owner's system, so they never leave the runner readable: one encrypted file that only the
# session that works on the app can open (the key for test/pictures.pem is not in this repository). It is kept as a loose git
# object, on no branch, which GitHub clears away by itself. usage: seal.sh folder name
set -e
H="$PWD"
cd "$1"
tar cf - . | openssl cms -encrypt -binary -aes-256-cbc -outform DER -out "$RUNNER_TEMP/$2.sealed" "$H/mobile/test/pictures.pem"
base64 -w0 "$RUNNER_TEMP/$2.sealed" > "$RUNNER_TEMP/$2.b64"
jq -n --rawfile c "$RUNNER_TEMP/$2.b64" '{content: $c, encoding: "base64"}' > "$RUNNER_TEMP/$2.json"
echo "sealed $2 $(gh api -X POST "repos/$GITHUB_REPOSITORY/git/blobs" --input "$RUNNER_TEMP/$2.json" --jq .sha)"
