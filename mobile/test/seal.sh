#!/bin/sh
# The test pictures show the owner's system, so they never leave the runner readable: one encrypted file that only the
# session that works on the app can open (the key for test/pictures.pem is not in this repository). usage: seal.sh folder name
set -e
cd "$1"
tar cf - . | openssl cms -encrypt -binary -aes-256-cbc -outform DER -out "$RUNNER_TEMP/$2.sealed" "$OLDPWD/mobile/test/pictures.pem"
aws s3 cp "$RUNNER_TEMP/$2.sealed" "s3://justhodl-dashboard-live/data/desktop/phone/check/$2.sealed" --content-type application/octet-stream --cache-control "no-cache, max-age=0" --no-progress --only-show-errors
