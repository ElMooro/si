python3 -m pip install -q playwright cryptography >/dev/null 2>&1; python3 -m playwright install --with-deps chromium > /dev/null 2>&1
P="$OUT"; cd main && git sparse-checkout add aws/ops/checks aws/ops/STAGED aws/ops && git log --oneline -1
cp ../lab/"$1" aws/ops/STAGED/; JH_PICS="$P/pics" python3 -u aws/ops/STAGED/"$1"
