OUT=$1; UA='Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0 Safari/537.36'
t(){ n=$1; shift; code=$(curl -s -L -m 25 -A "$UA" -o "$OUT/$n" -w '%{http_code} %{size_download} %{url_effective}' "$@"); echo "$n $code"; }
t bingrss 'https://www.bing.com/search?q=why+did+gold+fall+this+week&format=rss&count=20'
t gnews 'https://news.google.com/rss/search?q=gold+price+this+week&hl=en-US&gl=US&ceid=US:en'
t wiki 'https://en.wikipedia.org/w/api.php?action=query&list=search&srsearch=supplementary+leverage+ratio&format=json&srlimit=5'
t gdelt 'https://api.gdeltproject.org/api/v2/doc/doc?query=repo%20market%20stress&mode=artlist&format=json&maxrecords=10&timespan=2w'
t sec 'https://efts.sec.gov/LATEST/search-index?q=%22supplementary%20leverage%20ratio%22&forms=10-K'
t fedreg 'https://www.federalregister.gov/api/v1/documents.json?per_page=5&conditions%5Bterm%5D=supplementary+leverage+ratio'
t hf 'https://huggingface.co/api/models?search=gemma-4-e4b-it-gguf&limit=12'
for m in unsloth/gemma-4-E4B-it-GGUF unsloth/Qwen3.5-4B-GGUF unsloth/Qwen3.5-9B-GGUF unsloth/gpt-oss-20b-GGUF ibm-granite/granite-4.2-8b-GGUF; do echo "== $m"; curl -s -m 25 "https://huggingface.co/api/models/$m/tree/main" | jq -r '.[]|select(.path|test("Q4_K_M|Q4_0|F16|UD-Q4"))|[.path,.size,(.lfs.oid//"")]|@tsv' 2>/dev/null | head -12; done
