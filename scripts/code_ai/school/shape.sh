#!/usr/bin/env bash
# Turns what the training left into the one small file that llama.cpp lays on top of the model. shape.sh <base> <folder> <out.gguf>
set -euo pipefail
tag=b13733
python3 -m venv /tmp/shape
/tmp/shape/bin/pip install -q torch==2.10.0 --index-url https://download.pytorch.org/whl/cpu
/tmp/shape/bin/pip install -q transformers==5.27.1 safetensors sentencepiece numpy requests
git clone -q --depth 1 --branch "$tag" https://github.com/ggml-org/llama.cpp /tmp/llama.cpp
PYTHONPATH=/tmp/llama.cpp/gguf-py /tmp/shape/bin/python /tmp/llama.cpp/convert_lora_to_gguf.py --base-model-id "$1" --outtype f16 --outfile "$3" "$2"
ls -l "$3"
