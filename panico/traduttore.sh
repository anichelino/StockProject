#!/usr/bin/env bash
# Prepara una volta sola il traduttore inglese-italiano (circa 230 MB) nella cartella "traduttore". Poi resta nella cache di GitHub.
# Modello: Helsinki-NLP/opus-mt-tc-big-en-it, Universita' di Helsinki, CC-BY 4.0. Versione fissa.
set -euo pipefail
R=c8bfef44dd9e6a7ddc9038d4c9cb15b3220b44be
T=$(mktemp -d)
mkdir "$T/hf"
for f in config.json generation_config.json model.safetensors source.spm target.spm special_tokens_map.json tokenizer_config.json vocab.json; do
  curl -sSfL --retry 3 -o "$T/hf/$f" "https://huggingface.co/Helsinki-NLP/opus-mt-tc-big-en-it/resolve/$R/$f"
done
python -m venv "$T/v"
"$T/v/bin/pip" install -q torch --index-url https://download.pytorch.org/whl/cpu
"$T/v/bin/pip" install -q "transformers<5" sentencepiece ctranslate2 safetensors sacremoses
"$T/v/bin/ct2-transformers-converter" --model "$T/hf" --output_dir "$T/ct" --quantization int8 --copy_files source.spm target.spm
rm -rf traduttore
mv "$T/ct" traduttore
rm -rf "$T"
