#!/bin/bash
# xbrl_gate_dart.sh <lib src> <old segments.py> <vocabulary.json> <out dir> [filers a batch]
# Every DART archive raw holds, read by both parsers, a batch of filers at a time. Resumes.
set -euo pipefail
lib=$1 old=$2 vocabulary=$3 out=$4 size=${5:-120}
here=$(cd "$(dirname "$0")" && pwd); raw=/mnt/data/ingest/raw/raw_dart_filings
mkdir -p "$out/raw"; touch "$out/finished"
[ -s "$out/list" ] || ssh -o ConnectTimeout=15 muffin "sudo ls $raw" | grep 'parquet$' > "$out/list"
rm -f "$out"/batch.*; grep -vxF -f "$out/finished" "$out/list" | split -l "$size" - "$out/batch."
for b in "$out"/batch.*; do
  rsync -a -e "ssh -o ServerAliveInterval=20" --rsync-path="sudo rsync" --files-from="$b" "muffin:$raw/" "$out/raw/"
  PYTHONPATH=$lib nice -n 10 "${PYTHON:-python}" -B "$here/xbrl_gate_dart.py" "$out/raw" "$out" 0 1 "$old" "$vocabulary"
  cat "$b" >> "$out/finished"; rm -f "$out"/raw/*.parquet
  echo "$(date -u +%H:%M:%S) $(wc -l < "$out/finished") of $(wc -l < "$out/list")" >> "$out/progress"
done
echo END >> "$out/progress"
