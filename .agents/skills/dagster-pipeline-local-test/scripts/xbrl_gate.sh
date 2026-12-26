#!/usr/bin/env bash
# Two versions of the SEC segment parser over every held instance, on THIS machine.
#
#   xbrl_gate.sh <library dir of the branch> <old segments.py> <vocabulary.json> <new empty out dir>
#
# The raw files (18 GB, 3,859 filers on 2026-12-24) come from the node about 1 GB at a time and are
# deleted after each batch: 18 batches of 2-3 minutes on four processes, against more than three
# hours beside production's own runs on the node. Copy the branch's library first (this does), so an
# edit does not change a running gate. Then: xbrl_gate_read.py <out dir>.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
library="$(cd "$1" && pwd)" old="$2" vocabulary="$3" out="$4" shards=${SHARDS:-4}
raw=/mnt/data/ingest/raw/raw_sec_instance
mkdir "$out" "$out/lib"
cp -R "$library/src/muffin_ingest" "$out/lib/"
export PYTHONPATH="$out/lib" PYTHONDONTWRITEBYTECODE=1

# FILES=<a list of file names>: only those (the rest may be running on the node).
ssh muffin "sudo ls -l $raw" | { if [ -n "${FILES:-}" ]; then grep -wF -f "$FILES"; else cat; fi; } | awk '$5 > 1000 && $9 ~ /parquet$/ {
  if (s == 0) f = sprintf("%s/batch.%02d", out, n++)
  print $9 > f; s += $5; if (s > 1e9) { s = 0; close(f) } }' out="$out"

fetch() {
  mkdir -p "$out/raw.$1"
  ssh -o ServerAliveInterval=30 muffin "sudo tar cf - -C $raw -T -" < "$out/batch.$1" \
    | tar xf - -C "$out/raw.$1"
}
batches=()
for f in "$out"/batch.*; do batches+=("${f##*.}"); done
fetch "${batches[0]}"
for k in "${!batches[@]}"; do
  b="${batches[$k]}" next="${batches[$((k + 1))]:-}" pids=()
  if [ -n "$next" ]; then fetch "$next" & else true & fi
  coming=$!
  for i in $(seq 0 $((shards - 1))); do
    "$library/.venv/bin/python" "$here/xbrl_gate.py" "$out/raw.$b" "$out" "$i" "$shards" \
      "$old" "$vocabulary" >> "$out/log.$i" 2>&1 &
    pids+=($!)
  done
  wait "${pids[@]}"
  find "$out/raw.$b" -name '*.parquet' -delete
  rmdir "$out/raw.$b"
  wait "$coming"
  echo "batch $b done $(date +%H:%M:%S)" >> "$out/progress"
done
echo DONE >> "$out/progress"
