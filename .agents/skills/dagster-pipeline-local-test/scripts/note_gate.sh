#!/usr/bin/env bash
# Gate a note-reader change (EDINET, ESEF): every held report through the RUNNING image's library
# with production's rules (base) and through THIS checkout's library (new), three shards a side,
# detached on the node. 29,688 reports took ~50 minutes with both sides in parallel (2026-12-12).
#
#   scripts/note_gate.sh <name> [patch.py] [lanes]      # lanes: edinet,esef (default) or one
#   ssh muffin 'cat /tmp/claude-gate/<name>/DONE'
#   ssh muffin 'python3 /tmp/claude-gate/<name>/note_gate_classify.py /tmp/claude-gate/<name> [lane]'
#
# patch.py, for a branch that changes rule rows: `python3 patch.py <vb/vocab.json> <vn/vocab.json>`,
# run on the node, writes the new side's vocabulary from production's snapshot. It must apply exactly
# the migration's change; without it both sides read production's rules.
#
# Nothing is fetched and nothing is written outside /tmp/claude-gate/<name>. The containers run as
# uid 10001, so their output directories are made world-writable.
set -euo pipefail
name=${1:?usage: note_gate.sh <name> [patch.py] [lanes]}
patch=${2:-}
lanes=${3:-edinet,esef}
here=$(cd "$(dirname "$0")" && pwd)
root=$(git -C "$here" rev-parse --show-toplevel)
[ -d "$root/libs/muffin-ingest-lib" ] || root="$root/muffin-ingest"   # the umbrella's mirror
D=/tmp/claude-gate/$name

ssh muffin "mkdir -p $D/lib $D/base $D/new $D/vb $D/vn && chmod 777 $D/base $D/new $D/vb"
rsync -a --delete --exclude __pycache__ "$root/libs/muffin-ingest-lib/src/" "muffin:$D/lib/"
scp -q "$here/note_gate.py" "$here/note_snapshot.py" "$here/note_gate_classify.py" "muffin:$D/"
[ -z "$patch" ] || scp -q "$patch" "muffin:$D/patch.py"

ssh muffin "D=$D LANES=$lanes bash -s" <<'EOF'
set -euo pipefail
ING=$(docker ps -qf name=muffin_muffin-ingest); IMG=$(docker inspect -f '{{.Config.Image}}' "$ING")
export INGEST_DATABASE_URL="$(docker exec "$ING" printenv INGEST_DATABASE_URL)"
docker run --rm --network "container:$ING" -e INGEST_DATABASE_URL -v "$D/note_snapshot.py:/s.py:ro" \
  -v "$D/vb:/work" --entrypoint python "$IMG" /s.py < /dev/null
unset INGEST_DATABASE_URL
if [ -f "$D/patch.py" ]; then python3 "$D/patch.py" "$D/vb/vocab.json" "$D/vn/vocab.json"
else cp "$D/vb/vocab.json" "$D/vn/vocab.json"; fi
cat > "$D/run.sh" <<RUN
#!/bin/bash
for side in base new; do
  if [ \$side = new ]; then V=$D/vn; X="-e PYTHONPATH=/libnew -v $D/lib:/libnew:ro"; else V=$D/vb; X=""; fi
  for i in 0 1 2; do
    docker run --rm --name claude-gate-$(basename "$D")-\$side\$i --network none -m 1500m \
      -e PYTHONDONTWRITEBYTECODE=1 -e GATE_LANES=$LANES \$X -v $D/note_gate.py:/gate.py:ro \
      -v $D/\$side:/work -v /mnt/data/ingest/raw/raw_edinet_filings:/docs/raw_edinet_filings:ro \
      -v /mnt/data/ingest/raw/raw_esef_filings:/docs/raw_esef_filings:ro \
      -v \$V:/docs/claude-vocab:ro --entrypoint python "$IMG" /gate.py \$side \$i 3 \
      < /dev/null > $D/\$side\$i.log 2>&1 &
  done
done
wait
for side in base new; do cat $D/\$side/gate_\${side}_*.jsonl > $D/\$side.jsonl; done
date -u +%FT%TZ > $D/DONE
RUN
chmod +x "$D/run.sh"; rm -f "$D/DONE"
setsid nohup "$D/run.sh" > "$D/run.log" 2>&1 < /dev/null &
echo "launched $D"
EOF
