#!/bin/bash
# facts_gate.sh <folder> [seconds]: the SEC company-facts reader, the running image's against this checkout's, over
# production's stored answers. Nothing is asked of the SEC and nothing is written to the database.
#
# <folder>/sample.txt holds one 10-digit CIK a line (every company a rule touches, plus ~250 others); run from the
# muffin-ingest checkout to test. Then: facts_gate_compare.py <folder>. 611 filers took 90-120 s a side (2026-12-27).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); folder=$(cd "$1" && pwd); node=/tmp/claude-facts-gate
psql='docker exec -i $(docker ps -qf name=muffin_supabase-db) psql -U postgres -d postgres -q'
python3 "$here/facts_gate.py" --queries "$folder"
for q in calendars concepts lines revenue yahoo; do timeout 58 ssh muffin "$psql" < "$folder/$q.sql" > "$folder/$q.csv" & done; wait
wc -l "$folder"/*.csv
timeout 30 ssh muffin "mkdir -p $node/lib && chmod 777 $node && rm -f $node/old.jsonl $node/new.jsonl $node/DONE"
rsync -a --delete libs/muffin-ingest-lib/src/ "muffin:$node/lib/"
rsync -a "$here/facts_gate.py" "$folder"/*.csv "$folder/sample.txt" "muffin:$node/"
cat > "$folder/run.sh" <<'R'
C=$(docker ps -qf name=muffin_muffin-ingest); IMG=$(docker inspect $C --format '{{.Image}}')
RAW=$(docker inspect $C --format '{{range .Mounts}}{{if eq .Destination "/var/lib/muffin-ingest/raw"}}{{.Source}}{{end}}{{end}}')
for side in old new; do
  [ $side = new ] && lib=/d/lib || lib=
  docker run --rm --name claude-facts-$side --memory 1200m --network none -v $RAW:/raw:ro -v /tmp/claude-facts-gate:/d \
    --entrypoint python $IMG -I /d/facts_gate.py --read /d /d/$side.jsonl $lib > /tmp/claude-facts-gate/$side.log 2>&1 &
done; wait; date > /tmp/claude-facts-gate/DONE
R
scp -q "$folder/run.sh" "muffin:$node/run.sh"
ssh muffin "(setsid nohup bash $node/run.sh > /dev/null 2>&1 < /dev/null &)"
for _ in $(seq 1 $(( ${2:-600} / 10 ))); do ssh muffin "test -f $node/DONE" && break; sleep 10; done
ssh muffin "cat $node/old.log $node/new.log; cd $node && gzip -kf old.jsonl new.jsonl"
scp -q "muffin:$node/*.jsonl.gz" "$folder/" && gunzip -f "$folder"/*.jsonl.gz
