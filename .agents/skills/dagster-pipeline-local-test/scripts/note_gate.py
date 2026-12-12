"""The note readers' gate harness: every held EDINET and ESEF report through one library, one line
each. Run by note_gate.sh in throwaway containers, three shards per side:

    python /gate.py <label> <shard> <shards>      # writes /work/gate_<label>_<shard>.jsonl

The vocabulary is /docs/claude-vocab/vocab.json (note_snapshot.py writes production's; a branch
that changes rules runs with a copy carrying its rows). GATE_LANES limits the lanes
(`edinet,esef` by default). Each line: {"doc": "<file>#<accession>", "status", "counts", "facts"},
facts as [axis, member, metric, period_type, end, value, partition, parent].
"""

import glob
import json
import os
import sys
import time

import pyarrow.parquet as pq
from muffin_ingest.facets import edinet as fe
from muffin_ingest.facets import esef, segments

label, shard, shards = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
lanes = os.environ.get("GATE_LANES", "edinet,esef").split(",")
voc = json.load(open("/docs/claude-vocab/vocab.json", encoding="utf-8"))


def built(module, name):
    v = voc[name]
    return module.build_vocabulary([tuple(r) for r in v["rules"]], [tuple(a) for a in v["axes"]],
                                   v["version"])


ev, sv = built(fe, "edinet"), built(esef, "esef")


def fact_row(f):
    return [f.axis, f.member_code, f.metric_code, f.period_type, str(f.period_ending),
            round(float(f.value), 2), f.partition_id, f.parent_member or ""]


out = open(f"/work/gate_{label}_{shard}.jsonl", "w", encoding="utf-8")
for lane, pattern, kind in (("edinet", "/docs/raw_edinet_filings/*.parquet", "archive"),
                            ("esef", "/docs/raw_esef_filings/*.parquet", "report")):
    if lane not in lanes:
        continue
    for n, path in enumerate(sorted(glob.glob(pattern))):
        if n % shards != shard:
            continue
        try:
            pf = pq.ParquetFile(path)
            rows = pf.read(columns=[c for c in pf.schema_arrow.names if c != "body"]).to_pylist()
        except Exception as e:  # an unreadable file is a result
            out.write(json.dumps({"doc": path, "status": "error", "error": str(e)[:200]}) + "\n")
            continue
        newest: dict[str, dict] = {}
        for r in rows:
            if r.get("document") == kind and r.get("outcome") == "answered" and r.get("fetched_at"):
                k = str(r.get("accession"))
                if k not in newest or str(r["fetched_at"]) > str(newest[k]["fetched_at"]):
                    newest[k] = r
        for pick in sorted(newest.values(), key=lambda r: str(r.get("accession"))):
            row: dict[str, object] = {"doc": f"{path}#{pick.get('accession')}"}
            try:
                i = rows.index(pick)
                body = (pf.read_row_group(i, columns=["body"]).to_pylist()[0]["body"]
                        if pf.metadata.num_row_groups == len(rows)
                        else pf.read(columns=["body"]).to_pylist()[i]["body"])
                started = time.time()
                if lane == "edinet":
                    inst = fe.instance_of(bytes(body))
                    if inst is None:
                        row.update(status="no_instance")
                        out.write(json.dumps(row) + "\n")
                        continue
                    note = fe.read_report(segments.text_of(inst), ev).note
                else:
                    note = esef.read_report(bytes(body), sv).note
                row.update(status="read", ms=int(1000 * (time.time() - started)),
                           counts=[note.tables, note.read, note.no_kind, note.no_anchor,
                                   note.no_unit, note.skipped_kind],
                           facts=sorted(fact_row(f) for f in note.facts))
            except Exception as e:  # a reader that raises is a result, recorded per report
                row.update(status="error", error=f"{type(e).__name__}: {e}"[:300])
            out.write(json.dumps(row, ensure_ascii=False) + "\n")
print(label, shard, "done", flush=True)
