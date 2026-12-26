"""One shard of the XBRL gate over DART's archives: `xbrl_gate.py` for Korea.

    xbrl_gate_dart.py <docs dir> <out dir> <shard> <shards> <old segments.py> <vocabulary.json>

The NEW parser is the library on PYTHONPATH; the OLD one is a single file loaded beside it. Writes
`docs.<shard>.jsonl` (one line a document: cik, accession, had a split, has one) and
`diff.<shard>.jsonl` (every figure of each bucket that differs, before and after). `cik` is the filer's DART code.
Each archive a filer's file holds is read once, whatever its year: `defs/segments` decides whether a
separate-only instance is a filer's statement, this only what each parser makes of it.
"""

import glob
import importlib.util
import json
import os
import sys

import pyarrow.parquet as pq
from muffin_ingest.facets import dart
from muffin_ingest.facets import segments as new

docs, out, shard, shards, old_path, vocabulary_path = sys.argv[1:7]
spec = importlib.util.spec_from_file_location("muffin_ingest.facets.segments_old", old_path)
old = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = old
spec.loader.exec_module(old)
V = json.load(open(vocabulary_path))


def vocabulary(m, fallback):
    return m.Vocabulary(
        axes=tuple(m.AxisSpec(*a) for a in V["axes"]),
        concepts=tuple(m.ConceptSpec(*c) for c in V["concepts"]),
        roles=tuple(m.MemberRole(*r) for r in V["roles"]),
        parser_version=V["parser_version"],
        fallback_concepts=tuple(m.ConceptSpec(*c) for c in fallback),
        geography=frozenset(V["geography"]),
    )


def rows(facts):
    return {
        (
            f.axis,
            f.member_code,
            f.parent_member or "",
            f.metric_code,
            f.period_type,
            str(f.period_ending),
            f.qualifiers,
        ): (f.value, f.partition_id, f.reconciled_to)
        for f in facts
    }


def bucket(k):
    return k[0], k[2], k[3], k[4], k[5]


# `proposed`: fallback concepts a migration would add, tried on the new side only.
before, after = vocabulary(old, V["fallback"]), vocabulary(new, V["fallback"] + V["proposed"])
with (
    open(f"{out}/diff.{shard}.jsonl", "a") as diff,
    open(f"{out}/docs.{shard}.jsonl", "a") as every,
):
    for path in sorted(glob.glob(f"{docs}/*.parquet"))[int(shard) :: int(shards)]:
        code, held, seen = os.path.basename(path).split(".")[0], pq.ParquetFile(path), set()
        for group in range(held.num_row_groups):
            for r in held.read_row_group(group).to_pylist():
                if r.get("document") != "instance" or r.get("outcome") != "answered":
                    continue
                if not r.get("body") or r["accession"] in seen:
                    continue
                seen.add(r["accession"])
                name = {"cik": code, "acc": r["accession"]}
                try:
                    instance = dart.instance_of(bytes(r["body"]))
                    if instance is None:
                        continue
                    text, _ = dart.statement_text(instance)
                    was, now = old.segment_facts(text, before), new.segment_facts(text, after)
                except Exception as e:  # noqa: BLE001 - a document that fails is a finding
                    diff.write(
                        json.dumps(name | {"error": f"{type(e).__name__}: {e}"[:200]}) + "\n"
                    )
                    continue
                had, has = old.places_a_split(list(was)), new.places_a_split(list(now))
                every.write(f"{code} {r['accession']} {int(had)} {int(has)}\n")
                o, w = rows(was), rows(now)
                changed = {bucket(k) for k in o.keys() | w.keys() if o.get(k) != w.get(k)}
                if changed:
                    gone = [[*k, *v] for k, v in o.items() if bucket(k) in changed]
                    come = [[*k, *v] for k, v in w.items() if bucket(k) in changed]
                    diff.write(json.dumps(name | {"gone": gone, "come": come}) + "\n")
