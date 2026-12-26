"""One shard of the XBRL gate: two versions of the segment parser over the same SEC instances.

    xbrl_gate.py <docs dir> <out dir> <shard> <shards> <old segments.py> <vocabulary.json>

The NEW parser is the library on PYTHONPATH; the OLD one is a single file loaded beside it. Writes
`docs.<shard>.jsonl` (one line a document: cik, accession, had a split, has one) and
`diff.<shard>.jsonl` (every figure of each bucket that differs, before and after). Appends, so the
shell script can feed it batches. `FILES=<a list of file names>` reads only those: the way to share the
work between this machine and the node, where the files already are. `YEARS=24-26` reads only filings
made in those years, a quarter of them: enough to judge a rule, while the rest say what to re-read.
"""

import glob
import importlib.util
import json
import os
import sys

import pyarrow.parquet as pq
from muffin_ingest.facets import sec_segments
from muffin_ingest.facets import segments as new

docs, out, shard, shards, old_path, vocabulary_path = sys.argv[1:7]
spec = importlib.util.spec_from_file_location(
    "muffin_ingest.facets.segments_old", old_path
)
old = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = old
spec.loader.exec_module(old)
V = json.load(open(vocabulary_path))
SIC = {int(k): v for k, v in V["sic"].items()}


def vocabulary(m, fallback):
    return m.Vocabulary(
        axes=tuple(m.AxisSpec(*a) for a in V["axes"]),
        concepts=tuple(m.ConceptSpec(*c) for c in V["concepts"]),
        roles=tuple(m.MemberRole(*r) for r in V["roles"]),
        parser_version=V["parser_version"],
        fallback_concepts=tuple(m.ConceptSpec(*c) for c in fallback),
        geography=frozenset(V["geography"]),
    )


# Counted from 1980, so that 99 comes before 01.
YEARS = [(int(y) + 20) % 100 for y in os.environ.get("YEARS", "").split("-") if y]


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
before, after = (
    vocabulary(old, V["fallback"]),
    vocabulary(new, V["fallback"] + V["proposed"]),
)
with (
    open(f"{out}/diff.{shard}.jsonl", "a") as diff,
    open(f"{out}/docs.{shard}.jsonl", "a") as every,
):
    wanted = (
        set(open(os.environ["FILES"]).read().split())
        if os.environ.get("FILES")
        else None
    )
    paths = [
        p
        for p in sorted(glob.glob(f"{docs}/*.parquet"))
        if not wanted or p.split("/")[-1] in wanted
    ]
    for path in paths[int(shard) :: int(shards)]:
        cik, held = int(os.path.basename(path)[:10]), pq.ParquetFile(path)
        if "outcome" not in held.schema_arrow.names:
            continue
        for group in range(held.num_row_groups):
            if YEARS:
                made = held.read_row_group(group, columns=["accession"])[
                    "accession"
                ].to_pylist()
                if not any(
                    YEARS[0] <= (int(a[11:13]) + 20) % 100 <= YEARS[1] for a in made
                ):
                    continue
            columns = ["accession", "document", "outcome", "body"]
            for r in held.read_row_group(group, columns=columns).to_pylist():
                if (
                    r["document"] != "instance"
                    or r["outcome"] != "answered"
                    or not r["body"]
                ):
                    continue
                name = {"cik": cik, "acc": r["accession"]}
                try:
                    xml, sic = new.text_of(bytes(r["body"])), SIC.get(cik)
                    was = old.segment_facts(xml, before, sic)
                    now = new.segment_facts(xml, after, sic)
                    now, _ = sec_segments.with_bank_total_income(xml, after, sic, now)
                except Exception as e:  # noqa: BLE001 - a document that fails is a finding
                    diff.write(
                        json.dumps(name | {"error": f"{type(e).__name__}: {e}"[:200]})
                        + "\n"
                    )
                    continue
                had, has = old.places_a_split(list(was)), new.places_a_split(list(now))
                every.write(f"{cik} {r['accession']} {int(had)} {int(has)}\n")
                o, w = rows(was), rows(now)
                changed = {
                    bucket(k) for k in o.keys() | w.keys() if o.get(k) != w.get(k)
                }
                if changed:
                    gone = [[*k, *v] for k, v in o.items() if bucket(k) in changed]
                    come = [[*k, *v] for k, v in w.items() if bucket(k) in changed]
                    diff.write(json.dumps(name | {"gone": gone, "come": come}) + "\n")
