"""One stored Hong Kong report, looked at from inside the reader.

    GATE_LIB=<lib src> GATE_RULES=<rules.json> python pdf_look.py <code>.parquet <accession|all> [regex]

Prints the splits it places, a line a year. With a regex (a label the note prints), also each table
holding it as the reader sees it, and what each reading of that table gave: which metrics, which
year, placed or not. A figure under the wrong year, a line missing its total and a table read under
the wrong heading all show here in one run (Wharf, 2026-12-26).
"""

import collections
import re
import sys

import pdf_gate as gate
import pyarrow.parquet as pq
from muffin_ingest.facets import en_note
from muffin_ingest.facets import segment_note as sn

path, wanted = sys.argv[1], sys.argv[2]
label = re.compile(sys.argv[3]) if len(sys.argv) > 3 else None
blocks_of, read_table = en_note.note_blocks, sn._read_table


def blocks(*args, **options):
    out = blocks_of(*args, **options)
    for b in out:
        if not isinstance(b, str) and any(label.search(r.label) for r in b.rows):
            print("TABLE", b.names, "years", b.years, "over it", [*b.groups, b.stub])
            for r in b.rows:
                print("     ", r.label[:50], "|", r.cells)
    return out


def reading(table, *args, **options):
    out = read_table(table, *args, **options)
    if any(label.search(" ".join(map(str, row))) for row in table.rows):
        got = sorted({(f.metric_code, str(f.period_ending)[:4], f.partition_id) for f in out[0]})
        print(
            "READ as", args[3], args[4], "first cells", [r[:3] for r in table.rows[:3]], "->", got
        )
    return out


if label:
    en_note.note_blocks, sn._read_table = blocks, reading
held = pq.ParquetFile(path)
for group in range(held.num_row_groups):
    accession = held.read_row_group(group, columns=["accession"]).to_pylist()[0]["accession"]
    if wanted not in ("all", accession):
        continue
    read = gate.one((path, group))
    print("==", accession, read.get("year_end"), read.get("error", ""))
    splits = collections.defaultdict(dict)
    for axis, member, parent, metric, end, value, partition, _ in read.get("facts", []):
        if partition == 1 and not parent:
            splits[axis, metric, end][member.split(":", 1)[-1]] = round(value / 1e6)
    for key, members in sorted(splits.items()):
        print("  ", *key, sum(members.values()), members)
