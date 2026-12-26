"""Every Hong Kong report held, read by one copy of the library: one JSON line each.

    python pdf_gate.py <lib src> <rules.json> <out.jsonl> <parquet>...      (W=4 processes)

`rules.json` is `select json_agg(json_build_array(rule, pattern, role) order by rule, priority desc,
pattern) from market.segment_note_rule where regulator = 'hkex'`: the order is the reader's. The files are `raw_hkex_filings/<code>.parquet`; rsync a few at a time and delete
them after, since the whole set is over 20 GB. Resumes: a report already in the output is skipped.
Then `pdf_gate_checks.py`.
"""

import json
import os
import pathlib
import re
import signal
import sys
from concurrent.futures import ProcessPoolExecutor

if __name__ == "__main__":
    os.environ["GATE_LIB"], os.environ["GATE_RULES"] = sys.argv[1], sys.argv[2]
sys.path.insert(0, os.environ["GATE_LIB"])

import pyarrow.parquet as pq
import pypdfium2 as pdfium
from muffin_ingest.facets import en_note, hkex

AXES = [
    ("business", "hkex:segments"),
    ("product", "hkex:products"),
    ("geography", "hkex:geography"),
]
RULES = [tuple(r) for r in json.loads(pathlib.Path(os.environ["GATE_RULES"]).read_text())]
VOCABULARY = hkex.build_vocabulary(RULES, AXES)


def one(job: tuple[str, int]) -> dict:
    path, group = job
    row = pq.ParquetFile(path).read_row_group(group).to_pylist()[0]
    out = {"code": pathlib.Path(path).stem, "acc": row["accession"]}
    if not row["body"]:
        return out
    signal.signal(signal.SIGALRM, lambda *_: (_ for _ in ()).throw(TimeoutError()))
    signal.alarm(120)
    try:
        report = en_note.open_report(pdfium.PdfDocument(row["body"]))
        # HKEXnews names a file by the day it was published: `2026040901231`, `ltn20160624487`.
        day = re.search(r"(20\d\d)(\d\d)(\d\d)", row["accession"])
        published = (int(day[1]), int(day[2]), int(day[3])) if day else None
        read = en_note.read(
            report,
            VOCABULARY.note,
            axis_prefix="hkex:",
            axes=dict(VOCABULARY.axes),
            published=published,
        )
        out |= {
            "year_end": read.year_end,
            "unit": read.unit and [read.unit.currency, read.unit.scale],
            "stated": read.statement and [read.statement.page, read.statement.figures],
            "facts": [
                (f.axis, f.member_code, f.parent_member, f.metric_code, str(f.period_ending),
                 f.value, f.partition_id, f.reconciled_to)
                for f in read.note.facts
            ],
        }  # fmt: skip
    except BaseException as error:
        out["error"] = f"{type(error).__name__}: {error}"[:200]
    finally:
        signal.alarm(0)
    return out


if __name__ == "__main__":
    print("library:", en_note.__file__)  # a nested copy lets the INSTALLED library win
    target = pathlib.Path(sys.argv[3])
    have = {json.loads(x)["acc"] for x in target.open()} if target.exists() else set()
    jobs = []
    for name in sys.argv[4:]:
        held = pq.ParquetFile(name)
        for g in range(held.num_row_groups):
            if (
                held.read_row_group(g, columns=["accession"]).to_pylist()[0]["accession"]
                not in have
            ):
                jobs.append((name, g))
    with (
        ProcessPoolExecutor(int(os.environ.get("W", "4"))) as pool,
        target.open("a") as out,
    ):
        for record in pool.map(one, jobs):
            out.write(json.dumps(record, ensure_ascii=False) + "\n")
            out.flush()
