"""Gained splits whose member carries its NEIGHBOUR's figure: a check reconciling cannot make.

    python note_gate_shifted.py <base.jsonl> <new.jsonl> <raw_esef_filings dir>

Epiroc sets `Nordamerika` alone over its three countries and prints their sum, 17,795, on the line
that names the next region, `Sydamerika`. Read as printed, every region has its neighbour's revenue
and they still add up (2026-12-25: it sat among the gains of eight full comparisons).

For every revenue or income split the new side holds and the base does not, it reads the report's
own HTML tables and names each member whose figure is the sum of the rows straight above it, where
a lone name stands over those rows. A member that names its own group (`Africa` over `Africa total`)
is listed too, and is right: read the names. The input is note_gate.py's output. PROVE IT FIRES on
a reading that is known to be wrong before believing an empty list.
"""

import collections
import html
import json
import re
import sys
from concurrent.futures import ProcessPoolExecutor

import pyarrow.parquet as pq

SPLITS = ("revenue", "total_income")
UNITS = (1.0, 1e3, 1e6, 1e9)


def load(path):
    with open(path, encoding="utf-8") as lines:
        return {(row := json.loads(line))["doc"]: row for line in lines}


def splits(row):
    """(axis, end, metric) -> member -> value, over the flat placed members."""
    out = collections.defaultdict(dict)
    for axis, member, metric, _, end, value, partition, parent in (row or {}).get("facts") or []:
        if partition and not parent and metric in SPLITS:
            out[(axis, end, metric)][member.split(":", 1)[-1]] = value
    return dict(out)


def figure(cell):
    text = re.sub(r"[\s\u00a0\u202f,.']", "", cell).replace("(", "-").replace(")", "")
    text = text.replace("\u2212", "-").replace("\u2013", "-")
    return float(text) if re.fullmatch(r"-?\d+", text) else None


def shifted(rows):
    """(name on the line, its figure, the name standing over the rows it adds up)."""
    found = set()
    for i, row in enumerate(rows):
        for col, cell in enumerate(row[1:], 1):
            total = figure(cell)
            if not total or total <= 0:
                continue
            summed, parts = 0.0, 0
            for k in range(i - 1, -1, -1):
                above = rows[k]
                value = figure(above[col]) if len(above) == len(row) else None
                if value is None:
                    break
                summed, parts = summed + value, parts + 1
                if parts >= 2 and abs(summed - total) <= parts + 1:
                    over = rows[k - 1] if k else []
                    if len(over) == 1 and over[0] != row[0]:
                        found.add((row[0], total, over[0]))
                    break
    return found


def tables(body):
    for fact in json.loads(body)["facts"].values():
        value = fact.get("value")
        if not (isinstance(value, str) and "<t" in value):
            continue
        for table in re.findall(r"<table.*?</table>", value, re.S):
            rows = [
                [html.unescape(re.sub(r"<[^>]+>", "", c)).strip()
                 for c in re.findall(r"<t[dh].*?</t[dh]>", r, re.S)]
                for r in re.findall(r"<tr.*?</tr>", table, re.S)
            ]  # fmt: skip
            yield [kept for row in rows if (kept := [c for c in row if c])]


def report(job):
    path, accession, gained = job
    pf = pq.ParquetFile(path)
    found = set()
    for group in range(pf.num_row_groups):
        for row in pf.read_row_group(group).to_pylist():
            if row["document"] == "report" and row["accession"] == accession and row["body"]:
                for rows in tables(row["body"]):
                    found |= shifted(rows)
    return [
        (accession, *key, member, value / 1e6, over)
        for key, members in gained
        for member, value in members.items()
        for name, printed, over in found
        if name.lower().startswith(member.lower()[:20])
        and any(abs(value - printed * unit) < unit for unit in UNITS)
    ]


def main():
    base, new, raw = load(sys.argv[1]), load(sys.argv[2]), sys.argv[3].rstrip("/")
    jobs = []
    for doc, row in new.items():
        before = splits(base.get(doc))
        gained = [(k, m) for k, m in splits(row).items() if before.get(k) != m]
        if gained and ".parquet#" in doc:
            path, accession = doc.split("#", 1)
            jobs.append((f"{raw}/{path.rsplit('/', 1)[-1]}", accession, gained))
    with ProcessPoolExecutor(4) as pool:
        hits = sorted({h for found in pool.map(report, jobs, chunksize=4) for h in found})
    print(len(jobs), "reports with a gained split,", len(hits), "members under another name")
    for accession, axis, end, metric, member, millions, over in hits:
        print(f"  {accession} {axis} {end} {metric}: {member!r} {millions:,.0f} m, under {over!r}")


if __name__ == "__main__":
    main()
