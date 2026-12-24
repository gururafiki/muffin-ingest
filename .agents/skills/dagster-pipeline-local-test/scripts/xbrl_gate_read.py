"""Read an XBRL gate while it runs or after it.

    xbrl_gate_read.py <out dir> [how many to print, default 40]

Prints, in the order to read them:
  1. documents that gained and lost a split;
  2. every figure's change by class. `gone, value lost` is either a figure the filing states (a
     defect) or our own sum across a cross-tab (`_marginals`), which only the filing can tell apart;
  3. how the served splits moved: the new one should reach a total the old one did not;
  4. each split that LOST A LINE where the new one does not state its total outright, one per
     company, axis and metric. Read every one: on 2026-12-24 five rounds of this list found every
     defect of the change, and the counts of splits gained and lost found none.
"""

import glob
import json
import sys
from collections import Counter

out, limit = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 40


def lines(pattern):
    for path in sorted(glob.glob(f"{out}/{pattern}")):
        for line in open(path):
            if line.endswith("\n"):  # a running gate's last line may be half written
                yield line


def bucket(k):
    return k[0], k[2], k[3], k[4], k[5]


def near(a, b, slack=0.005):
    return b is not None and b > 0 and abs(a - b) <= slack * b


documents = [line.split() for line in lines("docs.*.jsonl")]
gained = [d for d in documents if d[2] == "0" and d[3] == "1"]
lost = [d for d in documents if d[2] == "1" and d[3] == "0"]
print(f"{len(documents)} documents; split gained {len(gained)} ({len({d[0] for d in gained})} filers)")
print(f"split LOST {len(lost)}", [d[:2] for d in lost[:10]])

classes, moves, seen, odd, errors, differ = Counter(), Counter(), set(), [], [], 0
for line in lines("diff.*.jsonl"):
    r = json.loads(line)
    if "error" in r:
        errors.append(r)
        continue
    differ += 1
    was = {tuple(x[:7]): tuple(x[7:]) for x in r["gone"]}
    now = {tuple(x[:7]): tuple(x[7:]) for x in r["come"]}
    values = {(k[1], k[3], k[4], k[5], v[0]) for k, v in now.items()}
    for k in was.keys() | now.keys():
        a, b = was.get(k), now.get(k)
        if a == b:
            continue
        side = [None if v is None else "placed" if v[1] else "unplaced" for v in (a, b)]
        if a is None:
            name = f"came {side[1]}"
        elif b is None:
            kept = (k[1], k[3], k[4], k[5], a[0]) in values
            name = f"gone {side[0]}, value {'still held' if kept else 'LOST'}"
        elif a[0] != b[0]:
            name = f"value changed, {side[0]} -> {side[1]}"
        else:
            name = f"{side[0]} -> {side[1]}" if a[1] != b[1] else "total only"
        classes[name] += 1
    for b in {bucket(k) for k in was.keys() | now.keys()}:
        if b[1]:
            continue  # cells inside a parent
        o = {k: v for k, v in was.items() if bucket(k) == b and v[1] == 1}
        w = {k: v for k, v in now.items() if bucket(k) == b and v[1] == 1}
        if not o or o == w:
            continue
        so, sw = sum(v[0] for v in o.values()), sum(v[0] for v in w.values())
        to = next(iter(o.values()))[2]
        tw = next(iter(w.values()))[2] if w else None
        if b[2] == "revenue":
            moves[
                "same figures, total only"
                if {k: v[0] for k, v in o.items()} == {k: v[0] for k, v in w.items()}
                else "only the new one reaches its total"
                if near(sw, tw) and not near(so, to)
                else "the new one reaches a larger total"
                if near(sw, tw) and sw > so
                else "ONLY THE OLD ONE REACHED ITS TOTAL"
                if near(so, to) and not near(sw, tw)
                else "other"
            ] += 1
        left = [k for k in o if k not in w]
        sound = near(sw, tw, 0.0002) and sw >= 0.9 * so and len(w) >= 2
        if left and not sound and (r["cik"], b[0], b[2]) not in seen:
            seen.add((r["cik"], b[0], b[2]))
            odd.append((r, b, list(o.items()), list(w.items())))
print(f"{differ} documents differ, {len(errors)} errors", errors[:3])
for name, n in classes.most_common():
    print(f"{n:8} {name}")
print("revenue splits that moved:", dict(moves.most_common()))
print(f"{len(odd)} splits to read:")
for r, b, o, w in odd[:limit]:
    print(f"\n{r['cik']} {r['acc']} {b[0].split(':')[-1]} {b[2]} {b[3]} {b[4]}")
    for label, rows in (("old", o), ("new", w)):
        total = rows[0][1][2] if rows else None
        parts = [
            (k[1].split(":")[-1].replace("Member", "")[:18], round(v[0] / 1e6)) for k, v in rows
        ]
        summed = sum(v[0] for _, v in rows) / 1e6
        print(f"  {label} {summed:,.0f} of {total and round(total / 1e6)}: {parts[:9]}")
