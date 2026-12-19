"""Classify a note gate's differences, fact by fact, and say which year moves other reports back.

    python3 note_gate_classify.py <gate dir with base.jsonl and new.jsonl> [edinet|esef]

A fact is [axis, member, metric, period_type, end, value, partition, parent]. A difference in one
report is one of: a move between placed and unplaced (`to_unplaced`, `to_placed`, `repartition`),
an axis, year or value change of an otherwise equal fact, a fact whose key left while its metric
and value are still read (`renamed`), or a fact gone or added outright. Read
every LOST split and every `gone` example before shipping: the user's rule is that nothing a reader
read is lost without a cause.

A YEAR MOVE IS JUDGED BY THE FILER'S OTHER REPORTS: a prior-year table restates what the previous
report filed as current, so a new date that another report states with the same member, metric and
value is corroborated; one only the old reader produced is not (2026-12-12: 165 against 4).
"""

import collections
import json
import sys

d = sys.argv[1]
lane = sys.argv[2] if len(sys.argv) > 2 else ""


def load(label):
    out = {}
    for line in open(f"{d}/{label}.jsonl", encoding="utf-8"):
        r = json.loads(line)
        if not lane or f"raw_{lane}_" in r["doc"]:
            out[r["doc"]] = r
    return out


base, new = load("base"), load("new")
both = sorted(set(base) & set(new))


def placed_revenue(r):
    return any(f[2] == "revenue" and (f[6] or 0) > 0 for f in r.get("facts") or [])


gained = [k for k in both if not placed_revenue(base[k]) and placed_revenue(new[k])]
lost = [k for k in both if placed_revenue(base[k]) and not placed_revenue(new[k])]


def index(side):
    idx = collections.defaultdict(set)
    for doc, r in side.items():
        filer = doc.split("/")[-1].split("#")[0]
        for f in r.get("facts") or []:
            idx[(filer, f[1], f[2], str(f[5]))].add((f[3], f[4], doc))
    return idx


bi, ni = index(base), index(new)
tally = collections.Counter()
docs = collections.defaultdict(set)
examples = collections.defaultdict(list)
years = collections.Counter()


def note(kind, doc, *what):
    tally[kind] += 1
    docs[kind].add(doc)
    if len(examples[kind]) < 10:
        examples[kind].append((doc.split("/")[-1][:60], *what))


for doc in both:
    b = {tuple(map(str, f)) for f in base[doc].get("facts") or []}
    n = {tuple(map(str, f)) for f in new[doc].get("facts") or []}
    gone, added = b - n, n - b
    if not gone and not added:
        continue
    filer = doc.split("/")[-1].split("#")[0]
    # A placement move: equal but for the partition.
    same = lambda f: f[:6] + (f[7],)  # noqa: E731
    a_by = collections.defaultdict(list)
    for f in added:
        a_by[same(f)].append(f)
    for g in sorted(gone):
        if a_by.get(same(g)):
            a = a_by[same(g)].pop()
            gone_kind = ("to_unplaced" if a[6] == "0" else "to_placed" if g[6] == "0"
                         else "repartition")
            note(gone_kind, doc, g[1], g[2], g[4], g[5])
            added.discard(a)
            gone = gone - {g}
    for name, key in (("axis", lambda f: f[1:6]), ("year", lambda f: (f[0], f[1], f[2], f[5])),
                      ("value", lambda f: f[:5])):
        g_by = {key(f): f for f in gone}
        a_by2 = {key(f): f for f in added}
        for k in set(g_by) & set(a_by2):
            g, a = g_by[k], a_by2[k]
            note(name, doc, g[1], g[2], g[3], g[4], "->", a[3] if name == "year" else a[0], a[4])
            if name == "year":
                fk = (filer, g[1], g[2], g[5])
                new_ok = (a[3], a[4]) in {(pt, e) for pt, e, x in ni[fk] if x != doc}
                old_ok = (g[3], g[4]) in {(pt, e) for pt, e, x in bi[fk] if x != doc}
                years["new corroborated" if new_ok and not old_ok else "old corroborated"
                      if old_ok and not new_ok else "both" if new_ok else "neither"] += 1
            gone.discard(g)
            added.discard(a)
    # A FACT GONE UNDER ITS KEY MAY STILL BE READ: a region repeated under two groups is renamed
    # `<group><region>` once a split table's halves are joined, and a flow the old reader dated at
    # an instant moves to its year. 849 facts left that way in one gate (2026-12-19) and every value
    # was still read. `gone` is kept for a value the new side reads nowhere in the report.
    kept = {(f[2], str(round(float(f[5])))) for f in new[doc].get("facts") or []}
    for g in gone:
        moved = (g[2], str(round(float(g[5])))) in kept
        note("renamed" if moved else "gone", doc, g[0], g[1], g[2], g[3], g[4], g[5], g[6])
    for a in added:
        note("added", doc, a[1], a[2], a[4], a[5], a[6])

def duplicated(r):
    """Keys holding two values in one report: always a misread, and the writer keeps the last.
    Taiwan's first gate found 21 of 171 reports filing segment profit under the revenue key
    (2026-12-19), which no split count can see: the split exists, with the wrong numbers."""
    values = collections.defaultdict(set)
    for f in r.get("facts") or []:
        values[(f[0], f[1], f[2], f[3], f[4], f[7] if len(f) > 7 else None)].add(str(f[5]))
    return sum(1 for v in values.values() if len(v) > 1)


print(f"reports compared {len(both)}; revenue split gained {len(gained)}, lost {len(lost)}")
print("reports with a key holding two values: base "
      f"{sum(1 for k in both if duplicated(base[k]))}, new {sum(1 for k in both if duplicated(new[k]))}")
for k in lost:
    print("  LOST", k.split("/")[-1])
for kind in sorted(tally):
    print(f"{kind:12s} facts {tally[kind]:7d} reports {len(docs[kind]):6d}")
if years:
    print("year moves:", dict(years))
for kind in sorted(examples):
    print(f"\n## {kind}")
    for e in examples[kind]:
        print("  ", e)
