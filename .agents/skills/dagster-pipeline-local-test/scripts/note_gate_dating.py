"""Pair a gate's gone and added facts that differ only in their dating, and judge each dating.

    python3 note_gate_dating.py <gate dir with base.jsonl and new.jsonl>

`note_gate_classify.py` counts a year move only when the period type is unchanged, so a flow the old
reader stored as an instant (an opening balance's date) and the new one dates over its period reads
there as one fact gone and another added. Here a gone fact and an added one are paired on (axis,
member, metric, value) inside one report, and each dating is judged by the filer's OTHER reports in
the new output: a prior-year table restates what the previous report filed as current, so the date
another report states with the same member, metric and value is the one corroborated.

2026-12-12, the first gate of muffin-ingest#244: 1 split gained and 1 lost over 25,991 EDINET
reports, while 5,317 facts changed their dating (1,856 new dates corroborated, 52 old). The 52
were a line's year taken from a coincidence of value, which the counts alone never showed.
"""
import collections, json, sys
d = sys.argv[1]
def load(side):
    out = {}
    for line in open(f"{d}/{side}.jsonl", encoding="utf-8"):
        try: r = json.loads(line)
        except Exception: continue
        out[r["doc"]] = [tuple(map(str, f)) for f in (r.get("facts") or [])]
    return out
base, new = load("base"), load("new")
filer = lambda doc: doc.split(".parquet#")[0]
# what each filer states, in the NEW output and in the BASE output: (member, metric, value) -> set of (ptype, end)
def index(side):
    idx = collections.defaultdict(lambda: collections.defaultdict(set))
    for doc, facts in side.items():
        for f in facts:
            idx[filer(doc)][(f[1], f[2], f[5])].add((doc, f[3], f[4]))
    return idx
inew, ibase = index(new), index(base)
pairs = collections.Counter(); verdict = collections.Counter(); examples = collections.defaultdict(list)
unpaired = collections.Counter()
for doc in sorted(set(base) & set(new)):
    b, n = set(base[doc]), set(new[doc])
    gone, added = b - n, n - b
    if not gone and not added: continue
    key = lambda f: (f[0], f[1], f[2], f[5])
    ga = collections.defaultdict(list); aa = collections.defaultdict(list)
    for f in gone: ga[key(f)].append(f)
    for f in added: aa[key(f)].append(f)
    for k in set(ga) | set(aa):
        if not (ga.get(k) and aa.get(k)):
            unpaired["gone" if ga.get(k) else "added"] += len(ga.get(k) or aa.get(k)); continue
        for g, a in zip(sorted(ga[k]), sorted(aa[k])):
            if (g[3], g[4]) == (a[3], a[4]):
                pairs[("partition/parent only",)] += 1; continue
            kind = (f"{g[3]}->{a[3]}", "same end" if g[4] == a[4] else "end moved")
            pairs[kind] += 1
            if float(a[5]) == 0.0:
                verdict[(kind, "zero value")] += 1; continue
            others = [x for x in inew[filer(doc)].get((a[1], a[2], a[5]), ()) if x[0] != doc]
            new_ok = any(x[2] == a[4] for x in others)
            old_ok = any(x[2] == g[4] for x in others)
            v = "new corroborated" if new_ok and not old_ok else "old corroborated" if old_ok and not new_ok else "both" if new_ok else "neither"
            verdict[(kind, v)] += 1
            if len(examples[(kind, v)]) < 4: examples[(kind, v)].append((doc, a[1], a[2], a[5], g[3], g[4], a[3], a[4]))
print("pairs:", dict(pairs)); print("unpaired:", dict(unpaired))
for k, c in sorted(verdict.items(), key=lambda x: -x[1]): print(c, k)
for k, ex in examples.items():
    if k[1] in ("old corroborated", "neither"):
        print("##", k); [print("  ", e) for e in ex]
