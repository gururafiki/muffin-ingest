"""What a change did to the splits a reader is shown (flat, partition 1), over an `xbrl_gate.sh` run.

python xbrl_gate_splits.py <out dir>                          counts by kind: over -> adds up, ...
python xbrl_gate_splits.py <out dir> 5 revenue "adds up" "->" none    five examples of a kind
"""

import collections
import glob
import json
import sys

ADDS_UP = ("revenue", "total_income", "premiums")


def splits(rows):
    out = collections.defaultdict(dict)
    for axis, member, parent, metric, period, end, _, value, partition, total in rows:
        if partition == 1 and not parent:
            out[axis, metric, period, end][member] = (value, total)
    return out


def state(split):
    if not split:
        return "none"
    total = next((t for _, t in split.values() if t), None)
    if total is None:
        return "no total"
    off = sum(v for v, _ in split.values()) - total
    return "adds up" if abs(off) <= max(1, abs(total) * 0.005) else "over" if off > 0 else "short"


kinds, examples = collections.Counter(), collections.defaultdict(list)
filings = 0
for path in sorted(glob.glob(sys.argv[1] + "/diff.*.jsonl")):
    for line in open(path):
        d = json.loads(line)
        if "error" in d:
            kinds["error"] += 1
            examples["error",].append((d["cik"], d["acc"], d["error"], None, None))
            continue
        filings += 1
        was, now = splits(d["gone"]), splits(d["come"])
        for k in was.keys() | now.keys():
            if was.get(k) == now.get(k):
                continue
            metric = "revenue" if k[1] in ADDS_UP else "other metric"
            kind = (metric, state(was.get(k)), "->", state(now.get(k)))
            kinds[kind] += 1
            examples[kind].append((d["cik"], d["acc"], k, was.get(k), now.get(k)))
print(filings, "filings differ")
for kind, n in kinds.most_common():
    print(n, *kind)
if len(sys.argv) > 3:
    want, many = " ".join(sys.argv[3:]), int(sys.argv[2])
    found = next((v for q, v in examples.items() if " ".join(q) == want), [])
    for cik, acc, k, was, now in found[:: max(1, len(found) // many)][:many]:
        print("  ", cik, acc, *k)
        for name, split in (("was", was or {}), ("now", now or {})):
            total = next((t / 1e6 for _, t in split.values() if t), None)
            print(
                "     ",
                name,
                {m.split(":")[-1][:36]: v / 1e6 for m, (v, _) in split.items()},
                "of",
                total,
            )
