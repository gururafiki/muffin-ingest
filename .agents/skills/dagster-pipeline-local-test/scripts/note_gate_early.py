"""What a gate took away, by VALUE, in about a second, over a finished or half-finished new side.

    python3 note_gate_early.py <gate dir> [<base.jsonl>]      # default base: <gate dir>/base.jsonl

Reads `<gate dir>/new/*.jsonl` (what the shards have written so far) against the base side and prints
the reports whose placed figures became unplaced, whose revenue split went, and every value the new
reader no longer states anywhere in the report. The gate's headline (splits gained and lost) said
"gained 173, lost 0" of four versions in a row on 2026-12-23, three of which lost data; this is what
showed it, minutes into each run. `note_gate_classify.py` still gives the full verdict at the end.
"""

import collections
import glob
import json
import sys

gate = sys.argv[1]
base = sys.argv[2] if len(sys.argv) > 2 else f"{gate}/base.jsonl"
new = {}
for path in glob.glob(f"{gate}/new/*.jsonl"):
    for line in open(path, encoding="utf-8"):
        try:
            row = json.loads(line)
        except ValueError:  # the line a running shard is still writing
            continue
        new[row["doc"]] = row


def key(fact):
    """axis, member, metric, period type, period end: a fact's identity in one report."""
    return tuple(str(x) for x in fact[:5])


def has_revenue(facts):
    return any(f[2] == "revenue" and f[6] for f in facts)


unplaced, docs, lost = collections.Counter(), collections.Counter(), []
gone = collections.defaultdict(list)
compared = errors = 0
for line in open(base, encoding="utf-8"):
    row = json.loads(line)
    after = new.get(row["doc"])
    if after is None:
        continue
    compared += 1
    doc = row["doc"].split("/")[-1]
    errors += bool(after.get("error")) and not row.get("error")
    before_facts, after_facts = row.get("facts") or [], after.get("facts") or []
    by_key = {key(f): f for f in after_facts}
    values = {(f[1], f[5]) for f in after_facts}
    if has_revenue(before_facts) and not has_revenue(after_facts):
        lost.append(doc)
    for f in before_facts:
        same = by_key.get(key(f))
        if same is not None and f[6] and not same[6]:
            unplaced[f[2]] += 1
            docs[doc] += 1
        if (f[1], f[5]) not in values and float(f[5]):
            gone[doc].append((f[1].split(":")[-1][:12], f[2], f[4], float(f[5]) / 1e6, f[6]))
print(f"compared {compared}, new errors {errors}, lost revenue {lost}")
print("placed -> unplaced", dict(unplaced), dict(docs))
for doc, facts in sorted(gone.items()):
    print("  value gone", doc, len(facts), facts[:4])
