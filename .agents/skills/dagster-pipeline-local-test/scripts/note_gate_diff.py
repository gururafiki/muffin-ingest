"""Per-report fact differences of a note gate: note_gate_diff.py <gate dir> [report substring ...]. Expects gate_base.jsonl and gate_new.jsonl (symlink base.jsonl and new.jsonl)."""
import json, sys
out, wanted = sys.argv[1], sys.argv[2:]
def load(label):
    d = {}
    for line in open(f"{out}/gate_{label}.jsonl", encoding="utf-8"):
        try: r = json.loads(line)
        except Exception: continue
        d[r["doc"]] = r
    return d
base, new = load("base"), load("new")
for doc in sorted(set(base) & set(new)):
    if wanted and not any(w in doc for w in wanted): continue
    b = {tuple(map(str, f)) for f in base[doc].get("facts") or []}
    n = {tuple(map(str, f)) for f in new[doc].get("facts") or []}
    if b == n and base[doc].get("counts") == new[doc].get("counts"): continue
    if b == n: continue
    print(f"\n# {doc}  counts {base[doc].get('counts')} -> {new[doc].get('counts')}")
    for f in sorted(b - n): print("  -", " ".join(f))
    for f in sorted(n - b): print("  +", " ".join(f))
