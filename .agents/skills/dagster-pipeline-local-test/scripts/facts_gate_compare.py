"""Two readings of the same filers, and each against Yahoo's figure for the year: facts_gate_compare.py <folder>.

READ `worse` BEFORE `better`, and each example under it. On 2026-12-27 a rule 78 figures better and 27 worse looked
like progress until its examples were opened: one had multiplied a company's depreciation by 700.
"""

import collections
import csv
import json
import sys
from datetime import date, timedelta
from pathlib import Path

folder = Path(sys.argv[1])
Key = tuple[str, ...]


def reading(name: str) -> dict[Key, float]:
    return {tuple(r[:5]): r[5] for r in map(json.loads, (folder / name).open())}


old, new = reading("old.jsonl"), reading("new.jsonl")
yahoo: dict[tuple[int, str], dict[date, float]] = collections.defaultdict(dict)
for cik, line, end, value in csv.reader((folder / "yahoo.csv").open()):
    yahoo[(int(cik), line)][date.fromisoformat(end)] = float(value)


def stated(key: Key) -> float | None:
    """Yahoo dates a 52/53-week year by its month end, so the nearest within eight days."""
    held, end = yahoo.get((int(key[0]), key[4]), {}), date.fromisoformat(key[3])
    near = min(held, key=lambda d: abs((d - end).days), default=None)
    return held[near] if near is not None and abs(near - end) <= timedelta(days=8) else None


def same(a: float | None, b: float) -> bool:
    return a is not None and abs(a - b) <= 0.02 * max(abs(a), abs(b), 1e-9)


tally: dict[tuple[str, str], collections.Counter[str]] = collections.defaultdict(collections.Counter)
examples: dict[tuple[str, str], list[tuple[object, ...]]] = collections.defaultdict(list)
for key in sorted(old.keys() | new.keys()):
    before, after = old.get(key), new.get(key)
    if before == after:
        continue
    line = tally[(key[4], key[2])]
    line["gone" if after is None else "added" if before is None else "changed"] += 1
    if key[2] != "annual" or (value := stated(key)) is None:
        continue
    was, now = same(before, value), same(after, value)
    verdict = "both" if was and now else "better" if now else "worse" if was else "neither"
    line[verdict] += 1
    if verdict in ("worse", "neither"):
        examples[(key[4], verdict)].append((key[0], key[3], before, after, value))
print(len(old), "figures before,", len(new), "after")
for name, counts in sorted(tally.items()):
    print(*name, dict(counts))
for name, found in sorted(examples.items()):
    print(*name, len(found), "(cik, year, before, after, Yahoo's)")
    print(*found[:: max(1, len(found) // 12)], sep="\n")
