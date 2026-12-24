"""What `pdf_gate.py` read, against the version before and against two sources outside the report.

    python pdf_gate_checks.py <new.jsonl> [--old old.jsonl] [--yahoo revenue.txt]

`revenue.txt` has a line per company and year, `code|period_ending|value|currency`:

    select l.code || '|' || m.period_ending || '|' || m.value || '|' || coalesce(m.currency_code, '')
      from market.security_metric m
      join (select security_id, filer_id as code from market.security_filer
             where source_code = 'hkex') l using (security_id)
     where m.metric_code = 'revenue' and m.period_type = 'annual' and m.source_code = 'yfinance';

A split is held to the revenue the reader found in the same report, so a statement misread the same
way throughout (unit, year, total) passes every check inside it. These two cannot be fooled so. A
ratio near 0.001 is a unit, 0.1 to 0.3 one line of the revenue; most others are real (a disposal,
IFRS 17), so read the pages before changing a rule.
"""

import argparse
import collections
import datetime
import json

REVENUE = ("revenue", "total_income")


def load(path: str) -> dict[str, dict]:
    return {r["acc"]: r for r in map(json.loads, open(path, encoding="utf-8"))}


def splits(record: dict) -> dict[tuple[str, str], dict[str, float]]:
    out: dict = collections.defaultdict(dict)
    for axis, member, _parent, metric, period, value, placed, _target in record.get("facts", []):
        if placed and metric in REVENUE:
            out[axis, period][member] = value
    return out


def against_the_old(old: dict[str, dict], new: dict[str, dict]) -> None:
    both = [a for a in new if a in old]
    gained = [a for a in both if splits(new[a]) and not splits(old[a])]
    lost = [a for a in both if splits(old[a]) and not splits(new[a])]
    print(f"{len(both)} read by both: {len(gained)} gained a split, {len(lost)} LOST one")
    for a in lost:
        print("  LOST", new[a]["code"], a, old[a].get("stated"), "->", new[a].get("stated"))
    for a in both:
        now = splits(new[a])
        for (axis, period), members in splits(old[a]).items():
            # A split read under another axis is not lost: a product list that repeats the segments
            # is dropped once the segment table itself is read.
            held = [collections.Counter(m.values()) for (_, p), m in now.items() if p == period]
            figures_ = collections.Counter(v for v in members.values() if v)
            before, after = len(members), len(now.get((axis, period), {}))
            if after < before and a not in lost and not any(figures_ <= h for h in held):
                print("  FEWER", new[a]["code"], a, axis, period, before, "->", after,
                      list(members)[:5])  # fmt: skip


def figures(record: dict) -> dict[tuple[str, int], float]:
    if not (record.get("stated") and record.get("unit") and record.get("year_end")):
        return {}
    scale = record["unit"][1]
    return {(concept, back): value * scale for concept, value, back in record["stated"][1]}


def kind(ratio: float) -> str:
    return "same" if 0.98 < ratio < 1.02 else "near" if 0.5 < ratio < 2 else "FAR"


def against_the_next_report(new: dict[str, dict]) -> None:
    by_year: dict = collections.defaultdict(dict)
    unread: collections.Counter = collections.Counter()
    for r in new.values():
        if figures(r):
            by_year[r["code"]][r["year_end"][0]] = r
        else:
            unread[r["code"]] += 1
    tally: collections.Counter = collections.Counter()
    for code, years in sorted(by_year.items()):
        for year, r in sorted(years.items()):
            later = years.get(year + 1)
            if later is None or later["unit"][0] != r["unit"][0]:
                continue
            for (concept, back), value in figures(r).items():
                restated = figures(later).get((concept, 1))
                if back or not restated or not value:
                    continue
                tally[kind(value / restated)] += 1
                if kind(value / restated) == "FAR":
                    print("  ", code, year, concept, f"{value:,.0f} then {restated:,.0f}",
                          r["unit"], later["unit"], r["acc"], later["acc"])  # fmt: skip
    print("next report:", dict(tally), "| no statement:", dict(unread.most_common(40)))


def against_yahoo(new: dict[str, dict], path: str) -> None:
    held: dict = collections.defaultdict(list)
    for line in open(path, encoding="utf-8"):
        parts = line.rstrip("\n").split("|")
        if len(parts) == 4:
            held[parts[0]].append((datetime.date.fromisoformat(parts[1]), *parts[2:]))
    tally: collections.Counter = collections.Counter()
    for r in new.values():
        for (concept, back), value in figures(r).items():
            year, month, day = r["year_end"]
            ending = datetime.date(year - back, month, min(day, 28))
            match = [v for d, v, c in held[r["code"]]
                     if abs((d - ending).days) <= 12 and c in ("", r["unit"][0])]  # fmt: skip
            if not match or not float(match[0]):
                tally["nothing to compare"] += 1
                continue
            ratio = value / float(match[0])
            tally[kind(ratio)] += 1
            if kind(ratio) == "FAR":
                print("  ", r["code"], ending, concept, f"{ratio:.3g}", r["unit"], r["acc"])
    print("yahoo:", dict(tally))


if __name__ == "__main__":
    args = argparse.ArgumentParser()
    args.add_argument("new")
    args.add_argument("--old")
    args.add_argument("--yahoo")
    a = args.parse_args()
    records = load(a.new)
    print(len(records), "reports,", sum("error" in r for r in records.values()), "errors")
    if a.old:
        against_the_old(load(a.old), records)
    against_the_next_report(records)
    if a.yahoo:
        against_yahoo(records, a.yahoo)
