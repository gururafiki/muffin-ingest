"""Every stored Hong Kong report read by two copies of the library, and what differs.

    python pdf_gate_both.py <old lib src> <new lib src> <rules.json> <empty out dir> [workers each]

Takes one filer's file at a time from the node (31 GB in 453 files on 2026-12-25) and deletes it once
read, so it needs little disk. About 70 minutes with two workers a side, which is as many as a laptop
should give it. Resumes from `done.txt`. `rules.json` is `pdf_gate.py`'s. Freeze the new library in a
copy of its own first: an edit must not change a running gate. With `ONLY=<an earlier run's
out.jsonl>` it reads just the reports that differed there, which takes minutes: the way to see what a
later change does to them, or which of two changes caused each. Then `pdf_gate_both.py show <out dir>
[code or accession]...` prints every figure that differs, and `pdf_gate_both.py lost <out dir>` each report
where a VALUE left or lost its place, which a better name does not do. Both work on a running gate. `new.jsonl` is what `pdf_gate.py` writes for
the new library, for `pdf_gate_checks.py`, and `old.jsonl` the same for the old one: give it to the next
run as `OLD=<old.jsonl>`, which then reads only the new side and takes half the time.
"""

import collections
import json
import os
import pathlib
import subprocess
import sys
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor

RAW = "/mnt/data/ingest/raw/raw_hkex_filings"


def start(lib: str, rules: str) -> None:
    os.environ["GATE_LIB"], os.environ["GATE_RULES"] = lib, rules
    sys.path[:0] = [lib, str(pathlib.Path(__file__).resolve().parent)]
    global gate
    import muffin_ingest

    # An installed copy, or one found first on the path, would be read instead.
    assert muffin_ingest.__file__.startswith(lib), muffin_ingest.__file__
    import pdf_gate as gate


def one(job: tuple[str, int]) -> dict:
    return gate.one(job)


def facts(read: dict) -> dict:
    return {tuple(f[:5]): (f[5], f[6]) for f in read.get("facts", [])}


def fetch(code: str, folder: pathlib.Path) -> pathlib.Path | None:
    target = folder / f"{code}.parquet"
    ssh = "ssh -o ConnectTimeout=15 -o ServerAliveInterval=20"
    for _ in range(4):
        if not subprocess.run(
            ["rsync", "-a", "-e", ssh, "--rsync-path=sudo rsync", f"muffin:{RAW}/{code}.parquet", str(target)],
            timeout=900,
        ).returncode:  # fmt: skip
            return target
        time.sleep(10)
    return None


def show(out: pathlib.Path, wanted: set[str]) -> None:
    for text in (out / "out.jsonl").open():
        d = json.loads(text)
        if wanted and not wanted & {d["code"], d["acc"]}:
            continue
        a, b = facts(d["old"]), facts(d["new"])
        print(
            "==",
            d["code"],
            d["acc"],
            d["old"].get("error", ""),
            d["new"].get("error", ""),
        )
        for k in sorted(set(a) | set(b), key=str):
            if a.get(k) != b.get(k):
                sign = "-" if k not in b else "+" if k not in a else "~"
                print("  ", sign, *k, a.get(k, ""), "->", b.get(k, ""))


def lost(out: pathlib.Path) -> None:
    """Reports where a figure's value is gone or no longer in a split, names left aside."""
    kinds: collections.Counter = collections.Counter()
    for text in (out / "out.jsonl").open():
        if not text.endswith("\n"):
            continue
        d = json.loads(text)

        def values(side: str, placed: bool, d: dict = d) -> collections.Counter:
            rows = d[side].get("facts", [])
            return collections.Counter(
                (f[3], f[4], f[5]) for f in rows if f[5] and (f[6] or not placed)
            )

        gone = values("old", False) - values("new", False)
        out_of_place = values("old", True) - values("new", True)
        came = values("new", False) - values("old", False)
        kind = (
            "loses"
            if gone or out_of_place
            else "only gains"
            if came
            else "names or places only"
        )
        kinds[kind] += 1
        if kind == "loses":
            named = [f[:6] for f in d["old"]["facts"] if (f[3], f[4], f[5]) in gone][:4]
            print(
                d["code"],
                d["acc"],
                "gone",
                sum(gone.values()),
                "unplaced",
                sum(out_of_place.values()),
                "came",
                sum(came.values()),
                named,
            )
    print(dict(kinds))


def main(old: str, new: str, rules: str, out: pathlib.Path, workers: int) -> None:
    import pyarrow.parquet as pq

    (out / "raw").mkdir(exist_ok=True)
    done = (
        set((out / "done.txt").read_text().split())
        if (out / "done.txt").exists()
        else set()
    )
    listed = subprocess.run(
        ["ssh", "-o", "ConnectTimeout=15", "muffin", f"sudo ls {RAW}"], capture_output=True, text=True, check=True, timeout=90
    ).stdout.split()  # fmt: skip
    codes = [
        c
        for c in sorted(n[:-8] for n in listed if n.endswith(".parquet"))
        if c not in done
    ]
    only: set[str] | None = None
    if os.environ.get("ONLY"):
        earlier = [json.loads(x) for x in open(os.environ["ONLY"]) if x.endswith("\n")]
        only = {d["acc"] for d in earlier}
        codes = [c for c in codes if c in {d["code"] for d in earlier}]
    print(len(codes), "filers", flush=True)
    n = same = 0
    held_old: dict[str, dict] = {}
    if os.environ.get("OLD"):
        held_old = {
            r["acc"]: r
            for r in (
                json.loads(x) for x in open(os.environ["OLD"]) if x.endswith("\n")
            )
        }
    with (
        ProcessPoolExecutor(workers, initializer=start, initargs=(old, rules)) as was,
        ProcessPoolExecutor(workers, initializer=start, initargs=(new, rules)) as now,
        ThreadPoolExecutor(2) as net,
    ):
        waiting: collections.deque = collections.deque()
        rest = iter(codes)

        def more() -> None:
            for code in rest:
                waiting.append((code, net.submit(fetch, code, out / "raw")))
                return

        for _ in range(3):
            more()
        while waiting:
            code, coming = waiting.popleft()
            more()
            path = coming.result()
            if path is None:
                print("NOT FETCHED", code, flush=True)
                continue
            held = pq.ParquetFile(path)
            jobs = [
                (str(path), g)
                for g in range(held.num_row_groups)
                if held.metadata.row_group(g).num_rows
            ]
            if only is not None:
                name = {
                    g: held.read_row_group(g, columns=["accession"])[0][0].as_py()
                    for _, g in jobs
                }
                jobs = [job for job in jobs if name[job[1]] in only]
            with (
                (out / "out.jsonl").open("a") as kept,
                (out / "new.jsonl").open("a") as every,
                (out / "old.jsonl").open("a") as before,
            ):
                accs = [
                    held.read_row_group(g, columns=["accession"])[0][0].as_py()
                    for _, g in jobs
                ]
                asked = [
                    job
                    for job, acc in zip(jobs, accs, strict=True)
                    if acc not in held_old
                ]
                read_old = was.map(one, asked)
                for y, acc in zip(now.map(one, jobs), accs, strict=True):
                    x = held_old.get(acc) or next(read_old)
                    n += 1
                    every.write(json.dumps(y, ensure_ascii=False) + "\n")
                    before.write(json.dumps(x, ensure_ascii=False) + "\n")
                    a, b = facts(x), facts(y)
                    if a == b and x.get("error") == y.get("error"):
                        same += 1
                        continue
                    kept.write(
                        json.dumps(
                            {"code": code, "acc": x["acc"], "old": x, "new": y},
                            ensure_ascii=False,
                        )
                        + "\n"
                    )
                    placed = [sum(1 for v in s.values() if v[1]) for s in (a, b)]
                    print("DIFF", code, x["acc"], "gone", len(a.keys() - b.keys()), "new", len(b.keys() - a.keys()), "placed", *placed, x.get("error", ""), y.get("error", ""), flush=True)  # fmt: skip
            path.unlink()
            with (out / "done.txt").open("a") as f:
                f.write(code + "\n")
            with (out / "progress.txt").open("a") as f:
                f.write(
                    f"{time.strftime('%H:%M:%S', time.gmtime())} {code} {n} reports, {same} the same\n"
                )
    print("END", n, same, flush=True)


if __name__ == "__main__":
    if sys.argv[1] == "show":
        show(pathlib.Path(sys.argv[2]), set(sys.argv[3:]))
    elif sys.argv[1] == "lost":
        lost(pathlib.Path(sys.argv[2]))
    else:
        old, new, rules, out, *w = sys.argv[1:]
        main(old, new, rules, pathlib.Path(out), int(w[0]) if w else 2)
