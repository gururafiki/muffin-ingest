"""Two versions of China's reader over stored reports, on THIS machine. Reads nothing from CNINFO.

    cninfo_gate_here.py <list.csv> <out dir> <branch's library src> <production's library src> [workers]

`list.csv`: `label,accession,filing date,filer id` a line. The PDFs come from the node's raw store 160
at a time (the script it runs there is below) and are deleted after each batch. A report takes about a
second here against 4.5 there, and nothing slows production's own runs: on 2026-12-27 six reader
containers on the node had doubled the price night's run times.

Writes `new.jsonl` and `old.jsonl`, one line a report. `raw` is what was read before the last rules
(the unit, the splits a year's revenue rules out), so a change to those is worked out from the file
and costs no second read. Stop it and start it again: it goes on from `done.txt`. A stopped run leaves
its workers behind (`ps -axo pid,ppid,command | awk '/spawn_main/ && $2==1'`).
"""

import csv
import inspect
import json
import os
import queue
import shutil
import subprocess
import sys
import threading
import time
from concurrent.futures import ProcessPoolExecutor

BATCH = 160
ORIGIN = "https://static.cninfo.com.cn/finalpage/"
SEND = r"""
import csv, io, sys, tarfile, pyarrow.parquet as pq
from muffin_ingest.facets import cninfo
by = {}
for label, acc, filed, key in csv.reader(sys.stdin): by.setdefault(key, []).append((label, acc, filed))
with tarfile.open(fileobj=sys.stdout.buffer, mode="w|") as tar:
    for key, want in by.items():
        path = f"/docs/{key}.parquet"
        columns = ["document", "accession", "outcome", "fetched_at", "run_id", "pruned_at"]
        try: light = pq.read_table(path, columns=columns).to_pylist()
        except FileNotFoundError: continue
        for label, acc, filed in want:
            held = cninfo.held_report(light, acc)
            if held is None or held.pruned or held.outcome != "answered": continue
            rows = pq.read_table(path, filters=[("accession", "=", acc)]).to_pylist()
            if not (body := cninfo.report_body(rows, held)): continue
            name = tarfile.TarInfo("~".join((label, filed, key, acc.split("/finalpage/")[1].replace("/", "_"))))
            name.size = len(body); tar.addfile(name, io.BytesIO(body))
"""
ON_NODE = (
    "docker run -i --rm --network none -m 900m --cpu-shares 64"
    " -v /mnt/data/ingest/raw/raw_cninfo_filings:/docs:ro --entrypoint python"
    " $(docker inspect -f '{{.Config.Image}}' $(docker ps -qf name=muffin_muffin-ingest)) -P -c "
)
VOCABULARY = """
import json, os, psycopg
from muffin_ingest.facets import cninfo
with psycopg.connect(os.environ['INGEST_DATABASE_URL']) as c:
    print(json.dumps([list(r) for r in c.execute(cninfo.NOTE_RULES, (cninfo.REGULATOR,)).fetchall()]))
"""


def start(library: str, rules: list) -> None:
    global cn_pdf, cninfo, NOTE, DATED
    sys.path.insert(0, library)
    from muffin_ingest.facets import cn_pdf, cninfo

    # The installed library wins over a mistyped path, and every report then reads the same.
    assert cn_pdf.__file__.startswith(library), cn_pdf.__file__
    NOTE = cninfo.build_note_vocabulary([tuple(r) for r in rules])
    DATED = "published" in inspect.signature(cn_pdf.segment_facts_from_pdf).parameters


def rows_of(facts: list) -> list:
    return [
        [f.axis, f.member_code, f.metric_code, f.period_ending, f.value, f.partition_id,
         f.parent_member, f.reconciled_to] for f in facts
    ]  # fmt: skip


def read(path: str) -> str:
    label, filed, key, tail = os.path.basename(path).split("~")
    out = {"label": label, "acc": ORIGIN + tail.replace("_", "/", 1), "filed": filed, "key": key}
    began = time.time()
    try:
        given = {"published": filed} if DATED else {}
        with open(path, "rb") as pdf:
            x = cn_pdf.segment_facts_from_pdf(pdf.read(), note=NOTE, **given)
        facts = x.facts
        if hasattr(cninfo, "without_impossible_splits"):
            out["raw"] = rows_of(facts)
            key, said = cninfo.key_revenue(x), cninfo.said_revenue(x)
            facts, scaled = cninfo.rescale_misstated_units(facts, key, said)
            facts, ruled_out = cninfo.without_impossible_splits(facts, key)
            out |= {"revenue": x.revenue_stated, "is_key": x.revenue_is_key, "ruled_out": ruled_out}
            out["scaled"] = {" ".join(k): v for k, v in scaled.items()}
        out |= {"form": x.form, "period": x.period_ending, "page": x.page, "facts": rows_of(facts)}
    except Exception as e:  # noqa: BLE001 - one report must not end the run; count these first
        out["error"] = f"{type(e).__name__}: {e}"[:160]
    return json.dumps(out | {"seconds": round(time.time() - began, 1)}, ensure_ascii=False)


def main() -> None:
    listed, out, new_library, old_library = sys.argv[1:5]
    workers = int(sys.argv[5]) if len(sys.argv) > 5 else 4
    os.makedirs(out, exist_ok=True)
    with open(listed) as f:
        want = [r for r in csv.reader(f) if len(r) == 4]
    finished = f"{out}/done.txt"
    done = set(open(finished).read().split()) if os.path.exists(finished) else set()
    batches = [(str(n), want[n : n + BATCH]) for n in range(0, len(want), BATCH)]
    batches = [b for b in batches if b[0] not in done]
    inside = "docker exec -i $(docker ps -qf name=muffin_muffin-ingest) python -"
    rules = json.loads(
        subprocess.run(["ssh", "muffin", inside], input=VOCABULARY.encode(), check=True,
                       stdout=subprocess.PIPE).stdout
    )  # fmt: skip
    ready: queue.Queue = queue.Queue(maxsize=1)

    def fetch() -> None:
        for n, rows in batches:
            folder = f"{out}/pdf{n}"
            os.makedirs(folder, exist_ok=True)
            lines = "".join(",".join(r) + "\n" for r in rows).encode()
            quoted = "'" + SEND.replace("'", "'\\''") + "'"
            for _ in range(4):
                ssh = subprocess.run(
                    ["ssh", "-o", "ServerAliveInterval=20", "muffin", ON_NODE + quoted],
                    input=lines, stdout=subprocess.PIPE, timeout=600,
                )  # fmt: skip
                if ssh.returncode == 0:
                    subprocess.run(["tar", "xf", "-", "-C", folder], input=ssh.stdout, check=True)
                    break
                time.sleep(15)
            ready.put((n, folder))
        ready.put(None)

    threading.Thread(target=fetch, daemon=True).start()
    with (
        ProcessPoolExecutor(workers, initializer=start, initargs=(new_library, rules)) as new,
        ProcessPoolExecutor(max(1, workers - 1), initializer=start, initargs=(old_library, rules)) as old,
        open(f"{out}/new.jsonl", "a") as fn,
        open(f"{out}/old.jsonl", "a") as fo,
    ):
        while (got := ready.get()) is not None:
            n, folder = got
            pdfs = [f"{folder}/{x}" for x in sorted(os.listdir(folder))]
            for file, lines in ((fn, new.map(read, pdfs)), (fo, old.map(read, pdfs))):
                file.writelines(line + "\n" for line in lines)
                file.flush()
            shutil.rmtree(folder)
            with open(finished, "a") as f:
                f.write(f"{n}\n")
            print(time.strftime("%H:%M:%S"), n, "of", len(want), len(pdfs), "read", flush=True)


if __name__ == "__main__":
    main()
