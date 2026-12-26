"""Break one rule at a time in a copy of the library; the tests must notice each time.

    python faults.py <libs/muffin-ingest-lib> <file under src/muffin_ingest> <test file> <faults.json>
                     [workers] [pytest -k expression]

`faults.json` is a list of [name, old text, new text]; the old text must occur exactly once, or the
fault is reported as NOT APPLIED. Nothing starts unless the clean copy passes. Give the -k expression:
a whole test file imports its fixtures for every fault.
"""

import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

library, changed, tests = pathlib.Path(sys.argv[1]).resolve(), sys.argv[2], sys.argv[3]
faults = json.loads(pathlib.Path(sys.argv[4]).read_text())
workers = int(sys.argv[5]) if len(sys.argv) > 5 else 3
only = ["-k", sys.argv[6]] if len(sys.argv) > 6 else []


def run(fault: list[str] | None) -> str:
    folder = pathlib.Path(tempfile.mkdtemp(prefix="fault"))
    try:
        for name in ("src", "tests"):
            shutil.copytree(library / name, folder / name)
        shutil.copy(library / "pyproject.toml", folder)
        if fault:
            file = folder / "src/muffin_ingest" / changed
            text = file.read_text()
            if (n := text.count(fault[1])) != 1:
                return f"NOT APPLIED ({n} places) {fault[0]}"
            file.write_text(text.replace(fault[1], fault[2]))
        # -B: bytecode of the same size and second as a restored file would outlive it.
        pytest = [sys.executable, "-B", "-m", "pytest", tests, *only, "-q", "-x"]
        options = ["--override-ini=pythonpath=src", "-p", "no:cacheprovider"]
        done = subprocess.run([*pytest, *options], cwd=folder, capture_output=True, text=True)
        if not fault:
            return (
                "clean" if done.returncode == 0 else f"THE CLEAN COPY FAILS\n{done.stdout[-800:]}"
            )
        first = next((x for x in done.stdout.splitlines() if x.startswith("FAILED")), "")
        return f"{'MISSED' if done.returncode == 0 else 'caught'} {fault[0]} {first}"
    finally:
        shutil.rmtree(folder)


if __name__ == "__main__":
    print(clean := run(None))
    if clean != "clean":
        sys.exit(1)
    with ThreadPoolExecutor(workers) as pool:
        for line in pool.map(run, faults):
            print(line, flush=True)
