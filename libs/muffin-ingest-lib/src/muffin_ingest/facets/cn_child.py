"""Each CNINFO report is read in a child process of its own, under an address-space limit (Phase 6
decision 7): a runaway PDF kills only its child, is counted `unreadable`, and the run goes on.

WHY A CHILD. The edge's worker died on reports it could not hold (a 9.15 MB report took 129 MB of
RSS in a 256 MB isolate; a killed worker stamps nothing, so the same report returned at the head of
the queue for days). Here a run reads tens of reports in the code location's 2.5 GB, beside other
runs, and pdfium is C: a pathological document can allocate past anything Python would notice.

WHY A FRESH INTERPRETER, NOT `multiprocessing`. Every `multiprocessing` start method that does not
fork the run's own process (`spawn`, `forkserver`) starts its children by re-running the PARENT's
`__main__` from its path (`multiprocessing.spawn.prepare`). Under Dagster that is the console script
that launched the run; in a probe it is the probe, which re-entered itself without a main guard.
Forking the run itself is worse: it holds threads and database connections. A plain
`python -m muffin_ingest.facets.cn_child` imports this module and nothing else, measured at 0.21 s
and 24 MB per start in the production image (2026-11-15), against a median parse of ~0.6 s.

THE PROTOCOL. The PDF goes in on stdin, and the segment note's vocabulary, when there is one, as a
JSON argument; the child sets its own limit first, then answers with one
pickled `("ok", CnParseResult)` or `("error", reason)` on stdout. Anything pdfium or a library
writes to file descriptor 1 is moved to stderr before parsing, so it cannot corrupt the answer. A
child the kernel or its limit kills answers nothing and exits non-zero: `Unreadable`, with the last
line of its stderr.
"""

from __future__ import annotations

import json
import os
import pickle
import resource
import subprocess
import sys
from dataclasses import asdict, dataclass

from muffin_ingest.facets.cn_pdf import CnParseResult
from muffin_ingest.facets.segment_note import Heading, Label, NoteVocabulary

#: The child's address-space limit (decision 7).
LIMIT_MB = 768
#: A report taking longer than this is a pathological one: the child is killed.
TIMEOUT_S = 120.0
#: How far the child yields the processor to its container's other work (0 to 19).
CHILD_NICE = 10
#: How the child is started. `-P` keeps the working directory off `sys.path`.
_COMMAND = (sys.executable, "-P", "-m", "muffin_ingest.facets.cn_child")


@dataclass(frozen=True)
class English:
    """How `en_note` names what it reads: the member namespace, and each kind's axis. And the day
    the report was published, which its year end comes before."""

    prefix: str
    axes: dict[str, str]
    published: str | None = None
    #: The body is a Brazilian DFP: a ZIP holding its figures and the notes' PDF (`br_note`).
    dfp: bool = False


@dataclass(frozen=True)
class Unreadable:
    """The report could not be read: the child raised, died, ran out of memory or of time."""

    reason: str


def read(
    body: bytes,
    *,
    limit_mb: int = LIMIT_MB,
    timeout_s: float = TIMEOUT_S,
    scan_pages: int | None = None,
    note: NoteVocabulary | None = None,
    mops_period: str | None = None,
    english: English | None = None,
    published: str | None = None,
) -> CnParseResult | Unreadable:
    """One report, read in its own child. Never raises for the report's sake.

    With `mops_period` (a fiscal year end, `2025-12-31`), the report is a Taiwanese MOPS one, read
    by `mops_note` with `note` as its vocabulary. With `english`, it is an English annual report,
    read by `en_note`, or a Brazilian filing (`dfp`). Otherwise a CNINFO one, read by `cn_pdf`,
    which holds its year against the day it was `published`."""
    from muffin_ingest.facets import cn_pdf

    pages = cn_pdf.SCAN_PAGES if scan_pages is None else scan_pages
    extra = [] if note is None else [note_to_json(note)]
    if mops_period is not None:
        if note is None:
            return Unreadable("a MOPS report is read only with its note vocabulary")
        extra += [mops_period]
    if english is not None:
        if note is None:
            return Unreadable("an English report is read only with its note vocabulary")
        extra += ["", json.dumps(asdict(english))]
    if published is not None and mops_period is None and english is None:
        extra = [*(extra or [""]), "", "", published]
    try:
        done = subprocess.run(
            [*_COMMAND, str(limit_mb), str(pages), *extra],
            input=body,
            capture_output=True,
            timeout=timeout_s,
            check=False,
        )
    except subprocess.TimeoutExpired:  # `run` has already killed the child
        return Unreadable(f"took longer than {timeout_s:.0f} s")
    if done.returncode != 0:
        lines = done.stderr.decode("utf-8", "replace").strip().splitlines()
        tail = lines[-1][:200] if lines else "no output"
        return Unreadable(f"the child exited {done.returncode}: {tail}")
    try:
        kind, payload = pickle.loads(done.stdout)
    except Exception:  # an answer cut short: the child died after starting to write
        return Unreadable(f"the child's answer was unreadable ({len(done.stdout)} bytes)")
    if kind == "ok" and isinstance(payload, CnParseResult):
        return payload
    return Unreadable(str(payload))


def note_to_json(note: NoteVocabulary) -> str:
    return json.dumps(
        {"headings": [[h.pattern, h.kind] for h in note.headings],
         "labels": [[lb.pattern, lb.role] for lb in note.labels],
         "members": [[m.pattern, m.kind] for m in note.members],
         "concepts": [list(c) for c in note.concepts],
         "spaced": note.spaced, "concept_decides": note.concept_decides},
        ensure_ascii=False,
    )  # fmt: skip


def note_from_json(text: str) -> NoteVocabulary:
    data = json.loads(text)
    return NoteVocabulary(
        headings=tuple(Heading(p, k) for p, k in data["headings"]),
        labels=tuple(Label(p, r) for p, r in data["labels"]),
        members=tuple(Heading(p, k) for p, k in data.get("members", [])),
        concepts=tuple((m, p) for m, p in data.get("concepts", [])),
        spaced=bool(data.get("spaced")),
        concept_decides=bool(data.get("concept_decides")),
    )


def _main(argv: list[str]) -> int:
    """The child: limit itself, read the PDF from stdin, answer on stdout."""
    limit_mb, scan_pages = int(argv[1]), int(argv[2])
    note = note_from_json(argv[3]) if len(argv) > 3 and argv[3] else None
    mops_period = argv[4] if len(argv) > 4 and argv[4] else None
    english = json.loads(argv[5]) if len(argv) > 5 and argv[5] else None
    published = argv[6] if len(argv) > 6 else None
    # A lane reads several reports at once for hours: whatever else runs beside them goes first.
    os.nice(CHILD_NICE)
    limit = limit_mb * 1024 * 1024
    try:
        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
    except (ValueError, OSError) as exc:
        # macOS refuses an address-space limit below what a process already maps, so a laptop
        # reads without one. Linux, where every run happens, sets it; failing there is refused.
        if sys.platform != "darwin":
            sys.stderr.write(f"cannot limit the child's memory: {exc}\n")
            return 3
    answer = os.fdopen(os.dup(1), "wb")
    os.dup2(2, 1)  # whatever else writes to stdout lands in stderr
    body = sys.stdin.buffer.read()
    payload: tuple[str, object]
    try:
        if english is not None and note is not None and english.get("dfp"):
            from muffin_ingest.facets import br_note

            payload = (
                "ok",
                br_note.segment_facts_from_dfp(
                    body, note, axis_prefix=english["prefix"], axes=english["axes"]
                ),
            )
        elif english is not None and note is not None:
            from muffin_ingest.facets import en_note

            payload = (
                "ok",
                en_note.segment_facts_from_pdf(
                    body,
                    note,
                    axis_prefix=english["prefix"],
                    axes=english["axes"],
                    published=english["published"],
                ),
            )
        elif mops_period is not None and note is not None:
            from muffin_ingest.facets import mops_note

            payload = ("ok", mops_note.segment_facts_from_pdf(body, note, mops_period))
        else:
            from muffin_ingest.facets import cn_pdf

            read = cn_pdf.segment_facts_from_pdf(body, scan_pages, note=note, published=published)
            payload = ("ok", read)
    except MemoryError:
        payload = ("error", f"memory limit of {limit_mb} MB")
    except Exception as exc:  # the report, not the run: reported as unreadable
        payload = ("error", f"{type(exc).__name__}: {exc}"[:300])
    pickle.dump(payload, answer)
    answer.close()
    return 0


if __name__ == "__main__":
    sys.exit(_main(sys.argv))
