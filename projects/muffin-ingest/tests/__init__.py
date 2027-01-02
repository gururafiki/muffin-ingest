"""Helpers shared by the code location's tests."""

import re
from collections.abc import Sequence
from functools import cache
from pathlib import Path

import dagster as dg

#: The one copy of the captured provider payloads, which belong to the library that parses them.
FIXTURES = Path(__file__).resolve().parents[3] / "libs" / "muffin-ingest-lib" / "tests" / "fixtures"


@cache
def loaded_defs() -> dg.Definitions:
    """Everything `defs/` autoloads, built once per process.

    `@dg.definitions` makes the module attribute a callable rather than a `Definitions`, and each
    call re-walks the folder — so tests that ask several questions of the location share one load.
    """
    from muffin_ingest_dagster.definitions import defs

    return defs()


def sec_full_index(received: str = "October 24, 2026", also: Sequence[str] = ()) -> bytes:
    """SEC's quarterly full index, in the layout of the captured `full-index_2026_QTR4_form` (its
    own header, `Last Data Received` set to `received`), holding the 10-23 daily index's lines with
    their dates in dashes, and its first three lines filed again on 10-13 and on each day of `also`.
    10-12, Columbus Day, has none. Built rather than captured: the full index of October no longer
    exists to capture."""
    captured = (FIXTURES / "sec" / "full-index_2026_QTR4_form.trimmed.idx").read_bytes()
    head = captured.split(b"-----", 1)[0].decode("latin-1")
    head = re.sub(r"(Last Data Received:\s+).*", lambda m: m.group(1) + received, head)
    daily = (FIXTURES / "sec" / "form.20261023.trimmed.idx").read_bytes().decode("latin-1")
    rows = daily.split("\n")
    start = next(i for i, line in enumerate(rows) if line.startswith("-----"))
    lines = [
        re.sub(r"\s(\d{4})(\d\d)(\d\d)\s", lambda m: f" {m[1]}-{m[2]}-{m[3]} ", line)
        for line in rows[start + 1 :]
        if line.strip()
    ]
    again = [
        re.sub(r"\d{4}-\d\d-\d\d", day, line) for day in ("2026-10-13", *also) for line in lines[:3]
    ]
    return (head + "-" * 140 + "\n" + "\n".join(again + lines) + "\n").encode("latin-1")
