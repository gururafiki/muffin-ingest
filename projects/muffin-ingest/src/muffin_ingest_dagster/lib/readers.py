"""Reports read several at a time, and taken in their own order.

WHY. The segment lanes of China, Taiwan and Hong Kong read each report in a child process of its own
(`cn_child`), and used to read one after another while the run held the one `sql` slot every other
lane waits for. China's stage 2 held it for 13.8 of the 72 hours to 2026-12-25, almost all of it one
core reading PDFs. The reads share nothing: only the writes have to follow one another.
"""

from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor

#: THE POOL OF A STEP THAT READS PDFS and writes a little after each (the user, 2026-12-25).
#: Reading is processor time, not database time: on `sql` these three steps kept every other lane
#: from writing. One slot, so at most one of them runs, with `READERS` children.
#:
#: They may therefore write beside a step on `sql`. Each filing is a short transaction of its own,
#: and no lane writes another regulator's filings. The two could meet on a company two regulators
#: report (`no_period_has_splits_from_two_regulators` watches for one), or on a listing the daily
#: sibling copy is giving a filer's history at that moment. Postgres then ends one of them, and its
#: reports stay due.
READERS_POOL = "pdf"

#: Two children at once. The node has four cores, which the database, the API and up to two other
#: runs share, and each child may take 768-1,024 MB of the code location's 5 GB.
READERS = 2


def in_order[T, R](
    work: Callable[[T], R], items: Sequence[T], workers: int = READERS
) -> Iterator[tuple[T, R]]:
    """Each item with `work`'s answer for it, in the items' order, `workers` of them worked on at a
    time.

    The caller writes one answer while the next are being read, so what is written, and the order it
    is written in, are what one at a time gives. `work` runs in a thread: it may read raw and start
    a child, never touch the caller's connection. An exception in it is raised when its item's turn
    comes. A caller that stops early waits only for the reads already started: `map` cancels the
    rest."""
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="reader") as pool:
        yield from zip(items, pool.map(work, items), strict=True)
