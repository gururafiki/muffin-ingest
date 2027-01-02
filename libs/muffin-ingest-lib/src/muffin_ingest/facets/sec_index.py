"""Stage 2 of SEC's daily index: which filings SEC disseminated on one day. Bytes in, lines out.

THE INDEX IS THE SEC FAMILY'S TRIGGER. One ~650 KB file a day names every filing SEC disseminated,
with its form, filer CIK and path, so a filer is re-read when it files rather than on a timer
(Phase 5, decided 2026-10-24). Polling each filer's submissions instead would cost ~3,400 requests
a day to learn what one file says.

THREE FACTS MEASURED 2026-10-26 SHAPE THIS MODULE:

  * A DAY WITH NO INDEX ANSWERS 403, NOT 404. Columbus Day, a Saturday, and today before
    publication all return S3's 263-byte `AccessDenied` XML, which reads as SEC refusing us. So the
    lane asks the quarter's LISTING first (one request) and never requests a day it does not name:
    `classify_day` decides weekend, holiday, published or not yet published from the listing alone.
  * THE FORMAT IS FIXED-WIDTH UNTIL IT IS NOT. The form column is 12 characters, and a longer form
    (`SCHEDULE 13G/A`, 47-127 lines a day) pushes the company name right. The separators that hold
    are runs of two or more spaces, and the last three fields (CIK, date, path) are anchored right.
  * A DAY'S INDEX NAMES FILINGS DATED WEEKS EARLIER (late dissemination: 20251223 in the
    2026-10-19 file). `filed` is SEC's date; which index named it is the caller's partition key.

SEC STOPPED PUBLISHING THE DAILY FORM INDEX ON 2026-12-07 (measured 2026-12-13). Its Q4 listing ends
`form.<date>.idx` at 12-04. 12-10 and 12-11 have only `company.<date>.idx` and a new
`index.<date>.json`, and 12-07 to 12-09 have no daily file of any kind. So the lane reads the
QUARTERLY FULL INDEX instead (the user's decision, 2026-12-13): `full-index/<year>/QTR<n>/form.idx`,
the same layout with `yyyy-mm-dd` dates, holding every day of the quarter (~230,000 lines by its
end). A day of it is the lines filed that day (`lines_of`). That files a late-disseminated filing
under its filing date rather than the day SEC disseminated it, so one dated a day already collected
is not read; for Form 4 the quarter's insider data set replaces those rows later. A daily index
stored before the change is read exactly as before.

A QUARTER'S TURN HAS TWO STATES OF ITS OWN (read on 2027-01-02, the lane's first):
  * THE NEW QUARTER'S INDEX LISTS NO FILING until its first business day is in. It answers 200 with
    the header, `Last Data Received: January 2, 2027` and no line (`no_filings_yet`).
  * THE OLD ONE STOPS AT ITS LAST DAY. It reads `Last Data Received: December 31, 2026` over 3,028
    filings of that day, for good, so no later date of its own ever completes it. The new quarter's
    index having received anything does.
"""

from __future__ import annotations

import json
import re
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Literal

from muffin_ingest.providers.documents import Document

#: What stage 1 adds to a stored body: which document it is (`full_index`; `form_index` and
#: `quarter_listing` before 2026-12-13) and the status SEC answered with. Both are needed to read
#: the file back and neither is in the body.
CONTEXT_COLUMNS = frozenset({"document", "http_status"})

Kind = Literal["full_index", "form_index", "quarter_listing"]
#: The documents whose lines name filings. A quarter listing names days, not filings.
INDEX_KINDS = frozenset({"full_index", "form_index"})
DayState = Literal["weekend", "published", "holiday", "not_published"]

#: A daily index dates a filing `20261023`, the quarterly full index `2026-10-23`.
_LINE = re.compile(r"^(\S.*?)\s{2,}(.*\S)\s+(\d+)\s+(\d{8}|\d{4}-\d\d-\d\d)\s+(\S+)\s*$")
_RECEIVED = re.compile(r"^Last Data Received:\s+(.+?)\s*$", re.MULTILINE)
_LISTED = re.compile(r"^form\.(\d{8})\.idx$")
#: How far into a quarter its index may still list no filing. New Year's Day on a Friday is the
#: longest wait: the first business day is the 4th, and its filings are in the index of the 5th.
_FIRST_DAYS = 7


class IndexUnreadable(RuntimeError):
    """The body is not a daily form index. Never read as a day with no filings."""


@dataclass(frozen=True)
class IndexLine:
    form: str
    company: str
    cik: int
    filed: date
    path: str

    @property
    def accession(self) -> str:
        """`edgar/data/1745931/0001493152-26-048210.txt` -> `0001493152-26-048210`."""
        return self.path.rsplit("/", 1)[-1].removesuffix(".txt")


def raw_rows(
    document: Document, *, kind: Kind, http_status: int, run_id: str
) -> list[dict[str, Any]]:
    """The stored row: the body whole, plus which document it is and how SEC answered."""
    return [{**document.as_row(run_id), "document": kind, "http_status": http_status}]


def parse(body: bytes, filed: date | None = None) -> list[IndexLine]:
    """Every filing line of a daily `form.<yyyymmdd>.idx` or a quarterly full `form.idx`, in file
    order; with `filed`, only the lines filed that day.

    A body with no dashed separator, or a line that does not parse, raises: an index read as empty
    would look exactly like a day on which nobody filed. With `filed`, a line naming neither of the
    day's spellings is passed over unread (stage 1 parsed the whole body before storing it).
    """
    text = body.decode("latin-1")
    lines = text.splitlines()
    tokens = (f" {filed.isoformat()} ", f" {filed:%Y%m%d} ") if filed is not None else ()
    try:
        start = next(i for i, line in enumerate(lines) if line.startswith("-----"))
    except StopIteration:
        raise IndexUnreadable("no separator line: not a daily form index") from None
    out: list[IndexLine] = []
    for number, line in enumerate(lines[start + 1 :], start=start + 2):
        if not line.strip() or (tokens and not any(t in line for t in tokens)):
            continue
        match = _LINE.match(line)
        if match is None:
            raise IndexUnreadable(f"line {number} does not parse: {line[:120]!r}")
        form, company, cik, when, path = match.groups()
        line_filed = _date(when)
        if filed is not None and line_filed != filed:
            continue
        out.append(IndexLine(form=form, company=company, cik=int(cik), filed=line_filed, path=path))
    if not out and filed is None:
        raise IndexUnreadable("no filing lines: SEC publishes an index only for a business day")
    return out


def no_filings_yet(body: bytes, quarter: date) -> bool:
    """Whether the full index of the quarter starting on `quarter` lists no filing because there is
    none yet.

    ONLY UNTIL THE QUARTER'S FIRST WEEK IS OVER. Later, an index with a header and no line is one
    SEC cut short, and reading it as "nobody filed" would mark every day of the quarter wrong, so
    `parse` still raises on it.
    """
    if (last_received(body) - quarter).days >= _FIRST_DAYS:
        return False
    lines = body.decode("latin-1").splitlines()
    rule = next((i for i, line in enumerate(lines) if line.startswith("-----")), None)
    return rule is not None and not any(line.strip() for line in lines[rule + 1 :])


def _date(text: str) -> date:
    return datetime.strptime(text, "%Y-%m-%d" if "-" in text else "%Y%m%d").date()


def last_received(body: bytes) -> date:
    """The full index's `Last Data Received` date. Its filings run to the business day before it:
    the file of 2026-12-12 08:52 GMT reads `December 12, 2026` over filings through 12-11. Raises
    rather than guessing, because it decides which days are complete."""
    found = _RECEIVED.search(body[:2048].decode("latin-1"))
    if found is None:
        raise IndexUnreadable("no `Last Data Received` line: not a full index")
    for spelling in ("%B %d, %Y", "%b %d, %Y"):
        try:
            return datetime.strptime(found.group(1), spelling).date()
        except ValueError:
            continue
    raise IndexUnreadable(f"`Last Data Received` is not a date: {found.group(1)!r}")


def complete_days(days: Iterable[date], received: date) -> set[date]:
    """Of the days a full index holds filings for, those BEFORE its `Last Data Received` date: a day
    SEC is still disseminating is never read as complete, since a partition claimed once is not
    asked again. This set is `classify_day`'s evidence, as a quarter listing's days were. (A
    quarter's own last day is completed by the next quarter's index: see the module's docstring.)"""
    return {day for day in days if day < received}


def lines_of(rows: Iterable[Mapping[str, Any]], day: date) -> list[IndexLine]:
    """The filings a stored index day names: all of a daily `form_index`, and the lines of a
    quarterly `full_index` filed that day. Every reader of the index goes through this, because a
    full index under a day's partition holds the whole quarter."""
    out: list[IndexLine] = []
    for row in rows:
        kind = row.get("document")
        if kind == "form_index":
            out += parse(bytes(row["body"]))
        elif kind == "full_index":
            out += parse(bytes(row["body"]), filed=day)
    return out


def listing_days(body: bytes) -> set[date]:
    """The days a quarter's directory listing names a `form.<yyyymmdd>.idx` for."""
    try:
        items = json.loads(body)["directory"]["item"]
    except (ValueError, KeyError, TypeError) as exc:
        raise IndexUnreadable(f"not a directory listing: {exc}") from exc
    days: set[date] = set()
    for item in items:
        match = _LISTED.match(str(item.get("name", "")))
        if match:
            days.add(datetime.strptime(match.group(1), "%Y%m%d").date())
    return days


def classify_day(day: date, listed: Collection[date]) -> DayState:
    """What SEC published for `day`.

    `listed` is every day the evidence names: the full index's `complete_days` for the day's
    quarter, and the next quarter's too when the day is the quarter's last business day (an
    observed New Year's Day falls on 31 December). A weekday absent from it is a holiday once a
    LATER day is there, and not yet published until then. (Before 2026-12-13 the evidence was the
    daily index's quarter listing.)
    """
    if day.weekday() >= 5:
        return "weekend"
    if day in listed:
        return "published"
    if any(later > day for later in listed):
        return "holiday"
    return "not_published"


def named(
    lines: Iterable[IndexLine], ciks: Collection[int], forms: Collection[str]
) -> list[IndexLine]:
    """The lines whose filer is one of `ciks` and whose form is one of `forms`."""
    return [line for line in lines if line.cik in ciks and line.form in forms]
