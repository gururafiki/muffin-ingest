"""SEC's daily form index and its quarter listing, over captured bytes (2026-10-23, 2026 QTR4)."""

from __future__ import annotations

import hashlib
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from muffin_ingest.facets import sec_index
from muffin_ingest.providers.documents import Document

FIXTURES = Path(__file__).parents[1] / "fixtures" / "sec"
INDEX = (FIXTURES / "form.20261023.trimmed.idx").read_bytes()
LISTING = (FIXTURES / "daily_index_2026_QTR4_listing.json").read_bytes()
#: SEC's quarterly full index of 2026-12-12 08:52 GMT, trimmed to its header, 20 lines, 5 of the
#: overflowing `SCHEDULE 13G/A`, up to 12 lines of each of 10-12 (none: Columbus Day), 10-13, 12-04,
#: 12-07, 12-08, 12-11 and 6 Form 4s of 12-09. Re-capture by reading
#: `full-index/2026/QTR4/form.idx` and keeping the same selection.
FULL = (FIXTURES / "full-index_2026_QTR4_form.trimmed.idx").read_bytes()
#: The full index of 2027's first quarter, whole, as SEC served it on 2027-01-02.
NEW_QUARTER = (FIXTURES / "full-index_2027_QTR1_form.no-filings-yet.idx").read_bytes()
_LINES = INDEX.splitlines(keepends=True)
#: The header and its separator, and no filing line.
HEADER_ONLY = b"".join(_LINES[: next(i for i, x in enumerate(_LINES) if x.startswith(b"---")) + 1])


def test_every_line_parses_including_a_form_wider_than_its_column() -> None:
    lines = sec_index.parse(INDEX)
    assert len(lines) == 21
    wide = [line for line in lines if line.form == "SCHEDULE 13G/A"]
    assert wide, "the fixture keeps the overflow case"
    # A fixed-width read would put the form's tail in the company name.
    assert all(not line.company.startswith(("A ", "/A")) for line in wide)
    first = lines[0]
    assert (first.form, first.company, first.cik) == ("10-K", "ACUITY INC. (DE)", 1144215)
    assert first.accession == "0001144215-26-000052"


def test_a_day_s_index_can_name_a_filing_dated_earlier() -> None:
    """Late dissemination: `filed` is SEC's date, and the index day is the caller's key."""
    assert any(line.filed < date(2026, 10, 23) for line in sec_index.parse(INDEX))


@pytest.mark.parametrize(
    "body",
    [
        b"<html>Access Denied</html>",
        INDEX.split(b"-----")[0],
        HEADER_ONLY,
        INDEX + b"this line is not an index line\n",
    ],
    ids=["not-an-index", "no-separator", "no-filing-line", "a-garbled-line"],
)
def test_an_index_that_does_not_parse_raises_rather_than_reading_empty(body: bytes) -> None:
    with pytest.raises(sec_index.IndexUnreadable):
        sec_index.parse(body)


def test_the_listing_names_the_days_sec_published() -> None:
    days = sec_index.listing_days(LISTING)
    assert len(days) == 16
    assert date(2026, 10, 23) in days
    assert date(2026, 10, 12) not in days  # Columbus Day


@pytest.mark.parametrize(
    ("day", "listed", "want"),
    [
        (date(2026, 10, 23), None, "published"),
        (date(2026, 10, 12), None, "holiday"),
        (date(2026, 10, 24), None, "weekend"),
        (date(2026, 10, 26), None, "not_published"),
        # The same weekday is a holiday only once a later day is listed.
        (date(2026, 10, 12), {date(2026, 10, 9)}, "not_published"),
    ],
    ids=["published", "columbus-day", "saturday", "today", "nothing-later-yet"],
)
def test_a_day_is_classified_from_the_listing_without_asking_for_it(
    day: date, listed: set[date] | None, want: str
) -> None:
    days = sec_index.listing_days(LISTING) if listed is None else listed
    assert sec_index.classify_day(day, days) == want


def test_named_keeps_the_tracked_filers_forms() -> None:
    lines = sec_index.parse(INDEX)
    tracked = {line.cik for line in lines if line.form == "4"}
    kept = sec_index.named(lines, tracked, {"4"})
    assert kept and all(line.form == "4" and line.cik in tracked for line in kept)
    assert sec_index.named(lines, tracked, {"10-K"}) == [
        line for line in lines if line.form == "10-K" and line.cik in tracked
    ]


def test_stage_1_adds_only_its_context_columns_and_keeps_the_bytes() -> None:
    document = Document(
        url="https://www.sec.gov/Archives/edgar/daily-index/2026/QTR4/form.20261023.idx",
        body=INDEX,
        content_type="text/plain",
        fetched_at=datetime(2026, 10, 24, 11, tzinfo=UTC),
    )
    [row] = sec_index.raw_rows(document, kind="form_index", http_status=200, run_id="r")
    assert set(row) - set(document.as_row("r")) == sec_index.CONTEXT_COLUMNS
    assert hashlib.sha256(row["body"]).hexdigest() == hashlib.sha256(INDEX).hexdigest()


def test_the_full_index_parses_with_its_dashed_dates_and_wide_forms() -> None:
    lines = sec_index.parse(FULL)
    rows = FULL.splitlines()
    after = rows[next(i for i, x in enumerate(rows) if x.startswith(b"---")) + 1 :]
    assert len(lines) == len([x for x in after if x.strip()]) == 91
    assert any(line.form == "SCHEDULE 13G/A" for line in lines)
    assert {line.filed for line in lines} >= {date(2026, 12, 7), date(2026, 12, 11)}


def test_a_day_of_the_full_index_is_its_lines_filed_that_day() -> None:
    """SEC stopped the daily form index on 2026-12-07; the full index still holds 12-07."""
    day = sec_index.parse(FULL, filed=date(2026, 12, 7))
    assert day and {line.filed for line in day} == {date(2026, 12, 7)}
    assert sec_index.parse(FULL, filed=date(2026, 10, 12)) == []  # Columbus Day: none, no raise
    # A daily index's own spelling is found too.
    assert sec_index.parse(INDEX, filed=date(2026, 10, 23))


def test_a_day_is_complete_only_before_the_full_index_s_last_data_received() -> None:
    """`December 12, 2026` over filings through 12-11: a day equal to it may still be arriving."""
    assert sec_index.last_received(FULL) == date(2026, 12, 12)
    days = {line.filed for line in sec_index.parse(FULL)}
    assert date(2026, 12, 11) in sec_index.complete_days(days, date(2026, 12, 12))
    assert date(2026, 12, 11) not in sec_index.complete_days(days, date(2026, 12, 11))
    evidence = sec_index.complete_days(days, date(2026, 12, 12))
    assert sec_index.classify_day(date(2026, 12, 7), evidence) == "published"
    assert sec_index.classify_day(date(2026, 10, 12), evidence) == "holiday"
    assert sec_index.classify_day(date(2026, 12, 14), evidence) == "not_published"
    with pytest.raises(sec_index.IndexUnreadable):
        sec_index.last_received(INDEX.replace(b"Last Data Received", b"Last Data Sent"))


def test_a_quarter_s_index_lists_no_filing_until_its_first_business_day() -> None:
    """SEC's own file of 2027-01-02: a header, a rule and nothing under it. New Year's Day was a
    Friday, so the quarter's first filings are in the index of the 5th."""
    assert sec_index.last_received(NEW_QUARTER) == date(2027, 1, 2)
    assert sec_index.no_filings_yet(NEW_QUARTER, date(2027, 1, 1))
    # A reader of the stored body finds no filing of a day in it, and does not raise.
    row = {"document": "full_index", "body": NEW_QUARTER}
    assert sec_index.lines_of([row], date(2027, 1, 1)) == []


def received(body: bytes, day: str) -> bytes:
    return body.replace(b"January 2, 2027", day.encode())


@pytest.mark.parametrize(
    ("body", "begun"),
    [
        (received(NEW_QUARTER, "January 7, 2027"), True),
        (received(NEW_QUARTER, "December 31, 2026"), True),
        # Past the first week, an index with no line is one SEC cut short, and is never read as a
        # quarter in which nobody filed.
        (received(NEW_QUARTER, "January 8, 2027"), False),
        (received(NEW_QUARTER, "February 2, 2027"), False),
        # One with a filing is read by its lines.
        (FULL.replace(b"December 12, 2026", b"January 2, 2027"), False),
        # Not an index at all: no rule under the header.
        (b"\n".join(x for x in NEW_QUARTER.split(b"\n") if not x.startswith(b"---")), False),
    ],
    ids=["first-week", "the-night-before", "a-week-in", "mid-quarter", "has-filings", "no-rule"],
)
def test_an_index_without_a_filing_is_a_new_quarter_s_only_in_its_first_week(
    body: bytes, begun: bool
) -> None:
    assert sec_index.no_filings_yet(body, date(2027, 1, 1)) is begun
    if not begun and body.count(b"edgar/data") == 0:
        with pytest.raises(sec_index.IndexUnreadable):
            sec_index.parse(body)


def test_every_reader_takes_a_full_index_day_and_a_daily_index_whole() -> None:
    """A full index under a day's partition holds the whole quarter; a reader taking it whole
    would see every day's filings as that day's."""
    full = {"document": "full_index", "body": FULL}
    daily = {"document": "form_index", "body": INDEX}
    listing = {"document": "quarter_listing", "body": LISTING}
    got = sec_index.lines_of([full, listing], date(2026, 12, 8))
    assert got and {line.filed for line in got} == {date(2026, 12, 8)}
    assert len(sec_index.lines_of([daily], date(2026, 10, 23))) == 21


def test_a_line_naming_a_day_in_its_company_is_not_filed_that_day() -> None:
    """The day is read from the date column, not from wherever its spelling appears."""
    line = next(x for x in FULL.splitlines() if b"  2026-12-08  " in x)
    # Twelve of the spaces after the company name become ` 2026-12-07 `, keeping the columns.
    end = line.index(b"  ", 17)
    renamed = line[:end] + b" 2026-12-07 " + line[end + 12 :]
    body = FULL.split(b"-----", 1)[0] + b"-" * 140 + b"\n" + renamed + b"\n"
    assert [x.filed for x in sec_index.parse(body)] == [date(2026, 12, 8)]
    assert sec_index.parse(body, filed=date(2026, 12, 7)) == []
