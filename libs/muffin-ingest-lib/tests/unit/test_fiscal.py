"""The fiscal calendar, over twelve filers' inputs as the library summarises them.

`fixtures/sec/fiscal_inputs.json` holds, per filer, its annual, transition and quarterly reports
from the submissions captured 2026-10-26 (plus one older page for AAPL, GEF and WMT), the label of
each of those accessions, and the spans the calendar reads, all produced by
`fiscal.summarise_facts` over the full company facts. Each test names the measured case where the
wrong rule gives another answer.
"""

from __future__ import annotations

import itertools
import json
from collections import Counter
from datetime import date, timedelta
from functools import cache
from pathlib import Path

import pytest

from muffin_ingest.facets import fiscal

INPUTS = json.loads(
    (Path(__file__).parents[1] / "fixtures" / "sec" / "fiscal_inputs.json").read_bytes()
)
FILERS = sorted(INPUTS)


def _filed(rest: list[str]) -> date | None:
    """A report's filing date, held only for the filers captured with it (EQNR, FWRD)."""
    return date.fromisoformat(rest[0]) if rest else None


@cache
def calendar(filer: str) -> fiscal.Calendar:
    x = INPUTS[filer]
    return fiscal.calendar_from_sec(
        [
            fiscal.Report(a, f, date.fromisoformat(r), role, _filed(rest))
            for a, f, r, role, *rest in x["reports"]
        ],
        {a: fiscal.FilingLabel(fy, fp) for a, (fy, fp) in x["labels"].items()},
        [
            fiscal.Span(a, f, date.fromisoformat(s), date.fromisoformat(e), n)
            for a, f, s, e, n in x["spans"]
        ],
    )


def canonical(filer: str, fiscal_year: int, period: str) -> fiscal.Period:
    [found] = [
        p
        for p in calendar(filer).periods
        if p.is_canonical and p.fiscal_year == fiscal_year and p.fiscal_period == period
    ]
    return found


def ending(filer: str, end: str) -> list[fiscal.Period]:
    return [p for p in calendar(filer).periods if p.period_end == date.fromisoformat(end)]


# --- what holds for every filer ------------------------------------------------------------------


@pytest.mark.parametrize("filer", FILERS)
def test_one_canonical_period_per_label_and_one_row_per_key(filer: str) -> None:
    """`fiscal_period_canonical` and the primary key, which refuse a calendar breaking them."""
    periods = calendar(filer).periods
    labels = Counter((p.fiscal_year, p.fiscal_period) for p in periods if p.is_canonical)
    keys = Counter((p.regime, p.fiscal_year, p.fiscal_period) for p in periods)
    assert [k for k, n in labels.items() if n > 1] == []
    assert [k for k, n in keys.items() if n > 1] == []
    assert all(p.period_start <= p.period_end for p in periods)


@pytest.mark.parametrize("filer", FILERS)
def test_a_regime_s_labels_advance_with_its_years(filer: str) -> None:
    """One year later is one label later, and a year never filed skips its label too."""
    for regime in calendar(filer).regimes:
        years = sorted(
            (p.period_end, p.fiscal_year)
            for p in calendar(filer).periods
            if p.regime == regime.regime and p.fiscal_period == "FY"
        )
        for (end_a, year_a), (end_b, year_b) in itertools.pairwise(years):
            assert year_b - year_a == round((end_b - end_a).days / 365.25), (filer, end_b)


# --- labels --------------------------------------------------------------------------------------


def test_a_year_is_labelled_by_its_own_filing_not_a_later_one() -> None:
    """Apple's year ending 2022-09-24 is fy 2022 in its 10-K and 2023 and 2024 in the next two."""
    year = canonical("AAPL", 2022, "FY")
    assert (year.period_start, year.period_end) == (date(2021, 9, 26), date(2022, 9, 24))


def test_january_year_ends_follow_each_company_s_convention() -> None:
    """No date rule gets both: Walmart's year ending 2025-01-31 is fiscal 2025, Target's 2024."""
    assert canonical("WMT", 2025, "FY").period_end == date(2025, 1, 31)
    assert canonical("TGT", 2024, "FY").period_end == date(2025, 2, 1)


def test_a_regime_is_labelled_from_its_newest_year_and_early_mistags_are_counted() -> None:
    """Walmart tagged the years ending January 2010-2012 as fy 2009, 2010 and 2011."""
    assert canonical("WMT", 2010, "FY").period_end == date(2010, 1, 31)
    assert canonical("WMT", 2012, "FY").period_end == date(2012, 1, 31)
    assert calendar("WMT").stats["year_label_disagrees"] == 3


def test_a_lone_report_date_off_its_neighbours_anchor_is_dropped() -> None:
    """Walmart's 10-K for the year ending 2009-01-31 says 2009-04-01, the day it was filed."""
    assert len(calendar("WMT").regimes) == 1
    assert calendar("WMT").stats["report_off_anchor"] == 1
    assert canonical("WMT", 2009, "FY").period_end == date(2009, 1, 31)


def test_a_report_dated_on_its_filing_day_states_no_period() -> None:
    """Equinor's 20-Fs of 2003-2018 carry their filing dates as report dates. Read as year ends they
    made a March calendar beside its December one, and two 25 days apart in 2016 made a 25-day year
    whose computed second half ended before it started (production, 2026-11-01)."""
    eqnr = calendar("EQNR")
    assert [(r.year_end_month, r.year_end_day) for r in eqnr.regimes] == [(12, 31)]
    # Seventeen dated on the filing day, and the 2010 20-F dated eight days before it, which the
    # stray rule caught before the window did.
    assert eqnr.stats["report_dated_near_filing"] == 18
    assert eqnr.stats["report_off_anchor"] == 0
    assert canonical("EQNR", 2016, "FY").period_end == date(2016, 12, 31)
    assert canonical("EQNR", 2016, "H2").period_start == date(2016, 7, 1)


def test_a_year_end_is_never_filed_within_two_weeks() -> None:
    """Forward Air's 10-Ks for 2007 and 2008 are dated 2008-02-19 and 2009-02-24, filed 8 and 2
    days later. Read as year ends they made a February calendar between two December ones."""
    fwrd = calendar("FWRD")
    assert [(r.year_end_month, r.year_end_day) for r in fwrd.regimes] == [(12, 31)]
    assert canonical("FWRD", 2008, "FY").period_end == date(2008, 12, 31)


def _filed_after(days: int, role: fiscal.Role) -> fiscal.Report:
    end = date(2024, 12, 31)
    return fiscal.Report(f"{role}-{days}", "10-K", end, role, filed=end + timedelta(days=days))


def test_the_filing_window_is_two_weeks_for_a_year_and_the_day_for_a_quarter() -> None:
    """At 15 days a year end is real (8 of the 15 annual reports measured there end a month); a 10-Q
    filed 8 to 14 days after its quarter is real too (91 month ends measured)."""
    cases: list[tuple[int, fiscal.Role, int]] = [
        (0, "annual", 1),
        (14, "annual", 1),
        (15, "annual", 0),
        (-3, "annual", 1),
        (14, "transition", 1),
        (0, "interim", 1),
        (8, "interim", 0),
    ]
    for days, role, dropped in cases:
        built = fiscal.calendar_from_sec([_filed_after(days, role)], {}, [])
        assert built.stats["report_dated_near_filing"] == dropped, (days, role)


def test_a_period_ending_before_it_starts_is_counted_and_never_kept() -> None:
    """The same 25-day year with no filing dates to tell: `fiscal_period_check` refuses such a row
    and fails every filer in the run, so the calendar drops it and says so."""
    built = fiscal.calendar_from_sec(
        [
            fiscal.Report(str(n), "20-F", date.fromisoformat(end), "annual")
            for n, end in enumerate(["2015-03-19", "2016-03-18", "2016-04-12", "2017-03-17"])
        ],
        {},
        [],
    )
    assert all(p.period_start <= p.period_end for p in built.periods)
    assert built.stats["inverted_period"] == 2


# --- years only facts state ----------------------------------------------------------------------


def test_a_year_on_another_anchor_is_not_a_year_of_this_calendar() -> None:
    """Walmart's 10-Ks carry December years (6 facts each); ESCO's one fact ending 2017-12-31."""
    assert calendar("WMT").stats["year_off_anchor"] == 3
    assert calendar("ESE").stats["year_off_anchor"] == 1
    assert ending("WMT", "2011-12-31") == []


def test_a_fragment_on_the_new_anchor_is_not_a_year() -> None:
    """Greif's 304-day span ending 2024-09-30 sits on its new September anchor and is not a year."""
    assert ending("GEF", "2024-09-30") == []


def test_a_year_only_an_8k_states_is_not_derived() -> None:
    """Bristow's March 2020 year appears only in an 8-K (6 facts)."""
    assert ending("VTOL", "2020-03-31") == []


# --- changes of fiscal year ----------------------------------------------------------------------


def test_a_transition_period_is_t_and_starts_the_new_calendar() -> None:
    """Greif: October years to 2024, then a 10-KT from November 2024 to September 2025."""
    t = canonical("GEF", 2025, "T")
    assert (t.period_start, t.period_end) == (date(2024, 11, 1), date(2025, 9, 30))
    old, new = calendar("GEF").regimes
    assert (old.year_end_month, new.year_end_month, new.change_kind) == (10, 9, "year_end_change")
    assert canonical("GEF", 2024, "FY").period_end == date(2024, 10, 31)


def test_a_transition_and_the_year_it_follows_keep_their_labels() -> None:
    """Mistras: a May fiscal 2016, then a 10-KT for June to December 2016, also fy 2016."""
    assert canonical("MG", 2016, "FY").period_end == date(2016, 5, 31)
    assert canonical("MG", 2016, "T").period_end == date(2016, 12, 31)


def test_a_quarter_inside_a_transition_has_no_label() -> None:
    """Greif's three 2025 10-Qs fall inside its 10-KT; a quarter of no year is not invented."""
    assert calendar("GEF").stats["interim_off_calendar"] == 3
    assert ending("GEF", "2025-01-31") == []


def test_the_successor_s_calendar_wins() -> None:
    """Bristow (decision 11): its recast April-March year beats Era's overlapping December years."""
    era, successor, current = calendar("VTOL").regimes
    assert (successor.change_kind, current.change_kind) == ("successor", "year_end_change")
    recast = canonical("VTOL", 2019, "FY")
    assert (recast.regime, recast.period_end, recast.is_recast) == (2, date(2019, 3, 31), True)
    # Era's 2018 overlaps it by nine months; Era's 2019 loses the label 2019 to it.
    era_years = {
        p.fiscal_year: p.is_canonical
        for p in calendar("VTOL").periods
        if p.regime == era.regime and p.fiscal_period == "FY"
    }
    assert (era_years[2017], era_years[2018], era_years[2019]) == (True, False, False)
    # And Era's quarters go with their years.
    assert not any(
        p.is_canonical
        for p in calendar("VTOL").periods
        if p.regime == era.regime and p.fiscal_year in (2018, 2019)
    )


def test_a_transition_no_fact_dates_starts_after_the_year_before() -> None:
    """Vericel (Aastrom): a June fiscal 2010, then a 10-KT for July to December 2010.

    No fact states the transition's start, so it used to be its end less twelve months, all of 2010,
    overlapping the June year by six months and turning a change of year end into a successor's
    calendar.
    """
    t = canonical("VCEL", 2010, "T")
    assert (t.period_start, t.period_end) == (date(2010, 7, 1), date(2010, 12, 31))
    assert canonical("VCEL", 2010, "FY").period_end == date(2010, 6, 30)
    old, new = calendar("VCEL").regimes
    assert (old.year_end_month, new.year_end_month, new.change_kind) == (6, 12, "year_end_change")


def test_a_first_year_clipped_short_is_the_change_s_transition() -> None:
    """Seneca Foods: July years to 1994, then March years. Its first March year has no stated start,
    and starting after July 1994 leaves eight months: the transition, not fiscal 1995."""
    t = canonical("SENEA", 1995, "T")
    assert (t.period_start, t.period_end) == (date(1994, 8, 1), date(1995, 3, 31))
    assert canonical("SENEA", 1996, "FY").period_start == date(1995, 4, 1)
    assert calendar("SENEA").regimes[1].change_kind == "year_end_change"


def test_a_successor_year_overlapping_by_a_quarter_wins() -> None:
    """Magnera (decision 11): Berry's spun-off business, the accounting acquirer, reports September
    years from October 2022; Glatfelter, the registrant, reported December years. They overlap by
    90 days, and "more than half" served both, so 2022 and 2023 read as one year reported twice.
    """
    berry = canonical("MAGN", 2023, "FY")
    assert (berry.regime, berry.period_start, berry.period_end) == (
        2,
        date(2022, 10, 3),
        date(2023, 9, 30),
    )
    glatfelter = {
        p.fiscal_year: p.is_canonical
        for p in calendar("MAGN").periods
        if p.regime == 1 and p.fiscal_period == "FY"
    }
    assert (glatfelter[2021], glatfelter[2022]) == (True, False)


def test_the_newer_calendar_wins_however_its_years_are_numbered() -> None:
    """Republic Airways under Mesa's CIK: Mesa's September 2024 overlaps Republic's December 2023
    by 92 days and loses, although its fiscal year (2024) is the later one."""
    mesa = {
        p.fiscal_year: p.is_canonical
        for p in calendar("RJET").periods
        if p.regime == 1 and p.fiscal_period == "FY"
    }
    assert (mesa[2022], mesa[2023], mesa[2024]) == (True, False, False)
    assert canonical("RJET", 2023, "FY").period_end == date(2023, 12, 31)


@pytest.mark.parametrize("filer", FILERS)
def test_no_two_canonical_years_share_more_than_a_month(filer: str) -> None:
    years = [
        p for p in calendar(filer).periods if p.is_canonical and p.fiscal_period in ("FY", "T")
    ]
    shared = [
        (a.fiscal_year, a.fiscal_period, b.fiscal_year, b.fiscal_period, fiscal._overlap(a, b))
        for a, b in itertools.combinations(years, 2)
        if fiscal._overlap(a, b) > fiscal.SUPERSEDING_OVERLAP_DAYS
    ]
    assert shared == []


def test_a_recast_year_hosts_no_quarter_of_the_predecessor() -> None:
    """Era's 10-Qs of 2018 are Era's, not quarters of Bristow's April 2018 - March 2019 year."""
    assert not any(
        p.regime == 2 and p.fiscal_year == 2019 and p.fiscal_period != "FY"
        for p in calendar("VTOL").periods
    )


# --- quarters ------------------------------------------------------------------------------------


def test_quarters_are_numbered_by_position_and_a_wrong_tag_is_counted() -> None:
    """Greif's 10-Q ending 2020-07-31 is tagged Q2; it is the third quarter of its year."""
    q3 = canonical("GEF", 2020, "Q3")
    assert q3.period_end == date(2020, 7, 31)
    assert calendar("GEF").stats["quarter_label_disagrees"] == 1


def test_a_52_53_week_year_of_uneven_quarters() -> None:
    """Costco's 12/12/12/16 weeks: Q4 is the 112 days after Q3."""
    lengths = [
        (canonical("COST", 2026, q).period_end - canonical("COST", 2026, q).period_start).days + 1
        for q in ("Q1", "Q2", "Q3", "Q4")
    ]
    assert lengths == [84, 84, 84, 112]


def test_the_current_year_is_projected_to_hold_its_quarters() -> None:
    """Apple's FY2026 has no 10-K yet; its 10-Qs need a year ending September's last Saturday."""
    year = canonical("AAPL", 2026, "FY")
    assert (year.period_end, year.is_observed) == (date(2026, 9, 26), False)
    assert canonical("AAPL", 2026, "Q1").period_end == date(2025, 12, 27)
    assert not any(
        p.fiscal_year == 2026 and p.fiscal_period == "Q4" for p in calendar("AAPL").periods
    )
    regime = calendar("AAPL").regimes[-1]
    assert (regime.is_52_53_week, regime.week_end_isodow) == (True, 6)


def test_a_filer_with_no_10q_gets_computed_quarters_and_halves() -> None:
    """BHP and Vodafone file 20-F only; a provider's half-year rows still need a label."""
    h1 = canonical("BHP", 2026, "H1")
    assert (h1.period_start, h1.period_end, h1.is_observed) == (
        date(2025, 7, 1),
        date(2025, 12, 31),
        False,
    )
    assert canonical("VOD", 2026, "H1").period_end == date(2025, 9, 30)
    assert canonical("TSM", 2026, "Q4").period_end == date(2026, 12, 31)


# --- company facts -------------------------------------------------------------------------------


def _facts(*rows: dict[str, object]) -> bytes:
    return json.dumps({"facts": {"us-gaap": {"Revenues": {"units": {"USD": list(rows)}}}}}).encode()


def test_facts_give_each_filing_s_label_and_every_span_of_two_months_or_more() -> None:
    body = _facts(
        {
            "accn": "a",
            "fy": 2025,
            "fp": "FY",
            "form": "10-K",
            "start": "2024-10-01",
            "end": "2025-09-30",
        },
        {
            "accn": "a",
            "fy": 2025,
            "fp": "FY",
            "form": "10-K",
            "start": "2025-07-01",
            "end": "2025-09-30",
        },
        {
            "accn": "a",
            "fy": 2025,
            "fp": "FY",
            "form": "10-K",
            "start": "2025-09-01",
            "end": "2025-09-30",
        },
        {"accn": "a", "fy": 2025, "fp": "FY", "form": "10-K", "end": "2025-09-30"},
        {
            "accn": "b",
            "fy": 2024,
            "fp": "Q1",
            "form": "10-Q",
            "start": "2024-10-01",
            "end": "2024-12-31",
        },
    )
    labels, spans = fiscal.summarise_facts(body)
    assert labels == {"a": fiscal.FilingLabel(2025, "FY"), "b": fiscal.FilingLabel(2024, "Q1")}
    assert sorted((s.accession, s.days) for s in spans) == [("a", 91), ("a", 364), ("b", 91)]


@pytest.mark.parametrize(
    "body", [b"<Error/>", b"[]", b'{"cik": 1}'], ids=["xml", "list", "no-facts"]
)
def test_a_body_that_is_not_company_facts_raises(body: bytes) -> None:
    with pytest.raises(fiscal.FactsUnreadable):
        fiscal.summarise_facts(body)


# --- without SEC ---------------------------------------------------------------------------------


def test_a_provider_calendar_numbers_interim_ends_by_months_elapsed() -> None:
    """A March year with its second quarter missing: the third is still Q3, not Q2."""
    years = [date(2024, 3, 31), date(2025, 3, 31)]
    quarters = [date(2024, 6, 30), date(2024, 12, 31), date(2025, 3, 31), date(2025, 6, 30)]
    c = fiscal.calendar_from_periods(years, quarter_ends=quarters)
    labels = {(p.fiscal_year, p.fiscal_period): p.period_end for p in c.periods if p.is_canonical}
    assert labels[(2025, "Q1")] == date(2024, 6, 30)
    assert labels[(2025, "Q3")] == date(2024, 12, 31)
    assert labels[(2025, "Q4")] == date(2025, 3, 31)
    # The year after the last annual end holds the newest quarter.
    assert labels[(2026, "Q1")] == date(2025, 6, 30)
    assert c.regimes[0].change_kind == "observed"


def test_a_provider_calendar_labels_halves_and_a_december_year_by_its_end() -> None:
    c = fiscal.calendar_from_periods(
        [date(2024, 12, 31), date(2025, 12, 31)], half_ends=[date(2025, 6, 30), date(2026, 6, 30)]
    )
    labels = {(p.fiscal_year, p.fiscal_period): p.period_end for p in c.periods if p.is_canonical}
    assert labels[(2025, "FY")] == date(2025, 12, 31)
    assert labels[(2025, "H1")] == date(2025, 6, 30)
    assert labels[(2026, "H1")] == date(2026, 6, 30)


def test_an_end_in_the_first_week_of_january_belongs_to_the_year_before() -> None:
    assert fiscal.calendar_year_label(date(2027, 1, 2)) == 2026
    assert fiscal.calendar_year_label(date(2027, 1, 31)) == 2027


def test_a_provider_calendar_keeps_both_years_of_a_year_end_change() -> None:
    """An observed calendar dates every year as its end less twelve months, so the year after a
    change of year end overlaps the one before by the months it moved: Choushimaru, May 2024 then
    February 2025, 92 days. That is the dating, not the company, and both years stay canonical."""
    cal = fiscal.calendar_from_periods(
        [date(2022, 5, 31), date(2023, 5, 31), date(2024, 5, 31), date(2025, 2, 28)]
    )
    years = {p.period_end: p.is_canonical for p in cal.periods if p.fiscal_period in ("FY", "T")}
    assert years[date(2024, 5, 31)] and years[date(2025, 2, 28)]


def test_no_annual_report_is_no_calendar() -> None:
    assert fiscal.calendar_from_sec([], {}, []).periods == []
    assert fiscal.calendar_from_periods([]).periods == []


def test_two_ends_for_one_half_keep_one_row() -> None:
    """The table's key is (regime, year, period): two H1 ends days apart must not both be stored."""
    c = fiscal.calendar_from_periods(
        [date(2024, 12, 31), date(2025, 12, 31)], half_ends=[date(2025, 6, 28), date(2025, 6, 30)]
    )
    [h1] = [p for p in c.periods if (p.fiscal_year, p.fiscal_period) == (2025, "H1")]
    assert h1.period_end == date(2025, 6, 30)
    assert c.stats["duplicate_label"] == 1


def test_rows_write_one_calendar_per_security_and_hold_the_tables_keys() -> None:
    """GOOG and GOOGL share one CIK, so the calendar is written under each; every row carries the
    keys `fiscal_calendar` and `fiscal_period` are declared with, and a period's regime exists."""
    cal = calendar("AAPL")
    calendars, periods = fiscal.rows(cal, security_ids=["a", "b"], source="sec-xbrl", as_of="t")
    assert len(calendars) == 2 * len(cal.regimes) and len(periods) == 2 * len(cal.periods)
    regimes = {(c["security_id"], c["regime"]) for c in calendars}
    assert len(regimes) == len(calendars)
    assert {(p["security_id"], p["regime"]) for p in periods} <= regimes
    keys = Counter(
        (p["security_id"], p["regime"], p["fiscal_year"], p["fiscal_period"]) for p in periods
    )
    assert max(keys.values()) == 1
    assert (
        {c["source_code"] for c in calendars} == {"sec-xbrl"} == {p["source_code"] for p in periods}
    )


# --- a period ends where its own figures end (the user's decision, 2026-12-05) -------------------


def _fy(built: fiscal.Calendar) -> dict[date, fiscal.Period]:
    return {
        p.period_end: p
        for p in built.periods
        if p.is_canonical and p.fiscal_period in ("FY", "T") and p.is_observed
    }


def _calendar(
    years: list[tuple[str, str, str, int]],
    spans: list[fiscal.Span] = [],  # noqa: B006 - read only
    interim: list[tuple[str, str]] = [],  # noqa: B006 - read only
) -> fiscal.Calendar:
    """Annual reports, each stating a year: (accession, SEC reportDate, the figures' end, facts),
    plus any further spans and 10-Qs (accession, reportDate)."""
    reports = [fiscal.Report(a, "10-K", date.fromisoformat(r), "annual") for a, r, _, _ in years]
    reports += [fiscal.Report(a, "10-Q", date.fromisoformat(r), "interim") for a, r in interim]
    ends = [(a, date.fromisoformat(e), n) for a, _, e, n in years]
    stated = [fiscal.Span(a, "10-K", e - timedelta(days=364), e, n) for a, e, n in ends]
    return fiscal.calendar_from_sec(reports, {}, [*stated, *spans])


def test_a_year_ends_where_its_figures_end_when_sec_dates_it_a_day_early() -> None:
    """EOG's 10-K for 2011 is dated 2011-12-30 by SEC and its facts end 2011-12-31, a Saturday. The
    calendar held 12-30, every 2011 fact was refused as off it, and the lane filed no 2011."""
    built = _calendar(
        [
            ("a10", "2010-12-31", "2010-12-31", 40),
            ("a11", "2011-12-30", "2011-12-31", 40),
            ("a12", "2012-12-31", "2012-12-31", 40),
        ]
    )
    assert date(2011, 12, 31) in _fy(built)
    assert date(2011, 12, 30) not in _fy(built)
    assert built.stats["report_end_from_facts"] == 1


def test_sec_s_date_stands_when_the_figures_end_more_than_a_week_away() -> None:
    """Ten days is not the same period end: SEC's date is kept, as before."""
    built = _calendar(
        [
            ("a10", "2010-12-31", "2010-12-31", 40),
            ("a11", "2011-12-21", "2011-12-31", 40),
            ("a12", "2012-12-31", "2012-12-31", 40),
        ]
    )
    assert date(2011, 12, 21) in _fy(built)
    assert built.stats["report_end_from_facts"] == 0


def test_sec_s_date_stands_wherever_any_filing_states_a_figure_ending_on_it() -> None:
    """Tyson's 10-K for 2010 is dated 2010-10-02, its real year end, and tags its own figures at
    2010-09-30; the 10-K after it states 2010 ending 2010-10-02. Moving the year to the report's own
    end re-dated a period already filed correctly and dropped what the later filing states."""
    built = _calendar(
        [
            ("a09", "2009-10-03", "2009-10-03", 40),
            ("a10", "2010-10-02", "2010-09-30", 60),
            ("a11", "2011-10-01", "2011-10-01", 40),
        ],
        spans=[fiscal.Span("a11", "10-K", date(2009, 10, 4), date(2010, 10, 2), 40)],
    )
    assert date(2010, 10, 2) in _fy(built)
    assert built.stats["report_end_from_facts"] == 0


def test_a_report_with_no_facts_of_its_own_takes_the_end_the_next_report_states() -> None:
    """Ferrari's 20-F for 2016 is dated 2016-12-30 and carries no facts; the 20-F for 2017 states
    2016 ending 2016-12-31."""
    reports = [
        fiscal.Report("f15", "20-F", date(2015, 12, 31), "annual"),
        fiscal.Report("f16", "20-F", date(2016, 12, 30), "annual"),
        fiscal.Report("f17", "20-F", date(2017, 12, 31), "annual"),
    ]
    spans = [
        fiscal.Span("f15", "20-F", date(2015, 1, 1), date(2015, 12, 31), 40),
        fiscal.Span("f17", "20-F", date(2017, 1, 1), date(2017, 12, 31), 40),
        fiscal.Span("f17", "20-F", date(2016, 1, 1), date(2016, 12, 31), 40),
    ]
    built = fiscal.calendar_from_sec(reports, {}, spans)
    assert date(2016, 12, 31) in _fy(built)
    assert date(2016, 12, 30) not in _fy(built)


def test_a_report_s_own_figures_outrank_another_filing_s() -> None:
    """The fallback is for a report with no facts of its own. Where the report states its year
    ending on SEC's date, a later filing's comparative a day away does not move it."""
    reports = [
        fiscal.Report("f15", "20-F", date(2015, 12, 31), "annual"),
        fiscal.Report("f16", "20-F", date(2016, 12, 30), "annual"),
        fiscal.Report("f17", "20-F", date(2017, 12, 31), "annual"),
    ]
    spans = [
        fiscal.Span("f15", "20-F", date(2015, 1, 1), date(2015, 12, 31), 40),
        fiscal.Span("f16", "20-F", date(2016, 1, 1), date(2016, 12, 30), 40),
        fiscal.Span("f17", "20-F", date(2017, 1, 1), date(2017, 12, 31), 40),
        fiscal.Span("f17", "20-F", date(2016, 1, 1), date(2016, 12, 31), 90),
    ]
    built = fiscal.calendar_from_sec(reports, {}, spans)
    assert date(2016, 12, 30) in _fy(built)


def test_a_quarter_ends_where_its_figures_end() -> None:
    """A 10-Q dated 2011-09-30 whose facts end 2011-10-01 is the quarter ending 2011-10-01."""
    built = _calendar(
        [("a10", "2010-12-31", "2010-12-31", 40), ("a11", "2011-12-31", "2011-12-31", 40)],
        spans=[fiscal.Span("q3", "10-Q", date(2011, 7, 3), date(2011, 10, 1), 30)],
        interim=[("q3", "2011-09-30")],
    )
    quarters = [p for p in built.periods if p.fiscal_period == "Q3" and p.is_observed]
    assert [q.period_end for q in quarters if q.period_end.year == 2011] == [date(2011, 10, 1)]


def test_a_shell_s_first_report_is_the_business_s_year_when_later_reports_state_it() -> None:
    """SoFi's CIK began as a SPAC: its own 10-K for 2020 covers 2020-07-10 to 12-31. The 10-Ks for
    2021 and 2022 state the operating company's full 2020, which the calendar refused as the
    shell's transition."""
    built = _calendar(
        [
            ("shell", "2020-12-31", "2020-12-31", 0),
            ("co21", "2021-12-31", "2021-12-31", 150),
            ("co22", "2022-12-31", "2022-12-31", 150),
        ],
        spans=[
            fiscal.Span("shell", "10-K", date(2020, 7, 10), date(2020, 12, 31), 30),
            fiscal.Span("co21", "10-K", date(2020, 1, 1), date(2020, 12, 31), 140),
            fiscal.Span("co22", "10-K", date(2021, 1, 1), date(2021, 12, 31), 140),
        ],
    )
    year = _fy(built)[date(2020, 12, 31)]
    assert (year.fiscal_period, year.period_start) == ("FY", date(2020, 1, 1))
    assert built.stats["first_report_is_a_year"] == 1


def test_a_transition_between_two_years_stays_a_transition() -> None:
    """A year-end change: a June year, then a 10-KT from July to December 2019. A later report's
    twelve months ending 2019-12-31 do not make the transition a year: its months are its own."""
    reports = [
        fiscal.Report("fy19", "10-K", date(2019, 6, 30), "annual"),
        fiscal.Report("t19", "10-KT", date(2019, 12, 31), "transition"),
        fiscal.Report("fy20", "10-K", date(2020, 12, 31), "annual"),
    ]
    spans = [
        fiscal.Span("fy19", "10-K", date(2018, 7, 1), date(2019, 6, 30), 40),
        fiscal.Span("t19", "10-KT", date(2019, 7, 1), date(2019, 12, 31), 40),
        fiscal.Span("fy20", "10-K", date(2020, 1, 1), date(2020, 12, 31), 40),
        fiscal.Span("fy20", "10-K", date(2019, 1, 1), date(2019, 12, 31), 30),
    ]
    built = fiscal.calendar_from_sec(reports, {}, spans)
    assert _fy(built)[date(2019, 12, 31)].fiscal_period == "T"
    assert built.stats["first_report_is_a_year"] == 0


# --- a successor preceded by its predecessor (muffin-ingest#231) ---------------------------------


def _year(acc: str, form: str, end: date, *, fy: int) -> tuple[fiscal.Report, fiscal.Span]:
    return (
        fiscal.Report(acc, form, end, "annual"),
        fiscal.Span(acc, form, date(end.year, 1, 1), end, 40),
    )


#: Sohu's succession: the successor's first report is its 20-F for 2018.
BEFORE = date(2018, 5, 1)


def _sohu() -> tuple[fiscal.Calendar, fiscal.Calendar]:
    """Sohu's shape, measured 2026-12-05: the predecessor filed 10-Ks and 10-Qs to the succession
    in 2018; the successor files 20-Fs, whose first states 2016 and 2017 as comparatives."""
    pre_reports, pre_spans, labels = [], [], {}
    for y in range(2013, 2018):
        r, s = _year(f"k{y}", "10-K", date(y, 12, 31), fy=y)
        pre_reports.append(r)
        pre_spans.append(s)
        labels[f"k{y}"] = fiscal.FilingLabel(y, "FY")
        for q, (m, d) in enumerate(((3, 31), (6, 30), (9, 30)), start=1):
            if y == 2017 and q > 1:
                continue
            acc = f"q{y}{q}"
            pre_reports.append(fiscal.Report(acc, "10-Q", date(y, m, d), "interim"))
            pre_spans.append(fiscal.Span(acc, "10-Q", date(y, m - 2, 1), date(y, m, d), 30))
    own_reports, own_spans = [], []
    for y in (2018, 2019, 2020):
        r, s = _year(f"f{y}", "20-F", date(y, 12, 31), fy=y)
        own_reports.append(r)
        own_spans.append(s)
        labels[f"f{y}"] = fiscal.FilingLabel(y, "FY")
    own_spans += [
        fiscal.Span("f2018", "20-F", date(2016, 1, 1), date(2016, 12, 31), 30),
        fiscal.Span("f2018", "20-F", date(2017, 1, 1), date(2017, 12, 31), 30),
    ]
    own_labels = {a: v for a, v in labels.items() if a.startswith("f")}
    own = fiscal.calendar_from_sec(own_reports, own_labels, own_spans)
    chained = fiscal.calendar_from_sec(
        [*pre_reports, *own_reports], labels, [*own_spans, *pre_spans]
    )
    return own, chained


def _key(p: fiscal.Period) -> tuple[object, ...]:
    return (p.fiscal_year, p.fiscal_period, p.period_start, p.period_end, p.is_canonical)


def test_a_predecessor_never_changes_the_successor_s_own_periods() -> None:
    """Read together, the predecessor's 10-Qs made Sohu a quarterly filer, so its 20-F years lost
    the quarters and halves computed for a filer with no 10-Q, and their statements were retracted.
    The successor's own calendar is kept whole."""
    own, chained = _sohu()
    assert any(p.fiscal_period == "H1" and p.fiscal_year == 2019 for p in own.periods)
    assert not any(p.fiscal_period == "H1" and p.fiscal_year == 2019 for p in chained.periods)
    merged = fiscal.preceded_by(own, chained, before=BEFORE)
    shift = len(merged.regimes) - len(own.regimes)
    assert shift >= 1
    mine = [p for p in merged.periods if p.regime > shift]
    assert sorted(map(_key, mine)) == sorted(map(_key, own.periods))
    assert [p.regime - shift for p in mine] == [p.regime for p in own.periods]


def test_the_predecessor_adds_its_whole_years_before_the_successor_s_first() -> None:
    own, chained = _sohu()
    merged = fiscal.preceded_by(own, chained, before=BEFORE)
    boundary = min(p.period_start for p in own.periods)
    assert boundary == date(2016, 1, 1)
    taken = [p for p in merged.periods if p.period_end < boundary]
    assert {p.fiscal_year for p in taken if p.fiscal_period == "FY"} == {2013, 2014, 2015}
    # Its observed quarters come with each year, and nothing of 2016 or later is the predecessor's.
    q = {(p.fiscal_year, p.fiscal_period) for p in taken if p.fiscal_period.startswith("Q")}
    assert {(2015, "Q1"), (2015, "Q2"), (2015, "Q3")} <= q
    assert all(p.period_start < boundary for p in taken)
    assert merged.stats["chain_years_taken"] == 3


def test_the_predecessor_s_regimes_come_first_and_are_closed() -> None:
    own, chained = _sohu()
    merged = fiscal.preceded_by(own, chained, before=BEFORE)
    shift = len(merged.regimes) - len(own.regimes)
    assert [r.regime for r in merged.regimes] == list(range(1, len(merged.regimes) + 1))
    first, successor = merged.regimes[shift - 1], merged.regimes[shift]
    assert first.last_year_end == date(2015, 12, 31)
    assert first.last_year_end >= first.first_year_end
    assert successor.change_kind == "successor"
    assert merged.regimes[0].change_kind == "initial"
    assert merged.regimes[-1].last_year_end is None
    regimes = {r.regime for r in merged.regimes}
    assert all(p.regime in regimes for p in merged.periods)


def test_a_year_straddling_the_successor_s_first_period_is_not_taken() -> None:
    """A June year ending after the successor's first December year begins: its quarters before
    the boundary would sit beside the successor's year under one label."""
    own = fiscal.Calendar(
        [fiscal.Regime(1, 12, 31, False, None, date(2020, 12, 31), None, "initial")],
        [fiscal.Period(1, 2020, "FY", date(2020, 1, 1), date(2020, 12, 31), True, True)],
    )
    chained = fiscal.Calendar(
        [fiscal.Regime(1, 6, 30, False, None, date(2019, 6, 30), None, "initial")],
        [
            fiscal.Period(1, 2019, "FY", date(2018, 7, 1), date(2019, 6, 30), True, True),
            fiscal.Period(1, 2020, "Q1", date(2019, 7, 1), date(2019, 9, 30), True, True),
            fiscal.Period(1, 2020, "Q2", date(2019, 10, 1), date(2019, 12, 31), True, True),
            fiscal.Period(1, 2020, "FY", date(2019, 7, 1), date(2020, 6, 30), True, True),
        ],
    )
    merged = fiscal.preceded_by(own, chained, before=BEFORE)
    assert {(p.fiscal_year, p.fiscal_period) for p in merged.periods if p.regime == 1} == {
        (2019, "FY")
    }
    assert merged.regimes[0].last_year_end == date(2019, 6, 30)


def test_a_taken_label_the_successor_also_holds_is_superseded() -> None:
    """One canonical period per label (the partial unique index): the successor's wins."""
    own = fiscal.Calendar(
        [fiscal.Regime(1, 12, 31, False, None, date(2020, 12, 31), None, "initial")],
        [fiscal.Period(1, 2020, "FY", date(2020, 1, 1), date(2020, 12, 31), True, True)],
    )
    chained = fiscal.Calendar(
        [fiscal.Regime(1, 3, 31, False, None, date(2019, 3, 31), None, "initial")],
        [
            fiscal.Period(1, 2019, "FY", date(2018, 4, 1), date(2019, 3, 31), True, True),
            fiscal.Period(1, 2020, "FY", date(2019, 4, 1), date(2019, 12, 31), True, True),
        ],
    )
    merged = fiscal.preceded_by(own, chained, before=BEFORE)
    canonical = Counter((p.fiscal_year, p.fiscal_period) for p in merged.periods if p.is_canonical)
    assert canonical == {(2019, "FY"): 1, (2020, "FY"): 1}
    assert merged.stats["chain_periods_superseded"] == 1


def test_a_successor_with_no_calendar_of_its_own_takes_the_chain_s() -> None:
    """ExxonMobil's new CIK has one 10-Q and no annual report."""
    _, chained = _sohu()
    assert fiscal.preceded_by(fiscal.Calendar([], []), chained, before=BEFORE) is chained


def _alphabet() -> tuple[fiscal.Calendar, fiscal.Calendar]:
    """Alphabet's shape: Google filed to the second quarter of 2015; Alphabet's first 10-Q is the
    third quarter, and its first 10-K states 2013 and 2014 as comparatives."""
    google, spans, labels = [], [], {}
    for y in (2011, 2012, 2013, 2014):
        r, s = _year(f"g{y}", "10-K", date(y, 12, 31), fy=y)
        google.append(r)
        spans.append(s)
        labels[f"g{y}"] = fiscal.FilingLabel(y, "FY")
    for y, quarters in ((2011, 3), (2012, 3), (2013, 3), (2014, 3), (2015, 2)):
        for q, (m, d) in enumerate(((3, 31), (6, 30), (9, 30))[:quarters], start=1):
            acc = f"gq{y}{q}"
            google.append(fiscal.Report(acc, "10-Q", date(y, m, d), "interim"))
            spans.append(fiscal.Span(acc, "10-Q", date(y, m - 2, 1), date(y, m, d), 30))
    own_reports = [
        fiscal.Report("a2015", "10-K", date(2015, 12, 31), "annual"),
        fiscal.Report("aq3", "10-Q", date(2015, 9, 30), "interim"),
    ]
    own_spans = [
        fiscal.Span("a2015", "10-K", date(y, 1, 1), date(y, 12, 31), 40) for y in (2013, 2014, 2015)
    ] + [fiscal.Span("aq3", "10-Q", date(2015, 7, 1), date(2015, 9, 30), 30)]
    own_labels = {"a2015": fiscal.FilingLabel(2015, "FY")}
    own = fiscal.calendar_from_sec(own_reports, own_labels, own_spans)
    chained = fiscal.calendar_from_sec(
        [*google, *own_reports], {**labels, **own_labels}, [*own_spans, *spans]
    )
    return own, chained


def test_the_predecessor_s_quarters_fill_the_successor_s_first_year() -> None:
    own, chained = _alphabet()
    assert not any(p.fiscal_year == 2015 and p.fiscal_period == "Q1" for p in own.periods)
    merged = fiscal.preceded_by(own, chained, before=date(2015, 10, 2))
    filled = [
        p for p in merged.periods if p.fiscal_year == 2015 and p.fiscal_period in ("Q1", "Q2")
    ]
    assert sorted((p.fiscal_period, p.period_end, p.is_canonical) for p in filled) == [
        ("Q1", date(2015, 3, 31), True),
        ("Q2", date(2015, 6, 30), True),
    ]
    year = next(p for p in merged.periods if p.fiscal_year == 2015 and p.fiscal_period == "FY")
    assert {p.regime for p in filled} == {year.regime}
    assert merged.stats["chain_interim_periods_filled"] == 2
    # The successor's own periods are all there, and one canonical period per label.
    canonical = Counter((p.fiscal_year, p.fiscal_period) for p in merged.periods if p.is_canonical)
    assert max(canonical.values()) == 1
    assert len(merged.periods) == len(own.periods) + 2 + sum(
        1 for p in merged.periods if p.period_end < min(q.period_start for q in own.periods)
    )


def test_a_quarter_after_the_succession_is_not_filled() -> None:
    own, chained = _alphabet()
    merged = fiscal.preceded_by(own, chained, before=date(2015, 5, 1))
    assert {
        p.fiscal_period
        for p in merged.periods
        if p.fiscal_year == 2015 and p.fiscal_period[0] == "Q"
    } == {"Q1", "Q3", "Q4"}


def test_a_quarter_of_a_year_starting_elsewhere_is_not_filled() -> None:
    """A June-year predecessor's quarter inside a December-year successor would take a number its
    position in the successor's year does not give it."""
    own = fiscal.Calendar(
        [fiscal.Regime(1, 12, 31, False, None, date(2020, 12, 31), None, "initial")],
        [fiscal.Period(1, 2020, "FY", date(2020, 1, 1), date(2020, 12, 31), True, True)],
    )
    chained = fiscal.Calendar(
        [fiscal.Regime(1, 6, 30, False, None, date(2020, 6, 30), None, "initial")],
        [
            fiscal.Period(1, 2020, "FY", date(2019, 7, 1), date(2020, 6, 30), True, True),
            fiscal.Period(1, 2020, "Q3", date(2020, 1, 1), date(2020, 3, 31), True, True),
        ],
    )
    merged = fiscal.preceded_by(own, chained, before=date(2021, 1, 1))
    assert [(p.fiscal_year, p.fiscal_period) for p in merged.periods] == [(2020, "FY")]
