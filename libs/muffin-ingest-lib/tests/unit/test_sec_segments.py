"""SEC's segment lane: the queue, the raw rows, and what raw holds for a filing."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest

from muffin_ingest.facets import sec_segments, segments
from muffin_ingest.facets.segments import ConceptSpec, SegmentFact, Vocabulary
from muffin_ingest.providers.documents import Document
from muffin_ingest.providers.sec_edgar import InstanceFetch, SecAnswer

from .test_segments import AXES, BIZ, CONCEPTS, YEAR, fact, instance

ACCESSION = "0000320193-26-000020"


def _answer(url: str, body: bytes, status: int = 200, at: str = "2026-11-10T12:00:00") -> SecAnswer:
    fetched = datetime.fromisoformat(at).replace(tzinfo=UTC)
    return SecAnswer(Document(url, body, "text/xml", fetched), status)


def _fetch(outcome: str, *documents: tuple[str, SecAnswer]) -> InstanceFetch:
    return InstanceFetch(tuple(documents), "x-20260627_htm.xml", outcome)  # type: ignore[arg-type]


class Cursor:
    def __init__(self, answers: list[list[tuple[Any, ...]]], calls: list[tuple[str, Any]]) -> None:
        self.answers, self.calls = answers, calls
        self.rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        self.calls.append((" ".join(sql.split()), params))
        self.rows = self.answers.pop(0) if self.answers else []

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.rows[0] if self.rows else None


class Conn:
    def __init__(self, *answers: list[tuple[Any, ...]]) -> None:
        self.answers = list(answers)
        self.calls: list[tuple[str, Any]] = []

    def cursor(self) -> Cursor:
        return Cursor(self.answers, self.calls)


# ── the queue ──────────────────────────────────────────────────────────────────────────────────


def test_a_filing_is_due_only_as_an_xbrl_accounts_form_of_an_equity_unread_at_this_version() -> (
    None
):
    """The predicate is one piece of SQL shared by the sensor, both stages and the check, so the
    four cannot disagree about what is left."""
    for sql in (sec_segments.DUE_BY_FILER, sec_segments.FILINGS, sec_segments.UNREAD):
        text = " ".join(sql.split())
        assert "f.is_xbrl" in text
        assert "s.security_type_code = 'equity'" in text
        # THE REGULATOR IS ON THE FORM, never the filing's `source_code`, which names the lane that
        # wrote the row (`sec-submissions`) and would match nothing.
        assert "where source_code = 'sec' and carries_segments" in text
        assert "f.source_code" not in text
        assert "f.segments_parsed_at is null" in text
        # SEC'S OWN VERSION, never the highest of all regulators': a bump for one reader re-queues
        # that regulator's filings and no other's (Phase 6c decision 4).
        assert (
            "coalesce(f.segments_parser_version, 0) < (select p.version from market.segment_parser "
            "p where p.regulator = 'sec')" in text
        )
        assert "max(version)" not in text
        # A FILING'S SECURITIES ARE ITS FILER'S HOLDERS, never `security.cik`: a listing an issuer
        # link maps onto the filer has no CIK and must still be read for (Phase 6c decision 1).
        assert (
            "join market.security_filer holder on holder.security_id = f.security_id "
            "and holder.source_code = 'sec'" in text
        )
        assert "s.cik" not in text
    assert "filter (where f.filing_date >= current_date - 14)" in " ".join(
        sec_segments.DUE_BY_FILER.split()
    )


def test_each_regulator_s_queue_compares_against_its_own_parser_version() -> None:
    """A regulator's due predicate names that regulator and no other, so a bump of one row moves
    only its queue."""
    from muffin_ingest.facets import cninfo, dart, nse

    for module in (sec_segments, cninfo, dart, nse):
        text = " ".join(module._UNREAD.split())
        assert f"where p.regulator = '{module.REGULATOR}'" in text, module.__name__
        others = {m.REGULATOR for m in (sec_segments, cninfo, dart, nse)} - {module.REGULATOR}
        assert not any(f"'{o}'" in text for o in others), module.__name__


def test_filings_come_oldest_first_with_the_securities_to_write_them_for() -> None:
    both = ["s-goog", "s-googl"]
    conn = Conn(
        [
            (320193, "0000320193-26-000020", date(2026, 7, 31), ["s-goog"], both),
            (320193, "0000320193-25-000079", date(2025, 8, 1), both, both),
            # Named and not due: every security holding it is written.
            (320193, "0000320193-24-000081", date(2024, 8, 2), None, both),
        ]
    )
    found = sec_segments.filings(conn, [320193], ["0000320193-24-000081"])[320193]

    assert [f.accession[11:13] for f in found] == ["24", "25", "26"]
    assert [f.due for f in found] == [False, True, True]
    assert found[0].security_ids == ("s-goog", "s-googl")
    assert found[2].security_ids == ("s-goog",), "a share class already read is not rewritten"
    sql, params = conn.calls[0]
    assert params == ([320193], ["0000320193-24-000081"])
    assert "having bool_or(" in sql and "or f.accession_number = any(%s)" in sql


def test_no_filers_asks_nothing() -> None:
    conn = Conn()
    assert sec_segments.filings(conn, []) == {}
    assert conn.calls == []


def test_due_by_filer_and_what_is_unread() -> None:
    assert sec_segments.due_by_filer(Conn([(320193, 2, 1), (1652044, 1, None)])) == {
        320193: sec_segments.Due(2, 1),
        1652044: sec_segments.Due(1, 0),
    }
    conn = Conn([(3, 2, date(2026, 11, 3), 41)])
    assert sec_segments.unread(conn, 1) == sec_segments.Unread(3, 2, date(2026, 11, 3), 41)
    assert conn.calls[0][1] == {"days": 1}
    assert sec_segments.unread(Conn([]), 1) == sec_segments.Unread(0, 0, None, 0)


def test_a_filing_never_read_is_judged_from_when_we_held_it_not_from_its_filing_date() -> None:
    """Friday's filings are written on Monday, three days old by their own date. A clock on
    `filing_date` would call them late the moment they arrive, in every run of Monday's wave."""
    text = " ".join(sec_segments.UNREAD.split())
    never = "f.segments_parsed_at is null and f.as_of <= now() - make_interval(days => %(days)s)"
    assert text.count(f"filter (where {never})") == 3
    assert "filing_date <=" not in text and "current_date" not in text
    # A filing read by an older parser version is counted apart, whatever its age.
    assert (
        "count(distinct f.accession_number) filter (where f.segments_parsed_at is not null)" in text
    )


# ── raw ────────────────────────────────────────────────────────────────────────────────────────


def test_raw_keeps_every_document_whole_and_adds_only_the_declared_columns() -> None:
    index = _answer("https://www.sec.gov/x/index.json", b'{"directory": {}}')
    instance = _answer("https://www.sec.gov/x/x-20260627_htm.xml", b"<xbrl>\xff</xbrl>")
    rows = sec_segments.raw_rows(
        _fetch("answered", ("index_json", index), ("instance", instance)),
        accession=ACCESSION,
        run_id="run-1",
    )
    assert [r["document"] for r in rows] == ["index_json", "instance"]
    assert rows[1]["body"] == b"<xbrl>\xff</xbrl>" and rows[1]["sha256"] == instance.document.sha256
    assert {r["outcome"] for r in rows} == {"answered"}
    added = set(rows[0]) - set(index.document.as_row("run-1"))
    assert added == set(sec_segments.CONTEXT_COLUMNS)
    assert all(set(sec_segments.MERGE_ON) <= set(r) for r in rows)


def _stored(
    document: str, outcome: str | None, *, run: str, at: str, body: bytes = b""
) -> dict[str, Any]:
    return {
        "accession": ACCESSION,
        "document": document,
        "http_status": 200,
        "outcome": outcome,
        "run_id": run,
        "fetched_at": at,
        "body": body,
    }


def test_the_newest_finished_fetch_decides_and_its_own_instance_is_the_body() -> None:
    rows = [
        _stored("index_json", "answered", run="r1", at="2026-11-10T12:00:00"),
        _stored("instance", "answered", run="r1", at="2026-11-10T12:00:01", body=b"<xbrl/>"),
    ]
    got = sec_segments.finished(rows)
    assert got == sec_segments.Finished("answered", "2026-11-10T12:00:01", "r1")
    assert sec_segments.instance_body(rows, got) == b"<xbrl/>"
    assert sec_segments.held_accessions(rows) == {ACCESSION}
    # The outcome needs no body: stage 2 asks it of every filing before reading a megabyte.
    light = [{k: v for k, v in r.items() if k != "body"} for r in rows]
    assert sec_segments.finished(light) == got
    assert sec_segments.instance_body(light, got) is None


@pytest.mark.parametrize("outcome", ["absent", "too_large"])
def test_a_fetch_that_ended_without_an_instance_has_no_body(outcome: str) -> None:
    rows = [_stored("index_json", outcome, run="r1", at="2026-11-10T12:00:00")]
    got = sec_segments.finished(rows)
    assert got is not None and got.outcome == outcome
    assert sec_segments.instance_body(rows, got) is None


def test_a_later_fetch_that_found_no_instance_does_not_use_an_older_one() -> None:
    """A re-fetch replaces the same document of the same filing and cannot remove the instance row
    an earlier fetch wrote. Taking any stored instance would parse a document the newest fetch
    says is not there."""
    merged = [
        _stored("instance", "answered", run="r1", at="2026-11-01T12:00:01", body=b"<old/>"),
        # The merge keeps one row per (accession, document): r2's index_json replaced r1's.
        _stored("index_json", "absent", run="r2", at="2026-11-10T12:00:00"),
        _stored("index_html", "absent", run="r2", at="2026-11-10T12:00:01"),
    ]
    got = sec_segments.finished(merged)
    assert got is not None and got.outcome == "absent"
    assert sec_segments.instance_body(merged, got) is None


def test_an_answered_fetch_never_reads_another_run_s_instance() -> None:
    torn = [
        _stored("index_json", "answered", run="r2", at="2026-11-10T12:00:00"),
        _stored("instance", "answered", run="r1", at="2026-11-01T12:00:00", body=b"<old/>"),
    ]
    got = sec_segments.finished(torn)
    assert got is not None and got.run_id == "r2"
    assert sec_segments.instance_body(torn, got) is None


def test_rows_with_no_finished_fetch_are_not_held() -> None:
    assert sec_segments.finished([]) is None
    unfinished = [_stored("index_json", None, run="r1", at="2026-11-10T12:00:00")]
    assert sec_segments.finished(unfinished) is None
    assert sec_segments.held_accessions(unfinished) == set()


# ── the rows written, and the control tables ───────────────────────────────────────────────────


IPHONE = SegmentFact(
    axis="srt:ProductOrServiceAxis",
    member_code="aapl:IPhoneMember",
    metric_code="revenue",
    period_type="quarter",
    period_start="2026-03-29",
    period_ending="2026-06-27",
    value=44582000000.0,
    currency="USD",
    parent_axis=None,
    parent_member=None,
    reconciled_to=94036000000.0,
    partition_id=1,
)


def test_segment_rows_carry_the_key_the_filing_and_exact_numbers() -> None:
    cell = replace(
        IPHONE,
        member_code="goog:SearchMember",
        parent_axis="us-gaap:StatementBusinessSegmentsAxis",
        parent_member="goog:ServicesMember",
        value=0.1 + 0.2,
        reconciled_to=None,
        partition_id=0,
    )
    rows, stats = segments.segment_rows(
        [IPHONE, cell, replace(IPHONE, member_code="x:KronerMember", currency="DKK")],
        security_id="s1",
        accession=ACCESSION,
        source=sec_segments.SOURCE,
        as_of="2026-11-10T12:00:01",
        known_currencies={"USD"},
    )
    assert len(rows) == 2 and stats == {"placed": 1, "unplaced": 1, "currency_unknown": 1}
    flat, nested = rows
    assert set(flat) == {*segments.SEGMENT_KEY, *segments.SEGMENT_UPDATE}
    assert (flat["parent_key"], nested["parent_key"]) == ("", "goog:ServicesMember")
    assert flat["value"] == 44582000000 and isinstance(flat["value"], int)
    # 0.1 + 0.2 as JavaScript serialised it, not as float8 -> numeric rounds it (0.3).
    assert nested["value"] == Decimal("0.30000000000000004")
    assert flat["reconciled_to"] == 94036000000 and nested["reconciled_to"] is None
    assert flat["accession_number"] == ACCESSION and flat["source_code"] == "sec-segments"


def test_the_vocabulary_is_read_ordered_and_refuses_an_empty_control_table() -> None:
    axes = [("srt:ProductOrServiceAxis", "product", 100, None)]
    concepts = [("revenue", "Revenues", 100, None, None)]
    roles = [("us-gaap:AllOtherSegmentsMember", "residual")]
    fallback = [
        ("revenue", "RevenuesNetOfInterestExpense", 60, None, None),
        ("total_income", "GrossProfit", 61, 6000, 6099),
    ]
    places = [("country:US",), ("srt:EuropeMember",)]
    conn = Conn(axes, concepts, fallback, places, roles, [(20,)])
    got = segments.vocabulary(conn, "dart")
    assert got.parser_version == 20
    assert got.axes[0].axis == "srt:ProductOrServiceAxis" and got.axes[0].required_member is None
    assert got.concepts[0].concept == "Revenues" and got.roles[0].role == "residual"
    # THE GLOBAL CONCEPTS PLUS THIS REGULATOR'S OWN NON-FALLBACK ROWS; its fallback rows apart.
    metrics = list(segments.SEGMENT_METRICS)
    assert "total_income" in metrics
    assert conn.calls[1][1] == (metrics, "dart", metrics, "dart", metrics)
    assert "from market.segment_total_concept where regulator = %s" in conn.calls[1][0]
    assert "and not fallback" in conn.calls[1][0]
    # AN INDUSTRY-SCOPED ROW IS NEVER MERGED INTO THE UNSCOPED ONES, which would lose its scope.
    assert "and sic_from is null" in conn.calls[1][0]
    assert "and sic_from is not null" in conn.calls[1][0]
    assert conn.calls[2][1] == ("dart", metrics) and "and fallback order by" in conn.calls[2][0]
    assert [c.concept for c in got.fallback_concepts] == [
        "RevenuesNetOfInterestExpense",
        "GrossProfit",
    ]
    assert got.fallback_concepts[1].sic_from == 6000 and got.fallback_concepts[1].sic_to == 6099
    assert all(c.concept != "RevenuesNetOfInterestExpense" for c in got.concepts)
    assert "where kind = 'geography'" in conn.calls[3][0]
    assert got.geography == frozenset({"country:US", "srt:EuropeMember"})
    assert conn.calls[5] == (
        "select version from market.segment_parser where regulator = %s",
        ("dart",),
    )
    assert all("order by" in sql for sql, _ in conn.calls[:5])

    with pytest.raises(segments.VocabularyEmpty, match="segment_axis"):
        segments.vocabulary(Conn([], concepts, [], [], roles, [(20,)]), "sec")
    with pytest.raises(segments.VocabularyEmpty, match="xbrl_concept"):
        segments.vocabulary(Conn(axes, [], [], [], roles, [(20,)]), "sec")
    # A REGULATOR WITH NO PARSER ROW IS REFUSED, never stamped with a made-up version.
    with pytest.raises(segments.VocabularyEmpty, match="no row for edinet"):
        segments.vocabulary(Conn(axes, concepts, [], [], [], []), "edinet")


def test_two_regulators_reads_what_it_found_and_an_empty_answer() -> None:
    found = segments.two_regulators(Conn([(2, 1, ["s 2025-12-31 dart+sec-segments"])]))
    assert found == segments.TwoRegulators(2, 1, ("s 2025-12-31 dart+sec-segments",))
    assert segments.two_regulators(Conn([(0, 0, None)])) == segments.TwoRegulators(0, 0, ())
    text = " ".join(segments.TWO_REGULATORS.split())
    assert "partition_id > 0" in text and "parent_member is null" in text
    assert "having min(g.source_code) <> max(g.source_code)" in text
    assert "distinct g.source_code" not in text  # it sorts every row: two minutes at 5.4 M


# ── A US bank's total income ───────────────────────────────────────────────────────────────────

NII = "InterestIncomeExpenseNet"
NONINTEREST = "NoninterestIncome"
OPS_COLUMN = {"srt:ConsolidationItemsAxis": "us-gaap:OperatingSegmentsMember"}
BANK = 6021


def _bank(
    lines: dict[str, tuple[float, float]],
    nii: float,
    noninterest: float,
    also: Sequence[dict[str, Any]] = (),
) -> str:
    return instance(
        [
            *also,
            fact(NII, nii, **YEAR),
            fact(NONINTEREST, noninterest, **YEAR),
            # The external column states only one of the two halves, so nothing is built from it.
            *(fact(NII, 1, {BIZ: m}, **YEAR) for m in lines),
            *(fact(NII, a, {BIZ: m, **OPS_COLUMN}, **YEAR) for m, (a, _) in lines.items()),
            *(fact(NONINTEREST, b, {BIZ: m, **OPS_COLUMN}, **YEAR) for m, (_, b) in lines.items()),
        ]
    )


TRUIST: dict[str, tuple[float, float]] = {
    "tfc:ConsumerAndSmallBusinessBankingMember": (9584, 2073),
    "tfc:WholesaleBankingMember": (6660, 4164),
    "tfc:OtherTreasuryCorporateMember": (-1821, -341),
}


def test_a_us_bank_s_segments_are_its_net_interest_and_noninterest_income() -> None:
    # Truist FY2025 (0000092230-26-000030, USD m): it tags no total of the two by segment.
    xml = _bank(TRUIST, 14423, 5896)
    vocabulary = Vocabulary(tuple(AXES), tuple(CONCEPTS), (), 20)
    base = segments.segment_facts(xml, vocabulary, BANK)
    assert not segments.places_a_split(base)
    facts, built = sec_segments.with_bank_total_income(xml, vocabulary, BANK, base)
    placed = {f.member_code: f.value for f in facts if f.partition_id == 1}
    assert built and placed == {m: a + b for m, (a, b) in TRUIST.items()}
    assert {(f.metric_code, f.reconciled_to, f.computed) for f in facts if f.partition_id == 1} == {
        ("total_income", 20319, True)
    }


def test_a_bank_s_computed_income_leaves_the_splits_it_had() -> None:
    # Capital One Q3 2011 (0001193125-11-300062): goodwill is complete in three segments, and only
    # one of them is a line of its income, which has more lines.
    end = YEAR["end"]
    goodwill = {"cof:CardMember": 4692, "cof:ConsumerMember": 4583, "cof:CommercialMember": 4318}
    lines: dict[str, tuple[float, float]] = {
        "cof:CardMember": (8000, 2600),
        "cof:ConsumerBankingMember": (4200, 720),
        "cof:CommercialBankingMember": (1300, 280),
        "cof:OtherMember": (-200, -66),
        "cof:ReconciliationMember": (10, 5),
    }
    held = [
        fact("Goodwill", 13593, instant=end),
        *(fact("Goodwill", v, {BIZ: m}, instant=end) for m, v in goodwill.items()),
    ]
    xml = _bank(lines, 13310, 3539, held)
    concepts = (*CONCEPTS, ConceptSpec("goodwill", "Goodwill", 100))
    vocabulary = Vocabulary(tuple(AXES), concepts, (), 20)
    base = segments.segment_facts(xml, vocabulary, BANK)
    facts, built = sec_segments.with_bank_total_income(xml, vocabulary, BANK, base)
    placed = {(f.metric_code, f.member_code): f.value for f in facts if f.partition_id == 1}
    assert built and placed == {
        **{("total_income", m): a + b for m, (a, b) in lines.items()},
        **{("goodwill", m): v for m, v in goodwill.items()},
    }


def test_a_bank_whose_segments_leave_part_of_it_out_has_no_total_income_split() -> None:
    # First Citizens FY2025: its three segments are 8,973 m of 9,541 m, the rest untagged. Ours
    # is a sum of the filing's figures, and is served only where it adds up.
    lines: dict[str, tuple[float, float]] = {
        "x:GeneralMember": (3299, 664),
        "x:CommercialMember": (3205, 1125),
        "x:RailMember": (-213, 893),
    }
    xml = _bank(lines, 6814, 2727)
    vocabulary = Vocabulary(tuple(AXES), tuple(CONCEPTS), (), 20)
    base = segments.segment_facts(xml, vocabulary, BANK)
    assert sec_segments.with_bank_total_income(xml, vocabulary, BANK, base) == (base, False)


def test_a_bank_of_one_segment_has_no_split_to_compute() -> None:
    # Synchrony FY2025: one segment, which is the bank. SouthState's second states nothing.
    vocabulary = Vocabulary(tuple(AXES), tuple(CONCEPTS), (), 20)
    for lines in ({"x:OnlyMember": (14, 5)}, {"x:BankMember": (14, 5), "x:OtherMember": (0, 0)}):
        xml = _bank(dict(lines), 14, 5)
        base = segments.segment_facts(xml, vocabulary, BANK)
        assert sec_segments.with_bank_total_income(xml, vocabulary, BANK, base) == (base, False)


def test_only_a_bank_without_a_split_is_given_one() -> None:
    vocabulary = Vocabulary(tuple(AXES), tuple(CONCEPTS), (), 20)
    xml = _bank(TRUIST, 14423, 5896)
    base = segments.segment_facts(xml, vocabulary, 2834)
    assert sec_segments.with_bank_total_income(xml, vocabulary, 2834, base) == (base, False)
    assert sec_segments.with_bank_total_income(xml, vocabulary, None, base) == (base, False)
    # A bank whose filing already places a split keeps exactly what it placed.
    split = [
        SegmentFact(
            BIZ,
            "x:AMember",
            "revenue",
            "annual",
            "2025-01-01",
            "2025-12-31",
            1.0,
            "USD",
            None,
            None,
            1.0,
            1,
        )
    ]
    assert sec_segments.with_bank_total_income(xml, vocabulary, BANK, split) == (split, False)
