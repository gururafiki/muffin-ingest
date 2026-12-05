"""A successor issuer's earlier CIK, over ExxonMobil's succession as SEC served it on 2026-12-05."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from muffin_ingest.facets import sec_succession as s

FIXTURES = Path(__file__).parents[1] / "fixtures" / "sec" / "succession"
SEARCH = (FIXTURES / "deregistrations_2026-06-26_2026-08-05.trimmed.json").read_bytes()
INDEX = (FIXTURES / "index_0001193125-26-291990_8k12b.htm").read_bytes()
DOCUMENT = (FIXTURES / "8k12b_0001193125-26-291990.trimmed.htm").read_bytes()
NEW_FACTS = (FIXTURES / "companyfacts_CIK0002115436.trimmed.json").read_bytes()
OLD_FACTS = (FIXTURES / "companyfacts_CIK0000034088.trimmed.json").read_bytes()
XOM, XOM_OLD, NYSE = 2115436, 34088, 876661
SUCCESSION = date(2026, 7, 1)


def test_a_form_25_names_the_issuer_and_not_the_exchange() -> None:
    """Exxon's 25-NSE lists Exxon and the NYSE; the NYSE is the venue, not a predecessor."""
    found = s.hits(SEARCH)
    exxon = [h for h in found if h.cik == XOM_OLD]
    assert exxon and exxon[0].name == "EXXON MOBIL CORP" and exxon[0].tickers == ("XOM",)
    assert NYSE not in {h.cik for h in found}
    assert s.total(SEARCH) == 211


def test_the_predecessor_is_the_hit_the_8k12b_names() -> None:
    text = s.document_text(DOCUMENT)
    assert s.candidates(s.hits(SEARCH), successor_cik=XOM, text=text, tickers=["XOM"]) == {
        XOM_OLD: "EXXON MOBIL CORP"
    }


def test_a_shared_ticker_names_a_candidate_the_text_does_not() -> None:
    assert XOM_OLD in s.candidates(s.hits(SEARCH), successor_cik=XOM, text="", tickers=["xom"])
    assert s.candidates(s.hits(SEARCH), successor_cik=XOM, text="", tickers=[]) == {}


def test_a_hit_is_never_its_own_predecessor_nor_counted_twice() -> None:
    hit = s.Hit(cik=XOM, name="ExxonMobil Holdings Corp", tickers=("XOM",), form="25", filed="")
    twice = [s.Hit(5, "Exxon Mobil", (), "25", ""), s.Hit(5, "Exxon Mobil", (), "15-12B", "")]
    found = s.candidates([hit, *twice], successor_cik=XOM, text="exxon mobil", tickers=["XOM"])
    assert found == {5: "Exxon Mobil"}


def test_a_name_too_short_to_mean_anything_names_no_candidate() -> None:
    """`Co.` normalises to nothing, and `AB Inc` to `ab`, which is inside too many words."""
    tiny = [s.Hit(7, "AB Inc", (), "15-12B", ""), s.Hit(8, "Co.", (), "15-12B", "")]
    assert s.candidates(tiny, successor_cik=XOM, text="ab co lab", tickers=[]) == {}


def test_candidates_stop_at_the_cap_in_the_search_s_order() -> None:
    many = [s.Hit(100 + n, f"Alpha Name {n}", (), "15-12B", "") for n in range(10)]
    text = " ".join(f"alpha name {n}" for n in range(10))
    found = s.candidates(many, successor_cik=XOM, text=s.normalise(text), tickers=[])
    assert list(found) == [100 + n for n in range(s.MAX_CANDIDATES)]


def test_legal_forms_do_not_decide_a_name() -> None:
    assert s.normalise("EXXON MOBIL CORP") == "exxon mobil"
    assert s.normalise("Exxon Mobil Corporation") == "exxon mobil"


def test_the_8k12b_document_is_the_first_link_that_is_not_an_index() -> None:
    assert s.main_document(INDEX) == (
        "/Archives/edgar/data/2115436/000119312526291990/d71068d8k12b.htm"
    )


def test_exxon_s_figures_agree_before_the_succession() -> None:
    """Measured live: 230 shared values before 2026-07-01, all 230 equal."""
    new, old = s.flat_facts(NEW_FACTS), s.flat_facts(OLD_FACTS)
    assert s.agreement(new, old, SUCCESSION) == (230, 230)
    verdict = s.Verdict(XOM_OLD, "EXXON MOBIL CORP", 230, 230)
    assert verdict.verified and s.adopt([verdict]) == XOM_OLD


def test_only_periods_before_the_succession_are_compared() -> None:
    """A predecessor that keeps filing as a subsidiary states its own, different figures for later
    periods (APA and Apache: 0.60 counting everything, 0.99 before the succession)."""
    new, old = s.flat_facts(NEW_FACTS), dict(s.flat_facts(OLD_FACTS))
    later = sorted(k for k in new if k[4] >= SUCCESSION.isoformat())
    assert later, "the successor states periods after its succession"
    for key in later:
        old[key] = "the subsidiary's own figure"
    assert s.agreement(new, old, SUCCESSION) == (230, 230)
    shared, agreeing = s.agreement(new, old, date(2027, 1, 1))
    assert shared == 230 + len(later) and agreeing == 230


def test_a_company_whose_figures_differ_is_not_verified() -> None:
    """West Fraser and Norbord, an acquisition: 3 of 102 shared values equal."""
    new = s.flat_facts(NEW_FACTS)
    old = s.flat_facts(OLD_FACTS)
    other = {k: (v + 1 if isinstance(v, int | float) else v) for k, v in old.items()}
    shared, agreeing = s.agreement(new, other, SUCCESSION)
    assert shared == 230 and agreeing == 0
    assert not s.Verdict(1, "other", shared, agreeing).verified


@pytest.mark.parametrize(
    ("shared", "agreeing", "verified"),
    [(20, 6, True), (19, 19, False), (100, 29, False), (100, 30, True), (0, 0, False)],
)
def test_verified_means_twenty_shared_and_thirty_percent_equal(
    shared: int, agreeing: int, verified: bool
) -> None:
    assert s.Verdict(1, "x", shared, agreeing).verified is verified


def test_the_most_agreeing_verified_candidate_is_adopted() -> None:
    """DigitalBridge: Colony 468 equal of 645 against NorthStar AM 201 of 460."""
    colony = s.Verdict(1467076, "Colony Capital", 645, 468)
    northstar = s.Verdict(1597503, "NorthStar Asset Management", 460, 201)
    wrong = s.Verdict(1273801, "NorthStar Realty", 421, 12)
    assert s.adopt([northstar, wrong, colony]) == 1467076
    # A tie on equal values goes to more shared, then to the lower CIK.
    assert s.adopt([s.Verdict(9, "a", 100, 50), s.Verdict(8, "b", 120, 50)]) == 8
    assert s.adopt([s.Verdict(9, "a", 100, 50), s.Verdict(8, "b", 100, 50)]) == 8
    assert s.adopt([wrong]) is None


def test_a_search_answer_that_is_not_the_search_raises() -> None:
    with pytest.raises(s.SearchUnreadable):
        s.hits(b"<html>gateway</html>")
    with pytest.raises(s.SearchUnreadable):
        s.total(json.dumps({"error": "x"}).encode())


def test_a_company_facts_url_names_its_cik() -> None:
    assert s.facts_cik("https://data.sec.gov/api/xbrl/companyfacts/CIK0000034088.json") == XOM_OLD
    assert s.facts_cik("https://www.sec.gov/x.htm") is None
