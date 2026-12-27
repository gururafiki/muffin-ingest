"""Which companies Wikidata is asked about, and what its answers say."""

import json
from collections import Counter
from datetime import date, timedelta
from typing import Any

import httpx
import pytest

from muffin_ingest.facets import industries
from muffin_ingest.providers import wikidata
from muffin_ingest.providers.documents import DocumentRefused


def answer(*found: tuple[str, str | None]) -> bytes:
    bindings: list[dict[str, Any]] = []
    for asked, label in found:
        row = {"asked": {"value": asked}, "company": {"value": "http://www.wikidata.org/Q1"}}
        if label is not None:
            row["industryLabel"] = {"value": label}
        bindings.append(row)
    return json.dumps({"head": {}, "results": {"bindings": bindings}}).encode()


def stored(kind: str, asked: list[str], body: bytes) -> dict[str, Any]:
    return {"identifier": kind, "asked": json.dumps(asked), "body": body, "url": "u"}


def test_a_company_is_asked_by_every_identifier_it_holds_and_only_in_its_bucket() -> None:
    mine = next(f"s{n}" for n in range(99) if industries.bucket_of(f"s{n}") == "04")
    other = next(f"s{n}" for n in range(99) if industries.bucket_of(f"s{n}") == "05")
    rows = [
        (mine, "isin", "US0231351067"),
        (mine, "isin", "US0231351067"),
        (mine, "lei", "ZXTILKJKG63JELOEG630"),
        (mine, "cik", "0001018724"),
        (mine, "isin", 'X" } DROP {'),
        (other, "isin", "US0378331005"),
    ]
    assert industries.to_ask(rows, "04") == {
        "isin": ["US0231351067"],
        "lei": ["ZXTILKJKG63JELOEG630"],
        "cik": ["0001018724"],
    }


def test_every_bucket_gets_a_week_a_quarter_and_companies_spread_over_them() -> None:
    monday = date(2026, 12, 28)
    weeks = [industries.bucket_for(monday + timedelta(weeks=n)) for n in range(13)]
    assert sorted(weeks) == list(industries.BUCKET_KEYS)
    assert industries.bucket_for(monday + timedelta(weeks=13)) == weeks[0]
    spread = Counter(industries.bucket_of(f"security-{n}") for n in range(2600))
    assert set(spread) == set(industries.BUCKET_KEYS)
    assert max(spread.values()) < 2 * min(spread.values())


def test_a_company_s_industries_are_gathered_over_its_identifiers() -> None:
    first = answer(("I1", "retail"), ("I1", " Retail "), ("I2", None))
    answers = industries.read(
        [
            stored("isin", ["I1", "I2", "I3"], first),
            stored("lei", ["L1"], answer(("L1", "web service"), ("L1", "retail"))),
        ]
    )
    assert answers.asked == 4
    # Known with no industry is not the same as unknown.
    assert answers.known == {("isin", "I1"), ("isin", "I2"), ("lei", "L1")}
    rows = [("a", "isin", "I1"), ("a", "lei", "L1"), ("b", "isin", "I2"), ("c", "lei", "L1")]
    assert industries.by_security(rows, answers) == {
        "a": {"retail": "retail", "web-service": "web service"},
        "c": {"retail": "retail", "web-service": "web service"},
    }


def test_an_identifier_of_one_kind_never_answers_for_another() -> None:
    answers = industries.read([stored("cik", ["0000000001"], answer(("0000000001", "banking")))])
    assert industries.by_security([("a", "isin", "0000000001")], answers) == {}


@pytest.mark.parametrize(
    ("label", "code"),
    [
        ("Fast-moving consumer goods", "fast-moving-consumer-goods"),
        ("  Retail!  ", "retail"),
        ("Fabricação de café", "fabricacao-de-cafe"),
        ("x" * 79 + " y", "x" * 79),
        ("—", ""),
    ],
)
def test_a_label_s_code_is_plain_and_stable(label: str, code: str) -> None:
    assert industries.code_of(label) == code


def test_a_label_with_no_code_is_not_an_industry() -> None:
    answers = industries.read([stored("isin", ["I1"], answer(("I1", "—"), ("I1", "mining")))])
    assert answers.by_identifier == {("isin", "I1"): {"mining": "mining"}}


@pytest.mark.parametrize("body", [b"", b"<html>busy</html>", b'{"results": {}}', b"[]"])
def test_a_body_that_is_not_an_answer_is_refused(body: bytes) -> None:
    with pytest.raises(industries.NotAnAnswer):
        industries.read([stored("isin", ["I1"], body)])


def test_the_question_names_each_value_and_nothing_that_could_end_it() -> None:
    asked = wikidata.question("P946", ["US0231351067", "JP3633400001"])
    assert 'VALUES ?asked { "US0231351067" "JP3633400001" }' in asked
    assert "?company wdt:P946 ?asked" in asked
    for bad in (["X\" } SELECT"], [""], []):  # fmt: skip
        with pytest.raises(ValueError, match="not identifiers"):
            wikidata.question("P946", bad)


@pytest.mark.parametrize("status", [429, 500, 504])
def test_a_refusal_is_raised_and_never_read_as_no_industries(
    monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    monkeypatch.setenv("MUFFIN_USER_AGENT", "muffin-test/1.0 (ops@example.com)")
    sent: dict[str, Any] = {}

    def post(url: str, **kwargs: Any) -> httpx.Response:
        sent.update(url=url, **kwargs)
        return httpx.Response(status, content=b"busy")

    monkeypatch.setattr(httpx, "post", post)
    with pytest.raises(DocumentRefused, match=str(status)):
        wikidata.ask("P946", ["US0231351067"])
    assert sent["url"].endswith("/sparql")
    # The cache keeps an answer longer than a quarter's visit should trust.
    assert sent["headers"]["X-Muffin-Cache-Bypass"] == "1"
    assert "ops@example.com" in sent["headers"]["User-Agent"]


def test_an_answer_is_kept_whole(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MUFFIN_USER_AGENT", "muffin-test/1.0 (ops@example.com)")
    body = answer(("US0231351067", "retail"))
    monkeypatch.setattr(httpx, "post", lambda *a, **k: httpx.Response(200, content=body))
    assert wikidata.ask("P946", ["US0231351067"]).body == body
