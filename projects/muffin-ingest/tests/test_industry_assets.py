"""The Wikidata industries lane over a fake database and a stubbed service."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import dagster as dg
import pytest
from muffin_ingest.facets import industries
from muffin_ingest.providers import wikidata
from muffin_ingest.providers.documents import Document, DocumentRefused

from muffin_ingest_dagster.defs.industries import automation, core, raw
from muffin_ingest_dagster.lib.io_managers import ParquetIOManager

BUCKET = "04"
IDS = [f"00000000-0000-0000-0000-{n:012d}" for n in range(200)]
MINE = [i for i in IDS if industries.bucket_of(i) == BUCKET][:4]
OTHER = next(i for i in IDS if industries.bucket_of(i) != BUCKET)
AMAZON, NESTLE, GONE, NEVER = MINE
IDENTIFIERS = [
    (AMAZON, "isin", "US0231351067"),
    (AMAZON, "cik", "0001018724"),
    (NESTLE, "lei", "KY37LUS27QQX7BB93L28"),
    (GONE, "isin", "DE0005785604"),
    (NEVER, "isin", "JP0000000001"),
    (OTHER, "isin", "US0378331005"),
]
SAID = {
    "US0231351067": ["retail", "web service"],
    "0001018724": ["e-commerce"],
    "KY37LUS27QQX7BB93L28": ["food industry"],
}


class Database:
    def __init__(self) -> None:
        self.nodes = {"retail": "n-retail", "old": "n-old"}
        self.links = {(AMAZON, "n-old"), (AMAZON, "n-retail"), (GONE, "n-old"), (OTHER, "n-old")}
        self.committed = 0


class Cursor:
    def __init__(self, db: Database) -> None:
        self.db = db
        self.rows: list[Any] = []
        self.rowcount = -1

    def __enter__(self) -> Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        sql, p, db = " ".join(sql.split()), list(params), self.db
        self.rows = []
        if sql.startswith("select s.security_id::text, 'isin'"):
            self.rows = list(IDENTIFIERS)
        elif sql.startswith("insert into market.taxonomy_node"):
            offered = [p[i : i + 4] for i in range(0, len(p), 4)]
            columns = sql.split("(")[1].split(")")[0].split(", ")
            codes = [row[columns.index("code")] for row in offered]
            self.rowcount = len(set(codes) - set(db.nodes))
            for code in codes:
                db.nodes.setdefault(code, f"n-{code}")
        elif sql.startswith("select code, node_id::text"):
            self.rows = [(c, n) for c, n in db.nodes.items() if c in p[1]]
        elif sql.startswith("insert into market.security_taxonomy"):
            columns = sql.split("(")[1].split(")")[0].split(", ")
            new = [dict(zip(columns, p[i : i + 3], strict=True)) for i in range(0, len(p), 3)]
            pairs = {(r["security_id"], r["node_id"]) for r in new}
            assert {r["source_code"] for r in new} == {"wikidata"}
            self.rowcount = len(pairs - db.links)
            db.links |= pairs
        elif sql.startswith("delete from market.security_taxonomy"):
            assert "wikidata" in p
            security = next(v for v in p if v in IDS)
            keep = set(p[-1])
            drop = {(s, n) for s, n in db.links if s == security and n not in keep}
            db.links -= drop
            self.rowcount = len(drop)
        elif sql.startswith("select count(distinct security_id)"):
            self.rows = [(len({s for s, _ in db.links if s in p[1]}),)]
        else:
            raise AssertionError(sql)

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows

    def fetchone(self) -> Any:
        return self.rows[0]


DB = Database()


class Connection:
    def __enter__(self) -> Connection:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def cursor(self) -> Cursor:
        return Cursor(DB)

    def commit(self) -> None:
        DB.committed += 1


class FakePostgres(dg.ConfigurableResource):  # type: ignore[type-arg]
    def connect(self) -> Connection:
        return Connection()


@pytest.fixture
def questions(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, list[str]]]:
    global DB
    DB = Database()
    asked: list[tuple[str, list[str]]] = []

    def ask(prop: str, values: Sequence[str]) -> Document:
        asked.append((prop, list(values)))
        found = [
            {"asked": {"value": v}, "industryLabel": {"value": label}}
            for v in values
            for label in SAID.get(v, [])
        ]
        body = json.dumps({"results": {"bindings": found}}).encode()
        return Document("https://query.wikidata.org/sparql", body, "json", datetime.now(UTC))

    monkeypatch.setattr(wikidata, "ask", ask)
    monkeypatch.setattr(raw, "PACE_S", 0.0)
    return asked


def run(tmp_path: Path, **kwargs: Any) -> dg.ExecuteInProcessResult:
    with dg.instance_for_test(temp_dir=str(tmp_path)) as instance:
        return dg.materialize(
            [raw.raw_wikidata_industry, core.security_wikidata_industry],
            partition_key=BUCKET,
            resources={
                "postgres": FakePostgres(),
                "parquet_io": ParquetIOManager(str(tmp_path / "raw")),
            },
            instance=instance,
            **kwargs,
        )


def test_a_bucket_is_asked_by_three_identifiers_and_its_labels_replaced(
    tmp_path: Path, questions: list[tuple[str, list[str]]]
) -> None:
    result = run(tmp_path)
    assert result.success
    assert questions == [
        ("P946", ["DE0005785604", "JP0000000001", "US0231351067"]),
        ("P1278", ["KY37LUS27QQX7BB93L28"]),
        ("P5531", ["0001018724"]),
    ]
    # Amazon's `old` went, because its answer states others. The company Wikidata no longer knows
    # keeps its label, and so does the company of another bucket.
    assert DB.links == {
        (AMAZON, "n-retail"),
        (AMAZON, "n-web-service"),
        (AMAZON, "n-e-commerce"),
        (NESTLE, "n-food-industry"),
        (GONE, "n-old"),
        (OTHER, "n-old"),
    }
    meta = result.asset_materializations_for_node("security_wikidata_industry")[0].metadata
    said = {k: v.value for k, v in meta.items()}
    assert said == {
        "companies": 4,
        "asked": 5,
        "known_to_wikidata": 3,
        "labelled": 2,
        "labels": 4,
        "changed": 3,
        "new_industries": 3,
        "retracted": 1,
        "kept_unanswered": 1,
    }
    assert DB.committed == 1


def test_one_refused_question_stores_nothing(
    tmp_path: Path, questions: list[tuple[str, list[str]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    good = wikidata.ask

    def ask(prop: str, values: Sequence[str]) -> Document:
        if prop == "P5531":
            raise DocumentRefused("wikidata P5531: HTTP 504")
        return good(prop, values)

    monkeypatch.setattr(wikidata, "ask", ask)
    # A retry waits five minutes for real, so the policy is read here and switched off for the run.
    op = raw.raw_wikidata_industry.op
    assert op.retry_policy is not None and op.retry_policy.max_retries == 2
    monkeypatch.setattr(op, "_retry_policy", None)
    result = run(tmp_path, raise_on_error=False)
    assert not result.success
    assert not list((tmp_path / "raw").rglob("*.parquet"))
    assert DB.committed == 0


def test_the_schedule_asks_one_bucket_a_week() -> None:
    seen = []
    for day in ("2026-12-28", "2027-01-04", "2027-03-29"):
        with dg.build_schedule_context(
            scheduled_execution_time=datetime.fromisoformat(f"{day}T04:30:00+00:00")
        ) as context:
            request = automation.wikidata_industries(context)
        assert isinstance(request, dg.RunRequest)
        seen.append((request.partition_key, request.run_key))
    first, second, quarter = seen
    assert first[0] != second[0]
    # Thirteen weeks on, the same companies: another run, not the first one's key again.
    assert quarter[0] == first[0] and quarter[1] != first[1]
