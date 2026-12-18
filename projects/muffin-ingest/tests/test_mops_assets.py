"""Taiwan's segment lane, end to end through Dagster.

MOPS is faked at the provider (`mops.report_list`, `mops.report_link`, `mops.report`), so the lane's
own choice of what to fetch runs and each test counts the requests a run made. The reader is faked
at `cn_child.read`: `mops_note` has its own tests over three captured reports. The database is a
fake that HOLDS `security_filing` and its marks: a report a run reads stops being due.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import dagster as dg
import pytest
from dagster._core.storage.tags import (
    ASSET_PARTITION_RANGE_END_TAG,
    ASSET_PARTITION_RANGE_START_TAG,
)
from muffin_ingest.facets import cn_child, segments
from muffin_ingest.facets import mops as fm
from muffin_ingest.facets.cn_pdf import CnParseResult
from muffin_ingest.providers import mops
from muffin_ingest.providers.documents import Document

from muffin_ingest_dagster.defs.mops import core, raw
from muffin_ingest_dagster.defs.mops.partitions import MOPS_FILER_PARTITION
from muffin_ingest_dagster.lib.io_managers import ParquetIOManager, RawStore
from muffin_ingest_dagster.lib.resources import Postgres

HON_HAI, DELTA = "2317", "2308"


def listing(code: str, *files: tuple[str, str], calendar: bool = True) -> bytes:
    """A company's list as MOPS serves it, in big5: (file name, ROC upload date)."""
    rows = "".join(
        f"<tr><td align='center'>{code}</td><td align='center'>x</td>"
        f'<td><a href=\'javascript:readfile2("A","{code}","{name}");\'>{name}</a></td>'
        f"<td align='right'>   4,939,006</td>\n<td align='cetern'>{roc} 18:37:49</td></tr>\n"
        for name, roc in files
    )
    period = "曆年制" if calendar else "非曆年制"
    return f"<html>公司名稱\uff1ax 會計期間\uff1a{period}<table>{rows}</table></html>".encode(
        "cp950"
    )


LISTS: dict[str, bytes] = {
    # Hon Hai: two annual consolidated reports, beside the quarterly, English and parent-only
    # files the lane never fetches, and FY2012's (before IFRS) which it never reads.
    HON_HAI: listing(
        HON_HAI,
        ("202504_2317_AI1.pdf", "115/03/16"),
        ("202404_2317_AI1.pdf", "114/03/14"),
        ("202503_2317_AI1.pdf", "114/11/14"),
        ("202504_2317_AIA.pdf", "115/05/07"),
        ("202504_2317_AI3.pdf", "115/03/16"),
        ("201204_2317_AI1.pdf", "102/03/29"),
    ),
    DELTA: listing(DELTA, ("202504_2308_AI1.pdf", "115/03/10")),
}
PDF = b"%PDF-1.7 fake"


class Mops:
    """Answers by request. A request with no answer is a test asking for something it did not
    expect."""

    def __init__(self) -> None:
        self.lists: dict[str, bytes | Exception] = dict(LISTS)
        self.links: dict[str, str | None | Exception] = {}
        self.calls: list[str] = []

    def report_list(self, code: str, timeout_s: float = 60.0) -> mops.Answer:
        self.calls.append(f"list {code}")
        answer = self.lists.get(code)
        if answer is None:
            raise AssertionError(f"unexpected list: {code}")
        if isinstance(answer, Exception):
            raise answer
        return mops.Answer(_document(mops.public_list_url(code), answer), 200)

    def report_link(self, code: str, filename: str, timeout_s: float = 60.0) -> mops.Link:
        self.calls.append(f"link {filename}")
        path = self.links.get(filename, f"/pdf/{filename[:-4]}_20261214_042256.pdf")
        if isinstance(path, Exception):
            raise path
        page = _document(mops.public_report_url(code, filename), b"<html>link page</html>")
        return mops.Link(mops.Answer(page, 200), path)

    def report(
        self, code: str, filename: str, path: str, *, max_bytes: int, timeout_s: float = 120.0
    ) -> mops.Answer:
        self.calls.append(f"report {filename}")
        return mops.Answer(_document(mops.public_report_url(code, filename), PDF), 200)


def _document(url: str, body: bytes) -> Document:
    return Document(url=url, body=body, content_type="text/html", fetched_at=datetime.now(UTC))


@pytest.fixture
def provider(monkeypatch: pytest.MonkeyPatch) -> Iterator[Mops]:
    fake = Mops()
    monkeypatch.setattr(mops, "report_list", fake.report_list)
    monkeypatch.setattr(mops, "report_link", fake.report_link)
    monkeypatch.setattr(mops, "report", fake.report)
    yield fake


READ: list[str] = []


@pytest.fixture(autouse=True)
def reader(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    READ.clear()

    def read(body: bytes, *, mops_period: str | None = None, **_: object) -> CnParseResult:
        assert mops_period is not None, "a MOPS report is read with its period"
        READ.append(mops_period)
        fact = segments.SegmentFact(
            axis="mops:部門",
            member_code="mops:鴻海母集團",
            metric_code="revenue",
            period_type="annual",
            period_start=f"{mops_period[:4]}-01-01",
            period_ending=mops_period,
            value=4_228_529_000_000.0,
            currency="TWD",
            parent_axis=None,
            parent_member=None,
            reconciled_to=4_228_529_000_000.0,
            partition_id=1,
        )
        return CnParseResult([fact], 111, mops_period, "note")

    monkeypatch.setattr(cn_child, "read", read)
    yield


# --- the database --------------------------------------------------------------------------------

#: Module level: a resource's class attribute becomes a config field.
FILERS: dict[str, list[str]] = {}
FILING_ROWS: dict[tuple[str, str], dict[str, Any]] = {}
SECURITIES: list[tuple[str, str, bool]] = []
PARSER = {"version": 1}
CALLS: list[tuple[str, Any]] = []


def _unread(row: dict[str, Any]) -> bool:
    mark = row.get("segments_parser_version")
    return row.get("segments_parsed_at") is None or (mark or 0) < PARSER["version"]


class Cursor:
    def __init__(self) -> None:
        self.rows: list[tuple[Any, ...]] = []
        self.rowcount = 0

    def __enter__(self) -> Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, given: Sequence[Any] | Mapping[str, Any] = ()) -> None:
        text = " ".join(sql.split())
        params = [] if isinstance(given, Mapping) else list(given)
        CALLS.append((text, params))
        self.rows, self.rowcount = [], 0
        if "group by sf.filer_id" in text:
            self.rows = [(c, FILERS[c]) for c in params[0] if c in FILERS]
        elif "security_provider_symbol p" in text:
            self.rows = list(SECURITIES)
        elif text.startswith("with released as"):
            self.rows = [(len(params[0]), 0, 0)]
        elif text.startswith("select distinct f.accession_number"):
            wanted = set(params[0])
            self.rows = sorted(
                {(r["accession_number"],) for r in FILING_ROWS.values()
                 if r["accession_number"] in wanted and not _unread(r)}
            )  # fmt: skip
        elif "having bool_or" in text:
            sids, named = set(params[0]), set(params[1])
            by: dict[str, list[dict[str, Any]]] = {}
            for r in FILING_ROWS.values():
                if r["security_id"] in sids and r["report_type"] == fm.FORM:
                    by.setdefault(r["accession_number"], []).append(r)
            for acc, rows in by.items():
                unread = sorted(r["security_id"] for r in rows if _unread(r))
                if unread or acc in named:
                    filed = min(date.fromisoformat(r["filing_date"]) for r in rows)
                    period = date.fromisoformat(rows[0]["report_date"])
                    holding = [r["security_id"] for r in rows]
                    self.rows.append((acc, filed, period, unread or None, holding))
        elif "from market.segment_note_rule" in text:
            self.rows = [("heading", "部門資訊", "business"), ("label", "^收入$", "revenue")]
        elif "from market.segment_axis" in text:
            self.rows = [("mops:部門", "business", 90, None)]
        elif "from market.xbrl_concept" in text:
            self.rows = [("revenue", "Revenues", 100, None, None)]
        elif "from market.segment_parser" in text:
            self.rows = [(PARSER["version"],)]
        elif text.startswith("select code from market.currency"):
            self.rows = [("USD",), ("TWD",)]
        elif text.startswith("insert into market.security_filing"):
            columns = text[text.index("(") + 1 : text.index(")")].split(", ")
            for n in range(0, len(params), len(columns)):
                row = dict(zip(columns, params[n : n + len(columns)], strict=True))
                held = FILING_ROWS.setdefault(
                    (row["security_id"], row["accession_number"]),
                    {"segments_parsed_at": None, "segments_parser_version": None},
                )
                held.update(row)
                self.rowcount += 1
        elif text.startswith("update market.security_filing"):
            at, version, accession, security_ids = params
            for sid in security_ids:
                row = FILING_ROWS[(sid, accession)]
                row["segments_parsed_at"], row["segments_parser_version"] = at, version

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.rows[0] if self.rows else None


class Conn:
    def cursor(self) -> Cursor:
        return Cursor()

    def commit(self) -> None:
        CALLS.append(("commit", []))

    def rollback(self) -> None:
        CALLS.append(("rollback", []))


class FakePostgres(Postgres):
    @contextmanager
    def connect(self) -> Iterator[Any]:
        yield Conn()


@pytest.fixture(autouse=True)
def _clean() -> Iterator[None]:
    FILERS.clear()
    FILERS.update({HON_HAI: ["s-2317"], DELTA: ["s-2308"]})
    FILING_ROWS.clear()
    SECURITIES.clear()
    PARSER["version"] = 1
    CALLS.clear()
    yield


def instance_with(*keys: str) -> dg.DagsterInstance:
    instance = dg.DagsterInstance.ephemeral()
    instance.add_dynamic_partitions(MOPS_FILER_PARTITION, list(keys))
    return instance


def run(
    tmp_path: Path,
    instance: dg.DagsterInstance,
    keys: Sequence[str],
    config: Mapping[str, Any] | None = None,
) -> dg.ExecuteInProcessResult:
    single = len(keys) == 1
    return dg.materialize(
        [raw.raw_mops_filings, core.mops_segment],
        instance=instance,
        partition_key=keys[0] if single else None,
        tags=None
        if single
        else {ASSET_PARTITION_RANGE_START_TAG: keys[0], ASSET_PARTITION_RANGE_END_TAG: keys[-1]},
        run_config={
            "ops": {"raw_mops_filings": {"config": {"pace_seconds": 0.0, **(config or {})}}}
        },
        resources={
            "postgres": FakePostgres(),
            "parquet_io": ParquetIOManager(str(tmp_path)),
            "raw_store": RawStore(base_path=str(tmp_path)),
        },
        raise_on_error=False,
    )


def meta(result: dg.ExecuteInProcessResult, key: str) -> dict[str, Any]:
    for event in result.get_asset_materialization_events():
        materialization = event.step_materialization_data.materialization
        if materialization.asset_key == dg.AssetKey(key):
            return {k: v.value for k, v in materialization.metadata.items()}
    raise AssertionError(f"{key} did not materialize")


def marked() -> set[str]:
    return {acc for (_, acc), r in FILING_ROWS.items() if not _unread(r)}


def test_a_first_visit_fetches_and_reads_only_the_annual_consolidated_reports(
    tmp_path: Path, provider: Mops
) -> None:
    instance = instance_with(DELTA, HON_HAI)
    result = run(tmp_path, instance, [DELTA, HON_HAI])
    assert result.success
    fetched = sorted(c.removeprefix("report ") for c in provider.calls if c.startswith("report"))
    # Never the quarterly, English or parent-only files, nor FY2012 (before IFRS).
    assert fetched == ["202404_2317_AI1.pdf", "202504_2308_AI1.pdf", "202504_2317_AI1.pdf"]
    stage1 = meta(result, "raw_mops_filings")
    assert stage1["list_outcomes"] == stage1["requested"] == 2
    assert stage1["report_outcomes"] == stage1["reports_named"] == 3
    stage2 = meta(result, "mops_segment")
    assert stage2["read"] == stage2["filings"] == 3
    assert marked() == {"202404_2317_AI1.pdf", "202504_2308_AI1.pdf", "202504_2317_AI1.pdf"}
    # Each report is read against its own fiscal year end.
    assert sorted(READ) == ["2024-12-31", "2025-12-31", "2025-12-31"]
    row = FILING_ROWS[("s-2317", "202504_2317_AI1.pdf")]
    assert (row["filing_date"], row["report_date"], row["source_code"]) == (
        "2026-03-16",
        "2025-12-31",
        "mops",
    )


def test_a_run_past_its_stop_time_reads_nothing_and_leaves_every_report_due(
    tmp_path: Path, provider: Mops, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Stage 1 fetches; stage 2 finds its time spent (`runtime.stop_at`), so the run ends by itself
    # with every report left due and counted, rather than being ended by Dagster mid-read.
    monkeypatch.setattr(core, "stop_at", lambda context: 0.0)
    instance = instance_with(DELTA, HON_HAI)
    result = run(tmp_path, instance, [DELTA, HON_HAI])
    assert result.success
    stage2 = meta(result, "mops_segment")
    assert stage2["unreached"] == stage2["filings"] == stage2["outcomes"] == 3
    assert stage2["read"] == 0
    assert marked() == set()
    assert READ == []


def test_a_second_visit_asks_nothing_while_the_list_is_young(
    tmp_path: Path, provider: Mops
) -> None:
    instance = instance_with(HON_HAI)
    assert run(tmp_path, instance, [HON_HAI]).success
    provider.calls.clear()
    result = run(tmp_path, instance, [HON_HAI])
    assert result.success
    assert provider.calls == []
    assert meta(result, "raw_mops_filings")["list_fresh"] == 1


def test_a_refusal_stops_the_run_and_marks_nothing(tmp_path: Path, provider: Mops) -> None:
    provider.lists[DELTA] = mops.MopsRefused("list", mops.REFUSED_TEXT)
    instance = instance_with(DELTA, HON_HAI)
    result = run(tmp_path, instance, [DELTA, HON_HAI])
    stage1 = meta(result, "raw_mops_filings")
    assert stage1["list_refused"] == 1
    # Hon Hai is never asked: a refused provider is not asked again in the same run.
    assert stage1["list_unasked"] == 1
    assert stage1["list_outcomes"] == stage1["requested"] == 2
    assert not any(c.startswith(("link", "report")) for c in provider.calls)
    assert marked() == set()


def test_a_link_page_naming_no_report_is_kept_and_marked(tmp_path: Path, provider: Mops) -> None:
    provider.links["202504_2308_AI1.pdf"] = None
    instance = instance_with(DELTA)
    result = run(tmp_path, instance, [DELTA])
    assert meta(result, "raw_mops_filings")["report_no_link"] == 1
    assert meta(result, "mops_segment")["no_report"] == 1
    assert marked() == {"202504_2308_AI1.pdf"}
    assert READ == []


def test_a_report_uploaded_again_after_the_fetch_is_fetched_and_read_again(
    tmp_path: Path, provider: Mops
) -> None:
    instance = instance_with(DELTA)
    assert run(tmp_path, instance, [DELTA]).success
    # MOPS now lists the same file name uploaded today: a corrected report.
    today = date.today()
    provider.lists[DELTA] = listing(
        DELTA, ("202504_2308_AI1.pdf", f"{today.year - 1911}/{today:%m/%d}")
    )
    provider.calls.clear()
    READ.clear()
    result = run(tmp_path, instance, [DELTA], {"list_max_age_days": 0})
    assert "report 202504_2308_AI1.pdf" in provider.calls
    assert READ == ["2025-12-31"]
    assert meta(result, "mops_segment")["read"] == 1


def test_a_filer_on_another_calendar_is_listed_and_not_fetched(
    tmp_path: Path, provider: Mops
) -> None:
    provider.lists[DELTA] = listing(DELTA, ("202504_2308_AI1.pdf", "115/03/10"), calendar=False)
    instance = instance_with(DELTA)
    result = run(tmp_path, instance, [DELTA])
    assert provider.calls == [f"list {DELTA}"]
    assert meta(result, "raw_mops_filings")["non_calendar"] == 1
    assert FILING_ROWS == {}


def test_the_registry_maps_codes_and_releases_the_sec_s_companies() -> None:
    SECURITIES.extend([("s-2317", HON_HAI, False), ("s-2330", "2330", True)])
    result = dg.materialize([core.security_mops_filer], resources={"postgres": FakePostgres()})
    assert result.success
    data = meta(result, "security_mops_filer")
    assert (data["mapped"], data["the_sec_s"], data["released"]) == (1, 1, 1)
    upserted = [p for t, p in CALLS if t.startswith("insert into market.security_filer")]
    assert upserted and "2330" not in upserted[0] and HON_HAI in upserted[0]
