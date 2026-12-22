"""The earnings lanes, driven end to end over captured bodies and a recording fake database
(umbrella docs/specs/2026-12-22-us-earnings-after-nasdaq.md).

Alpha Vantage's calendar and Yahoo's history are the library's `tests/fixtures/earnings` captures of
2026-12-22; Yahoo's summaries the company lane's (`tests/fixtures/yahoo_summary_*.json.gz`).
"""

from __future__ import annotations

import gzip
import json
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import dagster as dg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dagster._core.storage.tags import (
    ASSET_PARTITION_RANGE_END_TAG,
    ASSET_PARTITION_RANGE_START_TAG,
)
from muffin_ingest.providers import (
    alpha_vantage,
    yahoo_chart,
    yahoo_earnings,
    yahoo_session,
    yahoo_summary,
)
from muffin_ingest.providers.documents import Document

from muffin_ingest_dagster.defs.companies import raw as company_raw
from muffin_ingest_dagster.defs.earnings import automation as earnings_automation
from muffin_ingest_dagster.defs.earnings import core as earnings_core
from muffin_ingest_dagster.defs.earnings import partitions as earnings_partitions
from muffin_ingest_dagster.defs.earnings import raw as earnings_raw
from muffin_ingest_dagster.defs.prices import partitions as prices_partitions
from muffin_ingest_dagster.lib.io_managers import ParquetIOManager, RawStore
from muffin_ingest_dagster.lib.resources import Postgres
from tests import FIXTURES

OFFERED: dict[str, list[dict[str, Any]]] = {}
DELETES: list[tuple[str, list[Any]]] = []
CALLS: list[str] = []
SYMBOLS: list[tuple[str, str]] = []
REPORTERS: list[tuple[str]] = []
UNIVERSE: list[tuple[str, str, float]] = []
CALENDAR: list[tuple[Any, ...]] = []
ANCHORS: list[tuple[Any, ...]] = []
US: list[tuple[str]] = []


def _columns(text: str) -> list[str]:
    return [c.strip() for c in text.split("(", 1)[1].split(")", 1)[0].split(",")]


class Cursor:
    def __init__(self) -> None:
        self.rows: list[tuple[Any, ...]] = []
        self.rowcount = 0

    def __enter__(self) -> Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        text = " ".join(sql.split())
        CALLS.append(text)
        self.rows, self.rowcount = [], 0
        if text.startswith("insert into"):
            table = text.split()[2]
            columns = _columns(text)
            count = text.split(" values ", 1)[1].split(" on conflict", 1)[0].count("(")
            values = list(params)[: count * len(columns)]
            rows = [
                dict(zip(columns, values[i : i + len(columns)], strict=True))
                for i in range(0, len(values), len(columns))
            ]
            OFFERED.setdefault(table, []).extend(rows)
            self.rowcount = len(rows)
        elif text.startswith("delete from"):
            DELETES.append((text, list(params)))
            self.rowcount = 2
        elif text.startswith("select upper(symbol)"):
            self.rows = list(SYMBOLS)
        elif text.startswith("select distinct security_id::text from market.earnings_calendar"):
            self.rows = list(REPORTERS)
        elif "from market.earnings_calendar where security_id = any" in text:
            self.rows = list(CALENDAR)
        elif "from market.security_eps_history where security_id = any" in text:
            self.rows = list(ANCHORS)
        elif "from market.security_current" in text:
            self.rows = list(US)
        else:
            # The askable-subjects query, answered with the universe this test set.
            self.rows = list(UNIVERSE)

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.rows[0] if self.rows else None


class Conn:
    def cursor(self) -> Cursor:
        return Cursor()

    def commit(self) -> None:
        CALLS.append("commit")


class FakePostgres(Postgres):
    @contextmanager
    def connect(self) -> Iterator[Any]:
        yield Conn()


@pytest.fixture(autouse=True)
def _clean(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(prices_partitions, "CHART_SECONDS_BETWEEN_REQUESTS", 0.0)
    OFFERED.clear()
    for held in (DELETES, CALLS, SYMBOLS, REPORTERS, UNIVERSE, CALENDAR, ANCHORS, US):
        held.clear()
    yield


def resources(tmp_path: Path) -> dict[str, Any]:
    return {
        "postgres": FakePostgres(),
        "parquet_io": ParquetIOManager(str(tmp_path)),
        "raw_store": RawStore(base_path=str(tmp_path)),
    }


def meta(result: dg.ExecuteInProcessResult, key: str) -> dict[str, Any]:
    for event in result.get_asset_materialization_events():
        materialization = event.step_materialization_data.materialization
        if materialization.asset_key == dg.AssetKey(key):
            return {k: v.value for k, v in materialization.metadata.items()}
    raise AssertionError(f"{key} did not materialize")


# --- Alpha Vantage -------------------------------------------------------------------------------

AV_BODY = gzip.decompress(
    (FIXTURES / "earnings" / "alpha_vantage_calendar_2026-12-22.csv.gz").read_bytes()
)


@contextmanager
def alpha_vantage_answering(body: bytes) -> Iterator[list[int]]:
    calls: list[int] = []

    def fetch(**_: Any) -> Document:
        calls.append(1)
        return Document(
            url=alpha_vantage.calendar_url(),
            body=body,
            content_type="text/csv",
            fetched_at=datetime.now(UTC),
        )

    saved = alpha_vantage.fetch_calendar
    alpha_vantage.fetch_calendar = fetch
    try:
        yield calls
    finally:
        alpha_vantage.fetch_calendar = saved


def run_alpha_vantage(tmp_path: Path, day: str) -> dg.ExecuteInProcessResult:
    with dg.instance_for_test() as instance:
        return dg.materialize(
            [earnings_raw.raw_alpha_vantage_calendar, earnings_core.alpha_vantage_earnings],
            instance=instance,
            partition_key=day,
            resources=resources(tmp_path),
            raise_on_error=False,
        )


def test_today_s_calendar_is_asked_once_and_written_with_its_window_retracted(
    tmp_path: Path,
) -> None:
    today = datetime.now(UTC).date().isoformat()
    SYMBOLS[:] = [("KBH", "kb"), ("MOG-A", "moog")]
    with alpha_vantage_answering(AV_BODY) as calls:
        result = run_alpha_vantage(tmp_path, today)
    assert result.success and calls == [1]
    raw = meta(result, "raw_alpha_vantage_calendar")
    assert (raw["outcome"], raw["rows"], raw["requested"]) == ("answered", 1689, 1)

    calendar = OFFERED["market.earnings_calendar"]
    assert len(calendar) == 1689 and {r["source_code"] for r in calendar} == {"alpha-vantage"}
    assert {r["security_id"] for r in calendar if r["symbol"] in ("KBH", "MOG.A")} == {"kb", "moog"}
    insert = next(c for c in CALLS if c.startswith("insert into market.earnings_calendar"))
    assert "on conflict (source_code, symbol, report_date)" in insert

    # THE RETRACTION IS BOUNDED BY THE ANSWER'S WINDOW, so the past dates the history reads stay.
    (retraction,) = [(t, p) for t, p in DELETES if "not exists" in t]
    assert "report_date between %s and %s" in retraction[0]
    assert retraction[1][:3] == ["alpha-vantage", date.fromisoformat(today), date(2027, 3, 22)]
    assert any("report_date < current_date - %s" in t for t, _ in DELETES), "the 90-day prune"
    stage2 = meta(result, "alpha_vantage_earnings")
    assert stage2["matched"] == 2 and stage2["calendar_retracted"] == 2


def test_a_spent_quota_fails_the_day_and_writes_nothing(tmp_path: Path) -> None:
    today = datetime.now(UTC).date().isoformat()
    with alpha_vantage_answering(json.dumps({"Information": "25 requests per day"}).encode()):
        result = run_alpha_vantage(tmp_path, today)
    assert not result.success and "market.earnings_calendar" not in OFFERED


def test_a_past_day_cannot_be_asked_for(tmp_path: Path) -> None:
    today = datetime.now(UTC).date()
    if today <= date(2026, 12, 22):
        pytest.skip("no past partition exists before the grid's second day")
    with alpha_vantage_answering(AV_BODY) as calls:
        result = run_alpha_vantage(tmp_path, (today - timedelta(days=1)).isoformat())
    assert not result.success and calls == []


# --- the visit after a report --------------------------------------------------------------------

AAPL = "11111111-1111-1111-1111-111111111111"
TOYOTA = "22222222-2222-2222-2222-222222222222"
NESTLE = "33333333-3333-3333-3333-333333333333"
EARNINGS_ONLY = gzip.decompress(
    (FIXTURES / "earnings" / "yahoo_summary_earnings_AAPL.json.gz").read_bytes()
)


class Yahoo:
    def __init__(self, answers: dict[str, bytes | Exception]) -> None:
        self.answers = answers
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def open_session(self, **_: Any) -> yahoo_session.Session:
        return yahoo_session.Session(cookie="A3=c", crumb="k", opened_at=datetime.now(UTC))

    def summary(
        self,
        symbol: str,
        session: yahoo_session.Session,
        *,
        modules: tuple[str, ...] = yahoo_summary.MODULES,
        **_: Any,
    ) -> Document:
        self.calls.append((symbol, modules))
        answer = self.answers[symbol]
        if isinstance(answer, Exception):
            raise answer
        return Document(
            url=f"q/{symbol}",
            body=answer,
            content_type="application/json",
            fetched_at=datetime.now(UTC),
        )

    def history(self, symbol: str, session: yahoo_session.Session, **_: Any) -> list[Document]:
        self.calls.append((symbol, ()))
        answer = self.answers[symbol]
        if isinstance(answer, Exception):
            raise answer
        return [
            Document(
                url="viz",
                body=answer,
                content_type="application/json",
                fetched_at=datetime.now(UTC),
            )
        ]


@contextmanager
def yahoo(fake: Yahoo) -> Iterator[Yahoo]:
    saved = (yahoo_session.open_session, yahoo_summary.fetch, yahoo_earnings.fetch)
    yahoo_session.open_session = fake.open_session
    yahoo_summary.fetch = fake.summary
    yahoo_earnings.fetch = fake.history
    try:
        yield fake
    finally:
        yahoo_session.open_session, yahoo_summary.fetch, yahoo_earnings.fetch = saved


def run_after_report(tmp_path: Path, day: str) -> dg.ExecuteInProcessResult:
    with dg.instance_for_test() as instance:
        return dg.materialize(
            [earnings_raw.raw_yahoo_after_report, earnings_core.yahoo_earnings_after_report],
            instance=instance,
            partition_key=day,
            resources=resources(tmp_path),
            raise_on_error=False,
        )


def test_yesterday_s_reporters_are_asked_for_their_earnings_and_dated_by_the_day(
    tmp_path: Path,
) -> None:
    REPORTERS[:] = [(AAPL,), (TOYOTA,)]
    UNIVERSE[:] = [(AAPL, "AAPL", 10.0), (NESTLE, "NESN.SW", 1.0)]
    with yahoo(Yahoo({"AAPL": EARNINGS_ONLY})) as fake:
        result = run_after_report(tmp_path, "2026-12-17")
    assert result.success, "Toyota is a reporter the price lane cannot ask, Nestlé did not report"
    assert fake.calls == [("AAPL", yahoo_summary.EARNINGS_MODULES)]
    raw = meta(result, "raw_yahoo_after_report")
    assert (raw["requested"], raw["not_askable"], raw["answered"], raw["unasked"]) == (2, 1, 1, 0)
    assert sum(int(raw[o]) for o in earnings_raw.AFTER_REPORT_OUTCOMES) + raw["not_askable"] == 2

    history = OFFERED["market.security_eps_history"]
    assert {r["source_code"] for r in history} == {"yfinance"} and len(history) == 4
    # THE DAY DATES ONLY THE QUARTER IT CAN BE THE REPORT OF: 78 days after 2026-09-30, while the
    # June quarter, 170 days before, is another report.
    dated = {r["period_ending"]: r["reported_date"] for r in history}
    assert dated[date(2026, 9, 30)] == date(2026, 12, 17) and dated[date(2026, 6, 30)] is None
    assert "market.earnings_calendar" not in OFFERED, "the calendar stays the company lane's"
    insert = next(c for c in CALLS if c.startswith("insert into market.security_eps_history"))
    assert "reported_date = coalesce(excluded.reported_date, stored_row.reported_date)" in insert


def test_a_throttle_leaves_the_day_unmaterialised_so_it_is_asked_again(tmp_path: Path) -> None:
    REPORTERS[:] = [(AAPL,), (NESTLE,)]
    UNIVERSE[:] = [(AAPL, "AAPL", 10.0), (NESTLE, "NESN.SW", 1.0)]
    with yahoo(
        Yahoo(
            {
                "AAPL": yahoo_chart.YahooRefused("HTTP 429 Too Many Requests"),
                "NESN.SW": EARNINGS_ONLY,
            }
        )
    ):
        result = run_after_report(tmp_path, "2026-12-17")
    assert not result.success and "market.security_eps_history" not in OFFERED


def test_the_after_report_schedule_asks_yesterday_and_each_earlier_day_no_run_completed() -> None:
    def requested(tick: datetime) -> list[str]:
        with (
            dg.instance_for_test() as instance,
            dg.build_schedule_context(instance=instance, scheduled_execution_time=tick) as context,
        ):
            requests = earnings_automation.yahoo_after_report(context)
        assert isinstance(requests, list)
        runs = [r for r in requests if isinstance(r, dg.RunRequest)]
        assert len(runs) == len(requests) and len({r.run_key for r in runs}) == len(runs)
        return [str(r.partition_key) for r in runs]

    assert requested(datetime(2026, 12, 25, 3, 20, tzinfo=UTC)) == [
        "2026-12-21",
        "2026-12-22",
        "2026-12-23",
        "2026-12-24",
    ]
    # Never a day before the grid begins.
    assert requested(datetime(2026, 12, 16, 3, 20, tzinfo=UTC)) == ["2026-12-15"]


def test_both_schedules_run_after_their_live_runs() -> None:
    """Declared in code, not toggled in the UI, so a state reset cannot turn them off."""
    assert (
        earnings_automation.alpha_vantage_calendar.default_status
        == dg.DefaultScheduleStatus.RUNNING
    )
    assert earnings_automation.yahoo_after_report.default_status == dg.DefaultScheduleStatus.RUNNING


def test_the_alpha_vantage_schedule_asks_today_once() -> None:
    tick = datetime(2026, 12, 23, 7, 10, tzinfo=UTC)
    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(instance=instance, scheduled_execution_time=tick) as context,
    ):
        requests = earnings_automation.alpha_vantage_calendar(context)
    assert isinstance(requests, list)
    (request,) = requests
    assert isinstance(request, dg.RunRequest)
    assert (request.partition_key, request.run_key) == (
        "2026-12-23",
        "alpha_vantage_calendar:2026-12-23",
    )


# --- Yahoo's frozen history ----------------------------------------------------------------------

HISTORY_BODY = gzip.decompress(
    (FIXTURES / "earnings" / "yahoo_earnings_history_AAPL.json.gz").read_bytes()
)
EMPTY_BODY = gzip.decompress(
    (FIXTURES / "earnings" / "yahoo_earnings_history_ETRA.json.gz").read_bytes()
)


def test_the_history_is_loaded_per_company_and_dated_by_nasdaq_where_it_can_be(
    tmp_path: Path,
) -> None:
    UNIVERSE[:] = [(AAPL, "AAPL", 10.0), (TOYOTA, "ETRA", 1.0)]
    ANCHORS[:] = [(AAPL, "nasdaq", date(2025, 5, 1), date(2025, 3, 31))]
    with dg.instance_for_test() as instance:
        instance.add_dynamic_partitions(earnings_partitions.US_EARNINGS_HISTORY, [AAPL, TOYOTA])
        with yahoo(Yahoo({"AAPL": HISTORY_BODY, "ETRA": EMPTY_BODY})):
            result = dg.materialize(
                [earnings_raw.raw_yahoo_earnings_history, earnings_core.yahoo_earnings_history],
                instance=instance,
                tags={ASSET_PARTITION_RANGE_START_TAG: AAPL, ASSET_PARTITION_RANGE_END_TAG: TOYOTA},
                resources=resources(tmp_path),
            )
    assert result.success
    raw = meta(result, "raw_yahoo_earnings_history")
    assert (raw["answered"], raw["empty"], raw["unasked"], raw["requested"]) == (1, 1, 0, 2)
    history = OFFERED["market.security_eps_history"]
    assert {r["source_code"] for r in history} == {"yfinance-history"}
    assert {r["security_id"] for r in history} == {AAPL}
    newest = max(history, key=lambda r: r["period_ending"])
    assert (newest["period_ending"], newest["reported_date"]) == (
        date(2025, 3, 31),
        date(2025, 5, 1),
    )
    stage2 = meta(result, "yahoo_earnings_history")
    assert stage2["matched_to_nasdaq"] == 1 and stage2["companies"] == 2


def test_the_history_grid_sensor_adds_us_equities_and_requests_nothing() -> None:
    US[:] = [(AAPL,), (TOYOTA,)]
    with dg.instance_for_test() as instance:
        instance.add_dynamic_partitions(earnings_partitions.US_EARNINGS_HISTORY, [AAPL])
        context = dg.build_sensor_context(instance=instance)
        result = earnings_automation.us_earnings_history_keys(context, postgres=FakePostgres())
    assert isinstance(result, dg.SensorResult) and not result.run_requests
    (request,) = result.dynamic_partitions_requests or []
    assert list(request.partition_keys) == [TOYOTA]


# --- the company lane's Yahoo earnings -----------------------------------------------------------


def _store_summary(tmp_path: Path, sid: str, symbol: str) -> None:
    raw = gzip.decompress((FIXTURES / f"yahoo_summary_{symbol}.json.gz").read_bytes())
    folder = tmp_path / "raw_yahoo_summary"
    folder.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "url": [f"u/{symbol}"],
            "body": [raw],
            "content_type": ["application/json"],
            "sha256": ["x"],
            "fetched_at": [datetime(2026, 11, 21, tzinfo=UTC).isoformat()],
            "run_id": ["r"],
            "security_id": [sid],
            "asked_symbol": [symbol],
            "provider": ["yahoo"],
        }
    )
    pq.write_table(table, folder / f"{sid}.parquet")


def test_yahoo_earnings_reads_the_stored_summaries_replaces_each_company_s_dates_and_dates_quarters(
    tmp_path: Path,
) -> None:
    for sid, symbol in ((AAPL, "AAPL"), (TOYOTA, "7203.T"), (NESTLE, "NESN.SW")):
        _store_summary(tmp_path, sid, symbol)
    # Alpha Vantage named Apple's June 2026 quarter as reported on 30 July.
    CALENDAR[:] = [(AAPL, date(2026, 7, 30), "2026-06", "alpha-vantage", None)]
    with dg.instance_for_test() as instance:
        instance.add_dynamic_partitions(
            prices_partitions.SECURITY_PARTITION, [AAPL, TOYOTA, NESTLE]
        )
        result = dg.materialize(
            [company_raw.raw_yahoo_company, earnings_core.yahoo_earnings],
            selection=[earnings_core.yahoo_earnings],
            instance=instance,
            tags={ASSET_PARTITION_RANGE_START_TAG: AAPL, ASSET_PARTITION_RANGE_END_TAG: NESTLE},
            resources=resources(tmp_path),
        )
    assert result.success
    calendar = OFFERED.get("market.earnings_calendar", [])
    history = OFFERED["market.security_eps_history"]
    assert {r["source_code"] for r in calendar + history} == {"yfinance"}
    assert len(history) == 8, "four quarters each for Apple and Toyota, none for Nestlé"
    june = next(
        r for r in history if r["security_id"] == AAPL and r["period_ending"] == date(2026, 6, 30)
    )
    assert june["reported_date"] == date(2026, 7, 30)
    assert meta(result, "yahoo_earnings")["history_dated"] == 1

    # EVERY ANSWERED COMPANY'S YAHOO DATES ARE REPLACED, Nestlé's (which states none) included.
    retractions = [p for t, p in DELETES if "not exists" in t]
    assert sorted((p[0], p[1]) for p in retractions) == sorted(
        (sid, "yfinance") for sid in (AAPL, TOYOTA, NESTLE)
    )
