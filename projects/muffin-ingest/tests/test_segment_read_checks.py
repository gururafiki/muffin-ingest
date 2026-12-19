"""The regulator lanes' read checks: a never-read report is an ERROR, and the checks run daily.

CNINFO's, DART's, NSE's and ESEF's checks were WARNs while their backlogs drained, so a stopped
queue there raised no alert. On 2026-12-19 none had a report unread past its grace period, and each
now reports one as an ERROR, as EDINET's does. A check on an asset is evaluated only when the asset
materialises, so they also run in a daily job of their own.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import dagster as dg
import pytest
from muffin_ingest.facets import cninfo as cn
from muffin_ingest.facets import dart as fd
from muffin_ingest.facets import esef as fs
from muffin_ingest.facets import nse as fn

from muffin_ingest_dagster.defs.esef import checks as esef_checks
from muffin_ingest_dagster.defs.segments import checks, read_checks
from muffin_ingest_dagster.lib.resources import Postgres
from tests import loaded_defs


class FakePostgres(Postgres):
    @contextmanager
    def connect(self) -> Iterator[Any]:
        yield object()


LANES: list[tuple[Any, dg.AssetChecksDefinition]] = [
    (cn, checks.every_cninfo_report_was_read),
    (fd, checks.every_dart_filing_was_read),
    (fn, checks.every_nse_filing_was_read),
    (fs, esef_checks.every_esef_filing_was_read),
]


@pytest.mark.parametrize(("facet", "check"), LANES, ids=["cninfo", "dart", "nse", "esef"])
def test_a_report_never_read_is_an_error_and_one_behind_the_parser_a_warning(
    monkeypatch: pytest.MonkeyPatch, facet: Any, check: dg.AssetChecksDefinition
) -> None:
    def run(found: Any) -> dg.AssetCheckResult:
        monkeypatch.setattr(facet, "unread", lambda conn, days: found)
        result = check(postgres=FakePostgres())
        assert isinstance(result, dg.AssetCheckResult)
        return result

    assert run(facet.Unread(0, 0, 0)).passed
    behind = run(facet.Unread(0, 0, 9))
    assert not behind.passed and behind.severity is dg.AssetCheckSeverity.WARN
    never = run(facet.Unread(3, 2, 9))
    assert not never.passed and never.severity is dg.AssetCheckSeverity.ERROR


def test_the_read_checks_run_daily_by_themselves(monkeypatch: pytest.MonkeyPatch) -> None:
    """Their own job, so a lane whose floor stopped is still checked."""
    assert read_checks.segment_read_checks_daily.default_status is (
        dg.DefaultScheduleStatus.RUNNING
    )
    for facet, _ in LANES:
        monkeypatch.setattr(facet, "unread", lambda conn, days, f=facet: f.Unread(1, 1, 0))
    job = loaded_defs().resolve_job_def(read_checks.SEGMENT_READ_CHECKS_JOB)
    result = job.execute_in_process(resources={"postgres": FakePostgres()}, raise_on_error=False)
    evaluations = {e.check_name: e for e in result.get_asset_check_evaluations()}
    assert set(evaluations) == {
        "every_cninfo_report_was_read",
        "every_dart_filing_was_read",
        "every_nse_filing_was_read",
        "every_esef_filing_was_read",
    }
    assert all(
        not e.passed and e.severity is dg.AssetCheckSeverity.ERROR for e in evaluations.values()
    )
    assert result.get_asset_materialization_events() == [], "nothing is materialised"
