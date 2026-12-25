"""A stage 2 stops before its run's limit, in every segment lane (`runtime.stop_at`).

After a parser bump a segment lane's stage 2 re-reads every report of every filer in its run, with
no budget of its own: CNINFO's floor runs ran past 30 minutes, and Dagster ended six of them on
2026-12-15/16.
"""

import inspect
import math
import re
import time
from types import ModuleType

import dagster as dg
import pytest
from dagster._core.storage.tags import MAX_RUNTIME_SECONDS_TAG

from muffin_ingest_dagster.defs.edinet import core as edinet
from muffin_ingest_dagster.defs.esef import core as esef
from muffin_ingest_dagster.defs.mops import core as mops
from muffin_ingest_dagster.defs.segments import core as segments
from muffin_ingest_dagster.lib import runtime

SEEN: list[float] = []


@dg.asset
def probe(context: dg.AssetExecutionContext) -> None:
    SEEN.append(runtime.stop_at(context))


@pytest.fixture(autouse=True)
def _clear() -> None:
    SEEN.clear()


def test_the_stop_time_is_the_run_s_own_limit_from_its_start_less_the_margin() -> None:
    before = time.time()
    with dg.instance_for_test() as instance:
        assert dg.materialize(
            [probe], instance=instance, tags={MAX_RUNTIME_SECONDS_TAG: "600"}
        ).success
    after = time.time()
    (stop,) = SEEN
    assert (
        before + 600 - runtime.STOP_MARGIN_SECONDS
        <= stop
        <= after + 600 - runtime.STOP_MARGIN_SECONDS
    )


def test_a_step_does_not_hold_its_slot_for_the_time_allowed_for_waiting() -> None:
    """A run's limit includes half an hour for waiting on slots. A step that found its slot free
    would otherwise read for that half hour too, while every other lane waits for the slot."""
    before = time.time()
    with dg.instance_for_test() as instance:
        assert dg.materialize(
            [probe], instance=instance, tags={MAX_RUNTIME_SECONDS_TAG: "36000"}
        ).success
    (stop,) = SEEN
    assert before + runtime.STEP_SECONDS <= stop <= time.time() + runtime.STEP_SECONDS


def test_a_run_with_no_limit_never_stops() -> None:
    with dg.instance_for_test() as instance:
        assert dg.materialize([probe], instance=instance).success
    assert [math.inf] == SEEN


LANES: list[tuple[ModuleType, str, str]] = [
    (segments, "sec_segment", "SEGMENT_OUTCOMES"),
    (segments, "cninfo_segment", "CNINFO_OUTCOMES"),
    (segments, "dart_segment", "DART_OUTCOMES"),
    (segments, "nse_segment", "NSE_OUTCOMES"),
    (edinet, "edinet_segment", "SEGMENT_OUTCOMES"),
    (esef, "esef_segment", "ESEF_OUTCOMES"),
    (mops, "mops_segment", "MOPS_OUTCOMES"),
]


@pytest.mark.parametrize(("module", "asset", "outcomes"), LANES, ids=[a for _, a, _ in LANES])
def test_every_segment_lane_checks_its_stop_time_before_each_report(
    module: ModuleType, asset: str, outcomes: str
) -> None:
    # A structural check, because a stage 2 is a 200-line function behind fakes of its own in each
    # lane's tests: the stop time is taken once, and checked before each report is considered.
    source = inspect.getsource(getattr(module, asset).op.compute_fn.decorated_fn)
    assert "stop = stop_at(context)" in source
    assert re.search(
        r'stats\["filings"\] \+= 1\n\s+if time\.time\(\) >= stop:\n'
        r'\s+stats\["unreached"\] \+= 1\n\s+continue',
        source,
    ), f"{asset} must check its stop time before each report"
    assert "unreached" in getattr(module, outcomes)
