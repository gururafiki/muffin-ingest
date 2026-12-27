"""Every scheduled run carries a time limit, sized from what its job measured.

`run_monitoring` ends a run past `dagster/max_runtime`, or past the instance's six-hour default when
the run carries none. The limit has to be on the RUN, and a schedule reaches its runs in two ways:
a job's `run_tags`, and a plain `ScheduleDefinition`'s own `tags`. Both are checked here, together
with one evaluation proving the second way really lands on the run request rather than only
labelling the schedule in the UI.
"""

from __future__ import annotations

import dagster as dg
from dagster._core.storage.tags import MAX_RUNTIME_SECONDS_TAG, PRIORITY_TAG

from muffin_ingest_dagster.defs.companies.automation import COMPANY_SCHEDULE
from muffin_ingest_dagster.defs.companies.raw import CompanyRun
from muffin_ingest_dagster.defs.earnings.automation import AFTER_REPORT_SCHEDULE
from muffin_ingest_dagster.defs.earnings.raw import AfterReportRun
from muffin_ingest_dagster.defs.edinet.automation import DAILY_SCHEDULE as EDINET_DAILY
from muffin_ingest_dagster.defs.edinet.raw import EdinetDayRun, EdinetFilingRun
from muffin_ingest_dagster.defs.esef.raw import EsefRun
from muffin_ingest_dagster.defs.mops.raw import MopsRun
from muffin_ingest_dagster.defs.platform.event_log import (
    EventLogRun,
    dagster_event_log_schedule,
)
from muffin_ingest_dagster.defs.platform.heartbeat import heartbeat_schedule
from muffin_ingest_dagster.defs.prices.automation import SWEEP_SCHEDULE
from muffin_ingest_dagster.defs.promotion.automation import PROBE_SCHEDULE
from muffin_ingest_dagster.defs.promotion.raw import ProbeRun
from muffin_ingest_dagster.defs.sec.automation import DATASET_SCHEDULE, INDEX_SCHEDULE
from muffin_ingest_dagster.defs.sec.raw import Form4Run
from muffin_ingest_dagster.defs.segments.raw import CninfoRun, DartRun, NseRun
from muffin_ingest_dagster.lib import priority, runtime
from tests import loaded_defs


def _work(run: dict[str, str]) -> float:
    """What a limit leaves for the work itself, with the time a run may wait for slots taken off."""
    return float(run[MAX_RUNTIME_SECONDS_TAG]) - runtime.SLOT_WAIT_SECONDS


def _limits() -> dict[str, str | None]:
    repo = loaded_defs().get_repository_def()
    limits: dict[str, str | None] = {}
    for schedule in repo.schedule_defs:
        job = repo.get_job(schedule.job_name)
        tags = {**job.run_tags, **schedule.tags}
        limits[schedule.name] = tags.get(MAX_RUNTIME_SECONDS_TAG)
    return limits


def test_every_scheduled_run_has_a_time_limit() -> None:
    """A schedule added without one would run under the six-hour default, unnoticed."""
    limits = _limits()
    assert limits, "no schedules were loaded"
    missing = sorted(name for name, limit in limits.items() if limit is None)
    assert not missing, f"scheduled runs with no time limit: {missing}"


def test_the_two_sweeps_get_room_for_their_work_and_the_rest_are_short() -> None:
    """THE SIZES ARE DIFFERENT ON PURPOSE. A nightly price run that finds securities with nothing
    stored fetches each one's whole history, and its slowest real run took 579 s. Held to the short
    jobs' five minutes, those runs would end every night and the securities would never get a
    history, so the sweep must keep its own, longer limit.

    The company rotation is the second long lane: up to three paced requests for each of 100
    companies, bounded by its own budget, then stage 2. Its limit must leave that budget room, or
    the monitor ends a run that is still writing.

    The weekly promotion probe is the third: ~1,000 paced chart requests, bounded by its own budget.

    The SEC lanes are the fourth and fifth: a day's Form 4s at 5 a second, bounded by their own
    budget, and a quarter's data set of ~100,000 lines written in one transaction.

    CNINFO is the sixth and seventh: a run's reports are bounded by their own budget and then each
    read in a child, and retention rewrites files that can hold hundreds of megabytes.

    DART is the eighth and ninth: its registry alone took 346 s from the node (2026-11-16), and a
    filer run's archives are bounded by their own budget, at up to 115 s each from outside Korea.

    NSE is the tenth: 25 filers' results lists and their instances, bounded by their own budget.

    EDINET is the eleventh: thirty days' lists, or ten filers' archives, each within a budget.

    ESEF is the twelfth: five filers' lists and reports, one request every eight seconds, within a
    budget.

    The visit after a report is the thirteenth: up to ~350 paced summary requests, within a budget.

    Wikidata's industries are the fourteenth: a minute's questions, and five minutes before each of
    two retries of a service that times out now and then.

    The served tables are the fifteenth: seconds in a quiet hour, and minutes after a regulator is
    read again or when the whole table is computed.
    """
    limits = _limits()
    assert limits[SWEEP_SCHEDULE] == runtime.PRICE_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert limits[COMPANY_SCHEDULE] == runtime.COMPANY_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert limits[PROBE_SCHEDULE] == runtime.PROMOTION_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert limits[INDEX_SCHEDULE] == runtime.SEC_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert limits[DATASET_SCHEDULE] == runtime.SEC_DATASET_RUN[MAX_RUNTIME_SECONDS_TAG]
    long_lanes = {
        SWEEP_SCHEDULE,
        COMPANY_SCHEDULE,
        PROBE_SCHEDULE,
        INDEX_SCHEDULE,
        DATASET_SCHEDULE,
        "wikidata_industries",
        "serving_tables_hourly",
        "segment_spine_rebuild_daily",
        "cninfo_filers_floor",
        "cninfo_retention",
        "dart_corp_codes",
        "dart_filers_floor",
        "nse_filers_floor",
        EDINET_DAILY,
        "esef_filers_floor",
        "mops_filers_floor",
        AFTER_REPORT_SCHEDULE,
        dagster_event_log_schedule.name,
    }
    assert limits["cninfo_filers_floor"] == runtime.CNINFO_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert limits["cninfo_retention"] == runtime.CNINFO_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert _work(runtime.CNINFO_RUN) >= 2 * CninfoRun().budget_seconds, "below 2x the budget"
    assert limits["dart_corp_codes"] == runtime.DART_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert limits["dart_filers_floor"] == runtime.DART_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert _work(runtime.DART_RUN) >= 2 * DartRun().budget_seconds, "below 2x the budget"
    assert _work(runtime.DART_RUN) > 3 * 346, "below 3x the registry"
    assert limits["nse_filers_floor"] == runtime.NSE_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert _work(runtime.NSE_RUN) >= 2 * NseRun().budget_seconds, "below 2x the budget"
    assert limits[EDINET_DAILY] == runtime.EDINET_RUN[MAX_RUNTIME_SECONDS_TAG]
    edinet_budget = max(EdinetDayRun().budget_seconds, EdinetFilingRun().budget_seconds)
    assert _work(runtime.EDINET_RUN) >= 2 * edinet_budget, "below 2x the budget"
    assert limits["esef_filers_floor"] == runtime.XBRL_ORG_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert _work(runtime.XBRL_ORG_RUN) >= 2 * EsefRun().budget_seconds, "below 2x the budget"
    assert limits["mops_filers_floor"] == runtime.MOPS_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert _work(runtime.MOPS_RUN) >= 2 * MopsRun().budget_seconds, "below 2x the budget"
    assert limits[AFTER_REPORT_SCHEDULE] == runtime.COMPANY_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert _work(runtime.COMPANY_RUN) >= 2 * AfterReportRun().budget_seconds, "below 2x the budget"
    assert limits[dagster_event_log_schedule.name] == runtime.EVENT_LOG_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert _work(runtime.EVENT_LOG_RUN) >= 2 * EventLogRun().max_seconds, "below 2x the budget"
    others = {name: limit for name, limit in limits.items() if name not in long_lanes}
    assert set(others.values()) == {runtime.SHORT_RUN[MAX_RUNTIME_SECONDS_TAG]}, others
    assert _work(runtime.PRICE_RUN) >= 3 * 579, "below 3x the slowest run"
    budget = CompanyRun().budget_seconds
    assert _work(runtime.COMPANY_RUN) >= 2 * budget, "below 2x the budget"
    probe_budget = ProbeRun().budget_seconds
    assert _work(runtime.PROMOTION_RUN) > probe_budget, "below the budget"
    form4_budget = Form4Run().budget_seconds
    assert _work(runtime.SEC_RUN) >= 2 * form4_budget, "below 2x the budget"


def test_a_plain_schedule_s_tags_reach_its_run_request() -> None:
    """`ScheduleDefinition(tags=…)` labels the schedule, and reaches its runs only when the schedule
    has no execution function. Evaluated rather than read, so a Dagster change to that rule fails
    here instead of leaving the heartbeat, the registries and the fund directory unlimited.

    A CONTEXT MANAGER, WITH NO INSTANCE OF ITS OWN. Built over `instance_for_test()` and left open,
    the context kept a global definitions-state storage bound to that closed instance, and the next
    test file to load `Definitions` failed on "Attempted to resolve undefined DagsterInstance
    weakref" — in another test, for a reason it had nothing to do with.
    """
    with dg.build_schedule_context() as context:
        result = heartbeat_schedule.evaluate_tick(context)
    requests = result.run_requests or []
    assert len(requests) == 1
    limit = runtime.SHORT_RUN[MAX_RUNTIME_SECONDS_TAG]
    assert requests[0].tags.get(MAX_RUNTIME_SECONDS_TAG) == limit


def test_the_heartbeat_goes_before_every_other_run() -> None:
    """The canary must not queue behind the work it watches: since pools are held per step, the
    price night's runs fill every run slot, and the beat of 00:07 on 2026-12-27 stood behind eighty
    of them. Its priority must reach the run request, and no lane's may be higher."""
    with dg.build_schedule_context() as context:
        requests = heartbeat_schedule.evaluate_tick(context).run_requests or []
    mine = int(requests[0].tags[PRIORITY_TAG])
    lanes = (priority.SHORT_LANE, priority.COMPANY_LANE, priority.FLOOR_LANE)
    assert mine == max(int(lane[PRIORITY_TAG]) for lane in lanes) and mine > 0
