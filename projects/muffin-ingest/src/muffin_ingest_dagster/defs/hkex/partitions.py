"""Hong Kong's two grids: the market's filing years, and the filers."""

import dagster as dg
from muffin_ingest.facets import hkex as fh

#: THE NAME IS STATE (`tests/test_definitions_snapshot.py`): partition status is keyed on it.
HKEX_FILER_PARTITION = "hkex_filer"

#: ONE PARTITION PER FILING YEAR: HKEXnews answers for the whole market, so the list is asked once a
#: year of history and once a day for the current one. `end_offset=1`: the year in progress is a
#: partition from its first day.
hkex_years = dg.TimeWindowPartitionsDefinition(
    start=str(fh.FIRST_YEAR),
    fmt="%Y",
    cron_schedule="0 0 1 1 *",
    timezone="Asia/Hong_Kong",
    end_offset=1,
)

#: ONE KEY PER STOCK CODE (`00700`). Keys are added by `new_hkex_filers`.
hkex_filers = dg.DynamicPartitionsDefinition(name=HKEX_FILER_PARTITION)

#: HOW MANY FILERS ONE RUN COVERS. A filer has ~13 reports since 2007 at ~6.4 MB each, so the
#: first visit to ten filers is ~135 reports: ~7 minutes of requests three seconds apart and ~870 MB, which the
#: byte budget ends sooner; what is left is due at the next wave.
HKEX_FILERS_PER_RUN = 10
