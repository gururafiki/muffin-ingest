"""Brazil's two grids: the reference years, and the filers."""

import dagster as dg
from muffin_ingest.facets import cvm as fc

#: THE NAME IS STATE (`tests/test_definitions_snapshot.py`): partition status is keyed on it.
CVM_FILER_PARTITION = "cvm_filer"

#: ONE PARTITION PER REFERENCE YEAR, the year a report is for: CVM publishes one file for each, of
#: the whole market. `end_offset=1`: a company whose year ends in March or June files within it.
cvm_years = dg.TimeWindowPartitionsDefinition(
    start=str(fc.FIRST_YEAR),
    fmt="%Y",
    cron_schedule="0 0 1 1 *",
    timezone="America/Sao_Paulo",
    end_offset=1,
)

#: ONE KEY PER CVM CODE (`005410`). Keys are added by `new_cvm_filers`.
cvm_filers = dg.DynamicPartitionsDefinition(name=CVM_FILER_PARTITION)

#: HOW MANY FILERS ONE RUN COVERS. A report takes 40 to 110 seconds to be served, so a run's
#: 15 minutes hold about 15 of them; in rounds across five filers that is their three newest years.
CVM_FILERS_PER_RUN = 5
