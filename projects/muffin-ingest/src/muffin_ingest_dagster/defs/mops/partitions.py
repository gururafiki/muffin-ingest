"""Taiwan's filer grid."""

import dagster as dg

#: THE NAME IS STATE (`tests/test_definitions_snapshot.py`): partition status is keyed on it.
MOPS_FILER_PARTITION = "mops_filer"

#: ONE KEY PER COMPANY CODE (`2317`), which MOPS's list is asked with: one list per company, then
#: its annual reports. Keys are added by `new_mops_filers` from `market.security_filer`.
mops_filers = dg.DynamicPartitionsDefinition(name=MOPS_FILER_PARTITION)

#: HOW MANY FILERS ONE RUN COVERS. MOPS refuses above ~15 requests a minute, so requests are seven
#: seconds apart, and a filer first visited holds ~13 annual reports (FY2013 on), two requests each:
#: ~27 requests, ~3 minutes. Run budgets stop a run at 15 minutes, so ten filers' first visits take
#: a few runs, and a filer visited again costs one list.
MOPS_FILERS_PER_RUN = 10
