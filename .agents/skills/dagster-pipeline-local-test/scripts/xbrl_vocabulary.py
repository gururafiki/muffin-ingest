"""Print production's vocabulary for one regulator, and each filer's SIC, as JSON for `xbrl_gate.py`.

    ssh muffin 'docker exec -i $(docker ps -qf name=muffin_muffin-ingest) python - sec' \
      < xbrl_vocabulary.py > vocabulary.json

Then set `proposed` to the fallback concepts a migration would add, as
[metric, concept, priority, sic_from, sic_to].
"""

import json
import os
import sys
from dataclasses import astuple

import psycopg
from muffin_ingest.facets import sec_segments, segments

with psycopg.connect(
    os.environ["INGEST_DATABASE_URL"], options="-c statement_timeout=60000"
) as conn:
    conn.read_only = True
    v = segments.vocabulary(conn, sys.argv[1])
    held = conn.execute("select distinct cik from market.security where cik is not null").fetchall()
    sic = sec_segments.sic_by_cik(conn, [int(cik) for (cik,) in held])
print(
    json.dumps(
        {
            "axes": [astuple(a) for a in v.axes],
            "concepts": [astuple(c) for c in v.concepts],
            "roles": [astuple(r) for r in v.roles],
            "parser_version": v.parser_version,
            "fallback": [astuple(c) for c in v.fallback_concepts],
            "geography": sorted(v.geography),
            "sic": sic,
            "proposed": [],
        }
    )
)
