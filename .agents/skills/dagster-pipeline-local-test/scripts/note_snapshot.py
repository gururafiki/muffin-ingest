"""Production's note-reader vocabulary (rules, axes, parser version per regulator), read-only, to
/work/vocab.json. Run in a container from the running image, in the code location's network,
with INGEST_DATABASE_URL passed by NAME (note_gate.sh does)."""

import json
import os

import psycopg
from muffin_ingest.facets import edinet as fe
from muffin_ingest.facets import esef

conn = psycopg.connect(os.environ["INGEST_DATABASE_URL"])
conn.read_only = True
out = {}
for mod in (fe, esef):
    with conn.cursor() as cur:
        cur.execute(mod.RULES, (mod.REGULATOR,))
        rules = [list(map(str, r)) for r in cur.fetchall()]
        cur.execute(mod.AXES, (mod.REGULATOR,))
        axes = [list(map(str, r)) for r in cur.fetchall()]
        cur.execute(mod.PARSER_VERSION, (mod.REGULATOR,))
        version = int(cur.fetchone()[0])
    out[mod.REGULATOR] = {"rules": rules, "axes": axes, "version": version}
json.dump(out, open("/work/vocab.json", "w", encoding="utf-8"), ensure_ascii=False)
print({k: (len(v["rules"]), len(v["axes"]), v["version"]) for k, v in out.items()})
