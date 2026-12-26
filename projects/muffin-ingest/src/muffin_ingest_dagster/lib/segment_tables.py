"""Writing one filing's segments: its rows, what it no longer states, and the mark that it was read.

FOUR LANES WRITE SEGMENTS (SEC, DART, NSE, CNINFO), so the rule lives here once. The edge carried a
copy in each of its four handlers.

A PARSER RULE THAT STOPS EMITTING A FACT CANNOT RETRACT IT BY UPSERTING. A member the parser now
drops is never offered again, so its last row would stand for ever in a served partition. Measured
2026-09-05, the day the subtotal rule shipped: 41 subtotal rows still sat in partition 1 beside
their own children. So a filing's rows are RETRACTED PER ACCESSION: after the upsert, every row
this filing owns that the parse no longer produces is deleted. Per accession and never on the
row's key, which leaves the accession out so that a newer filing restating a period takes the row
over; a row another filing owns is not this filing's to delete.

A ROW IS REPLACED ONLY BY A FILING FILED NO EARLIER THAN THE ONE HOLDING IT. The key leaves the
accession out, so whichever filing was written last owned a period both state, and the lane relied
on writing a filer's filings oldest first within a run. That held for a wave and failed for a
re-read: reading an older filing again on its own (a hand `reread`, or the 2026-11-14 re-queue of
filings the edge had read as having no instance) would have taken its periods back from the newer
filing, with values from before the newer one restated them. So the newer filing keeps the row,
and the older filing's row for that key is counted `kept_by_newer` and not written. Ties on the
filing date go to the larger accession, as a later submission sorts.

AND ONLY WHILE THE NEWER FILING'S OWN READING IS CURRENT. A filing that is itself due is about to be
read again, and what it holds is the old reader's. A filer's filings are read oldest first, so last
year's report was turned away by a row this year's then gave up, and the year had no split at all:
found 2026-12-26, when Taiwan's prior-year segments moved from the regions to the segments. So a due
filing gives way; read next, it takes back whatever it still states.

ONLY WHEN THE DOCUMENT WAS READ. A filing with no instance, or one refused for its size, says
nothing about its segments: its rows stand, and it is still marked as read, because both are facts
about an immutable document. The edge's first retraction ran on those too and removed 91 rows in
three hours.
"""

import json
from collections import Counter
from collections.abc import Collection, Sequence
from datetime import UTC, date, datetime
from typing import Any

from muffin_ingest.facets import segments
from muffin_ingest.facets.segment_note import NoteTable
from muffin_ingest.facets.segments import SegmentFact
from muffin_ingest.writers import DbCursor, retract_unproduced, upsert

TABLE = "market.security_segment"
#: The key named by CONSTRAINT, not by its columns, so this writer survives the key gaining a
#: column (`qualifiers`, 2026-12-06): a column list stops matching any index the moment it does.
KEY_CONSTRAINT = "security_segment_pkey"

#: The keys of `security_id`'s rows that a filing filed after `accession` holds, for the periods
#: given, where it was read at the parser version given. A row whose filing is not in
#: `security_filing` (no date) never outranks this one.
HELD_BY_NEWER = """
select g.axis, g.member_code, g.parent_key, g.metric_code, g.period_type, g.period_ending::text,
       g.qualifiers
  from market.security_segment g
  join market.security_filing f
    on f.security_id = g.security_id and f.accession_number = g.accession_number
 where g.security_id = %s
   and g.accession_number <> %s
   and g.period_ending = any(%s::date[])
   and (f.filing_date > %s or (f.filing_date = %s and g.accession_number > %s))
   and coalesce(f.segments_parser_version, 0) >= %s
"""

#: `SEGMENT_KEY` without `security_id`, in `HELD_BY_NEWER`'s column order.
_KEY = [k for k in segments.SEGMENT_KEY if k != "security_id"]


def _held_by_newer(
    cur: DbCursor,
    *,
    security_id: str,
    accession: str,
    filed: date,
    rows: Sequence[dict[str, Any]],
    parser_version: int,
) -> set[tuple[str, ...]]:
    periods = sorted({str(row["period_ending"]) for row in rows})
    if not periods:
        return set()
    cur.execute(
        HELD_BY_NEWER,
        (security_id, accession, periods, filed, filed, accession, parser_version),
    )
    return {tuple(str(v) for v in held) for held in cur.fetchall()}


def file_filing(
    cur: DbCursor,
    *,
    security_ids: Sequence[str],
    accession: str,
    filed: date,
    facts: Sequence[SegmentFact] | None,
    source: str,
    as_of: str,
    known_currencies: Collection[str],
    parser_version: int,
) -> Counter[str]:
    """One filing, for each security it is written for, in the caller's transaction.

    `facts` is None when no document was read; an empty list is a document read that discloses no
    segments, which retracts what the filing owned.
    """
    stats: Counter[str] = Counter()
    if facts is not None:
        for security_id in security_ids:
            rows, built = segments.segment_rows(
                facts,
                security_id=security_id,
                accession=accession,
                source=source,
                as_of=as_of,
                known_currencies=known_currencies,
            )
            stats.update(built)
            newer = _held_by_newer(
                cur,
                security_id=security_id,
                accession=accession,
                filed=filed,
                rows=rows,
                parser_version=parser_version,
            )
            ours = [r for r in rows if tuple(str(r[k]) for k in _KEY) not in newer]
            stats["kept_by_newer"] += len(rows) - len(ours)
            written = upsert(
                cur,
                TABLE,
                ours,
                conflict=segments.SEGMENT_KEY,
                constraint=KEY_CONSTRAINT,
                update=segments.SEGMENT_UPDATE,
                compare=segments.SEGMENT_COMPARE,
                computed=["parent_key"],
            )
            stats["rows"] += written.written
            stats["changed"] += 0 if written.changed is None else written.changed
            stats["collapsed"] += written.collapsed
            retracted = retract_unproduced(
                cur,
                TABLE,
                rows,
                scope={"security_id": security_id, "accession_number": accession},
                key=segments.SEGMENT_RETRACT_KEY,
                types=segments.SEGMENT_RETRACT_TYPES,
            )
            stats["retracted"] += retracted.retracted
    cur.execute(
        segments.STAMP_PARSED,
        (datetime.now(UTC), parser_version, accession, list(security_ids)),
    )
    stats["stamped"] += len(security_ids)
    return stats


NOTE_TABLE = "market.segment_note_table"
NOTE_TABLE_KEY = ("source_code", "accession_number", "position")
NOTE_TABLE_UPDATE = (
    "block", "heading", "rows", "kind", "outcome", "scale", "parser_version", "as_of",
)  # fmt: skip
#: What decides an update: the table itself and what the reader made of it. `as_of` is when, not
#: what, so a re-read that finds the same tables rewrites none of them.
NOTE_TABLE_COMPARE = NOTE_TABLE_UPDATE[:-1]


def file_note_tables(
    cur: DbCursor,
    *,
    accession: str,
    source: str,
    block: str | None,
    tables: Sequence[NoteTable],
    as_of: str,
    parser_version: int,
) -> Counter[str]:
    """Every table of one filing's segment note, as printed (the user, 2026-12-07), in the
    caller's transaction.

    Per ACCESSION, not per security: a filing serves every listing of its filer, and
    `security_filing` says which. Called only for a document that was read, as `file_filing`'s
    retraction is: a table the filing no longer yields (a reader that now splits two tables) is
    deleted, and a filing that now has no note withdraws all of its tables."""
    rows: list[dict[str, Any]] = [
        {
            "source_code": source,
            "accession_number": accession,
            "position": t.position,
            "block": block,
            "heading": t.heading,
            "rows": json.dumps(t.rows, ensure_ascii=False),
            "kind": t.kind,
            "outcome": t.outcome,
            "scale": t.scale,
            "parser_version": parser_version,
            "as_of": as_of,
        }
        for t in tables
    ]
    stats: Counter[str] = Counter()
    written = upsert(
        cur,
        NOTE_TABLE,
        rows,
        conflict=NOTE_TABLE_KEY,
        update=NOTE_TABLE_UPDATE,
        compare=NOTE_TABLE_COMPARE,
    )
    stats["note_tables"] += written.written
    stats["note_tables_changed"] += 0 if written.changed is None else written.changed
    retracted = retract_unproduced(
        cur,
        NOTE_TABLE,
        rows,
        scope={"source_code": source, "accession_number": accession},
        key=["position"],
        types={"position": "integer"},
    )
    stats["note_tables_retracted"] += retracted.retracted
    return stats
