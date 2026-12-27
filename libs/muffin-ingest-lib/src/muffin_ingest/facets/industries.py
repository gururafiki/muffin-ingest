"""The industries Wikidata lists a company under: which companies are asked when, and what the
answers say.

ASKED BY THREE IDENTIFIERS. The edge function asked by ISIN alone and found 2,929 companies. Of 400
others, Wikidata knew the industry of 14 by their LEI and 7 by their SEC number (2026-12-27): its
editors record one identifier or another, rarely all.
"""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Final

#: Each identifier we hold, and Wikidata's property for it.
PROPERTIES: Final = {"isin": "P946", "lei": "P1278", "cik": "P5531"}

#: A THIRTEENTH OF THE COMPANIES A WEEK, so each is asked again every quarter (the user's decision,
#: 2026-12-27). Fixed: a bucket keeps its companies however many there are.
BUCKETS: Final = 13

#: Companies per question. 500 took up to 5 s of the service's 60.
PER_QUESTION: Final = 250

TAXONOMY: Final = "wikidata"
SOURCE: Final = "wikidata"

#: Every equity with an identifier to ask by. An LEI names the issuer, so each of its listings is
#: labelled alike.
IDENTIFIERS: Final = """
select s.security_id::text, 'isin' as kind, i.value
from market.security s
join market.security_identifier i on i.security_id = s.security_id and i.kind_code = 'isin'
where s.security_type_code = 'equity'
union all
select s.security_id::text, 'lei', r.lei
from market.security s join market.issuer r on r.issuer_id = s.issuer_id
where s.security_type_code = 'equity' and r.lei is not null
union all
select s.security_id::text, 'cik', lpad(s.cik::text, 10, '0')
from market.security s
where s.security_type_code = 'equity' and s.cik is not null
"""

_CLEAN = re.compile(r"^[A-Za-z0-9]+$")


def bucket_of(security_id: str) -> str:
    """The bucket a company is asked in, from its id alone."""
    return f"{int(hashlib.md5(security_id.encode()).hexdigest(), 16) % BUCKETS:02d}"


def bucket_for(day: date) -> str:
    """The bucket of `day`'s week. Weeks are counted, so the order never starts over at New Year."""
    return f"{day.toordinal() // 7 % BUCKETS:02d}"


BUCKET_KEYS: Final = tuple(f"{n:02d}" for n in range(BUCKETS))


def to_ask(rows: Iterable[Sequence[Any]], bucket: str) -> dict[str, list[str]]:
    """The bucket's distinct identifiers, by kind. One that is not letters and digits is left out:
    it could not be asked safely, and names nothing."""
    found: dict[str, set[str]] = {kind: set() for kind in PROPERTIES}
    for security_id, kind, value in rows:
        if bucket_of(str(security_id)) == bucket and value and _CLEAN.match(str(value)):
            found[str(kind)].add(str(value))
    return {kind: sorted(values) for kind, values in found.items()}


def code_of(label: str) -> str:
    """A label's stable code. Wikidata's list of industries is open, so its English name is the
    identity a node has here; the code is what later reads join on."""
    folded = unicodedata.normalize("NFKD", label.lower())
    folded = "".join(c for c in folded if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", "-", folded).strip("-")[:80].rstrip("-")


@dataclass
class Industries:
    """What a bucket's answers say."""

    #: (kind, identifier) -> the industries of the companies holding it, by code.
    by_identifier: dict[tuple[str, str], dict[str, str]] = field(default_factory=dict)
    #: The identifiers some company holds, with an industry or without.
    known: set[tuple[str, str]] = field(default_factory=set)
    asked: int = 0


class NotAnAnswer(ValueError):
    """A body that is not the query service's JSON, or one cut short."""


def read(rows: Iterable[Mapping[str, Any]]) -> Industries:
    """Every stored answer of a bucket, read together."""
    found: dict[tuple[str, str], dict[str, str]] = defaultdict(dict)
    out = Industries()
    for row in rows:
        kind = str(row["identifier"])
        out.asked += len(json.loads(str(row["asked"])))
        try:
            bindings = json.loads(bytes(row["body"]))["results"]["bindings"]
        except (ValueError, KeyError, TypeError) as exc:
            raise NotAnAnswer(f"{row.get('url')} for {kind}: {type(exc).__name__}") from exc
        for binding in bindings:
            key = (kind, str(binding["asked"]["value"]))
            out.known.add(key)
            label = str(binding.get("industryLabel", {}).get("value", "")).strip()
            # A LABEL OF PUNCTUATION HAS NO CODE, and would be a node with an empty name.
            if label and (code := code_of(label)):
                # The first name of a code stands, so two spellings of one industry are one row.
                found[key].setdefault(code, label)
    out.by_identifier = dict(found)
    return out


def by_security(rows: Iterable[Sequence[Any]], industries: Industries) -> dict[str, dict[str, str]]:
    """Each company's industries over every identifier it holds."""
    out: dict[str, dict[str, str]] = defaultdict(dict)
    for security_id, kind, value in rows:
        for code, label in industries.by_identifier.get((str(kind), str(value)), {}).items():
            out[str(security_id)].setdefault(code, label)
    return dict(out)
