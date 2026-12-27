"""Wikidata's public query service (query.wikidata.org): the industries a company is listed under.

THE ONLY MULTI-VALUED CLASSIFICATION HERE. Every other source gives a company one industry; Wikidata
gives Amazon retail, web service, e-commerce and web hosting service. It is crowd-sourced and its
grain varies (Nestlé is "food industry", Apple has seven), so it ranks last of every source
(`market.data_source`, 30) and never decides a company's sector.

ONE REQUEST ASKS ABOUT MANY COMPANIES (SPARQL `VALUES`), by one identifier: 500 ISINs took 2-5 s on
2026-12-27, and 200 under one. The service is shared and free, with a 60-second query limit and a
politeness limit rather than a quota, so few large questions are the polite form. It asks for a
User-Agent that says how to reach the client, which `settings.user_agent()` carries.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Final

from muffin_ingest import metrics, settings
from muffin_ingest.providers.documents import Document, DocumentRefused

REAL_ORIGIN: Final = "https://query.wikidata.org"
#: The name its requests are counted under, its cache location and its `market.data_source` row.
PROVIDER: Final = "wikidata"

#: An identifier is letters and digits. Anything else could end the query's string literal, and the
#: rest of the value would be read as part of the question.
_IDENTIFIER = re.compile(r"^[A-Za-z0-9]+$")

#: The cache keeps an answer for 30 days and serves an expired one once more while it refreshes, so
#: a company asked again after a quarter would get last quarter's answer.
PAST_THE_CACHE: Final = {"X-Muffin-Cache-Bypass": "1"}

#: Longer than the service's own 60-second limit, so a slow query ends with its answer, not ours.
TIMEOUT_S: Final = 75.0


def question(prop: str, values: Sequence[str]) -> str:
    """The SPARQL question: each company holding one of `values` under `prop`, and its industries
    (P452) with their English names. A company with no industry still answers, with none."""
    odd = [v for v in (prop, *values) if not _IDENTIFIER.match(v)]
    if odd or not values:
        raise ValueError(f"not identifiers to ask Wikidata about: {odd or 'none given'}")
    listed = " ".join(f'"{v}"' for v in values)
    return (
        "SELECT ?asked ?company ?companyLabel ?industry ?industryLabel WHERE { "
        f"VALUES ?asked {{ {listed} }} "
        f"?company wdt:{prop} ?asked . "
        'OPTIONAL { ?company rdfs:label ?companyLabel FILTER(lang(?companyLabel)="en") } '
        "OPTIONAL { ?company wdt:P452 ?industry . "
        '?industry rdfs:label ?industryLabel FILTER(lang(?industryLabel)="en") } }'
    )


def ask(prop: str, values: Sequence[str]) -> Document:
    """The service's answer, whole. Raises `DocumentRefused` when it did not answer."""
    import httpx

    url = f"{settings.provider_base('wikidata', REAL_ORIGIN)}/sparql"
    headers = {
        "User-Agent": settings.user_agent(),
        "Accept": "application/sparql-results+json",
        **PAST_THE_CACHE,
    }
    refused: DocumentRefused | None = None
    with metrics.request(PROVIDER) as outcome:
        try:
            response = httpx.post(
                url, data={"query": question(prop, values)}, headers=headers, timeout=TIMEOUT_S
            )
        except httpx.HTTPError as exc:  # transport: never an absence
            raise DocumentRefused(f"wikidata {prop}: {type(exc).__name__}") from exc
        if response.status_code != 200:
            outcome["outcome"] = "throttled" if response.status_code == 429 else "refused"
            refused = DocumentRefused(f"wikidata {prop}: HTTP {response.status_code}")
    # RAISED OUTSIDE THE METRICS BLOCK, which records any exception escaping it as `transport`.
    if refused is not None:
        raise refused
    return Document(
        url=f"{REAL_ORIGIN}/sparql",
        body=response.content,
        content_type=response.headers.get("content-type", "application/octet-stream"),
        fetched_at=datetime.now(UTC),
    )
