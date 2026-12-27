"""The registries that map a company to its regulator, over a fake database."""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import dagster as dg

from muffin_ingest_dagster.defs.registries import core

CALLS: list[tuple[str, tuple[Any, ...]]] = []
HELD = ["INE002A01018", "INE419M01027", "INE572A01036"]
NSE = """SYMBOL,NAME OF COMPANY, SERIES, DATE OF LISTING, PAID UP VALUE, MARKET LOT, ISIN NUMBER, FACE VALUE
RELIANCE,Reliance Industries Limited,EQ,29-NOV-1995,10,1,INE002A01018,10
TDPOWERSYS,TD Power Systems Limited,EQ,08-SEP-2011,1,1,INE419M01035,1
"""  # noqa: E501


class Cursor:
    def __init__(self) -> None:
        self.rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        CALLS.append((" ".join(sql.split()), tuple(params)))
        self.rows = [(i,) for i in HELD] if "security_identifier" in sql else [(2,)]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows

    def fetchone(self) -> tuple[Any, ...]:
        return self.rows[0]


class Connection:
    def __enter__(self) -> Connection:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def cursor(self) -> Cursor:
        return Cursor()

    def commit(self) -> None:
        CALLS.append(("commit", ()))


class FakePostgres(dg.ConfigurableResource):  # type: ignore[type-arg]
    def connect(self) -> Connection:
        return Connection()


def test_a_split_s_older_isin_is_mapped_beside_the_exact_ones(tmp_path: Path) -> None:
    CALLS.clear()

    @dg.asset(name="raw_nse_equity_list")
    def equity_list() -> list[dict[str, Any]]:
        return [{"body": NSE.encode()}]

    with dg.instance_for_test(temp_dir=str(tmp_path)) as instance:
        result = dg.materialize(
            [equity_list, core.security_nse_filer],
            resources={"postgres": FakePostgres()},
            instance=instance,
        )
    assert result.success
    applied = [json.loads(p[0]) for sql, p in CALLS if "apply_nse_symbol_map" in sql]
    assert applied == [
        {"INE002A01018": "RELIANCE", "INE419M01035": "TDPOWERSYS", "INE419M01027": "TDPOWERSYS"}
    ]
    meta = result.asset_materializations_for_node("security_nse_filer")[0].metadata
    assert (meta["equities"].value, meta["renewed_isins"].value) == (2, 1)
    assert CALLS[-1][0] == "commit"
