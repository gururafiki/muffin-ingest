"""One side of the company-facts gate (`facts_gate.sh`).

  --queries <folder>                 writes the SQL that dumps what the reader needs for <folder>/sample.txt
  --read <folder> <out.jsonl> [lib]  reads every sampled filer's stored answer, with <lib> first on the path

A figure is [cik, source, period type, period end, line, value]. The calendar is production's own, so a side that
builds calendars differently is not seen here.
"""

import csv
import json
import sys
import time
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

HEAD = "set statement_timeout='55s'; set default_transaction_read_only=on;\n"


def queries(folder: Path) -> None:
    ciks = ",".join(str(int(c)) for c in (folder / "sample.txt").read_text().split())
    one = (
        "(select distinct on (cik) cik, security_id from market.security "
        f"where cik in ({ciks}) order by cik, security_id)"
    )
    yahoo = "market.security_statement st join market.metric_source_field f on f.source_code = st.source_code " \
        "and f.statement = st.statement"
    wanted = "st.source_code = 'yfinance' and jsonb_typeof(st.data->f.field) = 'number'"
    dumps = {
        "calendars": "select s.cik, p.regime, p.fiscal_year, p.fiscal_period, p.period_start, p.period_end, "
        f"p.is_canonical, p.is_observed, p.is_recast from market.fiscal_period p join {one} s using (security_id)",
        "concepts": "select metric_code, taxonomy, concept, coalesce(fact_priority, priority), unit "
        "from market.xbrl_concept union all select metric_code, taxonomy, concept, priority, unit "
        "from market.xbrl_fact_concept order by 1, 2, 3",
        "lines": "select metric_code, statement from market.metric_source_field where source_code = 'sec-xbrl'",
        # Every line, in the sign a filing states it: the reader keeps those it lets Yahoo judge.
        "judge": "select s.cik, f.metric_code, st.period_type, st.period_ending, "
        "f.sign * coalesce(own.sign, 1) * (st.data->>f.field)::numeric "
        f"from {yahoo} join {one} s using (security_id) left join lateral (select max(o.sign) as sign "
        "from market.metric_source_field o where o.source_code = 'sec-xbrl' "
        f"and o.metric_code = f.metric_code) own on true where {wanted} "
        "and st.period_type in ('annual', 'quarter')",
        "yahoo": "select s.cik, f.metric_code, st.period_ending, f.sign * (st.data->>f.field)::numeric "
        f"from {yahoo} join {one} s using (security_id) where {wanted} and st.period_type = 'annual'",
    }
    for name, query in dumps.items():
        (folder / f"{name}.sql").write_text(f"{HEAD}\\copy ({query}) to stdout csv\n")


class Rows:
    """A connection whose one answer is already read."""

    def __init__(self, rows: list[tuple[str, ...]]) -> None:
        self.rows = rows

    def cursor(self) -> "Rows":
        return self

    def __enter__(self) -> "Rows":
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def execute(self, *_: object) -> None:
        return None

    def fetchall(self) -> list[tuple[str, ...]]:
        return self.rows


def read(folder: Path, out: Path, lib: str | None) -> None:
    if lib:
        sys.path.insert(0, lib)
    import pyarrow.parquet as pq
    from muffin_ingest.facets import fiscal, sec_facts

    print(sec_facts.__file__, flush=True)  # which library this side really read with
    day = date.fromisoformat

    def table(name: str) -> list[list[str]]:
        return list(csv.reader((folder / f"{name}.csv").open()))

    concepts = sec_facts.concepts(Rows([tuple(r) for r in table("concepts")]))
    lines = {m: s for m, s in table("lines")}
    periods: dict[int, list[fiscal.Period]] = defaultdict(list)
    for r in table("calendars"):
        periods[int(r[0])].append(
            fiscal.Period(
                int(r[1]), int(r[2]), r[3], day(r[4]), day(r[5]), r[6] == "t", r[7] == "t", r[8] == "t"
            )
        )
    # What Yahoo states for the lines the reader lets it judge (`sec_facts.JUDGED`).
    judge: dict[int, dict[str, dict[tuple[str, date], float]]] = defaultdict(lambda: defaultdict(dict))
    for r in table("judge"):
        if r[1] in getattr(sec_facts, "JUDGED", ("revenue",)):
            judge[int(r[0])][r[1]][(r[2], day(r[3]))] = float(r[4])
    currencies = set("USD EUR GBP CAD JPY CNY TWD BRL MXN CHF DKK SEK NOK AUD INR ILS KRW HKD SGD".split())
    stats: Counter[str] = Counter()
    started, filers = time.monotonic(), 0
    with out.open("w") as sink:
        for cik in (folder / "sample.txt").read_text().split():
            path = Path(f"/raw/raw_sec_companyfacts/{cik}.parquet")
            if not path.exists() or not periods[int(cik)]:
                stats["skipped"] += 1
                continue
            body = pq.read_table(path, columns=["body"]).column("body")[-1].as_py()
            try:
                facts = sec_facts.read(body, concepts).facts
            except fiscal.FactsUnreadable:
                stats["unreadable"] += 1
                continue
            theirs = judge[int(cik)]
            # A library from before muffin-ingest#329 took Yahoo's revenue alone.
            whole = hasattr(sec_facts, "JUDGED")
            named = sec_facts.for_company(concepts, facts, theirs if whole else theirs["revenue"], stats)
            rows = sec_facts.statement_rows(
                facts, fiscal.Calendar([], periods[int(cik)]), named, lines,
                security_ids=[cik], known_currencies=currencies, as_of="gate",
                **({"yahoo": theirs} if whole else {}),
            ).rows  # fmt: skip
            for row in rows:
                at = [cik, row["source_code"], row["period_type"], str(row["period_ending"])]
                for line, value in json.loads(row["data"]).items():
                    if line not in ("period_ending", "computed"):
                        sink.write(json.dumps([*at, line, value]) + "\n")
            filers += 1
    print(filers, "filers", round(time.monotonic() - started), "s", dict(stats))


if __name__ == "__main__":
    if sys.argv[1] == "--queries":
        queries(Path(sys.argv[2]))
    else:
        read(Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4] if len(sys.argv) > 4 else None)
