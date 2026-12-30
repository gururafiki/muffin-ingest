# Captured provider payloads

What a provider actually sent, not a shape anyone wrote out. Each section says when it was
captured and how to capture it again.

`price_history.json`, openbb's answer for the price lane captured 2026-09-11, left with that lane on
2026-10-24. The chart lane's own captures are `yahoo_chart_*.body` below.

## `fx_chart.json` — Yahoo's chart endpoint, captured 2026-09-11

Five cases, chosen so each answers a question the others cannot. Every one of them turned out to
carry a fact the code had guessed at:

| case | what it pins |
|---|---|
| `eur_spot` | 6 points over a 5-day window with **a null among them** — `closes[-1]` is not safe |
| `ils_history` | **524** weekly points over ten years; the subunit parent for ILA |
| `gel_history` | **ONE** point, dated today — a history fetch that SUCCEEDS and loads nothing |
| `unknown_pair` | **HTTP 404** with `{"code": "Not Found", "description": "No data found…"}` |
| `twd_inverted` | `USDTWD=X` returns **31.60**, which the plausibility band must refuse |

**The `meta` block is part of the wire shape, not an extra**, and the first capture omitted it —
which cost a production run. Two facts live only there:

* `gmtoffset: 3600` / `exchangeTimezoneName: "Europe/London"`. An FX daily bar is stamped at the
  session's **open** in the exchange's timezone, so the 2026-09-10 session arrives as
  `1788994800` — **2026-09-09T23:00Z**. Reading `.date()` in UTC dates every bar a day early; a
  partition filtering to its own window then reported `outside_window=190` (38 currencies × 5
  points, all of them) and wrote nothing while reporting success.
* `regularMarketTime`. The **last point is often a live quote rather than a completed bar**, and it
  is exactly identifiable: its timestamp *equals* this field, measured to the second on three
  separate series. `GELUSD=X` is the extreme — its only point is the live quote, so Yahoo has no
  completed weekly bar for the lari at all.

`unknown_pair` is why the capture was worth taking. The provider was written to raise on any
non-200, which would have reported every unquoted currency as a *transport* failure — and since a
transport failure must never mark a subject absent, the negative cache could never fill and those
pairs would be re-asked for ever. The status says 404 and the body says the symbol has no data;
only reading the body tells them apart.

Re-capture: run this against the deployed image, which already carries `httpx`.

```bash
ssh muffin 'docker exec -i $(docker ps -qf name=muffin_muffin-ingest) python -' \
  < scripts/capture_fx.py > tests/fixtures/fx_chart.json
```

The arrays are truncated to 600 points; `ils_history` fits whole.

## `openfigi_mapping_local_ums.json` — an every-venue ISIN answer, captured 2026-09-26

One entry of a real `/v3/mapping` body the local rung stored in production
(`raw_figi_local_symbol`, UMS Holdings, `SG1J94892465`, fetched 2026-09-24), kept verbatim and
wrapped as the one-job positional array a one-subject request returns. It is the shape the
US-restricted captures cannot show:

* **26 lines across 25 venues** — Singapore's own `UMSH SP`, the OTC `UMSSF US`, and the European
  composite's many trading lines — so a picker has to choose by venue, not take the first line;
* **one share class (`BBG001SGJVC9`) on 25 of them and none on the 26th** (`UMSHSGD X1`). Lines
  without a class are ordinary — 2,340 of them sat in the stored answers, nearly all common stock —
  so the share-class planner must ignore them rather than read them as disagreement.

Measured over all 1,518 answers stored at the time: 1,393 named exactly one class, 125 none, and
none named two. Re-capture from the node by reading any local-rung partition:

```bash
ssh muffin 'docker exec -i $(docker ps -qf name=muffin_muffin-ingest) python -' <<'PY'
import json, pyarrow.parquet as pq
r = pq.read_table("/var/lib/muffin-ingest/raw/raw_figi_local_symbol/<security_id>.parquet").to_pylist()[0]
print(json.dumps([json.loads(bytes(r["body"]))[int(r["position"])]]))
PY
```

## `yahoo_chart_*.body` for the price lane — Yahoo's chart, captured 2026-10-10

Response bodies, byte for byte, fetched from the node through http-cache with the price lane's own
parameters (`interval=1d&includeAdjustedClose=true&events=div,split`, a `period1`/`period2` window).
Each pins a shape `facets.price_chart` has a rule for:

| file | window | what it pins |
|---|---|---|
| `amrm_ta_break` | 2026-04-20..06-20 | Tel Aviv's change from shekels to agorot on 2026-05-18, a **96.6x** step, every bar labelled `ILA` |
| `vod_jo_bounce` | 2024-12-20..2025-02-01 | 2025-01-10 quoted in rand among cents (**0.01x** then **98.9x**) — a bounce, not a change |
| `vod_l_ext` | 2026-09-26..10-10 | `GBp`, pence: `.upper()` turns it into pounds |
| `npn_jo_ext` | same | `ZAc`, cents |
| `alg_kw_week` | 2026-09-20..10-10 | `KWF`, fils (a thousandth of a dinar), and Kuwait's Sunday sessions |
| `7203_t_ext` | 2026-09-26..10-10 | Tokyo, stamped at 00:00 UTC, with a **dividend** event (not a split) in the window |
| `bhp_ax_ext` | same | on a Saturday, a **live point dated Friday beside Friday's completed bar** |
| `aapl_ext` | same | an ordinary US body |
| `aapl_max` | `range=max` | **`dataGranularity: 3mo`**, 169 points since 1984, although `interval=1d` was asked |
| `bdms_f_bk_404` | `range=max` | HTTP 404, `"No data found, symbol may be delisted"` — a named absence |

`aapl_max` is why the lane never asks `range=max`: Yahoo downsamples a long `max` silently (AAPL
`3mo`, VOD.L `3mo`, NPN.JO `1mo`, AMRM.TA `1wk`), while `period1=0` returned AAPL's 11,549 daily
bars, every one on a date the stored openbb history also holds, closes within 5e-15.

Re-capture from the node, through the cache, with the lane's parameters:

```bash
ssh muffin 'docker exec -i $(docker ps -qf name=muffin_muffin-ingest) python -' <<'PY'
import datetime as dt, httpx, pathlib
from muffin_ingest import settings
base = settings.provider_base("yahoo", "https://query2.finance.yahoo.com")
def ep(d): return str(int(dt.datetime(d.year, d.month, d.day, tzinfo=dt.UTC).timestamp()))
params = {"period1": ep(dt.date(2026, 4, 20)), "period2": ep(dt.date(2026, 6, 20)),
          "interval": "1d", "includeAdjustedClose": "true", "events": "div,split"}
r = httpx.get(f"{base}/v8/finance/chart/AMRM.TA", params=params,
              headers={"User-Agent": "Mozilla/5.0 (compatible; muffin-market-data)"}, timeout=30)
pathlib.Path("/tmp/amrm.body").write_bytes(r.content)
PY
```

## `yahoo_summary_*.json.gz` and `yahoo_timeseries_*.json.gz` — the company lane, 2026-10-10/11

Response bodies, **gzipped only for size**: `gzip.decompress` gives the bytes Yahoo sent. Thirteen
summaries and sixteen statement bodies were captured from the node on 2026-10-10, with
`formatted=false` (numbers bare, as the lane asks); five summaries and twelve statement bodies were
captured on 2026-10-11 from a workstation, through the library's own `yahoo_session`,
`yahoo_summary` and `yahoo_timeseries`, WITHOUT `formatted=false`, so their numbers arrive wrapped
as `{"raw": …, "fmt": …}` and the rules are held to read both shapes.

The listings are chosen so the plausible wrong rules disagree with the right ones:

| listing | quote / reports | what it pins |
|---|---|---|
| `BHP.AX`, `0992.HK`, `CSU.TO` | AUD / USD, HKD / USD, CAD / USD | Yahoo's P/B is **right**: `bookValue` is converted to the quote currency |
| `VOD.L`, `SHEL.L` | GBp / EUR, GBp / USD | P/B out by 100; `defaultKeyStatistics.forwardPE` 1,001 and 682 |
| `BARC.L` | GBp / GBP | the same major unit spelled differently, so the forward P/E fallback stays shut |
| `NPN.JO`, `SBK.JO` | ZAc / USD, ZAc / ZAR | cents: cap in rand, P/B out by 100 |
| `AZRG.TA`, `NBK.KW` | ILA / ILS, KWF / KWD | agorot (100) and fils (**1,000**) |
| `005930.KS` | KRW / KRW | no `summaryDetail.forwardPE`; its annual income body reproduces the edge's stored row exactly |
| `AAPL` | USD / USD | 294 KB, every module; a 52-week quarter end (06-27) that the timeseries files under 06-30 |
| `VOD.L`, `NESN.SW`, `BHP.AX`, `NPN.JO` (timeseries) | — | half-year reporters, labelled `3M` by Yahoo |
| `0992.HK` (timeseries) | — | a quarterly reporter whose fiscal Q4 is missing: one 182-day gap among 92-day ones |
| `ASMLF`, `SPY` | USD / EUR, an ETF | an OTC foreign-ordinary line; an ETF's three modules |
| `BDMS-F.BK` | — | HTTP 404 `Quote not found for symbol` — a named absence |
| `3BBIF/F.BK` (2026-10-18) | — | HTTP 404 `Quote not found for ticker symbol` — Yahoo's wording for every symbol with a `/` |

`yahoo_statement_stored_005930.KS_income_annual.json` is the row the edge wrote for Samsung's 2025
annual income statement (through openbb), read from production on 2026-10-10: the spelling contract.

Re-capture with the library itself, so the request is the lane's. **Never print the crumb or the
cookie**: `Session` keeps both out of `repr`, and `yahoo_summary.fetch` stores the URL with the crumb
redacted.

```python
import time
from datetime import date
from pathlib import Path
from muffin_ingest.providers import yahoo_session, yahoo_summary, yahoo_timeseries

session = yahoo_session.open_session()
for symbol in ["NPN.JO", "BARC.L"]:
    Path(f"summary_{symbol}.json").write_bytes(yahoo_summary.fetch(symbol, session).body)
    time.sleep(1.5)
    for frequency in yahoo_timeseries.FREQUENCIES:
        body = yahoo_timeseries.fetch(symbol, frequency, today=date.today()).body
        Path(f"timeseries_{symbol}_{frequency}.json").write_bytes(body)
        time.sleep(1.5)
```

then `gzip -9 -n -c <file> > yahoo_summary_<symbol>.json.gz` (`-n`, so the archive carries no name
or timestamp and a re-capture of the same bytes is the same file).

## `news/yahoo_rss_*.xml` — Yahoo's per-company RSS headlines, captured 2026-11-21

`https://feeds.finance.yahoo.com/rss/2.0/headline?s=<symbol>&region=US&lang=en-US`, one request per
symbol with a browser User-Agent, bodies saved byte for byte. Captured for Phase 6b's news lane
(umbrella docs/specs/2026-11-21-macro-and-events.md, step 1).

| file | what it pins |
|---|---|
| `AAPL`, `SAP.DE`, `7203.T` | 18, 18, 16 items: link, title, description, pubDate (RFC 822, `+0000`), guid; **no publisher** |
| `PTSB.IR` | one item: a thin feed is still an answer |
| `ZZQQXX` | **200 with an empty channel** whose description reads "Latest Financial News for " and the image title "Yahoo! Finance:  News", the symbol blanked: an unknown symbol, never an HTTP error |

Every link carries `.tsrc=rss` (sometimes after other parameters), which none of the edge's stored
URLs carries. Measured the same day over 100 companies at one second each: no refusal, 0.97 new
items per company per week, so a weekly visit reaches a company's whole feed.

To capture again: the same URL with `curl -sA 'Mozilla/5.0'`, one symbol at a time.

## `nasdaq/nasdaq_earnings_*.json` — nasdaq's earnings calendar by date, captured 2026-11-21

`https://api.nasdaq.com/api/calendar/earnings?date=<yyyy-mm-dd>` with a browser User-Agent and
`Accept: application/json`, bodies saved byte for byte. Captured for Phase 6b's earnings lane
(umbrella docs/specs/2026-11-21-macro-and-events.md, step 1).

| file | what it pins |
|---|---|
| `2026-10-30` | a past day, 66 rows: `eps` and `surprise` present (XOM `"$4.23"`, `"8.46"`, a PERCENT) |
| `2026-11-24` | a day to come, 52 rows: `epsForecast`, `lastYearEPS`, `lastYearRptDt`, no `eps` |
| `2015-02-03` | 92 rows eleven years back: `"N/A"` and `""` for missing values |
| `2016-06-29` | **`data: null`** with code 1002 "Earnings Calendar: No record found.": the answer openbb crashes on and the edge stalled behind |
| `2026-11-21` | a Saturday: `rows: []`, `headers: {}` |

Money is a string (`"$648,310,820,000"`), `fiscalQuarterEnding` reads `"Sep/2026"` and `time`
reads `"time-after-hours"`. Measured the same day: p50 2.25 s a request, no refusal over 50 dates
paced at one second.

To capture again: the same URL with `curl -sA 'Mozilla/5.0' -H 'Accept: application/json'`.

## `macro/<code>.json` — openbb's answers for catalogued macro series, captured 2026-11-21

One call each, in-process through the production image (`openbb` with the environment's
`FRED_API_KEY`), from 400 days before 2026-11-21: what `providers.openbb.macro_series` asks. Each
file holds the route, `model_dump()` of every result row (dates as strings), and the warnings.
Captured for Phase 6b's macro lane (umbrella docs/specs/2026-11-21-macro-and-events.md).

| file | what it pins |
|---|---|
| `de-10y-yield-fred` | FRED: 13 rows, the value under a key named after the series (`IRLTLT01DEM156N`) |
| `us-cpi` | OECD: `value` as a FRACTION (0.0374), with `country` and `expenditure` |
| `us-unemployment` | OECD: **ends at 2026-09-01** (0.04), while the edge served 0.039 for 10-01 |
| `us-yield-curve` | the Fed: a SNAPSHOT, 11 maturities of one date (`maturity`, `rate`, `maturity_years`) |
| `us-effr` | the Fed: 274 days, `rate` beside percentiles and target bounds |
| `gold` | yfinance through openbb: OHLC bars, `date` as `"2026-11-20 00:00:00"` |
| `jp-cpi` | OECD for Japan: **zero rows and no error**, the catalogued series that has never answered |

To capture again: the probe in the umbrella spec's validation section, in a throwaway container from
the code location's image (`docker run --rm -i --memory 1g -e FRED_API_KEY <image>`), never inside
the code location itself.

## `macro/bis_*` — BIS's statistics API for Japan's CPI, captured 2026-11-25

`jp-cpi` asked OECD, whose Japan CPI ends at 2021-06. BIS's `WS_LONG_CPI` carries it monthly
(umbrella docs/specs/2026-11-21-macro-and-events.md, "jp-cpi from BIS").

| file | what it pins |
|---|---|
| `bis_ws_long_cpi_m_jp_771.csv` | `M.JP.771` from 2025-10: 12 months, `TIME_PERIOD` `YYYY-MM`, `OBS_VALUE` a PERCENT (2.097902 for 2026-09), `UNIT_MULT` 0 |
| `bis_no_data.xml` | the same series from 2027-01: **HTTP 404**, an SDMX error with `code="100"`, "No data for data query", which BIS also answers for an unknown country or unit |

To capture again: `curl -sA 'muffin-market-data' 'https://stats.bis.org/api/v1/data/WS_LONG_CPI/M.JP.771?startPeriod=2025-10&format=csv'`,
and `startPeriod=2027-01` for the absence.

## `cninfo_note/*.json` — the segment note's text items, captured 2026-11-27

Three FY2025 annual reports (filed 2026-03), as `cn_pdf.page_items` itemised them on the node, over
exactly the pages `cn_note.candidate_pages` picked. Each file holds the report's page count and, per
page index, `[text, x, y, end]` for every item. Captured for Phase 6c step 6 (umbrella
docs/specs/2026-11-26-more-segment-sources.md).

| file | what it pins |
|---|---|
| `icbc.json` | a bank: 公司金融/个人金融/资金/其他 under `营业收入`, ¥838,270 m for 2025 |
| `petrochina.json` | wrapped headers (`油气和` over `新能源`), figures in pieces, a gross `分部收入` beside the external `对外交易收入` (¥2,864,469 m) |
| `pingan.json` | an insurer: `其他业务及合并抵销` is a member, and the unit is printed only on the page before the table |

To capture again: in a throwaway container from the code location's image, with the report's PDF
mounted, run `cn_note.candidate_pages` over the document's page texts and dump
`cn_pdf.page_items(document, i)` for each page it returns. The candidate rule has since widened
(the pages after a note heading, 2026-11-27), so a re-capture holds more pages than these files.

Four more on 2026-12-26, small banks whose notes had read into nothing: `jiangyin_2025` (1225234326,
pages 156-158), `zijin_2025` (1225169508, 170-172), `ruifeng_2024` (1222926532, 230-232) and
`zhangjiagang_2024` (1222945518, 194-196).

## `cninfo_columns/*.json` — revenue tables no form knew, captured 2026-12-26

Ten full reports the China reader had read into nothing, for `cn_columns`. Each file is the text items
and the drawn rules of the table's page and the next one, as `cn_pdf.page_items` and `page_rules` return
them. `accession: first page (counted from 0)`:
`zte_2025` 1225000301: 24; `maanshan_2025` 1225032595: 11; `fosun_2024` 1222896994: 18;
`air_china_cargo_2025` 1225091199: 18; `united_imaging_2025` 1225233728: 95;
`haohai_2024` 1223327411: 7; `guosheng_2024` 1223190472: 18; `citic_loans_2024` 1223416018: 45 (loans by
region, which must NOT be read as revenue); `wus_2025` 1225027832: 19; `sinopec_2024` 1222873281: 29.

## `esef/*` — ESEF annual reports from filings.xbrl.org, captured 2026-11-28

Nine annual financial reports, each the newest one the index listed for its LEI, and every filer's
whole list. Captured for Phase 6c step 7 (umbrella docs/specs/2026-11-26-more-segment-sources.md).
The reports (`<name>_<period end>.json.gz`) are TRIMMED to what `esef.read_report` reads: the
segment-note blocks (`DisclosureOfEntitysReportableSegmentsExplanatory`,
`DisclosureOfOperatingSegmentsExplanatory`) and every non-dimensional monetary fact, the anchors.
The full reports are 2.2-26.9 MB; trimmed and gzipped, 8-109 KB.

| file | what it pins |
|---|---|
| `loreal_2025-12-31.json.gz` | divisions as rows, zones with a `dont France` row, products `par métier`, zones under a column headed `2025`: three axes adding up to 44,052.0 €m |
| `lvmh_2024-12-31.json.gz` | `Ventes hors Groupe` beside the gross `Total des ventes`, and a quarterly table restating the year |
| `schneider_2025-12-31.json.gz` | labels wrapped over three header rows, a central-costs column |
| `iberdrola_2025-12-31.json.gz` | `sin dato` in empty cells, `(Nota 18)` in names, segments before discontinued operations (45,547 €m against a tagged 44,076) |
| `inditex_2026-01-31.json.gz` | a January year end, a year row over every column, segments before intersegment (40,107 against 39,864) |
| `atlas_copco_2025-12-31.json.gz` | Swedish, the year in the label cell above the names, MSEK stated nowhere |
| `enel_2024-12-31.json.gz` | English from a converted page: labels continued on lower-case rows, a regional subtotal column |
| `asml_2025-12-31.json.gz` | regions as rows under a year row, figures to one decimal |
| `airbus_2025-12-31.json.gz` | a note tagged as a converted page (positioned spans, no table) whose rebuilt tables anchor nothing |
| `novo_nordisk_filings.json` | a list mixing quarterly and half-year reports with the annual ones |
| `inditex_filings.json` | two filings for one period (`-0`, `-1`) |

To capture again: `curl -sA 'muffin-market-data' 'https://filings.xbrl.org/api/filings?filter=[{"name":"entity.identifier","op":"eq","val":"<LEI>"}]&sort=-period_end'`,
then the newest row's `json_url` under `https://filings.xbrl.org`, eight seconds apart (about 15
quick requests earn a 429). Trim with the script in the step's record: keep facts whose dimensions
are only concept, entity, period, unit and language, and whose unit is `iso4217:*` or whose concept
is one of the two blocks.

## `esef/*` — nine more European countries, captured 2026-12-29

Trimmed the same way, for Austria, Greece, Portugal, Ireland, Hungary, Luxembourg, Iceland,
Lithuania and Cyprus, and for reports whose lines were read as something else.

| file | what it pins |
|---|---|
| `raiffeisen_2025-12-31.json.gz` | a bank's segments on two facing pages, the row names repeated on the second |
| `erste_2025-12-31.json.gz` | a year written `1-12 24`; a table of countries that details ONE line of the split. Its page layout is reduced to the table's own cells |
| `omv_2025-12-31.json.gz` | divisions and countries in German |
| `ppc_2025-12-31.json.gz` | Greek, with a space inside words (`πωλή σεων`), stated before 6.1 billion of eliminations |
| `eurobank_2025-12-31.json.gz` | a bank's lines in Greek, beside a column that adds up over its kinds of income |
| `edp_2025-12-31.json.gz` | countries under the segments' heading, beside the divisions |
| `galp_2025-12-31.json.gz` | a unit set before the first column's name |
| `nos_2025-12-31.json.gz` | a telecoms company with a net finance COST, which is no bank |
| `bcp_2025-12-31.json.gz` | a Portuguese bank's segments |
| `sandvik_2024-12-31.json.gz` | a table of countries under the segments' heading, beside the divisions |

## `esef/positioned_*` — segment notes tagged as converted pages, captured 2026-11-28

Three note blocks read from production's raw ESEF reports (stage 1 had fetched them from
filings.xbrl.org), each with every non-dimensional monetary fact of its report as `anchors`
(`segment_note.Anchor` fields). Stored as `{"accession", "block", "anchors"}`, gzipped, 7-11 KB.
Each block holds no `<table>`: the note is absolutely positioned spans (`facets/positioned.py`).

| file | what it pins |
|---|---|
| `positioned_coloplast_2024-09-30.json.gz` | five operating segments as rows under a `DKK million` line inside the table; FY2023's `Biologics¹⁾` with a superscript footnote |
| `positioned_gn_store_nord_2024-12-31.json.gz` | three divisions, each a group header over repeating years (`2024 2023`) |
| `positioned_nyfosa_2025-12-31.json.gz` | Swedish, segments as columns, thousands separated by spaces (`2 611`) |

To capture again: read the accession's report from raw (`raw_esef_filings/<LEI>.parquet`, one row
group per document), take `esef.blocks_of(...)[0][1]` and `[dataclasses.asdict(a) for a in
esef.anchors_of(facts)]`.

## `mops_note/*.json` and `mops/list_2317.html` — Taiwan's MOPS, captured 2026-12-13

Phase 6c step 8b (umbrella docs/specs/2026-12-13-taiwan-segments.md).

`mops_note/*.json` holds the segment note's text items from three FY2025 annual reports
(`202504_<code>_AI1.pdf`, filed 2026-03), as `cn_pdf.page_items` itemised them on the node, over
each page naming the note with a figure, and the pages either side. Each file holds the report's
page count and, per page index, `[text, x, y, end]` for every item.

| file | what it pins |
|---|---|
| `formosa.json` | Formosa Plastics (1301): segments as columns with `調整` over `及銷除`, a `$` before a column's first figure, two figures in one item; geography in sections (`來自外部客戶收入:`, `非流動資產:`) |
| `honhai.json` | Hon Hai (2317): year and unit in the label column's header cell, external revenue adding up before the eliminations, a product table in its own 百萬元 and a geography table in the report's 仟元 |
| `delta.json` | Delta (2308): letter-spaced text out of visual order, a wrapped header and a wrapped row label |
| `mediatek.json` | MediaTek (2454): the metric on a numbered line under `2.地區別資訊`; a customer table; a unit stated only as `以新台幣仟元為單位` |
| `chunghwa.json` | Chunghwa Telecom (2412): a header set as distributed text (`其` `他總` `計`), products nested under segments, unlabelled totals |
| `wiwynn.json` | Wiwynn (6669): one segment; regions and products only in the revenue note (`收入之細分`), in sections naming their kind |
| `cathay.json`, `cathay_2016.json`, `cathay_2025.json` | Cathay Financial (2882) FY2021, FY2016, FY2025, captured 2026-12-26 from the note's heading on: two headings extracted as one item, axis captions (`業務別`, `項目`), columns 6 pt apart, a region table naming no metric |
| `fubon.json` | Fubon Financial (2881) FY2025: dashes centred in a column whose figures are right-aligned; `其他業務` over `及調整沖銷` |
| `sinopac.json` | SinoPac (2890) FY2021: brackets at a cell's two edges; a subtotal (`營運部門合計`) before the holding's own column |
| `ctbc.json`, `kgi.json`, `taishin.json` | CTBC (2891), KGI (2883), Taishin (2887) FY2025: the year beside the headings; a total called `合計數`; the year's last day over a table of income |
| `unimicron.json` | Unimicron (3037): regions as segments with `小計` and `調節沖銷`; a caption over interest income; unlabelled totals |
| `yageo.json`, `accton.json` | Yageo (2327), Accton (2345): revenue over two years beside non-current assets over two balance dates |
| `fpcc.json` | FPCC (6505): the metric on an unnumbered line above the years |
| `largan.json` | Largan (3008): `收 入` above the region table, `非流動資產` opening the next section |
| `taiwanmobile.json` | Taiwan Mobile (3045): a distributed header with `有線電視` wrapped over `及寬頻` |
| `asiavital.json` | Asia Vital (3017): `調節及銷除`, and a `收入` caption over `來自外部客戶收入` at the same indent |
| `advantech.json` | Advantech (2395): a header wrapped over four lines, `(AS+` off the centre of its column |
| `unipresident.json` | Uni-President (1216): a segment table printed in two halves; a year (`114` `年` `度`) and a metric (`收` `入`) spread across the page |

The second batch (2026-12-14) is the pages the first gate read nothing in, captured the same way from
the held reports with `cn_pdf.page_items`.

`mops/list_2317.html` is Hon Hai's whole report list (`t57sb01?step=1&co_id=2317&year=&mtype=A`, the
year left blank), as MOPS served it: big5, 171 files since FY2013.

To capture again: fetch the list and, for a report, post `step=9&kind=A&co_id=<code>&filename=<file>`
and fetch the `/pdf/` link it returns (one-time). Then, in a throwaway container from the code
location's image, dump `cn_pdf.page_items(document, i)` for each page whose text names
`部門資訊|營運部門資訊|產品別|地區別|部門損益` beside a figure, with the pages either side.

## `earnings/` — the US earnings sources after nasdaq, captured 2026-12-22

Umbrella `docs/specs/2026-12-22-us-earnings-after-nasdaq.md`. Captured from the node, from inside the
muffin-ingest container, with no credential of ours reaching a file.

- `alpha_vantage_calendar_2026-12-22.csv.gz`: `GET https://www.alphavantage.co/query?function=EARNINGS_CALENDAR&horizon=3month&apikey=…`,
  101,491 bytes, 1,689 rows to 2027-03-22. **The same request with `apikey=NOT-A-KEY` and with
  `apikey=demo` returned a byte-identical body**: the calendar does not check the key.
- The `Information`, `Note` and `Error Message` bodies in the tests are **synthetic**, in the shapes
  Alpha Vantage documents. A real exhausted quota was not provoked: it would spend the day's 25.
- `yahoo_earnings_history_{AAPL,COST,DPZ,ETRA}.json.gz`: `POST https://query2.finance.yahoo.com/v1/finance/visualization?lang=en-US&region=US&crumb=…`
  with `yahoo_earnings.query(symbol, 0)`. AAPL 127 rows (1993-01-16 to 2025-05-01), COST 134,
  DPZ 84, ETRA 0 (a company the endpoint does not carry).
- `yahoo_summary_earnings_AAPL.json.gz`: quoteSummary with `modules=quoteType,calendarEvents,earnings,earningsHistory`,
  3,880 bytes. `earningsHistory` arrives wrapped (`{"raw": …, "fmt": …}`) even with `formatted=false`.

Re-capture: the same requests from the node. The Yahoo history is frozen in mid-2025, so its rows
will not change; the calendar changes daily.

## `en_note/*.json` and `hkex/*` — Hong Kong's HKEXnews, captured 2026-12-24

Phase 6c step 10 (umbrella docs/specs/2026-12-23-hong-kong-segments.md).

`en_note/*.json` holds chosen pages of an English annual report as the reader sees them: `texts`
(each page's text), `words` (`[text, x0, x1, y, size]` for every word, as `pdf_tables.page_words`
itemised them) and `running` (the lines the whole report repeats, which a few pages cannot show).
`pages` counts from 1, `source` is `<filing year>_<stock code>`.

| file | what it pins |
|---|---|
| `tencent_fy2025.json` | an unlabelled sum under `Revenues`; segments as columns under their year |
| `china_travel_fy2013.json` | the note's number printed above the labels; 2012's table on its own page |
| `geely_fy2017.json` | places down the rows, revenue and non-current assets stacked in one table |
| `cathay_fy2025.json` | US$ columns beside HK$; a segment named `The Company` |
| `wh_group_fy2017.json` | three columns a year in the statement; segments for China, the U.S., Europe and the group |
| `greentown_fy2025.json` | Chinese beside English; a table wider than the page's gutter; `over time` lines |
| `meituan_fy2025.json` | revenue types down the rows of the segment table |
| `guangfa_bank_fy2020.json` | a bank, split by total operating income |
| `nexteer_fy2020.json` | 2020 over 2019 in one table |
| `chow_tai_fook_fy2026.json` | a March year end; a note number beside the figures |
| `pacific_basin_fy2025.json` | one segment; notes in two text columns |
| `byd_electronic_fy2020.json` | geography only |
| `sun_hung_kai_fy2026.json` | groups down the rows (Hong Kong, Mainland), folded into their segments |
| `hang_lung_fy2025.json` | a two-year segment table whose groups are places, and geography from the same rows |
| `hk_china_gas_fy2025.json` | a column called `Other segments` |
| `shangri_la_fy2025.json` | a note in millions under a statement in thousands |
| `wynn_macau_fy2025.json` | the same lines under two headings with one total |
| `china_comm_services_fy2025.json` | a revenue note on a page that never says segment |
| `citic_fy2010.json` | an old layout: `Group total`, `Segment profit/(loss)`, note numbers beside the names |
| `sunac_services_fy2025.json` | the same services `over time` and `at a point in time` |
| `conch_venture_fy2024.json` | a subtotal inside a list, and a line outside the contracts with customers |
| `greentown_service_fy2025.json` | a list that reaches the revenue in fewer lines than one that does not |
| `cd_international_fy2025.json` | a list of revenues under a sentence that says `geographical` |
| `ke_holdings_fy2025.json` | a bare currency over the columns, the older year first, segments stacked under their names |
| `bohai_bank_fy2025.json` | a statement short enough for its footer to look like a note's title |
| `hansoh_fy2024.json` | product lines that each end in `at a point in time` |
| `shenzhen_international_fy2025.json` | renminbi set left of the line names, for reference |
| `travelsky_fy2024.json` | the Chinese form: costs under a numeral, bank lines left empty, `Including:` lines |
| `china_lesso_fy2025.json` | the first row's name wrapped under the column names |
| `hainan_meilan_fy2024.json` | the group's two years, then the company's, with two note numbers |
| `melco_fy2025.json` | an operating income that is a profit |
| `cimc_fy2012.json` | a unit stated only on the facing page |
| `far_east_horizon_fy2025.json` | revenue printed as three lines, and a product list of one of them |
| `yongda_fy2022.json` | a list whose first part has a total of its own, near the revenue |
| `rusal_fy2021.json` | a total printed over its regions |
| `asiainfo_fy2025.json` | a line over its two parts, inside a list with its total below |
| `tianli_fy2026.json` | a revenue note after a sentence about major customers |
| `alibaba_health_fy2021.json` | the revenue by business, then by type of goods or services |
| `microport_fy2019.json` | a list short of the revenue by one line of another list |
| `xinyi_solar_fy2015.json` | one part of the revenue by place |
| `xd_fy2019.json` | a list down a segment table with a subtotal part of the way |
| `imax_china_fy2025.json` | columns `Recognised under IFRS 15` and `16` beside the segments' own table |
| `guotai_junan_fy2025.json` | a segment table whose rows list the revenue by nature, one of them a loss |
| `z_obee_fy2015.json` | `Group` over two years, above lists that stack in one table |
| `clp_fy2017.json` | two statements side by side, a line of each in every row |
| `rusal_fy2017.json` | parts of the revenue in columns beside the years' own |
| `ck_hutchison_fy2025.json` | a US dollar column left of the names; a nameless row of three lines that are no revenue |
| `east_asia_fy2025.json` | the end of a paragraph above a table's column names |
| `shangri_la_fy2019.json` | groups with nameless sums, and a named subtotal of two of them |

`hkex/list_20260409.json` is the whole market's answer for 2026-04-09
(`/search/titleSearchServlet.do`, `t1code=40000&t2code=40100`, `fromDate=toDate=20260409`,
`stockId=-1`), byte for byte. `hkex/tencent_two_pages.pdf` is pages 130 and 194 of Tencent's FY2025
report (`/listedco/listconews/sehk/2026/0409/2026040901231.pdf`), cut with
`PdfDocument.import_pages`.

To re-capture a report: fetch its PDF from the link its list row gives, then for each page write
`en_note.open_report(document).texts[n]`, `pdf_tables.page_words(document, n)` and
`en_note.open_report(document).running`.

## `br_note/*.json` and `cvm/*.zip` — Brazil's CVM, captured 2026-12-25

`br_note/<company>_<year>.json` holds pages of the notes filed with one annual report (DFP), as
`br_note.open_notes` gave them: each page's text, and its words with their positions, plus the
accounts the reader uses from the same filing (`1`, `3.01`, `3.03`, `3.05`), its year end and its
scale. What each shows is in the docstring of `tests/unit/test_br_note.py`.

The filings come from the link each row of CVM's yearly DFP file gives (`LINK_DOC`,
`www.rad.cvm.gov.br/ENET/frmDownloadDocumento.aspx?…`): a ZIP of 1 to 30 MB with the accounts as XML
and the notes as a PDF. Filings before about 2018 are packed by CVM's earlier program, a ZIP inside
the ZIP (`br_note.parse_dfp` reads both). To capture a page again: `br_note.parse_dfp(body)`, then
`open_notes(PdfDocument(dfp.notes[0]))`, and write `texts[n]` and `words_of(n)`.

`cvm/dfp_cia_aberta_2025.zip` and `cvm/fca_cia_aberta_{2025,2026}.zip` are CVM's yearly files of
2026-12-25 (`dados.cvm.gov.br/dados/CIA_ABERTA/DOC/{DFP,FCA}/DADOS/`), cut to five companies and to
the members the lane reads, in their own encoding (ISO-8859-1) and packed again.

The data is CVM's, under the Open Database Licence (ODbL).
