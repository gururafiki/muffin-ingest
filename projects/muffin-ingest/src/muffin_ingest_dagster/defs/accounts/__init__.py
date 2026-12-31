"""Yearly accounts read from companies' own reports: Japan, Korea and India.

  `edinet_statement`, `dart_statement`, `nse_statement`
                      each filer's yearly statements in `security_statement`, under the regulator's
                      own source, from every yearly report the business-lines lanes hold. Then the
                      company's fiscal calendar and labels, which reach back as far as its reports.

NOTHING IS FETCHED HERE. The reports are `raw_edinet_filings`, `raw_dart_filings` and
`raw_nse_filings`, and each asset runs in the job that fetches them, after the segments are read.
A filer is read again only when a report came since, or `market.accounts_reader` names a newer
version. The names of the lines are rows in `market.accounts_line`. Design: the umbrella's
docs/specs/2026-12-31-accounts-from-asian-reports.md.
"""
