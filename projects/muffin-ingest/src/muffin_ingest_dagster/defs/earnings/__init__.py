"""Earnings dates and surprises (Phase 6b, 2026-11-21; Nasdaq replaced 2026-12-22, umbrella
docs/specs/2026-12-22-us-earnings-after-nasdaq.md).

  `raw_alpha_vantage_calendar` → `alpha_vantage_earnings`
          Alpha Vantage's three-month US calendar, one request a day (`alpha_vantage_calendar`,
          07:10 UTC), into `market.earnings_calendar` under `alpha-vantage`.
  `raw_yahoo_summary` → `yahoo_earnings`
          The company lane's weekly summaries: Yahoo's next date and last four quarters, under
          `yfinance`. No request of its own.
  `raw_yahoo_after_report` → `yahoo_earnings_after_report`
          The morning after a report (`yahoo_after_report`, 03:20 UTC), Yahoo's earnings modules for
          each company that reported, so the surprise lands next day, not at the weekly visit.
  `raw_yahoo_earnings_history` → `yahoo_earnings_history`
          Yahoo's per-ticker history, 1993 to mid-2025, loaded once over the US equities
          (`us_earnings_history`), under `yfinance-history`.

Yahoo's quarters are dated from the stored calendar (`earnings.report_dates`). The stock page reads
`market.security_earnings_history`, which chooses each quarter's row by the earnings precedence.
"""
