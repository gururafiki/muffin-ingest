"""Hong Kong's segment lane (Phase 6c step 10): HKEXnews annual reports, read through their notes.

  `security_hkex_filer`    each `.HK` equity's five-digit stock code; a company another regulator
                           already gives a split is skipped (Phase 6c decision 2);
  `raw_hkex_report_list`   every annual report the market filed in a year, one request a year;
  `hkex_filing`            the reports of our filers, into `security_filing`;
  `raw_hkex_filings`       each filer's reports not yet read, the PDF kept whole;
  `hkex_segment`           the splits each report's segment note states, held to the audited income
                           statement in the same PDF (`en_note`).

Umbrella spec: docs/specs/2026-12-23-hong-kong-segments.md.
"""
