"""Taiwan's segment lane (Phase 6c step 8b): MOPS annual reports, read through their segment note.

  `security_mops_filer`  each Taiwanese equity's company code, from its `.TW` / `.TWO` symbol; the
                         SEC's companies are skipped (Phase 6c decision 2);
  `raw_mops_filings`     each filer's report list and the annual reports not yet read, kept whole,
                         one request every seven seconds;
  `mops_segment`         the reports into `security_filing`, and the splits each report's segment
                         note states, read from the PDF's text positions (`mops`).

Umbrella spec: docs/specs/2026-12-13-taiwan-segments.md.
"""
