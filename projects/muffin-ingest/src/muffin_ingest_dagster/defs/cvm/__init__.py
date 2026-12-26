"""Brazil's annual reports: the segment notes, from CVM (Phase 6c step 11).

    registry   raw_cvm_register -> security_cvm_filer          weekly, each company's CVM code lists
    raw_cvm_report_index -> cvm_filing              weekly, the market's reports of a year reports
    raw_cvm_filings -> cvm_segment                  per CVM code, the filing kept whole

The filing states its own figures (`facets.br_note`), and only its notes are a PDF. Spec: umbrella
docs/specs/2026-12-25-brazil-segments.md.
"""
