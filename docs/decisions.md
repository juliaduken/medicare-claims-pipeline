# Spec decision log

## 2026-11-29 · Multi-segment inpatient/outpatient claims
**Choice:** silver keeps one header row per `CLM_ID`, the lowest `SEGMENT`, and logs how many extra segments were dropped.
**Why:** in DE-SynPUF the later segments repeat the claim header. Keeping segment 1 gives one row per claim for stays and spending. Revisit if segment-level payments turn out to differ.

## 2026-11-29 · Column typing by CMS naming convention
**Choice:** types come from column-name suffixes (`_DT` date, `_AMT` dollars, `_MONS`/`_NUM`/`_CNT` integers), with `PRVDR_NUM` kept as text because it is an ID.
**Why:** short, readable rules that match the CMS data user guide, instead of a 300-line type list.

## 2026-11-29 · Beneficiary year and fractional quantities
**Choice:** silver adds `BENE_YEAR` (from the source file name) before deduplicating beneficiary rows, and types `QTY_DSPNSD_NUM` as a decimal.
**Why:** the yearly files have no year column, so identical rows for one person in two years were being dropped as duplicates (21,622 rows on Sample 11). Part D quantities include values like `210.000`.
