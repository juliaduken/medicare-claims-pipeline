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

## 2026-11-30 · Same-day or next-day readmission is a transfer
**Choice:** inpatient claims that start within 1 day of the prior discharge merge into one stay (`merge_gap_days: 1`). `readmit_30d` counts only admissions 2 to 30 days after discharge.
**Why:** a common convention that keeps hospital-to-hospital transfers and interim bills from counting as readmissions. Index stays discharged in the last 30 days of 2010 are excluded, because there's no follow-up data.

## 2026-11-30 · QC null tolerance of 0.1%
**Choice:** required columns may be up to 0.1% null (`qc.max_null_fraction: 0.001`) before the check fails.
**Why:** 251 of 780,989 outpatient claims (0.03%) have no `CLM_FROM_DT` in the source data. A zero tolerance would fail every run on a known source gap. A real loading bug would show up as far more than 0.1%.

## 2026-11-30 · Claims dated before 2008 kept, flagged as a warning
**Choice:** the date range check is a warning, not an error. Out-of-range claims stay in silver.
**Why:** all 210 out-of-range inpatient claims start in 2007. They're stays already underway on Jan 1, 2008. Annual rollups count them by year of service, so they fall outside 2008 to 2010 totals by design.

## 2026-11-30 · Negative claim payments kept
**Choice:** negative `CLM_PMT_AMT` values (55 inpatient, 2,616 outpatient on Sample 11) are kept and flagged as a warning.
**Why:** negative amounts usually reflect payment adjustments or reversals. Dropping them would overstate spending.

## 2026-11-30 · 2010 utilization drop is a source artifact
**Choice:** the year-over-year drift check warns when a cohort average moves more than 25% (`qc.drift_threshold`). 2010 results are reported with a caveat, not adjusted.
**Why:** every 2010 measure falls 30 to 45% (spending -41%, inpatient stays -43%, outpatient visits -45%), while 2008 to 2009 stays within 10%. 2010 claims are known to be thinner in DE-SynPUF. Cross-year comparisons should use 2008 to 2009.