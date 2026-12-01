# Example QC report

Run `20261201T003154Z`, DE-SynPUF Sample 1, from the `04_qc_report` notebook. **All error-level checks pass.** All warnings are known source quirks, explained in [`decisions.md`](decisions.md).

## Summary
| Layer | Severity | Status | Checks |
|---|---|---|---|
| silver | error | pass | 14 |
| silver | warn | pass | 3 |
| silver | warn | fail | 4 |
| gold | error | pass | 1 |
| gold | warn | pass | 5 |
| gold | warn | fail | 5 |

## Warnings
| Table | Check | Detail | Explanation |
|---|---|---|---|
| inpatient | dates_in_range | 210 rows before 2008 | Stays already underway on Jan 1, 2008 (all from 2007) |
| outpatient | dates_in_range | 294 rows out of range | Same carry-over pattern |
| inpatient | amounts_non_negative | 55 negative payments | Payment adjustments, kept |
| outpatient | amounts_non_negative | 2,616 negative payments | Payment adjustments, kept |
| bene_year_analytic | drift_total_ffs_payment_2010 | 4,692 → 2,778 (−40.8%) | 2010 claims are thinner in DE-SynPUF |
| bene_year_analytic | drift_ip_stays_2010 | 0.23 → 0.13 (−43.4%) | Same |
| bene_year_analytic | drift_op_visits_2010 | 3.06 → 1.69 (−44.7%) | Same |
| bene_year_analytic | drift_carrier_claims_2010 | 17.90 → 11.43 (−36.2%) | Same |
| bene_year_analytic | drift_pd_fills_2010 | 18.47 → 12.83 (−30.5%) | Same |

2008 to 2009 drift stays within ±10% on every measure.

## Error checks (all pass)
- Primary keys unique and non-null: beneficiary (ID + year), carrier, inpatient, outpatient (CLM_ID), pde (PDE_ID), bene_year_analytic (ID + year).
- Required columns ≤ 0.1% null on all 5 silver tables (outpatient: 251 of 780,989 missing CLM_FROM_DT, 0.03%).
- No claims for beneficiaries missing from the beneficiary file (carrier, inpatient, outpatient, pde).
- Row-count reconciliation, bronze to silver (in `02_silver`).
