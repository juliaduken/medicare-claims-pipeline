# Data dictionary

Gold tables in `medicare.gold`. Source variables follow the [CMS DE-SynPUF Data Users Guide](https://www.cms.gov/Research-Statistics-Data-and-Systems/Downloadable-Public-Use-Files/SynPUFs/Downloads/SynPUF_DUG.pdf). All data is **synthetic**.

## `bene_year`: one row per beneficiary per year
Built by `enrollment.py` from `silver.beneficiary`. Key: `DESYNPUF_ID` + `year`.

| Column | Type | Meaning | Source |
|---|---|---|---|
| DESYNPUF_ID | string | Synthetic beneficiary ID | DESYNPUF_ID |
| year | int | Calendar year, 2008 to 2010 | File name (BENE_YEAR) |
| birth_dt | date | Date of birth | BENE_BIRTH_DT |
| death_dt | date | Date of death, null if alive | BENE_DEATH_DT |
| age | int | Age on Dec 31 of `year` | Derived from birth_dt |
| sex | string | M or F | BENE_SEX_IDENT_CD (1 = M, 2 = F) |
| race_cd | int | CMS race code | BENE_RACE_CD |
| state_cd | int | SSA state code | SP_STATE_CODE |
| esrd_ind | string | End-stage renal disease indicator (Y or 0) | BENE_ESRD_IND |
| part_a_months | int | Months of Part A (hospital) coverage | BENE_HI_CVRAGE_TOT_MONS |
| part_b_months | int | Months of Part B (medical) coverage | BENE_SMI_CVRAGE_TOT_MONS |
| hmo_months | int | Months in a Medicare Advantage (HMO) plan | BENE_HMO_CVRAGE_TOT_MONS |
| part_d_months | int | Months of Part D (drug) coverage | PLAN_CVRG_MOS_NUM |
| months_alive | int | 12, or the death month if they died that year | Derived |
| cc_alzheimers ... cc_stroke_tia | boolean | 11 chronic condition flags (Alzheimer's, heart failure, kidney disease, cancer, COPD, depression, diabetes, ischemic heart disease, osteoporosis, arthritis, stroke/TIA) | SP_* (1 = yes, 2 = no) |
| cc_count | int | Number of the 11 conditions present | Derived |
| in_cohort | boolean | Meets the FFS analytic cohort: full Part A and B (or through death), no HMO months | `config/rules.yaml` → cohort |

## `ip_stays`: one row per inpatient stay
Built by `stays.py` from `silver.inpatient`. Key: `stay_id`.

| Column | Type | Meaning |
|---|---|---|
| DESYNPUF_ID | string | Beneficiary |
| stay_seq / stay_id | int / string | Stay number per person; `stay_id` = ID-seq |
| admit_dt | date | First admission date (CLM_ADMSN_DT, else CLM_FROM_DT) |
| discharge_dt | date | Last discharge date (NCH_BENE_DSCHRG_DT, else CLM_THRU_DT) |
| drg_cd | string | DRG of the first claim in the stay |
| payment | double | Sum of CLM_PMT_AMT across the stay's claims |
| n_claims | int | Claims merged into the stay (interim bills, transfers) |
| los_days | int | Length of stay, discharge minus admit |
| next_admit_dt | date | Next stay's admission date for this person |
| days_to_next_admit | int | Days from discharge to the next admission |
| index_eligible | boolean | Discharged at least 30 days before data end (2010-12-31) |
| readmit_30d | boolean | Index-eligible, and next admission within 30 days |

Stay rules: claims starting within `merge_gap_days` (1) of the prior discharge merge into one stay, so same-day and next-day transfers are not readmissions. See `docs/decisions.md`.

## `bene_year_analytic`: one row per beneficiary per year
Built by `utilization.py`. All `bene_year` columns, plus the columns below. Zero (not null) when the person had no use.

| Column | Type | Meaning | Source |
|---|---|---|---|
| ip_stays | long | Inpatient stays admitted in `year` | ip_stays |
| ip_days | long | Total inpatient days | ip_stays.los_days |
| ip_readmits | long | Stays flagged readmit_30d | ip_stays |
| ip_payment | double | Inpatient Medicare payment | ip_stays.payment |
| op_visits | long | Outpatient claims | silver.outpatient |
| op_payment | double | Outpatient payment | CLM_PMT_AMT |
| carrier_claims | long | Physician/supplier claims | silver.carrier |
| carrier_payment | double | Sum of 13 line payments | LINE_NCH_PMT_AMT_1..13 |
| pd_fills | long | Part D prescription fills | silver.pde |
| pd_days_supply | long | Total days supplied | DAYS_SUPLY_NUM |
| pd_total_cost | double | Total drug cost | TOT_RX_CST_AMT |
| total_ffs_payment | double | ip + op + carrier payment (excludes Part D) | Derived |

## Silver helper tables
- `claim_dx`: one row per claim diagnosis (beneficiary, claim, setting, position, ICD-9 code without dots).
- `claim_px`: same for ICD-9 procedure codes.
- `qc_results`: one row per QC check per run (run_id, layer, table, check, severity, status, detail).
