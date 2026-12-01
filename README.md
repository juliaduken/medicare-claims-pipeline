# Medicare Claims Pipeline

A reproducible PySpark pipeline on Databricks that turns raw CMS Medicare claims into tested, analysis-ready tables, with data-quality checks at every layer.

[![CI](https://github.com/juliaduken/medicare-claims-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/juliaduken/medicare-claims-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%2B-blue)

## What it does

It takes the public CMS DE-SynPUF files (synthetic Medicare fee-for-service claims for 2008 to 2010) and builds one clean row per beneficiary per year: enrollment, chronic conditions, hospital stays, 30-day readmissions, and spending by setting. Every step is checked: row counts must reconcile, keys must be unique, and unusual patterns are flagged in a QC report. The whole thing runs from one command, and business rules live in a config file rather than in code.

## How this was built

Most of the coding in this project was done by Claude, an AI coding assistant. My goal was to learn Databricks and work through a production-style claims pipeline end to end, mirroring the kind of work my collaborators engage in. I also wanted to better understand how claims data is structured and how the pieces fit together.

My part: I wrote the project spec, ran and debugged every step on Databricks and Windows, validated each layer's outputs against expectations, and made or approved the analytic decisions logged in docs/decisions.md (segment handling, transfer vs. readmission, QC tolerances). 

## Architecture

```mermaid
flowchart LR
    A[("CMS CSVs<br/>UC Volume")] -->|ingest| B["🥉 <b>Bronze</b><br/>5 raw tables"]
    B -->|"clean · reshape"| C["🥈 <b>Silver</b><br/>typed + claim_dx/px"]
    C -->|"enrollment · stays<br/>utilization"| D["🥇 <b>Gold</b><br/>bene_year · ip_stays<br/>analytic file"]
    D --> Q{{"✅ <b>QC</b><br/>errors stop job"}}
    R[/"config/rules.yaml"/] -.-> D
    R -.-> Q
    classDef bronze fill:#f3e0cc,stroke:#a0522d,color:#000
    classDef silver fill:#e8e8e8,stroke:#777,color:#000
    classDef gold fill:#fff2b3,stroke:#b8860b,color:#000
    classDef qc fill:#d9f2e0,stroke:#2e8b57,color:#000
    class B bronze
    class C silver
    class D gold
    class Q qc
```

Orchestrated as a 4-task Databricks Asset Bundle job (`databricks.yml`) on serverless compute.

## Key design decisions

Full log with reasoning: [`docs/decisions.md`](docs/decisions.md)

- **Typing by CMS naming convention:** `_DT` columns become dates, `_AMT` columns become dollars, and IDs such as `PRVDR_NUM` stay text.
- **Multi-segment claims:** keep the lowest `SEGMENT` per claim and log how many segments were dropped.
- **Beneficiary year from the file name** before dedup. Without it, 21,622 legitimate rows were silently dropped.
- **Stays and readmissions:** claims within 1 day merge into one stay, so transfers never count as readmissions. Readmission is 2 to 30 days after discharge, with right-censoring at the end of the data.
- **Rules in config:** cohort, stay and QC thresholds live in `config/rules.yaml`, so a researcher's change becomes a config edit.

## Data quality

Each run appends results to `medicare.silver.qc_results`. Severity `error` stops the job, and `warn` is logged for review.

- Row-count reconciliation: bronze rows minus logged duplicates and segments must equal silver rows.
- Primary-key uniqueness and required non-null columns.
- Dates within 2008 to 2010, non-negative payments, and no claims for unknown beneficiaries.
- Year-over-year drift on gold measures. It correctly flags the known ~40% drop in 2010 DE-SynPUF claims.

All known warnings are explained in the decision log.

## Performance

See [`docs/performance.md`](docs/performance.md). Doubling the data (2 samples, 9.5M carrier claims) added only 16 to 26% to run time. Removing repeated recomputation in silver (5 counts down to 1 extra pass) cut that step from **2m37s to 1m52s (-29%)**.

## Findings

*Synthetic data (CMS DE-SynPUF): these show the pipeline works end to end, not real Medicare statistics.* 2008 to 2009 analytic cohort, samples 1 and 2. Notebook: `05_findings`.

- **Readmissions rise with illness burden:** the 30-day readmission rate goes from 2.0% with no chronic conditions to 14.1% with 6 or more.
- **Spending climbs steeply:** average annual FFS payment goes from $347 to $14,793 over the same range.
- **Spending is concentrated:** the top 10% of beneficiaries account for 57% of FFS spending, and the bottom 20% for almost none.
![Readmission rate by chronic condition count](docs/img/readmit_by_cc.png)

## Run it yourself

1. Create a free [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace. Create catalog `medicare` with schemas `bronze`, `silver`, `gold` and a volume `bronze.raw`.
2. Download DE-SynPUF samples from [CMS](https://www.cms.gov/data-research/statistics-trends-and-reports/medicare-claims-synthetic-public-use-files/cms-2008-2010-data-entrepreneurs-synthetic-public-use-file-de-synpuf), unzip them, and upload them to `/Volumes/medicare/bronze/raw/sample_<n>/unzipped`.
3. Install the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html), then:
   ```
   databricks auth login --host https://<your-workspace>
   databricks bundle deploy
   databricks bundle run claims_pipeline --params samples=1
   ```
4. Local tests (needs Python 3.11+ and Java 17): `pip install -e ".[dev]"`, then `pytest`.

## Limitations

- **Synthetic data:** DE-SynPUF preserves structure, not true clinical relationships. Results are not real Medicare statistics.
- **ICD-9 era:** codes are ICD-9-CM. Current claims use ICD-10.
- **2010 is thinner** than 2008 to 2009 in the source, so cross-year comparisons should use 2008 to 2009.
- **Free Edition quotas** limit how many samples can run at once.