# Performance

Databricks Free Edition, serverless. Single runs, so expect about ±20s of run-to-run noise.

## Scaling: 1 vs 2 DE-SynPUF samples
| Task | 1 sample | 2 samples | Change |
|---|---|---|---|
| ingest | 1m21s | 1m34s | +16% |
| silver | 2m05s | 2m37s | +26% |
| gold | 25s | 23s | ~0 |
| qc | 30s | 31s | ~0 |

Doubling the data (beneficiary 343k to 687k rows, carrier 4.7M to 9.5M) added only 16 to 26% to the slowest steps, because serverless scales out with the data. Silver was the slowest step, and it grew the most.

## Optimization: silver counted the data 5 times
**Cause:** `clean()` called `.count()` 5 times per table for QC. Spark is lazy, so each count reran typing, dedup and the segment join from scratch, before the table was even written.

**Fix:** `clean_and_write()` writes the table once, reads bronze and silver row counts from Delta metadata, and makes one extra pass for the post-dedup count. The QC counts are identical, and a test checks that.

| 2 samples | Before | After |
|---|---|---|
| silver | 2m37s | 1m52s (**-29%**) |
| full pipeline | 5m04s | 3m48s |

**Next candidate:** the `claim_dx` unpivot (22M rows per sample) is now the largest silver write.