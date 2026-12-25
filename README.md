# Payment reconciliation

A row count can look right while the data is wrong. If one payment is lost and another is delivered twice, the count still matches.

This PySpark job compares source and delivered payments by ID and labels each problem:

| Status | Meaning |
|---|---|
| `MISSING` | Should be here. Recover it from the source. |
| `LATE` | Happened after the cutoff. It belongs to the next run. |
| `DUPLICATE` | Delivered more than once. |
| `AMOUNT_MISMATCH` | Delivered with a different amount. |
| `UNEXPECTED` | Delivered, but not in the source. |

## Run it

Needs Java 17 or later.

```bash
pip install pyspark pytest
python reconcile.py source.csv target.csv "2026-01-05 18:00:00"
pytest
```

The sample files have 6 rows each, so a row count passes. The job still finds four problems:

```
|payment_id|status   |
|P03       |DUPLICATE|
|P04       |DUPLICATE|
|P05       |MISSING  |
|P06       |LATE     |
```

This is a small demo with made-up data.
