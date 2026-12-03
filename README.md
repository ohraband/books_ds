# books_ds — Book-Crossing recommender project

End-to-end books project: ingestion → cleaning → gold stats → a live
recommendation API, all on Databricks.

## Structure

* `etl/` — the Lakeflow job notebooks (`books_etl_pipeline`):
  * `bronze_books_spark.py` — CVS ingest into `data_books_ds.default.bronze_books` / `bronze_ratings` (+ rejects)
  * `silver_books.py` — cleaning & conformance into `silver_books` / `silver_ratings` / `silver_dataset`
  * `gold_recommender.py` — `gold_work_stats` (per-work display + rating stats, incl. cover image), `gold_book_ratings` (API contract), `gold_recommendations`
* `app/` — `book-rec-api`, a Databricks App (FastAPI): warm-cache Pearson correlation recommender over the gold tables
* `other/` — standalone exploration / reference notebooks (not wired to the job): `original_code` + `original_code_refactored` (the original dashboard correlation logic), `mojibake_repair_experiment` + `silver_books_mojibake` (encoding-repair work), `bronze_books_dqx` (data-quality checks)

## Data flow

```
CVS files → bronze (raw) → silver (cleaned/conformed) → gold (work stats + ratings)
                                              → book-rec-api (in-RAM warm cache, ~60 ms /recommend)
```

* The app auto-reloads its cache within `POLL_INTERVAL_SECONDS` (default 60 s) of the gold tables changing.
* The ETL job is triggered manually (no schedule yet).

## Deploying the app

The app deploys in SNAPSHOT mode from `app/` (see `app/app.yaml`): env vars set the
SQL warehouse HTTP path and the poll interval. Run the app's parity tests with
`python test_local.py` on a Databricks compute.

## Notes

* Correlation math is shared between the SQL engine, the per-request pandas
  engine, and the warm cache — `test_local.py` asserts parity across all three.
* Cover image URLs come from the Book-Crossing dataset (2004 Amazon links — some are dead; frontends should use a placeholder fallback).
