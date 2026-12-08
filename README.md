# books_ds — Book-Crossing recommender project

End-to-end books project: ingestion → cleaning → gold stats → a live
recommendation API → a web frontend — all on Databricks, with Airflow
orchestrating the pipeline trigger.

## Repo layout

* `etl/` — the ETL notebooks, run by the Lakeflow job `books_etl_pipeline`
  (id 28792556138718):
  * `bronze_books_spark` — CSV ingest from the UC volume into
    `data_books_ds.default.bronze_books` / `bronze_ratings` (+ rejects)
  * `silver_books` — cleaning & conformance into `silver_books` /
    `silver_ratings` / `silver_dataset`
  * `gold_recommender` — `gold_work_stats` (per-work display + rating
    stats, incl. cover image), `gold_book_ratings` (API contract),
    `gold_recommendations`
* `app/` — `book-rec-api`, a Databricks App (FastAPI): warm-cache Pearson
  correlation recommender over the gold tables (see `app/README.md`)
* `frontend/` — "Book Match": FastAPI web frontend and authenticated proxy
  for the recommender API (static HTML/JS/CSS UI; runs locally with uvicorn
  or via Docker/docker-compose — see `frontend/README.md`)
* `airflow/` — Airflow deployment (Helm chart + k8s manifests, install
  scripts, CI Dockerfile). DAGs in `airflow/dags/` produce the books data
  assets; `trigger_databricks_dag` runs the Databricks ETL job once the
  books + ratings assets are ready
* `other/` — standalone exploration / reference notebooks (not wired to the
  job): `original_code` + `original_code_refactored` +
  `original_code_code-review` (the original dashboard correlation logic),
  `mojibake_repair_experiment` + `silver_books_mojibake` (encoding-repair
  work), `bronze_books_dqx` (data-quality checks)
* `.github/workflows/cicd.yaml` — CI pipeline

## Data flow

```
BX CSVs (UC volume /Volumes/data_books_ds/default/books_volume/)
  → bronze (raw) → silver (cleaned/repaired) → gold (work stats + ratings)
  → book-rec-api (in-RAM warm cache, ~60 ms /recommend)
  → frontend (Book Match web UI → authenticated proxy to the API)

Airflow (trigger_databricks_dag) ── runs the ETL job when data assets land
```

* The app auto-reloads its cache within `POLL_INTERVAL_SECONDS` (default 60 s)
  of the gold tables changing.
* The ETL job has no schedule of its own; it runs manually or via the
  Airflow DAG.

## Deploying / running

* `app/` deploys in SNAPSHOT mode as the `book-rec-api` Databricks App
  (`app/app.yaml` sets the SQL warehouse HTTP path and the poll interval).
  Run the app's parity tests with `python test_local.py` on a Databricks
  compute.
* `frontend/` runs locally (`uvicorn app:app`) or in Docker; point
  `LOCAL_API_URL` in `.env` at the recommender service.

## Notes

* Correlation math is shared between the SQL engine, the per-request pandas
  engine, and the warm cache — `test_local.py` asserts parity across all three.
* Cover image URLs come from the Book-Crossing dataset (2004 Amazon links — some are dead; frontends should use a placeholder fallback).
