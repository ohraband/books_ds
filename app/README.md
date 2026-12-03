# book-rec-api

Book name in → top (and worst) Pearson-correlated books out. Local-only
FastAPI scaffold for now — no deployment, no live endpoint.

## Endpoints

* `GET /recommend?title=<contains>&author=<contains, optional>&top_n=10&min_raters=8&direction=both`
  — resolves the search to the most-rated matching work, pulls its readers'
  rating rows via SQL, then computes the correlation in **Python (pandas)
  inside the app**. Returns target metadata + ranked books with `corr`,
  `avg_rating`, `n_raters`.
* `GET /works?title=…&author=…&limit=10` — candidate works for disambiguation
  (same ranking as the dashboard's target lookup).
* `GET /health` — liveness + config check.

## Data contract

The app reads ONLY gold tables in `data_books_ds.default`:

* `gold_work_stats` — search / disambiguation / display metadata.
* `gold_book_ratings` — one row per explicit rating row keyed by work
  (`title_norm`, `author_norm`). Row-level (NOT pre-deduplicated) so the
  ≥ `min_raters` comparable threshold (rating rows) and the per-`(user, title)`
  mean-dedup keep their original semantics.

Both are maintained idempotently by the `gold_recommender` notebook
(`books_etl_pipeline` job).

## How the correlation is computed

`/recommend` is served from an **in-memory warm cache**: at startup the app
bulk-loads `gold_work_stats` + `gold_book_ratings` (~400K rows total) into
pandas DataFrames, and every request — target search, reader-library slice,
comparable threshold (≥ `min_raters` rating rows), `(user, title)` mean-dedup,
users×titles pivot and the pandas `.corr()` math (identical to the
`gold_recommender` notebook engine) — runs entirely in RAM, with no warehouse
query per request.

The cache is indexed at load: a globally deduped ratings table (one row per
`(user, work)` with the mean rating and its raw multiplicity — so rating-row
counts and raw-row averages reconstruct exactly, and the per-request dedup
groupby disappears), an inverted user index (each reader's rows gathered by
binary search), and a work index for finding the target's raters. A request
touches only the rows it needs instead of scanning the tables.

A background thread polls table metadata (`DESCRIBE DETAIL`) every
`POLL_INTERVAL_SECONDS` (default 60s, env var) and hot-swaps the cache when
the gold tables change — requests keep serving the old snapshot while the
reload runs, so a pipeline rerun becomes visible within about a minute.
Pass `?fresh=true` to `/recommend` to compute per-request from the warehouse
instead (same math, slower). `recommender.py` also keeps a full-SQL reference
engine (`CORR_SQL`); `test_local.py` verifies all three paths return
identical results.

## Run locally

```bash
pip install -r requirements.txt
export DATABRICKS_HOST=https://<your-workspace-url>   # or use a CLI profile / dbauth
export DATABRICKS_TOKEN=<PAT>
export SQL_WAREHOUSE_HTTP_PATH=/sql/1.0/warehouses/<warehouse-id>
export POLL_INTERVAL_SECONDS=60   # optional — warm-cache freshness poll interval
uvicorn app:app --reload

curl "http://localhost:8000/recommend?title=fellowship+of+the+ring&author=tolkien"
curl "http://localhost:8000/works?title=tolkien&limit=5"
```

## Test without any HTTP (on Databricks compute)

Run `test_local.py` on a Databricks compute — it executes the exact SQL the
app sends through Spark and asserts top/worst-10 parity against the
silver_dataset-based dashboard variant.

## Deploy later (optional)

No code changes needed: create a Databricks App pointing at this folder, set
the `SQL_WAREHOUSE_HTTP_PATH` env var (app.yaml), and deploy. The app then
authenticates with its OAuth service principal instead of a PAT.
