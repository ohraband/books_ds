# book-rec-api

Book name in → top (and worst) Pearson-correlated books out. Deployed as a
Databricks App (`book-rec-api`); the same code also runs locally for
development.

## Endpoints

* `GET /recommend?title=<contains>&author=<contains, optional>&top_n=10&min_raters=8&direction=both&fresh=false`
  — resolves the search to a single work (exact lowercased title match first,
  then exact author, then most raters — so `dune` picks `Dune`, not the
  most-rated title containing "dune"), then computes the correlation
  in **Python (pandas) inside the app**. Returns `target` metadata +
  `results` (ranked books with `corr`, `avg_rating`, `n_raters`,
  `image_url`).

  Two enrichments help callers disambiguate:

  * `alternatives` (200, optional field): other works matching the same
    search (chosen target excluded), up to 5, ranked by raters — returned
    on EVERY successful response, including when the target clears
    `min_raters`, so same-title variants (e.g. the two spelling variants
    of Tolkien's name, which gold keys as separate works) stay visible
    for the caller to pick instead. Each entry carries `title`, `author`,
    `raters`, `image_url`. Informational only — the chosen target never
    changes because of it. Example: `?title=fellowship+of+the+ring&author=tolkien`
    targets the 134-rater `J.R.R. TOLKIEN` edition and lists the 70-rater
    `J. R. R. Tolkien` variant first.
  * `422` (sparse universe): when no other book reaches `min_raters`
    rating rows among the target's readers, `detail` is structured:
    `{"message": ..., "alternatives": [{title, author, raters, image_url}],
    "try": "<top alternative title>"}` — offer the alternatives, or retry
    with `try` as the title.

  `404` = genuinely no matching work; `503` = cache still warming;
  `500` = internal error (engine bugs never surface as 404).
* `GET /works?title=…&author=…&limit=10` — candidate works for disambiguation
  (same ranking as the dashboard's target lookup).
* `GET /health` — liveness + config check.

## Sample responses (all real responses from the live data)

`GET /recommend?title=fellowship+of+the+ring&author=tolkien&top_n=1` → 200,
with `alternatives` — note the 70-rater `J. R. R. Tolkien` spelling variant:
gold keys the two Tolkien spellings as separate works, so the target's
correlations only pool its own raters; the caller can re-query a variant
to pool its readers instead:

```json
{
  "target": {
    "title": "The Fellowship of the Ring (The Lord of the Rings, Part 1)",
    "author": "J.R.R. TOLKIEN",
    "year": 1986,
    "raters": 134,
    "avg_rating": 8.86,
    "image_url": "http://images.amazon.com/images/P/0345339703.01.LZZZZZZZ.jpg"
  },
  "results": [
    {
      "direction": "top",
      "rank": 1,
      "book": "the return of the king (the lord of the rings, part 3)",
      "corr": 0.9698317588424407,
      "avg_rating": 9.5,
      "n_raters": 40,
      "image_url": "http://images.amazon.com/images/P/0345339738.01.LZZZZZZZ.jpg"
    },
    {
      "direction": "worst",
      "rank": 1,
      "book": "the secret life of bees",
      "corr": -0.23958109929419194,
      "avg_rating": 8.777777777777779,
      "n_raters": 9,
      "image_url": "http://images.amazon.com/images/P/0142001740.01.LZZZZZZZ.jpg"
    }
  ],
  "alternatives": [
    {
      "title": "The Fellowship of the Ring (The Lord of the Rings, Part 1)",
      "author": "J. R. R. Tolkien",
      "raters": 70,
      "image_url": "http://images.amazon.com/images/P/0395489318.01.LZZZZZZZ.jpg"
    },
    {
      "title": "The Fellowship of the Ring",
      "author": "J. R. R. Tolkien",
      "raters": 17,
      "image_url": "http://images.amazon.com/images/P/0345253434.01.LZZZZZZZ.jpg"
    },
    {
      "title": "The Fellowship of the Ring (Lord of the Rings (Paperback))",
      "author": "J. R. R. Tolkien",
      "raters": 9,
      "image_url": "http://images.amazon.com/images/P/0345296052.01.LZZZZZZZ.jpg"
    },
    {
      "title": "The Fellowship of the Ring: Being the First Part of the Lord of the Rings (The Lord of the Rings / By J.R.R. Tolkien, Pt. 1)",
      "author": "J. R. R. Tolkien",
      "raters": 2,
      "image_url": "http://images.amazon.com/images/P/0395082544.01.LZZZZZZZ.jpg"
    },
    {
      "title": "J.R.R. Tolkien's the Fellowship of the Ring",
      "author": "J. R. R. Tolkien",
      "raters": 1,
      "image_url": "http://images.amazon.com/images/P/0671009710.01.LZZZZZZZ.jpg"
    }
  ]
}
```

`GET /recommend?title=dune&min_raters=2&top_n=2` → 200, with `alternatives`
(the plain-title `Dune` is a sparse work, so the alternatives point at
more-read matches — all of them now, not just more-rated ones; note that
low-threshold correlations are noisy — few co-raters):

```json
{
  "target": {
    "title": "Dune",
    "author": "Frank Herbert",
    "year": 1975,
    "raters": 32,
    "avg_rating": 8.28,
    "image_url": "http://images.amazon.com/images/P/0425027066.01.LZZZZZZZ.jpg"
  },
  "results": [
    {
      "direction": "top",
      "rank": 1,
      "book": "the girl who loved tom gordon",
      "corr": 1.0,
      "avg_rating": 8.666666666666666,
      "n_raters": 3,
      "image_url": "http://images.amazon.com/images/P/0671042858.01.LZZZZZZZ.jpg"
    },
    {
      "direction": "top",
      "rank": 2,
      "book": "saint maybe",
      "corr": 1.0,
      "avg_rating": 6.333333333333333,
      "n_raters": 3,
      "image_url": "http://images.amazon.com/images/P/0099914700.01.LZZZZZZZ.jpg"
    },
    {
      "direction": "worst",
      "rank": 1,
      "book": "joshua",
      "corr": -1.0,
      "avg_rating": 8.5,
      "n_raters": 2,
      "image_url": "http://images.amazon.com/images/P/0020198906.01.LZZZZZZZ.jpg"
    },
    {
      "direction": "worst",
      "rank": 2,
      "book": "house of sand and fog",
      "corr": -1.0,
      "avg_rating": 7.333333333333333,
      "n_raters": 3,
      "image_url": "http://images.amazon.com/images/P/0375727345.01.LZZZZZZZ.jpg"
    }
  ],
  "alternatives": [
    {
      "title": "Dune (Remembering Tomorrow)",
      "author": "Frank Herbert",
      "raters": 75,
      "image_url": "http://images.amazon.com/images/P/0441172717.01.LZZZZZZZ.jpg"
    },
    {
      "title": "House Atreides (Dune: House Trilogy, Book 1)",
      "author": "Brian Herbert",
      "raters": 36,
      "image_url": "http://images.amazon.com/images/P/0553110616.01.LZZZZZZZ.jpg"
    },
    {
      "title": "Dune Messiah (Dune Chronicles, Book 2)",
      "author": "Frank Herbert",
      "raters": 33,
      "image_url": "http://images.amazon.com/images/P/0399102264.01.LZZZZZZZ.jpg"
    },
    {
      "title": "Children of Dune (Dune Chronicles, Book 3)",
      "author": "Frank Herbert",
      "raters": 31,
      "image_url": "http://images.amazon.com/images/P/0399116974.01.LZZZZZZZ.jpg"
    },
    {
      "title": "God Emperor of Dune (Dune Chronicles, Book 4)",
      "author": "Frank Herbert",
      "raters": 29,
      "image_url": "http://images.amazon.com/images/P/0399125930.01.LZZZZZZZ.jpg"
    }
  ]
}
```

`GET /recommend?title=dune` (default `min_raters=8`) → 422, structured
`detail` with alternatives and a ready-to-retry title:

```json
{
  "detail": {
    "message": "No other book reaches 8 rating rows among readers of 'Dune' (32 target rating rows) — lower min_raters (e.g. ?min_raters=2)",
    "alternatives": [
      {
        "title": "Dune (Remembering Tomorrow)",
        "author": "Frank Herbert",
        "raters": 75,
        "image_url": "http://images.amazon.com/images/P/0441172717.01.LZZZZZZZ.jpg"
      },
      {
        "title": "House Atreides (Dune: House Trilogy, Book 1)",
        "author": "Brian Herbert",
        "raters": 36,
        "image_url": "http://images.amazon.com/images/P/0553110616.01.LZZZZZZZ.jpg"
      },
      {
        "title": "Dune Messiah (Dune Chronicles, Book 2)",
        "author": "Frank Herbert",
        "raters": 33,
        "image_url": "http://images.amazon.com/images/P/0399102264.01.LZZZZZZZ.jpg"
      },
      {
        "title": "Children of Dune (Dune Chronicles, Book 3)",
        "author": "Frank Herbert",
        "raters": 31,
        "image_url": "http://images.amazon.com/images/P/0399116974.01.LZZZZZZZ.jpg"
      },
      {
        "title": "God Emperor of Dune (Dune Chronicles, Book 4)",
        "author": "Frank Herbert",
        "raters": 29,
        "image_url": "http://images.amazon.com/images/P/0399125930.01.LZZZZZZZ.jpg"
      }
    ],
    "try": "Dune (Remembering Tomorrow)"
  }
}
```

`GET /recommend?title=qqq` → 404 (no match at all):

```json
{"detail": "No work matches title~'qqq' author~''"}
```

`GET /health` → 200:

```json
{
  "status": "ok",
  "warehouse_configured": true,
  "cache": {
    "loaded": true,
    "works": 248257,
    "rating_pairs": 382956,
    "raw_rating_rows": 384079,
    "loaded_at": 1796507928.0,
    "last_freshness_check": 1796507988.0,
    "error": null,
    "poll_interval_s": 60.0
  }
}
```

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

## Deployment

Already live as a Databricks App (`book-rec-api`, sourced from this folder,
`SQL_WAREHOUSE_HTTP_PATH` set in `app.yaml`, OAuth service principal auth).
Redeploy after edits:

```bash
databricks apps deploy book-rec-api --source-code-path /Workspace/Users/<user>/books_ds/app
```
