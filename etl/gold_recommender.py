# Databricks notebook source
# DBTITLE 1,Gold — Book-Crossing Recommender
# MAGIC %md
# MAGIC # Gold — Book-Crossing Recommender (Pearson correlation, any book)
# MAGIC
# MAGIC Extends `original_code`'s correlation recommender to search any book in the catalog: widgets → search & disambiguation over silver's repaired titles → a faithful port of the original algorithm on `silver_dataset` → top-N / worst-N persisted to `gold_recommendations`. The algorithm is ported as-is (same steps, same ≥-8 threshold semantics, same NaN handling) — no conceptual changes.

# COMMAND ----------

# DBTITLE 1,Parameters (search widgets)
# ---------------------------------------------------------------------------
# 1. Parameters — the search interface (widgets at the top of the page)
# ---------------------------------------------------------------------------
# Adjust the widgets, then run cells 2-5 below (re-running this cell resets
# widget values to the defaults shown here).
dbutils.widgets.text('search_title', 'fellowship of the ring', 'Title (contains, case-insensitive)')
dbutils.widgets.text('search_author', 'tolkien', 'Author (contains, optional — empty = no filter)')
dbutils.widgets.text('min_raters', '8', 'Min ratings threshold (original_code uses 8)')
dbutils.widgets.text('top_n', '10', 'Top N / Worst N')

SEARCH_TITLE = dbutils.widgets.get('search_title').strip().lower()
SEARCH_AUTHOR = dbutils.widgets.get('search_author').strip().lower()
MIN_RATERS = int(dbutils.widgets.get('min_raters'))
TOP_N = int(dbutils.widgets.get('top_n'))
print(f'search_title={SEARCH_TITLE!r} search_author={SEARCH_AUTHOR!r} min_raters={MIN_RATERS} top_n={TOP_N}')

# COMMAND ----------

# DBTITLE 1,Search & disambiguation
# ---------------------------------------------------------------------------
# 2. Search & disambiguation — the "any book" entry point
# ---------------------------------------------------------------------------
# Candidates are WORKS (title_norm groups from silver_books), ranked by the
# number of distinct explicit raters in silver_dataset. Title matching is
# contains on the repaired display title; the optional author filter is
# contains on author_norm — the same contains semantics original_code used in
# its target lookup ('tolkien'), generalized to search.
from pyspark.sql import functions as F

sb = spark.table('data_books_ds.default.silver_books')
sd = spark.table('data_books_ds.default.silver_dataset')

def find_candidates(search_title, search_author):
    works = (sb.groupBy('title_norm', 'author_norm')
               .agg(F.min('book_title_repaired').alias('title_display'),
                    F.min('year_of_publication').alias('year'),
                    F.countDistinct('isbn_norm').alias('editions')))
    rated = (sd.groupBy('title_norm')
               .agg(F.countDistinct('user_id').alias('raters'),
                    F.round(F.mean('book_rating'), 2).alias('avg_rating')))
    cand = works.join(rated, 'title_norm', 'left')
    if search_title:
        cand = cand.where(F.lower('title_display').contains(search_title))
    if search_author:
        cand = cand.where(F.col('author_norm').contains(search_author))
    return cand.orderBy(F.col('raters').desc(), 'title_norm')

candidates = find_candidates(SEARCH_TITLE, SEARCH_AUTHOR)
n_cand = candidates.count()
print(f'candidates matching the search: {n_cand:,}')
display(candidates.limit(10).toPandas())

if n_cand == 0:
    raise ValueError(f'no book matches title~{SEARCH_TITLE!r} author~{SEARCH_AUTHOR!r} — adjust the search widgets')
_pick = candidates.limit(1).collect()[0]
TARGET_TITLE_NORM = _pick['title_norm']
TARGET_DISPLAY = _pick['title_display']
TARGET_AUTHOR_NORM = _pick['author_norm'] or ''
print(f'TARGET → {TARGET_DISPLAY!r} | title_norm={TARGET_TITLE_NORM!r} | author={TARGET_AUTHOR_NORM!r} | raters={_pick["raters"]:,}')

# COMMAND ----------

# DBTITLE 1,Correlation engine (original_code port)
# ---------------------------------------------------------------------------
# 3. Correlation engine — faithful port of original_code steps 5-14
# ---------------------------------------------------------------------------
# Same order of operations on silver_dataset (already = original's merged
# explicit-ratings dataset): target readers -> their whole libraries ->
# titles with >= min_raters rating ROWS among those readers -> mean over
# duplicate (user, title) pairs (load-bearing: multi-edition titles and
# case-merged isbn variants collapse here) -> users x titles pivot ->
# pandas .corr() of every other column against the target's (NaN when < 2
# overlapping raters or zero variance — sorted last, original's exact
# behavior) -> avg rating per book (original's groupby-mean-then-min
# resolves to the plain mean) -> top N / worst N. Driver-side pandas, like
# the original.
import pandas as pd

def recommend(target_title_norm, author_contains, min_raters, top_n):
    t_rows = sd.where(F.col('title_norm') == target_title_norm)
    if author_contains:
        t_rows = t_rows.where(F.col('author_norm').contains(author_contains))
    n_target_rows = t_rows.count()
    if n_target_rows < min_raters:
        raise ValueError(f'target has only {n_target_rows} rating rows (< min_raters={min_raters}) — lower min_raters')
    readers = t_rows.select('user_id').distinct()
    lib = sd.join(readers, 'user_id')
    counts = lib.groupBy('title_norm').agg(F.count(F.lit(1)).alias('n_raters'))
    comparable = counts.where(F.col('n_raters') >= min_raters)
    raw = lib.join(comparable.select('title_norm'), 'title_norm')
    pdf = raw.select('user_id', 'title_norm', 'book_rating').toPandas()
    nodup = pdf.groupby(['user_id', 'title_norm'], as_index=False)['book_rating'].mean()
    piv = nodup.pivot(index='user_id', columns='title_norm', values='book_rating')
    tcol = piv[target_title_norm]
    out = pd.DataFrame([
        {'book': col,
         'corr': tcol.corr(piv[col]),
         'avg_rating': pdf.loc[pdf['title_norm'] == col, 'book_rating'].mean()}
        for col in piv.columns if col != target_title_norm])
    out = out.merge(comparable.select('title_norm', 'n_raters').toPandas(),
                    left_on='book', right_on='title_norm', how='left').drop(columns='title_norm')
    out = out[['book', 'corr', 'avg_rating', 'n_raters']]
    top = out.sort_values('corr', ascending=False).head(top_n).reset_index(drop=True)
    worst = out.sort_values('corr', ascending=False).tail(top_n).reset_index(drop=True)
    meta = {'target_rows': int(n_target_rows),
            'readers': int(readers.count()),
            'comparable_books': int(comparable.count())}
    return top, worst, meta

top, worst, meta = recommend(TARGET_TITLE_NORM, SEARCH_AUTHOR or None, MIN_RATERS, TOP_N)
print(f"target {TARGET_DISPLAY!r}: {meta['target_rows']:,} target rows | {meta['readers']:,} readers | {meta['comparable_books']:,} comparable books")

# COMMAND ----------

# DBTITLE 1,Write gold_recommendations
# ---------------------------------------------------------------------------
# 4. gold_recommendations — persist, idempotent per (target, min_raters)
# ---------------------------------------------------------------------------
_rows = pd.concat([
    top.assign(direction='top').assign(rank=list(range(1, len(top) + 1))),
    worst.assign(direction='worst').assign(rank=list(range(1, len(worst) + 1))),
])
gdf = (spark.createDataFrame(_rows)
    .withColumn('target_title_norm', F.lit(TARGET_TITLE_NORM))
    .withColumn('target_display', F.lit(TARGET_DISPLAY))
    .withColumn('search_title', F.lit(SEARCH_TITLE))
    .withColumn('search_author', F.lit(SEARCH_AUTHOR))
    .withColumn('min_raters', F.lit(MIN_RATERS))
    .withColumn('top_n', F.lit(TOP_N))
    .withColumn('generated_at', F.current_timestamp())
    .select('generated_at', 'target_title_norm', 'target_display', 'search_title', 'search_author',
            'min_raters', 'top_n', 'direction', 'rank', 'book', 'corr', 'avg_rating', 'n_raters'))

# A rerun for the same target + threshold replaces that target's rows;
# results for other targets accumulate.
_pred = f"target_title_norm = '{TARGET_TITLE_NORM.replace(chr(39), chr(39) + chr(39))}' AND min_raters = {MIN_RATERS}"
_writer = gdf.write.format('delta').mode('overwrite')
if spark.catalog.tableExists('data_books_ds.default.gold_recommendations'):
    _writer = _writer.option('replaceWhere', _pred)
_writer.saveAsTable('data_books_ds.default.gold_recommendations')

gr = spark.table('data_books_ds.default.gold_recommendations')
n_this = gr.where(F.col('target_title_norm') == TARGET_TITLE_NORM).count()
print(f'gold_recommendations written: {len(top) + len(worst)} rows for this target (rerun replaces them) '
      f'| table total: {gr.count():,} rows')
assert n_this == len(top) + len(worst), 'write verification failed'
print('TOP recommendations:')
display(top)
print('WORST recommendations:')
display(worst)

# COMMAND ----------

# DBTITLE 1,Verification: parity + any-book demo
# ---------------------------------------------------------------------------
# 5. Verification — parity with original_code (verbatim) + any-book demo
# ---------------------------------------------------------------------------
import numpy as np

# 5a. original_code's algorithm VERBATIM on the raw volume CSVs — the ground
# truth, fully independent of the silver layer.
ratings_orig = pd.read_csv('/Volumes/data_books_ds/default/books_volume/BX-Book-Ratings.csv', encoding='cp1251', sep=';')
ratings_orig = ratings_orig[ratings_orig['Book-Rating'] != 0]
books_orig = pd.read_csv('/Volumes/data_books_ds/default/books_volume/BX-Books.csv', encoding='cp1251', sep=';', on_bad_lines='skip')
dataset_orig = pd.merge(ratings_orig, books_orig, on=['ISBN'])
dataset_lowercase = dataset_orig.apply(lambda x: x.str.lower() if (x.dtype == 'object') else x)

_r = dataset_lowercase['User-ID'][(dataset_lowercase['Book-Title'] == 'the fellowship of the ring (the lord of the rings, part 1)') & (dataset_lowercase['Book-Author'].str.contains('tolkien'))]
tolkien_readers = np.unique(_r.tolist())
_botr = dataset_lowercase[dataset_lowercase['User-ID'].isin(tolkien_readers)]
_npb = _botr.groupby(['Book-Title']).agg('count').reset_index()
_btc = _npb['Book-Title'][_npb['User-ID'] >= 8].tolist()
_rdr = _botr[['User-ID', 'Book-Rating', 'Book-Title']][_botr['Book-Title'].isin(_btc)]
_rdrnd = _rdr.groupby(['User-ID', 'Book-Title'])['Book-Rating'].mean().to_frame().reset_index()
_dfc = _rdrnd.pivot(index='User-ID', columns='Book-Title', values='Book-Rating')

LoR = 'the fellowship of the ring (the lord of the rings, part 1)'
_bt, _co, _ar = [], [], []
for book_title in [c for c in _dfc.columns.values if c != LoR]:
    _bt.append(book_title)
    _co.append(_dfc[LoR].corr(_dfc[book_title]))
    _tab = _rdr[_rdr['Book-Title'] == book_title].groupby(_rdr['Book-Title']).mean(numeric_only=True)
    _ar.append(_tab['Book-Rating'].min())
orig_top = (pd.DataFrame(list(zip(_bt, _co, _ar)), columns=['book', 'corr', 'avg_rating'])
            .sort_values('corr', ascending=False).head(10).reset_index(drop=True))
print('original_code (verbatim, raw CSVs) top-10:')
display(orig_top)

# 5b. the same case through the gold engine on silver_dataset v2
gold_top, gold_worst, gold_meta = recommend(LoR, 'tolkien', 8, 10)
print('gold engine (silver_dataset v2) top-10:')
display(gold_top[['book', 'corr', 'avg_rating']])
overlap = sorted(set(orig_top['book']) & set(gold_top['book']))
print(f'top-10 overlap: {len(overlap)}/10 | symmetric difference: {sorted(set(orig_top["book"]) ^ set(gold_top["book"]))}')
assert gold_top['corr'].between(-1, 1).all() and gold_top['corr'].notna().all(), 'correlation bounds failed'
assert len(overlap) >= 5, 'parity overlap below tolerance — investigate diffs'

# 5c. any-book demo — a non-LOTR target through the same search+engine path
demo_cand = find_candidates('da vinci code', '')
display(demo_cand.limit(3).toPandas())
_dvc = demo_cand.limit(1).collect()[0]
dvc_top, dvc_worst, dvc_meta = recommend(_dvc['title_norm'], '', 8, 10)
print(f"any-book demo: {_dvc['title_display']!r} — {dvc_meta['readers']:,} readers, {dvc_meta['comparable_books']:,} comparable books")
display(dvc_top)
assert len(dvc_top) > 0

# COMMAND ----------

# DBTITLE 1,Write gold_work_stats (dashboard work stats)
# ---------------------------------------------------------------------------
# 6. gold_work_stats — per-work rating stats for the Books Dashboard
# ---------------------------------------------------------------------------
# Idempotent (CREATE OR REPLACE): run as part of the gold routine so the
# Books Dashboard's Live Recommendations page always reads current stats.
# One row per work (title_norm, author_norm): display metadata from
# silver_books (deterministic MIN of the repaired title/author, MIN year,
# MIN publisher — the picks this table has always used); rating stats from
# silver_dataset (explicit ratings): raters = COUNT(DISTINCT user_id),
# ratings = COUNT(*), avg_rating = ROUND(AVG(book_rating), 2). LEFT JOIN +
# COALESCE keep unrated works at raters = 0, ratings = 0, avg_rating NULL.
spark.sql("""
CREATE OR REPLACE TABLE data_books_ds.default.gold_work_stats AS
WITH works AS (
    SELECT title_norm, author_norm,
           MIN(book_title_repaired)  AS book_title,
           MIN(book_author_repaired) AS book_author,
           MIN(year_of_publication)  AS year,
           MIN(publisher)           AS publisher,
           MIN(image_url_l)         AS image_url
    FROM data_books_ds.default.silver_books
    GROUP BY title_norm, author_norm
),
stats AS (
    SELECT title_norm, author_norm,
           COUNT(DISTINCT user_id)  AS raters,
           COUNT(*)                 AS ratings,
           ROUND(AVG(book_rating), 2) AS avg_rating
    FROM data_books_ds.default.silver_dataset
    GROUP BY title_norm, author_norm
)
SELECT w.title_norm, w.author_norm, w.book_title, w.book_author,
       w.year, w.publisher, w.image_url,
       COALESCE(s.raters, 0)  AS raters,
       COALESCE(s.ratings, 0) AS ratings,
       s.avg_rating
FROM works w
LEFT JOIN stats s
       ON w.title_norm = s.title_norm AND w.author_norm = s.author_norm
""")

_gws = spark.table('data_books_ds.default.gold_work_stats')
print(f"gold_work_stats recreated: {_gws.count()} rows, "
      f"{_gws.filter('raters = 0').count()} with no explicit ratings")

# COMMAND ----------

# DBTITLE 1,Write gold_book_ratings (API contract)
# ---------------------------------------------------------------------------
# 7. gold_book_ratings — work-keyed rating rows (recommender API contract)
# ---------------------------------------------------------------------------
# Idempotent (CREATE OR REPLACE): one row per explicit rating row keyed by
# work (title_norm, author_norm), maintained alongside gold_work_stats so
# downstream consumers (the book-rec-api app) read ONLY gold tables, never
# silver. Row-level on purpose — NOT pre-deduplicated — so the >= min_raters
# comparable threshold (rating ROWS) and the per-(user, title) mean-dedup keep
# their original semantics. Correlation math unchanged: verified identical
# top-10 and corr values vs the silver_dataset-based dashboard query.
spark.sql("""
CREATE OR REPLACE TABLE data_books_ds.default.gold_book_ratings
COMMENT 'Gold contract for the recommender API (book-rec-api): one row per explicit rating row keyed by work (title_norm, author_norm). Row-level (NOT pre-deduplicated) so the >= min_raters comparable threshold (rating ROWS) and the per-(user, title) mean-dedup keep their original semantics downstream. Built from silver_dataset by gold_recommender cell "Write gold_book_ratings".'
AS SELECT user_id, title_norm, author_norm, book_rating
FROM data_books_ds.default.silver_dataset
""")
print(f"gold_book_ratings recreated: {spark.table('data_books_ds.default.gold_book_ratings').count():,} rows")

# COMMAND ----------

# DBTITLE 1,Usage & notes
# MAGIC %md
# MAGIC #### Usage & notes
# MAGIC
# MAGIC * **Search any book**: adjust the `search_title` / `search_author` widgets at the top, then run cells 2–5 (re-running cell 1 resets widgets to defaults). Candidates are works grouped by `title_norm`, ranked by distinct explicit raters; the top candidate runs through the engine. Use the candidate table to disambiguate, then re-run with a more specific search.
# MAGIC * The engine is a faithful port of `original_code` steps 5–14 — same ≥ 8 threshold on rating rows, same title-level mean over duplicates (multi-edition and case-merged variants collapse there), same pandas `.corr()` NaN behavior, same avg-rating construction. Driver-side pandas on the target readers' subset, like the original.
# MAGIC * `gold_recommendations` accumulates one row per (target, direction, rank); a rerun for the same target + threshold replaces that target's rows (`replaceWhere`), so other targets' results persist.
# MAGIC * The search surface is `silver_books` only — deterministic roundtrip repairs (`book_title_repaired`); the guessed-repair experiment table `silver_books_mojibake` is intentionally not used (experimental).
# MAGIC * Parity: the verification cell runs the original algorithm verbatim on the raw CSVs and compares top-10s with the gold engine on `silver_dataset` v2 — differences are limited to silver's verified improvements (226 recovered explicit ratings, case-duplicate merges, the 19 records the original's pandas parse dropped, title normalization on repaired values).