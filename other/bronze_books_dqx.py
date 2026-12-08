# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "databricks-labs-dqx",
# ]
# ///
# DBTITLE 1,Bronze DQX — Book-Crossing data quality
# MAGIC %md
# MAGIC # Bronze DQX — Book-Crossing data quality
# MAGIC
# MAGIC Applies DQX (Databricks Labs data quality framework, same pattern as `bronze_posts_dqx`) to the bronze tables published by `bronze_books_spark`, plus dataset diagnostics in the style of `original_code_refactored`. **Read-only** — no tables are written; this notebook only profiles and flags.

# COMMAND ----------

# DBTITLE 1,Install DQX
# MAGIC %pip install databricks-labs-dqx

# COMMAND ----------

# DBTITLE 1,Restart Python
# Restart the Python REPL so the freshly installed dqx package is importable
# (must be a separate cell from the install; the restart kills imports)
dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Load bronze tables and inspect DQX
# ---------------------------------------------------------------------------
# 1. Load the bronze tables and inspect the DQX toolbox
# ---------------------------------------------------------------------------
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.rule import DQRowRule, DQDatasetRule, DQForEachColRule
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient
from pyspark.sql import functions as F

# Tables published by bronze_books_spark (read-only — this notebook writes nothing)
books = spark.table('data_books_ds.default.bronze_books')
ratings = spark.table('data_books_ds.default.bronze_ratings')
rejects = spark.table('data_books_ds.default.bronze_books_rejects')

print(f'bronze_books:           {books.count():,} rows')
print(f'bronze_ratings:         {ratings.count():,} rows')
print(f'bronze_books_rejects:   {rejects.count():,} rows (quarantine table from ingestion)')

# Introspect which check functions this dqx version offers
available = [f for f in dir(check_funcs) if not f.startswith('_')]
print(f'\ndqx check functions available ({len(available)}):')
print(', '.join(available))

# COMMAND ----------

# DBTITLE 1,DQ check design
# MAGIC %md
# MAGIC #### DQ check design — error vs warn
# MAGIC
# MAGIC DQX `apply_checks_and_split` quarantines rows that fail **error** checks and keeps **warn** rows in the valid set with a `_warnings` annotation. Bronze keeps raw values by design, so:
# MAGIC
# MAGIC * **error** = structurally broken rows that must never survive to silver (null join/display keys, out-of-range ratings, duplicate ISBNs).
# MAGIC * **warn** = known data-quality quirks to document and fix in silver (0 = unknown year, future years, missing author/publisher).
# MAGIC
# MAGIC > Engine nuance (verified in this workspace): on this dqx version + Spark Connect, `apply_checks_and_split` drops the `_errors`/`_warnings` annotation columns from its output. The check cells therefore use `apply_checks` (which keeps them) and split manually on the `_errors` array.

# COMMAND ----------

# DBTITLE 1,Books DQ checks
# ---------------------------------------------------------------------------
# 2. Books DQ checks — keys strict, metadata lenient, year quirks documented
# ---------------------------------------------------------------------------
dq_engine = DQEngine(WorkspaceClient())

books_checks = [
    # ERROR: join/display integrity — isbn is the key into ratings
    *DQForEachColRule(
        columns=['isbn', 'book_title'],
        criticality='error',
        check_func=check_funcs.is_not_null,
    ).get_rules(),
    # WARN: sparse metadata — keep the row, flag the gap for silver
    *DQForEachColRule(
        columns=['book_author', 'publisher'],
        criticality='warn',
        check_func=check_funcs.is_not_null,
    ).get_rules(),
    # WARN: 0 = "unknown year" in this dataset.
    # NOTE: sql_expression defines the VALID condition — rows NOT matching it are flagged.
    DQRowRule(
        name='year_unknown',
        criticality='warn',
        check_func=check_funcs.sql_expression,
        check_func_kwargs={'expression': 'year_of_publication IS NOT NULL AND year_of_publication <> 0'},
    ),
    # WARN: impossible future publication years
    DQRowRule(
        name='year_in_future',
        criticality='warn',
        check_func=check_funcs.sql_expression,
        check_func_kwargs={'expression': 'year_of_publication IS NULL OR year_of_publication <= 2026'},
    ),
    # ERROR: isbn must be unique for the ratings join (many_to_one)
    DQDatasetRule(
        name='isbn_unique',
        criticality='error',
        check_func=check_funcs.is_unique,
        columns=['isbn'],
    ),
]

# NOTE: apply_checks_and_split drops the _errors/_warnings annotation columns from
# its output on this dqx version + Spark Connect (verified), so we use apply_checks
# (which keeps them) and split manually on the _errors array.
books_checked = dq_engine.apply_checks(books, books_checks)
_has_error = F.coalesce(F.size(F.col('_errors')), F.lit(-1)) > 0
books_quarantined = books_checked.where(_has_error)   # failed an error-criticality check
books_valid = books_checked.where(~_has_error)          # clean or warning-only rows

n_quarantined = books_quarantined.count()
_warn = F.col('_warnings')
n_warned = books_valid.where(F.size(_warn) > 0).count()
print(f'books: {n_quarantined:,} quarantined (error), {n_warned:,} warned, '
      f'{books_valid.count() - n_warned:,} clean')

# Per-rule warning breakdown — explode the warning structs once, count by rule name
if n_warned:
    breakdown = (books_valid
        .where(F.size(_warn) > 0)
        .select(F.explode(_warn).alias('w'))
        .select(F.col('w.name').alias('rule'))
        .groupBy('rule')
        .count()
        .orderBy(F.desc('count')))
    display(breakdown)

display(books_valid.where(F.size(_warn) > 0)
        .select('isbn', 'book_title', 'year_of_publication', '_warnings')
        .limit(5))

# COMMAND ----------

# DBTITLE 1,Ratings DQ checks + orphan FK check
# ---------------------------------------------------------------------------
# 3. Ratings DQ checks — all keys strict, rating domain enforced
# ---------------------------------------------------------------------------
ratings_checks = [
    *DQForEachColRule(
        columns=['user_id', 'isbn', 'book_rating'],
        criticality='error',
        check_func=check_funcs.is_not_null,
    ).get_rules(),
    # ERROR: Book-Crossing rating domain is 0-10 (0 = implicit interaction)
    DQRowRule(
        name='rating_in_range',
        criticality='error',
        check_func=check_funcs.sql_expression,
        check_func_kwargs={'expression': 'book_rating BETWEEN 0 AND 10'},
    ),
]

# Same engine nuance as the books cell: apply_checks + manual split on _errors
ratings_checked = dq_engine.apply_checks(ratings, ratings_checks)
_has_error = F.coalesce(F.size(F.col('_errors')), F.lit(-1)) > 0
ratings_quarantined = ratings_checked.where(_has_error)
ratings_valid = ratings_checked.where(~_has_error)

print(f'ratings: {ratings_quarantined.count():,} quarantined, {ratings_valid.count():,} valid')

# Cross-table check DQX row rules cannot express: orphan ratings whose ISBN
# has no matching book (the ratings->books side of the foreign key)
orphans = ratings_valid.join(books_valid.select('isbn'), 'isbn', 'left_anti')
n_orphans, n_orphan_rows = orphans.select('isbn').distinct().count(), orphans.count()
print(f'orphan ratings (isbn not in bronze_books): {n_orphan_rows:,} rows across {n_orphans:,} ISBNs')

display(orphans.limit(5))

# COMMAND ----------

# DBTITLE 1,Dataset diagnostics intro
# MAGIC %md
# MAGIC #### Dataset diagnostics
# MAGIC
# MAGIC Spark mirror of the diagnostics cell in `original_code_refactored`, run on the bronze tables: shapes, rating distribution, duplicate keys, missing metadata, unique entities, explicit/implicit split, user activity and book popularity profiles, and the orphan-ratings foreign-key gap.

# COMMAND ----------

# DBTITLE 1,Dataset diagnostics
# ---------------------------------------------------------------------------
# 4. Dataset diagnostics (mirror of original_code_refactored, on bronze tables)
# ---------------------------------------------------------------------------
print('Books shape:', (books.count(), len(books.columns)))
print('Ratings shape:', (ratings.count(), len(ratings.columns)))

# Rating distribution (0 = implicit interaction, 1-10 = explicit rating)
display(ratings.groupBy('book_rating').count().orderBy('book_rating'))

# Duplicate ISBNs in book metadata
dup_isbns = books.groupBy('isbn').count().filter(F.col('count') > 1).count()
print('Duplicate ISBNs:', dup_isbns)

# Missing values per column (books)
missing = {c: books.filter(F.col(c).isNull()).count() for c in books.columns}
print('\nMissing book metadata:')
for c, n in missing.items():
    if n:
        print(f'  {c}: {n:,}')

# Number of unique users and books
print('\nUnique users:', ratings.select('user_id').distinct().count())
print('Unique ISBNs in ratings:', ratings.select('isbn').distinct().count())
print('Unique ISBNs in books:', books.select('isbn').distinct().count())

# Explicit vs implicit interactions
print('\nExplicit ratings (1-10):', ratings.filter(~F.col('is_implicit')).count())
print('Implicit interactions (0):', ratings.filter(F.col('is_implicit')).count())

# User activity — books rated per user (pandas describe on the aggregate)
user_activity = (ratings.groupBy('user_id')
                 .agg(F.countDistinct('isbn').alias('books_touched'))
                 .toPandas()['books_touched'])
print('\nUser activity:')
print(user_activity.describe())

# Book popularity — distinct raters per book
book_popularity = (ratings.groupBy('isbn')
                   .agg(F.countDistinct('user_id').alias('raters'))
                   .toPandas()['raters'])
print('\nBook popularity:')
print(book_popularity.describe())