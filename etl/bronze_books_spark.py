# Databricks notebook source
# DBTITLE 1,Bronze layer — Book-Crossing dataset (Spark)
# MAGIC %md
# MAGIC # Bronze layer — Book-Crossing dataset (Spark)
# MAGIC
# MAGIC Spark-native variant of `bronze_books`, built for scheduled-pipeline use: distributed read straight from the volume, malformed rows **quarantined** (not silently skipped) via permissive CSV parsing, and the same cleaning rules, schema, and data-quality knowledge. Publishes `bronze_books`, `bronze_ratings`, and a new `bronze_books_rejects` quarantine table into `data_books_ds.default`.

# COMMAND ----------

# DBTITLE 1,Spark raw load with quarantine split
# ---------------------------------------------------------------------------
# 1. Spark raw load — typed schemas, malformed rows captured (not skipped)
# ---------------------------------------------------------------------------
# Source quirks (both files): cp1251 encoding, ';' separator, quoted fields.
# mode='permissive' + columnNameOfCorruptRecord routes rows with a wrong field
# count into _corrupt_record — the Spark replacement for pandas' on_bad_lines='skip',
# except nothing is lost: rejects go to a quarantine table (cell 4).
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType

VOLUME = '/Volumes/data_books_ds/default/books_volume'

# Books: all-string schema (year has text values in shifted rows); snake_case up front
books_schema = StructType([
    StructField('isbn',               StringType()),
    StructField('book_title',         StringType()),
    StructField('book_author',        StringType()),
    StructField('year_of_publication', StringType()),  # cast to INT in cell 2
    StructField('publisher',          StringType()),
    StructField('image_url_s',        StringType()),
    StructField('image_url_m',        StringType()),
    StructField('image_url_l',        StringType()),
    StructField('_corrupt_record',    StringType()),
])

# multiLine=True: some quoted titles contain embedded newlines / escaped quotes.
# Spark parses those records correctly where pandas' C parser dropped them as
# bad lines — verified: the Spark bronze table has 20 more genuine book rows.
books_raw = (spark.read
    .option('encoding', 'cp1251')
    .option('sep', ';')
    .option('header', True)
    .option('quote', '"')
    .option('multiLine', True)
    .option('mode', 'permissive')
    .option('columnNameOfCorruptRecord', '_corrupt_record')
    .schema(books_schema)
    .csv(f'{VOLUME}/BX-Books.csv'))

# Ratings: structurally clean file — direct typed schema
ratings_schema = StructType([
    StructField('user_id',        LongType()),
    StructField('isbn',          StringType()),
    StructField('book_rating',   LongType()),      # LONG: matches bronze_ratings written by the pandas variant
    StructField('_corrupt_record', StringType()),
])

ratings_raw = (spark.read
    .option('encoding', 'cp1251')
    .option('sep', ';')
    .option('header', True)
    .option('mode', 'permissive')
    .option('columnNameOfCorruptRecord', '_corrupt_record')
    .schema(ratings_schema)
    .csv(f'{VOLUME}/BX-Book-Ratings.csv'))

# Split books: valid rows vs quarantined rejects (wrong field count)
books_rejects = books_raw.filter(F.col('_corrupt_record').isNotNull())
books_valid   = books_raw.filter(F.col('_corrupt_record').isNull()).drop('_corrupt_record')

n_rejects = books_rejects.count()
n_books   = books_valid.count()
n_ratings = ratings_raw.filter(F.col('_corrupt_record').isNull()).count()
print(f'books:   {n_books:,} valid rows, {n_rejects:,} malformed -> quarantine')
print(f'ratings: {n_ratings:,} valid rows, {ratings_raw.count() - n_ratings:,} malformed')

display(books_valid.limit(5))
display(ratings_raw.drop('_corrupt_record').limit(5))

# COMMAND ----------

# DBTITLE 1,Raw source inconsistencies (Spark)
# MAGIC %md
# MAGIC #### Raw source inconsistencies (Spark variant — verified by this run)
# MAGIC
# MAGIC * **Escaped quotes / embedded newlines in BX-Books.csv** — 19 records (some spanning multiple physical lines) have `\"`-escaped quotes in titles. pandas' C parser counted them as bad lines and skipped them; Spark's `multiLine` CSV parser reads them all correctly. Verified set-difference: this bronze table has **19 more genuine book rows** than the pandas variant (271,378 vs 271,359), and **0 rows exist only in the pandas parse**. `bronze_books_rejects` stays empty for the current file — it is the safety net for future drops that are *genuinely* malformed.
# MAGIC * **Tab-suffixed ISBN** — at least one source ISBN carries a trailing tab (`0486404242\t`). `F.trim` only strips spaces, so cleaning uses a `\s`-regex trim; the row joins correctly after trimming (verified present in the table). The same trim exposes **1 whitespace-masked exact duplicate**, dropped in cell 2 — the pandas variant dropped that duplicate too.
# MAGIC * **`year_of_publication` mixed types** — the 3 "text-year" rows the pandas parse shifted are parsed correctly by Spark (**0 NULL years** after cast); the cast stays as a defensive rule.
# MAGIC * **Encoding** — the file decodes correctly as cp1251, but some non-English titles (e.g. `"GГ?В¶ttin"`) are mojibake already baked into the source. Not fixable by encoding choice; a silver layer should detect/repair (e.g. `ftfy`) or flag affected rows.

# COMMAND ----------

# DBTITLE 1,Clean books (Spark)
# ---------------------------------------------------------------------------
# 2. Books cleaning — trim, typed year, dedup, drop null ISBN
# ---------------------------------------------------------------------------
# Same rules as the pandas variant, expressed in Spark:
TEXT_COLS = ['isbn', 'book_title', 'book_author', 'publisher',
             'image_url_s', 'image_url_m', 'image_url_l']

# Trim leading/trailing whitespace INCLUDING tabs/newlines (F.trim only strips
# spaces — e.g. one source ISBN is '0486404242\t', which would break joins),
# then cast year to INT — non-numeric years (field-shifted rows) become NULL
_ws_trim = lambda c: F.regexp_replace(F.col(c), r'^\s+|\s+$', '')
books_bronze = books_valid.select(
    [_ws_trim(c).alias(c) for c in TEXT_COLS] +
    [_ws_trim('year_of_publication').cast('INT').alias('year_of_publication')]
)

# Drop exact duplicate rows, then rows without an ISBN (nothing to join on)
n_before = books_bronze.count()
books_bronze = books_bronze.dropDuplicates().filter(F.col('isbn').isNotNull())
n_books_bronze = books_bronze.count()

n_null_year = books_bronze.filter(F.col('year_of_publication').isNull()).count()
n_dup_isbn = books_bronze.groupBy('isbn').count().filter(F.col('count') > 1).count()
print(f'books: {n_before:,} valid rows, {n_before - n_books_bronze:,} exact duplicates / missing-ISBN rows dropped')
print(f'remaining rows: {n_books_bronze:,}')
print(f'year_of_publication: {n_null_year:,} non-numeric values -> NULL')
print(f'duplicate ISBNs still present: {n_dup_isbn:,}')

display(books_bronze.limit(10))

# COMMAND ----------

# DBTITLE 1,Books data-quality items (Spark)
# MAGIC %md
# MAGIC #### Books schema — open data-quality items (verified against this table)
# MAGIC
# MAGIC * **`year_of_publication` NULL — 0 rows in the Spark parse.** The 3 "text-year" rows the pandas variant shifted parse correctly here; the INT cast is kept as a defensive rule for future drops.
# MAGIC * **`year_of_publication` = 0 — 4,619 rows.** In this dataset 0 means "unknown year". **Resolution:** treat 0 as NULL in silver, or it skews year analytics. (One of the 19 recovered escaped-quote records has year 0 — matching the +1 over the pandas variant's 4,618.)
# MAGIC * **`year_of_publication` > 2026 — 11 rows.** Impossible future years. **Resolution:** null or clip at silver.
# MAGIC * Duplicates: 1 whitespace-masked exact duplicate dropped above; 0 duplicate ISBNs remain, so `isbn` is join-safe against ratings.

# COMMAND ----------

# DBTITLE 1,Clean ratings (Spark)
# ---------------------------------------------------------------------------
# 3. Ratings cleaning — join-ready keys + explicit/implicit split
# ---------------------------------------------------------------------------
# book_rating 0 = implicit interaction (user touched but did not rate), 1-10 = explicit
ratings_bronze = (ratings_raw
    .filter(F.col('_corrupt_record').isNull())
    .drop('_corrupt_record')
    .withColumn('isbn', F.regexp_replace(F.col('isbn'), r'^\s+|\s+$', ''))  # join key matches bronze_books
    .withColumn('is_implicit', F.col('book_rating') == 0)
    .dropDuplicates(['user_id', 'isbn', 'book_rating']))

agg = ratings_bronze.agg(
    F.count(F.lit(1)).alias('rows'),
    F.sum(F.when(F.col('is_implicit'), 1).otherwise(0)).alias('implicit'),
    F.sum(F.when(~F.col('is_implicit'), 1).otherwise(0)).alias('explicit'))

n_dup_pairs = (ratings_bronze.groupBy('user_id', 'isbn').count()
               .filter(F.col('count') > 1).count())

row = agg.collect()[0]
print(f"ratings rows: {row['rows']:,}")
print(f"explicit (1-10): {row['explicit']:,} | implicit (0): {row['implicit']:,}")
print(f'duplicate (user_id, isbn) pairs: {n_dup_pairs:,} (kept as-is — raw log)')

display(ratings_bronze.limit(10))

# COMMAND ----------

# DBTITLE 1,Ratings semantics note (Spark)
# MAGIC %md
# MAGIC #### Ratings semantics — the implicit/explicit trap
# MAGIC
# MAGIC * Most rows have `book_rating = 0` — an *implicit* interaction, not a score. Not corrupt data, but mixing the two populations skews averages and correlations.
# MAGIC * **Resolution:** rating-based analyses (e.g. the Tolkien correlation recommender in `original_code`) must filter `is_implicit = false`; implicit-feedback / popularity models may use the 0-rows as weak signals. Bronze keeps both — `is_implicit` is the contract.

# COMMAND ----------

# DBTITLE 1,Publish and verify bronze tables (Spark)
# ---------------------------------------------------------------------------
# 4. Publish bronze tables to Unity Catalog (data_books_ds.default)
# ---------------------------------------------------------------------------
# overwrite mode makes reruns idempotent — the tables always mirror the volume.
# bronze_books_rejects is the quarantine table for future, genuinely malformed
# drops — the current file has none (Spark parses the escaped-quote records).
TABLES = [
    ('books_bronze',  'bronze_books'),
    ('ratings_bronze', 'bronze_ratings'),
    ('books_rejects',  'bronze_books_rejects'),
]

for df_name, tbl in TABLES:
    df = globals()[df_name]
    df.write.mode('overwrite').saveAsTable(f'data_books_ds.default.{tbl}')
    n_tbl = spark.table(f'data_books_ds.default.{tbl}').count()
    assert n_tbl == df.count(), f'{tbl}: table {n_tbl:,} != dataframe {df.count():,}'
    print(f'{tbl}: {n_tbl:,} rows written and verified')

# Cross-check (static dataset): Spark keeps 19 more books than the pandas
# variant (271,359) — the escaped-quote records pandas skipped as bad lines,
# verified: 0 rows exist only in the pandas parse. The regex trim also exposes
# 1 whitespace-masked duplicate, dropped in cell 2 (pandas dropped it too).
EXPECTED = {'bronze_books': 271378, 'bronze_ratings': 1149780, 'bronze_books_rejects': 0}
for tbl, expected in EXPECTED.items():
    n_tbl = spark.table(f'data_books_ds.default.{tbl}').count()
    match = 'matches' if n_tbl == expected else 'DIFFERS FROM'
    print(f'{tbl}: {n_tbl:,} rows ({match} expected: {expected:,})')

display(spark.sql("""
    SELECT isbn, book_title, book_author, year_of_publication, publisher
    FROM data_books_ds.default.bronze_books
    LIMIT 10
"""))

# COMMAND ----------

# DBTITLE 1,Pipeline readiness note
# MAGIC %md
# MAGIC #### Why this variant exists — pipeline readiness
# MAGIC
# MAGIC * This is the Spark-native counterpart of `bronze_books`, intended as the base for the scheduled pipeline: distributed CSV read (scales with volume size), malformed rows quarantined instead of dropped, and direct `saveAsTable` publication without a pandas round-trip.
# MAGIC * When promoting to a pipeline: wrap cells 1-4 as an SDP (Spark Declarative Pipeline) flow or a scheduled job, switch `mode('overwrite')` to an incremental write pattern (e.g. `replaceWhere` on an ingestion date), and add expectations for the quality rules above (null ISBN, invalid year, implicit-rating share).