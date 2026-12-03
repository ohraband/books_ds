# Databricks notebook source
# DBTITLE 1,Silver — Book-Crossing (recommender-ready)
# MAGIC %md
# MAGIC # Silver — Book-Crossing (recommender-ready)
# MAGIC
# MAGIC Cleans the bronze tables from `bronze_books_spark` into silver tables shaped for the intended use case: the **Pearson-correlation recommender** of `original_code` (explicit ratings 1–10, many-to-one ISBN join, lowercased/trimmed title matching). Policies come from the DQX findings in `bronze_dqx` and the v2 bronze/silver data-quality pass:
# MAGIC
# MAGIC * **ISBN**: `isbn_norm` (upper-cased, whitespace/quote-stripped, 9-digit numerics zero-padded to 10) is the join key; 314 case-duplicate catalog rows (X vs x check digit, 313/314 content-identical) deduped deterministically; non-ISBN-10 ids flagged (`isbn_is_malformed` — 117, mostly B-prefixed ASINs).
# MAGIC * **Years**: 0 (unknown, 4,619) and post-2006 (impossible for this 2004-collected corpus — 23 rows) are set to NULL with flag columns — never fabricated; pre-1500 kept and flagged `year_is_ancient` (2 Persian titles, likely Iranian-calendar years).
# MAGIC * **Mojibake**: flagged, plus a **deterministic-only** roundtrip repair (`book_title_repaired`/`book_author_repaired`, method column) — no guessing in this table; the guessing pipeline lives in `silver_books_mojibake`.
# MAGIC * **Publisher**: HTML entities (`&amp;` ×15,913, `&lt;` ×1 in bronze) unescaped.
# MAGIC * **Orphan ratings**: kept in `silver_ratings` with an `is_orphan` flag (118,109 after deterministic key normalization — only 493 of the 118,602 raw orphans were recoverable; the rest point at genuinely absent books); excluded from the recommender dataset (the original pipeline's inner join did the same, but silently).
# MAGIC * **Normalization**: `title_norm`/`author_norm` (trim + lowercase of the *repaired* value) so the target-book lookup needs no ad-hoc cleaning.

# COMMAND ----------

# DBTITLE 1,Load bronze tables
# ---------------------------------------------------------------------------
# 1. Load bronze tables (canonical Spark bronze from bronze_books_spark)
# ---------------------------------------------------------------------------
from pyspark.sql import functions as F

books = spark.table('data_books_ds.default.bronze_books')
ratings = spark.table('data_books_ds.default.bronze_ratings')

print(f'bronze_books:   {books.count():,} rows')
print(f'bronze_ratings: {ratings.count():,} rows')

# COMMAND ----------

# DBTITLE 1,Build and write silver_books (v2)
# ---------------------------------------------------------------------------
# 2. silver_books — v2: normalized/deduped keys, sharpened year policy,
#    publisher entity fix, DETERMINISTIC-ONLY mojibake repair
# ---------------------------------------------------------------------------
from pyspark.sql import Window

# Verified complete: 0 titles/authors carry 'Ã' without 'Г'/'В'
MOJIBAKE_PATTERN = '[ГВ]'

silver_books = (books
    # ISBN normalization: upper-case, strip stray whitespace (none in books, defensive)
    .withColumn('isbn_norm', F.upper(F.regexp_replace('isbn', r'\s+', '')))
    # Deterministic dedup on the case-insensitive key: 314 X-vs-x check-digit
    # duplicate rows (verified: every group has exactly 2 rows, 313/314 content-
    # identical). Keep the lexicographically smallest raw isbn as representative
    # ('…X' sorts before '…x').
    .withColumn('_rn', F.row_number().over(Window.partitionBy('isbn_norm').orderBy('isbn')))
    .where(F.col('_rn') == 1).drop('_rn')
    # year policy: 0 = unknown → NULL; >2006 = impossible for this 2004-collected
    # corpus → NULL (23 rows: 12 in 2007–2026 + 11 >2026); 1..1499 kept + flagged
    # (2 Persian titles, 1376/1378 — likely Iranian-calendar years, not provably wrong).
    .withColumn('year_is_unknown', F.coalesce(F.col('year_of_publication') == 0, F.lit(False)))
    .withColumn('year_is_suspicious', F.coalesce(F.col('year_of_publication') > 2006, F.lit(False)))
    .withColumn('year_is_ancient', F.coalesce((F.col('year_of_publication') >= 1) & (F.col('year_of_publication') < 1500), F.lit(False)))
    .withColumn('year_of_publication',
        F.when(F.col('year_is_unknown') | F.col('year_is_suspicious'), F.lit(None).cast('int'))
         .otherwise(F.col('year_of_publication')))
    # publisher HTML entities — verified in bronze: &amp; ×15,913, &lt; ×1
    .withColumn('publisher',
        F.regexp_replace(F.regexp_replace(F.regexp_replace(F.regexp_replace(F.regexp_replace(
            F.col('publisher'), '&amp;', '&'), '&lt;', '<'), '&gt;', '>'), '&quot;', '"'), '&#39;', "'"))
    # text hygiene: trim; empty string → NULL (is_not_null can't see empty strings)
    .withColumn('book_author', F.when(F.trim(F.col('book_author')) == '', None).otherwise(F.trim(F.col('book_author'))))
    .withColumn('publisher', F.when(F.trim(F.col('publisher')) == '', None).otherwise(F.trim(F.col('publisher'))))
    # flags (mojibake pattern verified complete; non-ISBN-10 ids — 114 B-prefixed
    # ASINs, 1 length-13, 2 with trailing junk — flagged, not altered)
    .withColumn('title_has_mojibake', F.coalesce(F.col('book_title').rlike(MOJIBAKE_PATTERN), F.lit(False)))
    .withColumn('author_has_mojibake', F.coalesce(F.col('book_author').rlike(MOJIBAKE_PATTERN), F.lit(False)))
    .withColumn('isbn_is_malformed', ~F.col('isbn_norm').rlike('^[0-9]{9}[0-9X]$')))

# ---- deterministic roundtrip repair (NO guessing here) ---------------------
# UTF-8 bytes misread as cp1251 — invert exactly: re-encode as cp1251, decode
# as UTF-8. Strict success only; a failed round leaves the value unchanged
# (method 'lossy'). Guessed repairs live in the silver_books_mojibake side
# notebook. Small flagged subset (≤7.8k rows) handled driver-side because strict
# encode/decode failure detection has no equivalent native Spark expression.
def _roundtrip(s):
    if not isinstance(s, str):
        return None
    try:
        return s.encode('cp1251').decode('utf-8')
    except (UnicodeEncodeError, UnicodeDecodeError):
        return None

_flagged = (silver_books.where(F.col('title_has_mojibake') | F.col('author_has_mojibake'))
            .select('isbn_norm', 'book_title', 'book_author')).toPandas()
_flagged['t_rep'] = _flagged['book_title'].map(_roundtrip)
_flagged['a_rep'] = _flagged['book_author'].map(_roundtrip)
_rep = spark.createDataFrame(_flagged[['isbn_norm', 't_rep', 'a_rep']])

silver_books = (silver_books.join(_rep, 'isbn_norm', 'left')
    .withColumn('title_repair_method',
        F.when(~F.col('title_has_mojibake'), 'none')
         .when(F.col('t_rep').isNotNull(), 'roundtrip')
         .otherwise('lossy'))
    .withColumn('author_repair_method',
        F.when(~F.col('author_has_mojibake'), 'none')
         .when(F.col('a_rep').isNotNull(), 'roundtrip')
         .otherwise('lossy'))
    .withColumn('book_title_repaired', F.coalesce(F.col('t_rep'), F.col('book_title')))
    .withColumn('book_author_repaired', F.coalesce(F.col('a_rep'), F.col('book_author')))
    .drop('t_rep', 'a_rep')
    # normalized match keys for the correlation pipeline, computed on the repaired value
    .withColumn('title_norm', F.lower(F.trim(F.col('book_title_repaired'))))
    .withColumn('author_norm', F.lower(F.trim(F.col('book_author_repaired'))))
    .select('isbn', 'isbn_norm', 'book_title', 'book_title_repaired', 'title_repair_method', 'title_norm',
            'book_author', 'book_author_repaired', 'author_repair_method', 'author_norm',
            'publisher', 'year_of_publication', 'year_is_unknown', 'year_is_suspicious', 'year_is_ancient',
            'title_has_mojibake', 'author_has_mojibake', 'isbn_is_malformed',
            'image_url_s', 'image_url_m', 'image_url_l'))

(silver_books.write.format('delta').mode('overwrite').option('overwriteSchema', 'true')
 .saveAsTable('data_books_ds.default.silver_books'))

# Verify — counts must reconcile exactly with the verified bronze analysis
sb = spark.table('data_books_ds.default.silver_books')
n_sb, n_year_null = sb.count(), sb.where(F.col('year_of_publication').isNull()).count()
n_unknown = sb.where(F.col('year_is_unknown')).count()
n_suspicious = sb.where(F.col('year_is_suspicious')).count()
n_ancient = sb.where(F.col('year_is_ancient')).count()
n_ent = sb.where(F.col('publisher').rlike('&(amp|lt|gt|quot|#39|#x27);')).count()
m_t = {r['title_repair_method']: r['count'] for r in sb.groupBy('title_repair_method').count().collect()}
m_a = {r['author_repair_method']: r['count'] for r in sb.groupBy('author_repair_method').count().collect()}
n_rt_still_bad = sb.where((F.col('title_repair_method') == 'roundtrip') & F.col('book_title_repaired').rlike(MOJIBAKE_PATTERN)).count()
print(f'silver_books: {n_sb:,} rows | distinct isbn_norm: {sb.select("isbn_norm").distinct().count():,}')
print(f'years nulled: {n_year_null:,} (unknown {n_unknown:,} + suspicious {n_suspicious:,}) | ancient kept+flagged: {n_ancient}')
print(f'publisher entities remaining: {n_ent} | malformed isbns flagged: {sb.where(F.col("isbn_is_malformed")).count():,}')
print(f'title repair methods: {m_t}')
print(f'author repair methods: {m_a}')
print(f'roundtrip-repaired titles still carrying Г/В: {n_rt_still_bad}')
assert n_sb == 271_378 - 314, 'dedup count mismatch'
assert sb.select('isbn_norm').distinct().count() == n_sb, 'isbn_norm not unique'
assert n_year_null == n_unknown + n_suspicious and n_ent == 0, 'silver_books reconciliation failed'
assert sum(m_t.values()) == n_sb and sum(m_a.values()) == n_sb, 'method accounting failed'
assert n_rt_still_bad == 0, 'roundtrip repair left mojibake'

# COMMAND ----------

# DBTITLE 1,Build and write silver_ratings (v2)
# ---------------------------------------------------------------------------
# 3. silver_ratings — v2: normalized join key (isbn_norm), orphan FK gap
# ---------------------------------------------------------------------------
# Verified normalization reach (rows recovered from the 118,602 raw orphans):
# upper + whitespace/quote-strip fixes 13 rows; zero-padding 9-digit numeric
# isbns (scraped ISBN-10s that lost their leading '0') fixes 480 more → 118,109
# orphans remain, and those point at genuinely absent books (typos/garbage ids
# like '10622/86', '0380733196(PB' — not fixable by formatting). 8-digit
# '00'-padding was tested and recovers 0 rows — not applied.
sb = spark.table('data_books_ds.default.silver_books')

silver_ratings = (ratings
    # normalize: strip ALL whitespace + enclosing quotes, upper-case
    .withColumn('isbn_norm', F.upper(F.regexp_replace(F.regexp_replace('isbn', r'\s+', ''), '^"|"$', '')))
    # zero-pad 9-digit numerics to ISBN-10 length
    .withColumn('isbn_norm',
        F.when((F.length('isbn_norm') == 9) & F.col('isbn_norm').rlike('^[0-9]+$'),
               F.concat(F.lit('0'), F.col('isbn_norm'))).otherwise(F.col('isbn_norm')))
    .withColumn('isbn_is_malformed', ~F.col('isbn_norm').rlike('^[0-9]{9}[0-9X]$'))
    .join(sb.select('isbn_norm', F.lit(True).alias('_has_book')), 'isbn_norm', 'left')
    .withColumn('is_orphan', ~F.coalesce(F.col('_has_book'), F.lit(False)))
    .drop('_has_book')
    .select('user_id', 'isbn', 'isbn_norm', 'book_rating', 'is_implicit', 'is_orphan', 'isbn_is_malformed'))

(silver_ratings.write.format('delta').mode('overwrite').option('overwriteSchema', 'true')
 .saveAsTable('data_books_ds.default.silver_ratings'))

# Verify — no row lost; orphan gap shrinks by exactly the 493 verified recoveries
sr = spark.table('data_books_ds.default.silver_ratings')
n_sr, n_orphan = sr.count(), sr.where(F.col('is_orphan')).count()
n_orphan_explicit = sr.where(F.col('is_orphan') & ~F.col('is_implicit')).count()
n_explicit = sr.where(~F.col('is_implicit')).count()
n_normalized = sr.where(F.col('isbn') != F.col('isbn_norm')).count()
print(f'silver_ratings: {n_sr:,} rows | orphan: {n_orphan:,} | explicit: {n_explicit:,} | orphan+explicit: {n_orphan_explicit:,}')
print(f'isbn normalized (isbn != isbn_norm): {n_normalized:,} | malformed flagged: {sr.where(F.col("isbn_is_malformed")).count():,}')
assert n_sr == 1_149_780 and n_orphan == 118_602 - 493 and n_explicit == 433_671, 'silver_ratings reconciliation failed'

# COMMAND ----------

# DBTITLE 1,Build and write silver_dataset (v2)
# ---------------------------------------------------------------------------
# 4. silver_dataset — recommender-ready, the many_to_one merge of original_code steps 2-5
#    explicit ratings only (1-10), non-orphan, with normalized title/author keys
# ---------------------------------------------------------------------------
sb = spark.table('data_books_ds.default.silver_books')
sr = spark.table('data_books_ds.default.silver_ratings')

silver_dataset = (sr
    .where(~F.col('is_implicit') & ~F.col('is_orphan'))
    .join(sb.select('isbn_norm', 'book_title', 'book_title_repaired', 'title_norm', 'author_norm', 'year_of_publication'), 'isbn_norm')
    .select('user_id', 'isbn', 'isbn_norm', 'book_rating', 'book_title', 'book_title_repaired', 'title_norm',
            'author_norm', 'year_of_publication'))

(silver_dataset.write.format('delta').mode('overwrite').option('overwriteSchema', 'true')
 .saveAsTable('data_books_ds.default.silver_dataset'))

# Verify
sd = spark.table('data_books_ds.default.silver_dataset')
n_sd = sd.count()
n_dup_pairs = sd.groupBy('user_id', 'isbn').count().where(F.col('count') > 1).count()
n_dup_norm_pairs = sd.groupBy('user_id', 'isbn_norm').count().where(F.col('count') > 1).count()
print(f'silver_dataset: {n_sd:,} rows | rating range: {sd.agg(F.min("book_rating"), F.max("book_rating")).collect()[0]}')
print(f'duplicate (user_id, isbn) pairs: {n_dup_pairs} | (user_id, isbn_norm) pairs: {n_dup_norm_pairs}')

# The correlation pipeline's target book must exist in the normalized form it matches on
TARGET = 'the fellowship of the ring (the lord of the rings, part 1)'
target_rows = sd.where(F.col('title_norm') == TARGET)
n_target, n_target_users = target_rows.count(), target_rows.select('user_id').distinct().count()
print(f'target book rows: {n_target:,} from {n_target_users:,} users')

# Reconciliation: every explicit rating is either in the dataset or an explicit orphan
assert n_sd + n_orphan_explicit == n_explicit, 'silver_dataset reconciliation failed'
assert n_dup_pairs == 0 and n_target > 0, 'silver_dataset sanity checks failed'

# COMMAND ----------

# DBTITLE 1,Verified results
# MAGIC %md
# MAGIC #### Verified results (from the executed cells above)
# MAGIC
# MAGIC | Table | Rows | Key facts |
# MAGIC | --- | --- | --- |
# MAGIC | `silver_books` | 271,064 | 314 case-duplicate rows (X/x check digit) deduped; `isbn_norm` unique; 4,635 years nulled (4,612 unknown `0` + 23 post-2006); 2 ancient kept+flagged; publisher entities → 0; 117 malformed isbns flagged; deterministic repair: title roundtrip 2,223 / lossy 4,407, author roundtrip 1,110 / lossy 975 |
# MAGIC | `silver_ratings` | 1,149,780 | full fidelity; `is_orphan` = 118,109 (118,602 raw − 493 recovered: 13 case/whitespace/quote + 480 zero-padded 9-digit); explicit = 433,671; explicit-orphans = 49,592; 5,533 isbns normalized |
# MAGIC | `silver_dataset` | 384,079 | = 433,671 − 49,592 (asserted); ratings strictly 1–10; 0 duplicate (user_id, isbn) pairs; 2 duplicate (user_id, isbn_norm) pairs; target book present: 205 rows / 203 users |
# MAGIC
# MAGIC Notes:
# MAGIC
# MAGIC * Mojibake artifacts are UTF-8 bytes misread as cp1251 — sequences of Cyrillic `Г`/`В` (e.g. `Г?Вј`, `Гі`). The `ГВ` flag pattern is verified complete (0 rows carry `Ã` without `Г`/`В`). `book_title_repaired`/`book_author_repaired` apply ONLY the deterministic roundtrip (re-encode cp1251 → decode UTF-8, strict); 0 repaired values still carry mojibake (asserted). Lossy cases keep the original — guessed repairs live in `silver_books_mojibake`.
# MAGIC * `silver_dataset` is exactly the merged `dataset` of original_code steps 2–5 (explicit only, many-to-one join, normalized keys) — the Pearson-correlation pipeline can consume it directly, including its exact target-book lookup.
# MAGIC * The 2 duplicate (user_id, isbn_norm) pairs come from users who rated both X and x case variants of the same ISBN — original_code step 9's title-level mean-over-duplicates collapses them; raw (user_id, isbn) pairs stay duplicate-free.
# MAGIC * Post-2006 years are impossible for this 2004-collected corpus (23 rows nulled, flagged `year_is_suspicious`); the 2 pre-1500 years (1376/1378, Persian titles — likely Iranian-calendar) are kept and flagged `year_is_ancient`.
# MAGIC * Orphan root cause (verified): formatting explains only 493 of 118,602 orphan rows; the rest point at ISBNs genuinely absent from BX-Books (garbage ids like `10622/86`, `0380733196(PB`, or books missing from the catalog file).