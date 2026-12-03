# Databricks notebook source
# DBTITLE 1,Silver (mojibake-repaired) — SIDE EXPERIMENT
# MAGIC %md
# MAGIC # Silver (mojibake-repaired) — SIDE EXPERIMENT
# MAGIC
# MAGIC **This is a side experiment to the real `silver_books`** (notebook `silver_books`), NOT part of the medallion pipeline. It reads the real silver (read-only) and produces a separate alternative table, `silver_books_mojibake`, applying the complete repair pipeline proven in `mojibake_repair_experiment`:
# MAGIC
# MAGIC 1. **roundtrip** — principled: text → cp1251 bytes → strict UTF-8 decode. Succeeds only where the source bytes are genuinely valid UTF-8 (cannot fabricate values).
# MAGIC 2. **guess** — byte-level repair of the lossy double-encoding (experiment rounds 1–3): the lost byte substituted back, two-byte/collapsed lossy spots substituted with their intermediate double-encoded forms (uniform emission, latin-1 strips), bare `В?` guessed as space/apostrophe (lost nbsp), typographic quotes restored. Accepted only when artifact-free. `guess` = plain single-byte damage; `guess_context` = damage needing the contextual passes (the risky population, refined by the stages below).
# MAGIC 3. **guess_context+catalog** — contextual guesses verified/corrected against clean sibling rows sharing the alphanumeric skeleton (experiment round 4).
# MAGIC 4. **guess_context+llm** — remaining contextual guesses reviewed by the workspace LLM (`ai_gen`); an answer is adopted only when it differs from our guess purely in non-ASCII characters (rounds 5/5b). Sampled model — counts can vary slightly per run.
# MAGIC 5. **guess_context+manual** — user-confirmed ground truth (round 6: `Theo. Bergström`, author of *Stonehenge*).
# MAGIC
# MAGIC `title_repair_method`/`author_repair_method` record this provenance per row (plus `none` = undamaged). The real `silver_books` (originals + flags, no repairs) remains the source of truth.

# COMMAND ----------

# DBTITLE 1,Load real silver_books (read-only)
# ---------------------------------------------------------------------------
# 1. Load the real silver_books (READ-ONLY — the pipeline silver is never touched)
# ---------------------------------------------------------------------------
from pyspark.sql import functions as F

silver = spark.table('data_books_ds.default.silver_books')
n_total = silver.count()
print(f'silver_books: {n_total:,} rows (input, unmodified)')
print(f"flagged: titles {silver.where(F.col('title_has_mojibake')).count():,}, "
      f"authors {silver.where(F.col('author_has_mojibake')).count():,}")

# COMMAND ----------

# DBTITLE 1,Build byte-level repair map (chained rounds)
# ---------------------------------------------------------------------------
# 2. Byte-level repair map on the flagged rows — the experiment pipeline,
#    CHAINED exactly as in mojibake_repair_experiment (order matters: each
#    strategy runs on the residual of the previous one, because different
#    damage shapes need different emission/strip mechanics):
#    * roundtrip  — text -> cp1251 bytes -> strict UTF-8 decode (deterministic)
#    * guess      — round 1: the lost 0x83 substituted back, cp1252 strips
#                  (plain single-byte damage).
#    * guess2     — round 2: two-byte/collapsed lossy spots guessed with FINAL
#                  characters (a single strip keeps mixed single-encoded
#                  strings intact), typographic quotes restored, cp1252 strips.
#    * guess3     — round 3: the same guesses emitted as INTERMEDIATE double-
#                  encoded bytes (uniform strips for fully double-encoded
#                  strings), bare 'В?' -> space/apostrophe (lost nbsp), layer-1
#                  re-encoded as latin-1 (the C1 controls only exist there).
#    guess2/guess3 are the contextual guesses -> method 'guess_context'
#    (the risky population, refined by external knowledge in the next cell).
# ---------------------------------------------------------------------------
import re

ARTIFACT = re.compile('[ГВ]')
LOSSY = b'\xc3\x3f\xc2'          # 'Ã?Â' — '?' = the lost byte
GUESS_BYTE = b'\xc3\x83\xc2'

def roundtrip_repair(s):
    if not isinstance(s, str):
        return None
    try:
        return s.encode('cp1251').decode('utf-8')
    except (UnicodeEncodeError, UnicodeDecodeError):
        return None

# --- round 1 (plain single-byte lossy damage) ---
def guess1_repair(s):
    if not isinstance(s, str):
        return None
    try:
        b = s.encode('cp1251')
    except UnicodeEncodeError:
        return None
    if LOSSY not in b:
        return None
    b = b.replace(LOSSY, GUESS_BYTE)
    try:
        text = b.decode('utf-8')
        repaired = text.encode('cp1252').decode('utf-8')
    except (UnicodeEncodeError, UnicodeDecodeError):
        return None
    if ARTIFACT.search(repaired):
        return None
    return repaired

# --- round 2 (contextual guesses, FINAL-char emission) ---
ROMANCE2 = re.compile('[§£]')
BAD2 = re.compile('[ГВÃ]')
TYPO_PATTERNS = [(b'\xc3\x3f\xc2\xa2\xc2\x3f\xc2\x3f', '’'),
                 (b'\xc3\xa2\xc2\x3f\xc2\x3f', '’')]

def _start_char(nxt, romance):
    if romance:
        if nxt.startswith(b'ng'): return 'Á'
        if nxt.startswith(b'n'):  return 'Í'
        if nxt.startswith(b't'):  return 'É'
        return 'É'
    if nxt.startswith(b'st'): return 'Ö'
    if nxt.startswith(b'ng'): return 'Ä'
    return 'Ü'

def _context_sub2(b):
    out = bytearray(); n = len(b)
    lower = lambda x: 0x61 <= x <= 0x7a
    romance = bool(ROMANCE2.search(b.decode('cp1251', errors='replace')))
    i = 0
    while i < n:
        if b[i:i+4] == b'\xc3\x3f\xc2\x3f':              # both bytes lost
            prev = b[i-1] if i else 0x20
            nxt = b[i+4:i+7]
            out += ('ß' if lower(prev) else _start_char(nxt, romance)).encode()
            i += 4; continue
        if b[i:i+2] == b'\xc3\x3f' and (i+2 >= n or b[i+2] != 0xc2):  # collapsed
            prev = b[i-1] if i else 0x20
            nxt = b[i+2:i+5]
            out += ('ß' if lower(prev) else _start_char(nxt, romance)).encode()
            i += 2; continue
        out.append(b[i]); i += 1
    return bytes(out)

def guess2_repair(s):
    if not isinstance(s, str):
        return None
    try:
        b = s.encode('cp1251')
    except UnicodeEncodeError:
        return None
    for pat, ch in TYPO_PATTERNS:
        b = b.replace(pat, ch.encode('utf-8'))
    b = _context_sub2(b)
    b = b.replace(LOSSY, GUESS_BYTE)
    for _ in range(2):
        try:
            text = b.decode('utf-8')
        except UnicodeDecodeError:
            return None
        if not BAD2.search(text):
            return text
        try:
            b = text.encode('cp1252')
        except UnicodeEncodeError:
            return None
    return None

# --- round 3 (uniform INTERMEDIATE emission, В? = lost nbsp, latin-1) ---
ROMANCE3 = re.compile('[§£©ЁЄ]')
BAD3 = re.compile('[ГВÃ]')

def _guess_cb(prev, nxt, romance):
    """guessed INTERMEDIATE bytes (double-encoded form)"""
    lower = lambda x: 0x61 <= x <= 0x7a
    def lead(cb): return b'\xc3\x83\xc2' + bytes([cb])
    if lower(prev):
        if nxt and 0x41 <= nxt[0] <= 0x5a:      # ß right before a capital: refuse
            return None
        return b'\xc3\x85\xc2\x93' if romance else lead(0x9F)   # œ / ß
    if romance:
        if nxt.startswith(b'ng'): return lead(0x81)   # Ángeles
        if nxt.startswith(b'n'):  return lead(0x8D)   # Índias
        return lead(0x89)                              # Étude / Épictète
    if nxt.startswith(b'st'): return lead(0x96)       # Österlich
    if nxt.startswith(b'ng'): return lead(0x84)      # Ägypten
    return lead(0x9C)                                 # Überall (default Ü)

def _context_sub3(b, romance):
    out = bytearray(); n = len(b); i = 0
    while i < n:
        if b[i:i+4] == b'\xc3\x3f\xc2\x3f':
            rep = _guess_cb(b[i-1] if i else 0x20, b[i+4:i+7], romance)
            if rep is None: return None
            out += rep; i += 4; continue
        if b[i:i+2] == b'\xc3\x3f' and (i+2 >= n or b[i+2] != 0xc2):
            rep = _guess_cb(b[i-1] if i else 0x20, b[i+2:i+5], romance)
            if rep is None: return None
            out += rep; i += 2; continue
        out.append(b[i]); i += 1
    return bytes(out)

def _nbsp_sub(b):
    """'В?' -> apostrophe in the n't shape, else space (lost nbsp)"""
    out = bytearray(); n = len(b); i = 0
    while i < n:
        if b[i:i+2] == b'\xc2\x3f':
            prev = b[i-1] if i else 0
            nxt = b[i+2] if i+2 < n else 0
            out += b"'" if (prev == 0x6e and nxt == 0x74) else b' '
            i += 2; continue
        out.append(b[i]); i += 1
    return bytes(out)

def guess3_repair(s):
    if not isinstance(s, str):
        return None
    try:
        b = s.encode('cp1251')
    except UnicodeEncodeError:
        return None
    for pat, ch in TYPO_PATTERNS:
        b = b.replace(pat, ch.encode('utf-8'))
    b = _context_sub3(b, bool(ROMANCE3.search(s)))
    if b is None:
        return None
    b = _nbsp_sub(b)
    b = b.replace(LOSSY, GUESS_BYTE)
    for _ in range(2):
        try:
            text = b.decode('utf-8')
        except UnicodeDecodeError:
            return None
        if not BAD3.search(text):
            return re.sub(' {2,}', ' ', text)
        try:
            b = text.encode('latin-1')   # latin-1, NOT cp1252 — C1 controls
        except UnicodeEncodeError:
            return None
    return None

flagged = (silver.where(F.col('title_has_mojibake') | F.col('author_has_mojibake'))
           .select('isbn', 'book_title', 'book_author',
                   'title_has_mojibake', 'author_has_mojibake')
           .toPandas())

def repair_col(s, was_flagged):
    if not was_flagged or not isinstance(s, str):
        return s, 'none'
    r = roundtrip_repair(s)
    if r is not None:
        return r, 'roundtrip'
    for fn in (guess1_repair, guess2_repair, guess3_repair):   # the chain
        g = fn(s)
        if g is not None:
            return g, 'guess' if fn is guess1_repair else 'guess_context'
    return s, 'unrepaired'

for col, flag, out_col, meth_col in (('book_title', 'title_has_mojibake', 'r_title', 'r_title_method'),
                                     ('book_author', 'author_has_mojibake', 'r_author', 'r_author_method')):
    fixed = flagged.apply(lambda row: repair_col(row[col], row[flag]), axis=1)
    flagged[out_col] = [f[0] for f in fixed]
    flagged[meth_col] = [f[1] for f in fixed]

print('repair map (titles) :', flagged['r_title_method'].value_counts().to_dict())
print('repair map (authors):', flagged['r_author_method'].value_counts().to_dict())

# COMMAND ----------

# DBTITLE 1,Refine guesses with external knowledge
# ---------------------------------------------------------------------------
# 3. External-knowledge refinement — applied ONLY to the contextual guesses
#    ('guess_context', the risky population of experiment rounds 2-3; plain
#    'guess' rows are single-byte substitutions, validated artifact-free):
#    a) catalog — a clean (unflagged) sibling with the same alphanumeric
#       skeleton supplies the exact characters     -> guess_context+catalog
#    b) LLM (ai_gen) — every remaining contextual guess is reviewed; an answer
#       is adopted ONLY if it differs from our guess purely in NON-ASCII
#       characters (our ASCII/punctuation is never altered) -> guess_context+llm
#    c) manual — user-confirmed ground truth           -> guess_context+manual
# ---------------------------------------------------------------------------
import pandas as pd

def skeleton(s):
    return re.sub('[^a-z0-9]', '', s.lower()) if isinstance(s, str) else None

sbp = (silver.select('isbn', 'book_title', 'book_author',
                     'title_has_mojibake', 'author_has_mojibake')
       .toPandas())
FIELDS = (('book_title', 'title_has_mojibake', 'r_title', 'r_title_method'),
          ('book_author', 'author_has_mojibake', 'r_author', 'r_author_method'))

# --- a) catalog ---
clean_idx = {}
for col, flag, rcol, mcol in FIELDS:
    clean = sbp[~sbp[flag] & sbp[col].notna()]
    idx = {}
    for v in clean[col]:
        k = skeleton(v)
        if k and len(k) >= 5:
            idx.setdefault(k, set()).add(v)
    clean_idx[col] = {k: (next(iter(vs)) if len(vs) == 1 else None) for k, vs in idx.items()}

n_cat = 0
for col, flag, rcol, mcol in FIELDS:
    for i in flagged.index[flagged[mcol] == 'guess_context']:
        v = clean_idx[col].get(skeleton(flagged.at[i, rcol]))
        if v is not None and v != flagged.at[i, rcol]:
            flagged.at[i, rcol] = v
            flagged.at[i, mcol] = 'guess_context+catalog'
            n_cat += 1
print(f'catalog: corrected {n_cat} contextual guess(es) from clean siblings')

# --- b) LLM ---
g_rows = []
for col, flag, rcol, mcol in FIELDS:
    sub = flagged[flagged[mcol].str.startswith('guess_context', na=False)]
    for _, row in sub.iterrows():
        g_rows.append({'field': col, 'isbn': row['isbn'],
                       'damaged': row[col], 'guess': row[rcol]})
gi = pd.DataFrame(g_rows)
print(f'LLM pass over {len(gi):,} contextual guesses...')
spark.createDataFrame(gi).createOrReplaceTempView('guess_items_llm')

llm = spark.sql("""
    SELECT field, isbn, damaged, guess,
      ai_gen('You are repairing mojibake in a book ' || field || ' from a database. '
          || 'The damaged text is: "' || damaged || '". '
          || 'An automated repair produced: "' || guess || '". '
          || 'It may have guessed a WRONG umlaut, accent or ligature where bytes were lost '
          || '(e.g. Ödön misspelled as Üdön). '
          || 'Using your knowledge of real published books and authors, return ONLY the '
          || 'corrected text as plain text, no quotes, no explanation. '
          || 'If you are not confident, return the automated guess unchanged.') AS llm
    FROM guess_items_llm
""").toPandas()

def _ascii_part(s):
    return re.sub('[^\x00-\x7f]', '', s) if isinstance(s, str) else ''

idx_of = dict(zip(flagged['isbn'], flagged.index))
n_conf = n_corr = n_rej = 0
for _, r in llm.iterrows():
    rcol, mcol = (('r_title', 'r_title_method') if r['field'] == 'book_title'
                  else ('r_author', 'r_author_method'))
    i = idx_of[r['isbn']]
    val = (r['llm'] or '').strip().strip('"').strip()
    if val == flagged.at[i, rcol]:
        n_conf += 1
    elif _ascii_part(val) == _ascii_part(flagged.at[i, rcol]):
        flagged.at[i, rcol] = val
        flagged.at[i, mcol] = 'guess_context+llm'
        n_corr += 1
    else:
        n_rej += 1
print(f'LLM: confirmed {n_conf:,} | corrected {n_corr} | kept our guess {n_rej}')

# --- c) manual (user-confirmed 2026-12-03) ---
n_man = 0
for i in flagged.index[flagged['book_author'].str.contains('Bergstr', na=False)]:
    flagged.at[i, 'r_author'] = 'Theo. Bergström'
    flagged.at[i, 'r_author_method'] = 'guess_context+manual'
    n_man += 1
print(f'manual: {n_man} author row(s) set to Theo. Bergström')

repair_map = spark.createDataFrame(
    flagged[['isbn', 'r_title', 'r_title_method', 'r_author', 'r_author_method']])
print('\nrefined map (titles) :', flagged['r_title_method'].value_counts().to_dict())
print('refined map (authors):', flagged['r_author_method'].value_counts().to_dict())

# COMMAND ----------

# DBTITLE 1,Apply repairs, write side table, verify
# ---------------------------------------------------------------------------
# 4. Apply the refined repair map, recompute match keys, write the
#    SIDE-EXPERIMENT table (separate name — never overwrites silver_books)
# ---------------------------------------------------------------------------
out = (silver
    .join(repair_map, 'isbn', 'left')
    .withColumn('book_title', F.coalesce(F.col('r_title'), F.col('book_title')))
    .withColumn('title_repair_method', F.coalesce(F.col('r_title_method'), F.lit('none')))
    .withColumn('book_author', F.coalesce(F.col('r_author'), F.col('book_author')))
    .withColumn('author_repair_method', F.coalesce(F.col('r_author_method'), F.lit('none')))
    .withColumn('title_norm', F.lower(F.trim(F.col('book_title'))))
    .withColumn('author_norm', F.lower(F.trim(F.col('book_author'))))
    .drop('r_title', 'r_title_method', 'r_author', 'r_author_method')
    .select('isbn', 'book_title', 'title_repair_method', 'title_has_mojibake',
            'book_author', 'author_repair_method', 'author_has_mojibake',
            'title_norm', 'author_norm', 'publisher', 'year_of_publication',
            'year_is_unknown', 'year_is_future',
            'image_url_s', 'image_url_m', 'image_url_l'))

(out.write.format('delta').mode('overwrite').option('overwriteSchema', 'true')
 .saveAsTable('data_books_ds.default.silver_books_mojibake'))

# ---------------------------------------------------------------------------
# 5. Verify — counts must reconcile with mojibake_repair_experiment
# ---------------------------------------------------------------------------
chk = spark.table('data_books_ds.default.silver_books_mojibake')
n, n_dist = chk.count(), chk.select('isbn').distinct().count()
tm = {r['title_repair_method']: r['count'] for r in chk.groupBy('title_repair_method').count().collect()}
am = {r['author_repair_method']: r['count'] for r in chk.groupBy('author_repair_method').count().collect()}
unrep = chk.where("title_repair_method = 'unrepaired' OR author_repair_method = 'unrepaired'").count()
bad_t = chk.where("title_repair_method != 'none' AND (book_title LIKE '%Г%' OR book_title LIKE '%В%')").count()
bad_a = chk.where("author_repair_method != 'none' AND (book_author LIKE '%Г%' OR book_author LIKE '%В%')").count()

print(f'silver_books_mojibake: {n:,} rows | distinct isbn: {n_dist:,}')
print(f'title methods  : {tm}')
print(f'author methods : {am}')
print(f'unrepaired rows: {unrep} | Г/В left in repaired: titles {bad_t}, authors {bad_a}')
display(chk.where(F.col('isbn').isin('3423620005', '1857989970', '0846703238'))
        .select('isbn', 'book_title', 'title_repair_method', 'book_author',
                'author_repair_method', 'title_norm'))

assert n == 271_378 and n_dist == 271_378 and unrep == 0
assert bad_t == 0 and bad_a == 0
assert tm['none'] == 264_744 and tm['roundtrip'] == 2_223
assert am['none'] == 269_292 and am['roundtrip'] == 1_110
ctx_t = sum(v for k, v in tm.items() if k.startswith('guess_context'))
ctx_a = sum(v for k, v in am.items() if k.startswith('guess_context'))
assert tm.get('guess', 0) == 3_832 and am.get('guess', 0) == 911
assert ctx_t == 579 and ctx_a == 65, (ctx_t, ctx_a)
print('ALL CHECKS PASSED')

# COMMAND ----------

# DBTITLE 1,Verified results
# MAGIC %md
# MAGIC #### Verified results (from the executed cells — all reconciliation asserts passed)
# MAGIC
# MAGIC `data_books_ds.default.silver_books_mojibake`: **271,378 rows, isbn unique** — same population as the real `silver_books`, repairs applied only to the flagged rows, **zero unrepaired**.
# MAGIC
# MAGIC | Repair method | Titles | Authors |
# MAGIC | --- | --- | --- |
# MAGIC | `none` (undamaged) | 264,744 | 269,292 |
# MAGIC | `roundtrip` (deterministic) | 2,223 | 1,110 |
# MAGIC | `guess` (single-byte lossy, artifact-free) | 3,832 | 911 |
# MAGIC | `guess_context` (contextual guess stands) | 484 | 52 |
# MAGIC | `guess_context+llm` (LLM-corrected) | 95 | 11 |
# MAGIC | `guess_context+catalog` (clean-sibling-corrected) | 0 | 1 |
# MAGIC | `guess_context+manual` (user-confirmed) | 0 | 1 |
# MAGIC
# MAGIC * Method counts reconcile exactly with `mojibake_repair_experiment` (roundtrip 2,223/1,110; round-1 guess 3,832/911; contextual 579/65) — asserted. The strategies are **chained** as in the experiment: round 2's final-char emission handles mixed single-encoded strings (e.g. `Peregrinação… das Índias`) that round 3's intermediate emission would break.
# MAGIC * LLM pass (`ai_gen`) over the 644 contextual guesses: 399 confirmed, **106 corrected**, 139 kept — sampled model, so counts can drift a few per run.
# MAGIC * Every repaired value is artifact-free (0 Г/В among repaired) — asserted; `title_norm`/`author_norm` recomputed from repaired text.
# MAGIC * Spot checks: `Sofies Welt. Roman über die Geschichte der Philosophie.` (`guess`); `Stonehenge` / `Theo. Bergström` (`guess_context+manual`).
# MAGIC * The real `silver_books` was read-only throughout; this table is a side experiment, not the pipeline silver.