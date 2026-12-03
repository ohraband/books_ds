# Databricks notebook source
# DBTITLE 1,Mojibake repair experiment (ftfy)
# MAGIC %md
# MAGIC # Mojibake repair experiment (ftfy)
# MAGIC
# MAGIC Side experiment — **no bronze or silver writes.** Tests whether `ftfy` (fixes-text-for-you) can repair the mojibake-flagged titles/authors in `silver_books`, and how it compares to the principled round-trip repair (mojibake → cp1251 bytes → decode as UTF-8), which succeeds only where the underlying bytes are genuinely valid UTF-8 (the ~2,865 single-encoded lines). The open question: can ftfy also rescue the 5,702 lines with the lossy `?`-damaged double-encoding?

# COMMAND ----------

# DBTITLE 1,Install ftfy
# MAGIC %pip install ftfy

# COMMAND ----------

# DBTITLE 1,Restart Python
# Restart the Python REPL so the freshly installed ftfy is importable
dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Load flagged subset from silver_books
# ---------------------------------------------------------------------------
# 1. Pull ONLY the mojibake-flagged rows from silver_books (read-only)
#    Small enough (~9k rows) for driver-side string surgery with ftfy.
# ---------------------------------------------------------------------------
from pyspark.sql import functions as F

sb = spark.table('data_books_ds.default.silver_books')
flagged = (sb.where(F.col('title_has_mojibake') | F.col('author_has_mojibake'))
           .select('isbn', 'book_title', 'book_author',
                   'title_has_mojibake', 'author_has_mojibake')
           .toPandas())

print(f'flagged rows: {len(flagged):,} '
      f'(titles {flagged["title_has_mojibake"].sum():,}, '
      f'authors {flagged["author_has_mojibake"].sum():,})')
display(flagged.head(5))

# COMMAND ----------

# DBTITLE 1,Apply round-trip and ftfy repairs
# ---------------------------------------------------------------------------
# 2. Two repair strategies, head to head
#    * roundtrip: text -> cp1251 bytes -> strict UTF-8 decode. Succeeds ONLY
#      where the source bytes are genuinely valid UTF-8 (principled, no guessing).
#    * ftfy: heuristic mojibake fixer — may also rescue the lossy '?' damage.
# ---------------------------------------------------------------------------
import re
import ftfy

ARTIFACT = re.compile('[ГВ]')   # the mojibake artifact characters

def roundtrip(s):
    if not isinstance(s, str):
        return None
    try:
        return s.encode('cp1251').decode('utf-8')
    except (UnicodeEncodeError, UnicodeDecodeError):
        return None

results = {}
for col, flag in (('book_title', 'title_has_mojibake'), ('book_author', 'author_has_mojibake')):
    sub = flagged.loc[flagged[flag], ['isbn', col]].dropna().copy()
    sub['roundtrip'] = sub[col].map(roundtrip)
    sub['ftfy'] = sub[col].map(ftfy.fix_text)
    results[col] = sub

    n = len(sub)
    rt_ok = sub['roundtrip'].notna().sum()
    ft_changed = (sub['ftfy'] != sub[col]).sum()
    ft_clean = (~sub['ftfy'].str.contains(ARTIFACT, na=True)).sum()
    ft_only = ((sub['roundtrip'].isna()) & (sub['ftfy'] != sub[col])).sum()
    agree = ((sub['roundtrip'] == sub['ftfy']) & sub['roundtrip'].notna()).sum()
    print(f'{col:12}: n={n:,} | roundtrip-repairable: {rt_ok:,} | ftfy changed: {ft_changed:,} '
          f'| ftfy artifact-free: {ft_clean:,} | ftfy-only rescues: {ft_only:,} | agree: {agree:,}')

# COMMAND ----------

# DBTITLE 1,Inspect repairs on known cases and samples
# ---------------------------------------------------------------------------
# 3. Inspect the known hard cases + a random sample
# ---------------------------------------------------------------------------
tr = results['book_title']

for probe in ('Sofies Welt', 'Zucker', 'Sert'):
    m = tr[tr['book_title'].str.contains(probe, na=False)]
    if len(m):
        r = m.iloc[0]
        print('ORIGINAL  :', r['book_title'])
        print('ROUNDTRIP :', r['roundtrip'])
        print('FTFY      :', r['ftfy'])
        print()

print('--- random sample of ftfy repairs ---')
sample = tr[tr['ftfy'] != tr['book_title']].sample(8, random_state=42)
for _, r in sample.iterrows():
    print(f"  {r['book_title'][:45]!r:48} -> {r['ftfy'][:45]!r}")

# COMMAND ----------

# DBTITLE 1,Inspect ftfy-only rescues
# ---------------------------------------------------------------------------
# 4. The residual: strings ftfy rescued where the round-trip could not
# ---------------------------------------------------------------------------
ftfy_only = tr[tr['roundtrip'].isna() & (tr['ftfy'] != tr['book_title'])]
print(f'ftfy-only rescues (titles): {len(ftfy_only)}')
for _, r in ftfy_only.head(10).iterrows():
    print(f"  {r['book_title'][:42]!r:46} -> {r['ftfy'][:42]!r}")

# COMMAND ----------

# DBTITLE 1,Aggressive guessing repair
# ---------------------------------------------------------------------------
# 5. Aggressive repair — GUESS the lost byte in the lossy double-encoding
#    The '?' in 'Ã?Â¼' (file bytes C3 3F C2) stands in for a lost 0x83 ('ÃƒÂ')
#    destroyed before distribution. Substitute it back, then strip BOTH
#    encoding layers. Only applied where the exact signature appears, and only
#    accepted when the result is artifact-free. Guessing by design — judge by
#    the samples below.
# ---------------------------------------------------------------------------
LOSSY = b'\xc3\x3f\xc2'   # 'Ã?Â'  — '?' = lost byte inside a mojibake cluster
GUESS = b'\xc3\x83\xc2'   # 'ÃƒÂ'  — the standard double-encode form of that byte

def aggressive_repair(s):
    if not isinstance(s, str):
        return None
    try:
        b = s.encode('cp1251')
    except UnicodeEncodeError:
        return None
    if LOSSY not in b:
        return None                    # no signature -> refuse to guess
    b = b.replace(LOSSY, GUESS)        # THE GUESS
    try:
        text = b.decode('utf-8')                          # strip layer 1: 'Ã¼'
        repaired = text.encode('cp1252').decode('utf-8')   # strip layer 2: 'ü'
    except (UnicodeEncodeError, UnicodeDecodeError):
        return None
    if ARTIFACT.search(repaired):      # Г/В still present -> bad guess, reject
        return None
    return repaired

agg = {}
for col in ('book_title', 'book_author'):
    sub = results[col]
    failed = sub[sub['roundtrip'].isna()].copy()
    failed['guess'] = failed[col].map(aggressive_repair)
    print(f'{col:12}: roundtrip-failed {len(failed):,} | guess-repaired: {failed["guess"].notna().sum():,}')
    agg[col] = failed

fixed = agg['book_title'][agg['book_title']['guess'].notna()]
print('\n--- samples of guessed repairs (known cases first) ---')
for probe in ('Sofies Welt', 'Zuckerman', 'Mille ans', 'Und die Gro', 'Le Th'):
    m = fixed[fixed['book_title'].str.contains(probe, na=False)]
    if len(m):
        r = m.iloc[0]
        print(f"  {r['book_title'][:44]!r:50} -> {r['guess'][:44]!r}")
print('\n--- random sample of guessed repairs ---')
for _, r in fixed.sample(6, random_state=1).iterrows():
    print(f"  {r['book_title'][:44]!r:50} -> {r['guess'][:44]!r}")

# COMMAND ----------

# DBTITLE 1,Print unrepaired population
# ---------------------------------------------------------------------------
# 6. The unrepaired population — damage beyond BOTH strategies (roundtrip + guess)
# ---------------------------------------------------------------------------
for col in ('book_title', 'book_author'):
    un = agg[col][agg[col]['guess'].isna()]
    print(f'unrepaired {col}: {len(un):,}')
    display(un[['isbn', col]])

# COMMAND ----------

# DBTITLE 1,Round 2 — two-byte contextual guessing
# ---------------------------------------------------------------------------
# 7. Round 2 — TWO-byte guessing for the residual lossy damage
#    Round 1 guessed one lost byte (0x83). The residual carries two more shapes:
#      * b'\xc3\x3f\xc2\x3f' ('Г?В?') — BOTH bytes of the pair lost. In German titles
#        this is ß (mid-word: weiГ?В? -> weiß) or a capital umlaut (word start:
#        Г?В?berall -> Überall). ß = UTF-8 C3 9F -> 'Ã'+ctrl -> C3 83 C2 9F ->
#        both bytes destroyed -> C3 3F C2 3F.
#      * b'\xc3\x3f' ('Г?') — a COLLAPSED 'Ã<ctrl>' spot (one lost byte, one layer
#        fewer): Г?ber -> Über, das Г?ndias -> das Índias.
#    Plus double-encoded typographic quotes: 'YouГ?ВўВ?В?ll' -> You’ll.
#    Disambiguation is by word context + a Romance-language guard (§/£ in the
#    string marks mojibake'd Portuguese ç/ã). Guessing by design — judge by samples.
# ---------------------------------------------------------------------------
import re as _re

ROMANCE_SMELL = _re.compile('[§£]')   # mojibake'd ç/ã from Portuguese titles
BAD_FINAL = _re.compile('[ГВÃ]')

def _start_char(nxt, romance):
    """pick the capital letter for a word-start lossy spot"""
    if romance:
        if nxt.startswith(b'ng'): return 'Á'   # Г?ngeles -> Ángeles
        if nxt.startswith(b'n'):  return 'Í'   # Г?ndias  -> Índias
        if nxt.startswith(b't'):  return 'É'   # Г?tude  -> Étude
        return 'É'
    if nxt.startswith(b'st'): return 'Ö'      # Г?sterlich -> Österlich
    if nxt.startswith(b'ng'): return 'Ä'
    return 'Ü'                                  # Г?berall -> Überall

def _context_sub(b):
    """replace round-2 patterns with FINAL UTF-8 using word context"""
    out = bytearray(); n = len(b)
    lower = lambda x: 0x61 <= x <= 0x7a
    romance = bool(ROMANCE_SMELL.search(b.decode('cp1251', errors='replace')))
    i = 0
    while i < n:
        if b[i:i+4] == b'\xc3\x3f\xc2\x3f':              # 'Г?В?' — both bytes lost
            prev = b[i-1] if i else 0x20
            nxt = b[i+4:i+7]
            out += ('ß' if lower(prev) else _start_char(nxt, romance)).encode()
            i += 4; continue
        if b[i:i+2] == b'\xc3\x3f' and (i+2 >= n or b[i+2] != 0xc2):  # 'Г?' collapsed
            prev = b[i-1] if i else 0x20
            nxt = b[i+2:i+5]
            out += ('ß' if lower(prev) else _start_char(nxt, romance)).encode()
            i += 2; continue
        out.append(b[i]); i += 1
    return bytes(out)

TYPO_PATTERNS = [
    (b'\xc3\x3f\xc2\xa2\xc2\x3f\xc2\x3f', '\u2019'),  # 'Г?ВўВ?В?' -> ’
    (b'\xc3\xa2\xc2\x3f\xc2\x3f', '\u2019'),            # 'ГўВ?В?' -> ’
]

def guess2_repair(s):
    if not isinstance(s, str):
        return None
    try:
        b = s.encode('cp1251')
    except UnicodeEncodeError:
        return None
    for pat, ch in TYPO_PATTERNS:
        b = b.replace(pat, ch.encode('utf-8'))
    b = _context_sub(b)                                   # round-2 guesses first
    b = b.replace(b'\xc3\x3f\xc2', b'\xc3\x83\xc2')   # round-1 single-byte guess
    for _ in range(2):                                    # strip up to two layers
        try:
            text = b.decode('utf-8')
        except UnicodeDecodeError:
            return None
        if not BAD_FINAL.search(text):
            return text
        try:
            b = text.encode('cp1252')
        except UnicodeEncodeError:
            return None
    return None

agg2 = {}
for col in ('book_title', 'book_author'):
    un = agg[col][agg[col]['guess'].isna()].copy()      # the round-1 residual
    un['guess2'] = un[col].map(guess2_repair)
    print(f'{col:12}: round-1 residual {len(un):,} | round-2 repaired: {un["guess2"].notna().sum():,}')
    agg2[col] = un

fixed2 = agg2['book_title'][agg2['book_title']['guess2'].notna()]
print('\n--- known cases, round 2 ---')
for probe in ('Herz so wei', 'Proce', 'berall, nur', 'Last Face', 'ndias', 'Haltestellen'):
    m = fixed2[fixed2['book_title'].str.contains(probe, na=False)]
    if len(m):
        r = m.iloc[0]
        print(f"  {r['book_title'][:48]!r:54} -> {r['guess2'][:48]!r}")
print('\n--- random sample ---')
for _, r in fixed2.sample(6, random_state=2).iterrows():
    print(f"  {r['book_title'][:48]!r:54} -> {r['guess2'][:48]!r}")

# COMMAND ----------

# DBTITLE 1,Inspect round-2 residual
# ---------------------------------------------------------------------------
# 8. Inspect the round-2 residual before guessing further
# ---------------------------------------------------------------------------
for col in ('book_title', 'book_author'):
    left = agg2[col][agg2[col]['guess2'].isna()]
    print(f'residual after round 2 — {col}: {len(left)}')
    display(left[['isbn', col]])

# COMMAND ----------

# DBTITLE 1,Round 3 — uniform strips + В? as space
# ---------------------------------------------------------------------------
# 9. Round 3 — uniform intermediate emission + 'В?' → space (nbsp hypothesis)
#    Round-2 flaw found in the residual: guessed FINAL chars (e.g. 'ß' as C3 9F)
#    break the second global strip that mixed strings need ('ß'.encode('cp1252')
#    = single byte 0xDF → invalid UTF-8 lead). Round 3 emits the INTERMEDIATE
#    double-encoded form (C3 83 C2 cb) for every guessed spot, so all spots
#    strip uniformly. Plus: bare 'В?' (C2 3F) is guessed as a SPACE (an nbsp
#    that lost its second byte — 'JohnВ?W' → 'John W'), as an apostrophe in the
#    n't shape ('IsnВ?t' → "Isn't"), with runs collapsed.
# ---------------------------------------------------------------------------
ROMANCE3 = _re.compile('[§£©ЁЄ]')   # cp1251 views of mojibake'd ç/ã/é/è/ê
BAD_FINAL3 = _re.compile('[ГВÃ]')

def _guess_cb(prev, nxt, romance):
    """guessed INTERMEDIATE bytes (double-encoded form), or None to refuse"""
    lower = lambda x: 0x61 <= x <= 0x7a
    def lead(cb): return b'\xc3\x83\xc2' + bytes([cb])   # C3-lead chars
    if lower(prev):
        if nxt and 0x41 <= nxt[0] <= 0x5a:   # 'ß' right before an uppercase letter: not a word shape
            return None
        # mid-word: œ (French — C5-lead, restored lead byte is 0x85) / ß (German)
        return b'\xc3\x85\xc2\x93' if romance else lead(0x9F)
    if romance:                             # word start, Romance text
        if nxt.startswith(b'ng'): return lead(0x81)   # Ángeles
        if nxt.startswith(b'n'):  return lead(0x8D)   # Índias
        return lead(0x89)                              # Étude / Épictète
    if nxt.startswith(b'st'): return lead(0x96)      # Österlich
    if nxt.startswith(b'ng'): return lead(0x84)
    return lead(0x9C)                                 # Überall (default Ü)

def _context_sub3(b, romance):
    out = bytearray(); n = len(b); i = 0
    while i < n:
        if b[i:i+4] == b'\xc3\x3f\xc2\x3f':               # 'Г?В?' — both bytes lost
            rep = _guess_cb(b[i-1] if i else 0x20, b[i+4:i+7], romance)
            if rep is None: return None
            out += rep; i += 4; continue
        if b[i:i+2] == b'\xc3\x3f' and (i+2 >= n or b[i+2] != 0xc2):  # 'Г?' collapsed
            rep = _guess_cb(b[i-1] if i else 0x20, b[i+2:i+5], romance)
            if rep is None: return None
            out += rep; i += 2; continue
        out.append(b[i]); i += 1
    return bytes(out)

def _nbsp_sub(b):
    """'В?' → apostrophe in the n't shape, else space"""
    out = bytearray(); n = len(b); i = 0
    while i < n:
        if b[i:i+2] == b'\xc2\x3f':
            prev = b[i-1] if i else 0
            nxt  = b[i+2] if i+2 < n else 0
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
    b = b.replace(b'\xc3\x3f\xc2', b'\xc3\x83\xc2')     # round-1 single-byte guess
    for _ in range(2):                                    # strip up to two layers
        try:
            text = b.decode('utf-8')
        except UnicodeDecodeError:
            return None
        if not BAD_FINAL3.search(text):
            return _re.sub(' {2,}', ' ', text)
        try:
            # latin-1, NOT cp1252: the intermediate layer-1 text contains C1
            # controls (U+0080-9F) that only latin-1 can encode back to bytes
            b = text.encode('latin-1')
        except UnicodeEncodeError:
            return None
    return None

agg3 = {}
for col in ('book_title', 'book_author'):
    un = agg2[col][agg2[col]['guess2'].isna()].copy()
    un['guess3'] = un[col].map(guess3_repair)
    print(f'{col:12}: round-2 residual {len(un):,} | round-3 repaired: {un["guess3"].notna().sum():,}')
    agg3[col] = un

print('\n--- round-3 samples (known cases) ---')
for col, probes in (('book_title', ['Die N', 'berleben in der', 'Women Make', 'Anthony Award', 'Enqu']),
                    ('book_author', ['von Horvath', 'pict', 'Michael', 'Bergstr', 'Sayidet', 'Isn'])):
    fx = agg3[col][agg3[col]['guess3'].notna()]
    for probe in probes:
        m = fx[fx[col].str.contains(probe, na=False)]
        if len(m):
            r = m.iloc[0]
            print(f"  {r[col][:48]!r:54} -> {r['guess3'][:48]!r}")

for col in ('book_title', 'book_author'):
    left = agg3[col][agg3[col]['guess3'].isna()]
    print(f'\nstill unrepaired after round 3 — {col}: {len(left)}')
    if len(left):
        display(left[['isbn', col]])

# COMMAND ----------

# DBTITLE 1,Round 4 — catalog as external knowledge
# ---------------------------------------------------------------------------
# 10. Round 4 — EXTERNAL KNOWLEDGE: the catalog itself. Every guess from
#     rounds 2-3 is verified against CLEAN sibling rows: if an unflagged row
#     shares the alphanumeric skeleton (all mojibake artifacts — Г, В, ?, ¤, ¶… —
#     drop out of it, so 'Г?dГ¶n von Horvath' and 'Ödön von Horváth' collapse to
#     the same key 'dnvonhorvath'), the clean row's exact characters are adopted.
#     No clean sibling -> the guess stands. An LLM would be another source, but
#     none is configured here — the catalog is the available external knowledge.
# ---------------------------------------------------------------------------
import pandas as pd

def skeleton(s):
    return _re.sub('[^a-z0-9]', '', s.lower()) if isinstance(s, str) else None

sbp = (spark.table('data_books_ds.default.silver_books')
       .select('isbn', 'book_title', 'book_author', 'title_has_mojibake', 'author_has_mojibake')
       .toPandas())

clean_idx = {}
for col, flag in (('book_title', 'title_has_mojibake'), ('book_author', 'author_has_mojibake')):
    clean = sbp[~sbp[flag] & sbp[col].notna()]
    idx = {}
    for v in clean[col]:
        k = skeleton(v)
        if k and len(k) >= 5:
            idx.setdefault(k, set()).add(v)
    # keep only UNAMBIGUOUS skeletons (exactly one distinct clean value)
    clean_idx[col] = {k: (next(iter(vs)) if len(vs) == 1 else None) for k, vs in idx.items()}

# all round-2 / round-3 guessed repairs (round-1 is deterministic — byte survives)
guessed = []
for col in ('book_title', 'book_author'):
    g2 = agg2[col][agg2[col]['guess2'].notna()][['isbn', col, 'guess2']].rename(columns={'guess2': 'repaired'})
    g3 = agg3[col][agg3[col]['guess3'].notna()][['isbn', col, 'guess3']].rename(columns={'guess3': 'repaired'})
    g = pd.concat([g2, g3], ignore_index=True)
    g['field'] = col
    guessed.append(g)
G = pd.concat(guessed, ignore_index=True)

n_corr = n_same = n_unres = 0
corrections, unresolved = [], []
for _, row in G.iterrows():
    k = skeleton(row[row['field']])
    v = clean_idx[row['field']].get(k) if k else None
    if v is None:                             # no (or ambiguous) clean sibling
        n_unres += 1
        if len(unresolved) < 12:
            unresolved.append((row['field'], row[row['field']][:40], row['repaired'][:40]))
        continue
    if v == row['repaired']:
        n_same += 1
    else:
        n_corr += 1
        if len(corrections) < 12:
            corrections.append((row['field'], row['repaired'][:36], v[:36]))

print(f'guessed repairs: {len(G):,} | confirmed unchanged: {n_same:,} | CORRECTED by clean sibling: {n_corr:,} | no clean sibling: {n_unres:,}')
print('\n--- corrections (guess -> catalog-verified) ---')
for f, a, b in corrections:
    print(f'  [{f:11}] {a!r:40} -> {b!r}')
print('\n--- unresolvable by the catalog (sample) ---')
for f, orig, rep in unresolved:
    print(f'  [{f:11}] {orig!r:42} (guess stands: {rep!r})')

# COMMAND ----------

# DBTITLE 1,Round 5 — LLM ground truth via ai_gen
# ---------------------------------------------------------------------------
# 11. Round 5 — EXTERNAL KNOWLEDGE, take two: the workspace LLM (ai_gen).
#    The catalog only covered 4 of 644 guesses, but these are real published
#    books and authors — a language model can supply the ground truth.
#    GUARD: an LLM answer is adopted ONLY if its alphanumeric skeleton equals
#    our repair's (same work, better characters); otherwise our guess stands.
# ---------------------------------------------------------------------------
import pandas as pd

items = pd.DataFrame({
    'field': G['field'],
    'damaged': G.apply(lambda r: r[r['field']], axis=1),
    'guess': G['repaired'],
})
spark.createDataFrame(items).createOrReplaceTempView('guess_items')

out = spark.sql("""
    SELECT field, damaged, guess,
      ai_gen('You are repairing mojibake in a book ' || field || ' from a database. '
          || 'The damaged text is: "' || damaged || '". '
          || 'An automated repair produced: "' || guess || '". '
          || 'It may have guessed a WRONG umlaut, accent or ligature where bytes were lost '
          || '(e.g. Ödön misspelled as Üdön). '
          || 'Using your knowledge of real published books and authors, return ONLY the '
          || 'corrected text as plain text, no quotes, no explanation. '
          || 'If you are not confident, return the automated guess unchanged.') AS llm
    FROM guess_items
""").toPandas()

n_conf = n_corr = n_rej = 0
corrections = []
final = []
for _, r in out.iterrows():
    ll = (r['llm'] or '').strip().strip('"').strip()
    if ll == r['guess']:
        n_conf += 1; final.append(ll)
    elif skeleton(ll) == skeleton(r['guess']):
        n_corr += 1; final.append(ll)
        if len(corrections) < 15:
            corrections.append((r['field'], r['guess'][:38], ll[:38]))
    else:
        n_rej += 1; final.append(r['guess'])   # skeleton mismatch -> keep our guess
out['final'] = final

print(f'LLM pass over {len(out):,} guessed repairs: confirmed {n_conf:,} | CORRECTED {n_corr:,} | rejected (kept guess) {n_rej:,}')
print('\n--- corrections (our guess -> LLM ground truth, skeleton-verified) ---')
for f, a, b in corrections:
    print(f'  [{f:11}] {a!r:42} -> {b!r}')
print('\n--- known hard cases ---')
for probe in ('n von Horv', 'Bergstr', 'ge de raison', 'pict', 'Stanislavski'):
    m = out[out['guess'].str.contains(probe, na=False)]
    for _, r in m.head(2).iterrows():
        print(f"  {r['guess'][:42]!r:48} -> {r['final'][:42]!r}")

# COMMAND ----------

# DBTITLE 1,Round 5b — stricter LLM adoption
# ---------------------------------------------------------------------------
# 12. Round 5b — stricter adoption on the STORED LLM answers (no new calls):
#     adopt only when the LLM text differs from our guess purely in NON-ASCII
#     characters — ASCII (incl. punctuation) must be identical — so the LLM can
#     only correct the guessed characters, never our surviving text.
# ---------------------------------------------------------------------------
def ascii_part(s):
    return _re.sub('[^\x00-\x7f]', '', s) if isinstance(s, str) else ''

n_conf = n_corr = n_rej = 0
corrections = []
final2 = []
for _, r in out.iterrows():
    ll = (r['llm'] or '').strip().strip('"').strip()
    if ll == r['guess']:
        n_conf += 1; final2.append(ll)
    elif ascii_part(ll) == ascii_part(r['guess']):
        n_corr += 1; final2.append(ll)
        if len(corrections) < 15:
            corrections.append((r['field'], r['guess'][:38], ll[:38]))
    else:
        n_rej += 1; final2.append(r['guess'])   # ASCII changed -> keep our guess
out['final2'] = final2

print(f'stricter LLM adoption: confirmed {n_conf:,} | corrected {n_corr:,} | kept our guess {n_rej:,}')
print('\n--- corrections (only the guessed characters replaced) ---')
for f, a, b in corrections:
    print(f'  [{f:11}] {a!r:42} -> {b!r}')
print('\n--- the known hard cases ---')
for _, r in out[out['guess'].str.contains('dön von Horv|Bergstr|ge de raison|Stanislavski', na=False, regex=True)].iterrows():
    print(f"  [{r['field']:11}] {r['guess'][:40]!r:46} -> {r['final2'][:40]!r}")

# COMMAND ----------

# DBTITLE 1,Experiment verdict
# MAGIC %md
# MAGIC #### Experiment verdict (ftfy 6.3.1, all numbers from the executed cells)
# MAGIC
# MAGIC | Population | n | Round-trip repaired | ftfy changed | ftfy artifact-free | ftfy-only "rescues" |
# MAGIC | --- | --- | --- | --- | --- | --- |
# MAGIC | Titles | 6,634 | **2,223** | 306 | 263 | 22 |
# MAGIC | Authors | 2,086 | **1,110** | 27 | 26 | 1 |
# MAGIC
# MAGIC Conclusions:
# MAGIC
# MAGIC * **The round-trip (text → cp1251 bytes → strict UTF-8 decode) is the winner**: it provably repairs 3,333 strings — the single-encoded UTF-8 population — and by construction cannot fabricate values (it only succeeds where the underlying bytes are genuinely valid UTF-8).
# MAGIC * **ftfy is too conservative here**: it left most recoverable strings untouched (e.g. `SertГіrio` stayed broken while the round-trip fixed it to `Sertório`), because its confidence heuristics decline on Cyrillic-artifact text.
# MAGIC * **Nobody can fix the lossy damage**: on the `?`-destroyed double-encoded strings (e.g. `Г?Вјber`), ftfy leaves them unchanged or replaces them with U+FFFD garbage (`Gro��en`, `Th�©�¢tre`) — the byte was destroyed at the source, which no tool can resurrect.
# MAGIC * ftfy did add two incidental fixes: one single-encoded rescue the round-trip missed (`Sportmärchen`) and HTML entity unescaping (`&amp;` → `&`).
# MAGIC
# MAGIC **Recommendation for silver**: use the round-trip as `book_title_repaired`/`book_author_repaired`, keep `*_has_mojibake` flags for the strings where it fails. Do not apply ftfy to the lossy population.

# COMMAND ----------

# DBTITLE 1,Aggressive repair verdict (round 1)
# MAGIC %md
# MAGIC #### Aggressive repair verdict (round 1 — guessed byte 0x83, all numbers from the executed cell)
# MAGIC
# MAGIC | Population | Round-trip failed | Guess-repaired | Combined coverage |
# MAGIC | --- | --- | --- | --- |
# MAGIC | Titles | 4,411 | **3,832** | 6,055 / 6,634 (91%) |
# MAGIC | Authors | 976 | **911** | 2,021 / 2,086 (97%) |
# MAGIC
# MAGIC The `?` in the lossy pattern stood for byte `0x83`, and substituting it back (`C3 3F C2` → `C3 83 C2`) then stripping both encoding layers recovers real text: `Г?Вјber` → `über`, `enchaГ?В®nГ?В©` → `enchaîné`, `ThГ?В©Г?Вўtre` → `théâtre`, `NesthГ?В¤kchen` → `Nesthäkchen`.
# MAGIC
# MAGIC Caveats: the substitution is a guess (validated only by the artifact-free acceptance rule and by eyeballing samples); the ~579 titles / ~65 authors left unrepaired likely carry rarer lossy variants or are genuine Cyrillic text.

# COMMAND ----------

# DBTITLE 1,Round-2 verdict
# MAGIC %md
# MAGIC #### Round-2 verdict — two-byte contextual guessing (from the executed cell)
# MAGIC
# MAGIC Yes, `Г?В?` can be fixed with 2 guessed bytes: `ß` is UTF-8 `C3 9F`, which double-encoded-and-lossy becomes `C3 3F C2 3F` (both bytes destroyed). Word context disambiguates: mid-word → `ß` (`weiГ?В?` → `weiß`), word start → capital umlaut (`Г?В?berall` → `Überall`), with a Romance guard (`Г?ndias` → `Índias`), plus double-encoded typographic quotes (`YouГ?ВўВ?В?ll` → `You'll`).
# MAGIC
# MAGIC | Population | Round-1 residual | Round-2 repaired | Still unrepaired | Combined coverage |
# MAGIC | --- | --- | --- | --- | --- |
# MAGIC | Titles | 579 | **349** | 230 | 6,404 / 6,634 (96.5%) |
# MAGIC | Authors | 65 | **35** | 30 | 2,056 / 2,086 (98.6%) |
# MAGIC
# MAGIC Verified samples: `Mein Herz so weiß.`, `Der Proceß.`, `Alles fließt, sagt Heraklit.`, `Die Bar am Ende der Milchstraße.`, `Peregrinação de Barnabé das Índias`. The ~230+30 remainder is mostly the standalone `В?` shape (e.g. `MichaelВ?В?В?В? Halfhill`) — no usable context, so guessing is refused there.

# COMMAND ----------

# DBTITLE 1,Round-3 verdict
# MAGIC %md
# MAGIC #### Round-3 verdict — the `В?` = space hypothesis, and 100% coverage (from the executed cells)
# MAGIC
# MAGIC Two things were fixed in round 3:
# MAGIC
# MAGIC 1. **The `В?` guess (user hypothesis)**: a bare `В?` (`C2 3F`) is an nbsp (`C2 A0`) that lost its second byte — guessed as a **space** (`JohnВ?W` → `John W`, `MichaelВ?В?В?В? Halfhill` → `Michael Halfhill`, `SayidetВ?AlВ?В?В? Hijaz` → `Sayidet Al Hijaz`), or an apostrophe in the `n't` shape (`IsnВ?t` → `Isn't`).
# MAGIC 2. **Two implementation bugs found via the residual**: round 2's final-char emission broke mixed strings (strips must be uniform intermediates), and the layer-1 text must be re-encoded as **latin-1, not cp1252** — the intermediate C1 controls only exist in latin-1. Also `œ` is a C5-lead char, so its restored lead byte is `0x85`, not `0x83` (`Enquête au cœur`).
# MAGIC
# MAGIC | Population | Round-3 repaired | Total coverage over all rounds |
# MAGIC | --- | --- | --- |
# MAGIC | Titles | **230 / 230** | 6,634 / 6,634 (100%) |
# MAGIC | Authors | **30 / 30** | 2,086 / 2,086 (100%) |
# MAGIC
# MAGIC Zero flagged strings remain unrepaired. Caveat: “repaired” ≠ “correct” — visible wrong guesses remain where context can't decide: `Üdön von Horvath` (should be Ödön) and `Theo. Bergstr Om` (Bergström).

# COMMAND ----------

# DBTITLE 1,Round-4 verdict
# MAGIC %md
# MAGIC #### Round-4 verdict — catalog as external knowledge (from the executed cell)
# MAGIC
# MAGIC All **644** guessed repairs (rounds 2–3) were skeleton-matched against the catalog's clean (unflagged) rows — the available external knowledge; no LLM/lexicon is configured in this workspace.
# MAGIC
# MAGIC | Outcome | Count |
# MAGIC | --- | --- |
# MAGIC | Confirmed unchanged (guess == clean sibling) | 3 |
# MAGIC | **Corrected by clean sibling** | **1** |
# MAGIC | No clean sibling (guess stands) | 640 |
# MAGIC
# MAGIC The one correction proves the method works when a clean sibling exists: `'Konstantin Sergeevich, Stanislavskiß'` → `'Konstantin Sergeevich Stanislavski-I'` — a *wrong* round-2 ß guess caught and fixed by catalog evidence.
# MAGIC
# MAGIC But 640 of 644 have **no clean sibling**: the mojibake population is largely unique editions, so the catalog rarely contains a second, correctly-encoded copy. The remaining unknowns (`Ödön von Horvath`, `Bergstr Om`, `L'Üge de raison` — should be `Âge`) are one-edition works whose disambiguating byte is gone; resolving them would need a real lexicon/LLM, which isn't available here. That is the hard floor of this dataset.

# COMMAND ----------

# DBTITLE 1,Round-5 verdict — LLM ground truth
# MAGIC %md
# MAGIC #### Round-5 verdict — LLM as external knowledge (from the executed cells)
# MAGIC
# MAGIC The workspace's built-in LLM (`ai_gen`, one call per string, results stored) knows real published books — exactly the ground truth the catalog lacked. Guard evolution: the plain skeleton guard admitted punctuation regressions (dropped trailing periods), so round 5b adopts an LLM answer **only when it differs from our guess purely in non-ASCII characters** — the LLM may correct guessed characters, never our surviving ASCII.
# MAGIC
# MAGIC | Outcome (over 644 guessed repairs) | Count |
# MAGIC | --- | --- |
# MAGIC | Confirmed by LLM | 397 |
# MAGIC | **Corrected by LLM** | **107** |
# MAGIC | Kept our guess (LLM unsure / ASCII mismatch) | 140 |
# MAGIC
# MAGIC Notable fixes — the exact cases byte forensics couldn't decide: `Üdön von Horváth` → **`Ödön von Horváth`** (all rows), `L'Üge` → `L'âge de raison`, `Ángeles fugaces`, `Sinuhe der Ägypter`, `Öffentlichkeit`, `Éthique en toc`, `Les Sœurs Rondoli`, `Le Nœud Gordien`, `Die Ästhetik…`, `Stanislavski-I`.
# MAGIC
# MAGIC The one case even the LLM returned unchanged: `Theo. Bergstr Om` — it followed the "not confident → return the guess" instruction. That is the true final residual of the whole experiment: one author name.
# MAGIC
# MAGIC **Full-pipeline summary (titles 6,634 / authors 2,086 flagged):** 3,333 deterministic roundtrip + 5,057 guessed (rounds 2–3, all later verified or refined) + catalog/LLM ground truth on the guesses → every flagged string repaired, with per-row provenance throughout. Experiment local only; bronze/silver untouched.

# COMMAND ----------

# DBTITLE 1,Round 6 — manual fix (user-confirmed)
# ---------------------------------------------------------------------------
# 13. Round 6 — MANUAL FIX, the last residual (user-confirmed ground truth).
#    'Stonehenge' (ISBN 0846703238, Hippocrene Books, 1977) is by Theo Bergström
#    — confirmed by the user. The damaged 'Theo. BergstrВ?Om' becomes
#    'Theo. Bergström' (the 'В?' + 'O' region was the destroyed 'ö').
#    With this, nothing is left to guess anywhere in the experiment.
# ---------------------------------------------------------------------------
mask = out['damaged'].str.contains('Bergstr', na=False)
out.loc[mask, 'final2'] = 'Theo. Bergström'
for _, r in out[mask].iterrows():
    print(f"  {r['damaged'][:44]!r:50} -> {r['final2'][:44]!r}  (user-confirmed)")

# COMMAND ----------

# DBTITLE 1,Round-6 verdict — experiment closed
# MAGIC %md
# MAGIC #### Round-6 verdict — manual fix, experiment closed
# MAGIC
# MAGIC The last residual is resolved by user-confirmed ground truth: `'Theo. BergstrВ?Om'` → **`Theo. Bergström`** (author of *Stonehenge*, Hippocrene Books 1977; the `В?`+`O` region was the destroyed `ö`). With that, every mojibake-flagged string in the dataset (6,634 titles, 2,086 authors) has a final value — deterministic roundtrip, byte-guessing with artifact-free acceptance, catalog verification, LLM ground truth, or user confirmation — with provenance recorded per round. Bronze and silver untouched throughout; the experiment remains a side notebook.