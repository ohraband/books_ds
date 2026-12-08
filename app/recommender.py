"""Recommender core for book-rec-api.

Maps a book name to the top/worst correlated books using Pearson correlation
on co-ratings — the exact same calculation as the Books Dashboard's live_recs
metric view and the gold_recommender notebook engine: same CTE chain, same
comparable threshold (>= min_raters rating ROWS), same per-(user, title)
mean-dedup, same Pearson formula computed from sufficient statistics.

Reads only gold tables, never silver:
  * gold_work_stats   — search / disambiguation / display metadata
  * gold_book_ratings — rating rows keyed by work (title_norm, author_norm)

Two interchangeable engines with identical results (verified by test_local.py):
  * SQL engine (CORR_SQL) — the warehouse computes everything in one query
    (kept as the reference implementation).
  * pandas engine (recommend_pandas + LIB_SQL) — the app pulls only the
    target readers' library rows (~38K) and computes the correlation in
    Python on Databricks; this is what /recommend uses.

Only dependency is pandas — no framework or SDK imports here, so the module
is testable anywhere (test_local.py runs both engines through Spark without
any HTTP).

SQL uses %(name)s pyformat markers; the app binds values via the
Databricks SQL connector (no string interpolation of user input).
"""

import time

import numpy as np
import pandas as pd

CATALOG = "data_books_ds"

TARGET_SQL = f"""
SELECT book_title, book_author, year, title_norm, author_norm, raters, avg_rating, image_url
FROM {CATALOG}.default.gold_work_stats
WHERE (%(title)s = '' OR contains(lower(book_title), lower(%(title)s)))
  AND (%(author)s = '' OR contains(author_norm, lower(%(author)s)))
ORDER BY CASE WHEN %(title)s = '' OR lower(book_title) = lower(%(title)s) THEN 0 ELSE 1 END,
         CASE WHEN %(author)s = '' OR author_norm = lower(%(author)s) THEN 0 ELSE 1 END,
         raters DESC, book_title
LIMIT 1
"""

CANDIDATES_SQL = f"""
SELECT book_title, book_author, year, title_norm, author_norm, raters, avg_rating, image_url
FROM {CATALOG}.default.gold_work_stats
WHERE (%(title)s = '' OR contains(lower(book_title), lower(%(title)s)))
  AND (%(author)s = '' OR contains(author_norm, lower(%(author)s)))
ORDER BY CASE WHEN %(title)s = '' OR lower(book_title) = lower(%(title)s) THEN 0 ELSE 1 END,
         CASE WHEN %(author)s = '' OR author_norm = lower(%(author)s) THEN 0 ELSE 1 END,
         raters DESC, book_title
LIMIT %(limit)s
"""

# Correlation pipeline — unchanged math (faithful to original_code / live_recs):
# target work -> its readers -> their whole libraries -> titles with
# >= min_raters rating ROWS among those readers -> mean over duplicate
# (user, title) pairs -> co-rated pairs -> Pearson from sufficient statistics
# -> top-N / worst-N.
CORR_SQL = f"""
WITH target AS (
  SELECT title_norm, author_norm, book_title, book_author, raters
  FROM {CATALOG}.default.gold_work_stats
  WHERE title_norm = %(t_title)s AND author_norm = %(t_author)s
),
readers AS (
  SELECT DISTINCT d.user_id
  FROM {CATALOG}.default.gold_book_ratings d
  CROSS JOIN target t
  WHERE d.title_norm = t.title_norm AND d.author_norm = t.author_norm
),
lib AS (
  SELECT d.user_id, d.title_norm, d.book_rating
  FROM {CATALOG}.default.gold_book_ratings d
  JOIN readers r ON d.user_id = r.user_id
),
comparable AS (
  SELECT title_norm, COUNT(*) AS n_raters
  FROM lib GROUP BY title_norm
  HAVING COUNT(*) >= %(min_raters)s
),
lib_c AS (
  SELECT l.user_id, l.title_norm, l.book_rating
  FROM lib l JOIN comparable c ON l.title_norm = c.title_norm
),
nodup AS (
  SELECT user_id, title_norm, AVG(book_rating) AS r
  FROM lib_c GROUP BY user_id, title_norm
),
avgs AS (
  SELECT title_norm, AVG(book_rating) AS avg_rating
  FROM lib_c GROUP BY title_norm
),
pairs AS (
  SELECT b.title_norm AS book, a.r AS x, b.r AS y
  FROM nodup a
  JOIN nodup b ON a.user_id = b.user_id AND b.title_norm <> a.title_norm
  WHERE a.title_norm = (SELECT title_norm FROM target)
),
agg AS (
  SELECT book, COUNT(*) AS n, SUM(x) AS sx, SUM(y) AS sy,
         SUM(x*x) AS sxx, SUM(y*y) AS syy, SUM(x*y) AS sxy
  FROM pairs GROUP BY book
),
scored AS (
  SELECT a.book,
    (a.n*a.sxy - a.sx*a.sy)
      / NULLIF(SQRT((a.n*a.sxx - a.sx*a.sx) * (a.n*a.syy - a.sy*a.sy)), 0.0) AS corr,
    c.n_raters, av.avg_rating
  FROM agg a
  JOIN comparable c ON a.book = c.title_norm
  JOIN avgs av ON a.book = av.title_norm
),
ranked AS (
  SELECT *, ROW_NUMBER() OVER (ORDER BY corr DESC) AS r_desc, COUNT(*) OVER () AS total
  FROM scored WHERE corr IS NOT NULL
)
SELECT 'top' AS direction, r_desc AS rank, t.book_title AS target_title,
       t.book_author AS target_author, t.raters AS target_raters,
       book, ranked.corr AS corr, ranked.avg_rating AS avg_rating, n_raters
FROM ranked CROSS JOIN target t
WHERE r_desc <= %(top_n)s
UNION ALL
SELECT 'worst', r_desc - (total - %(top_n)s), t.book_title, t.book_author, t.raters,
       book, ranked.corr, ranked.avg_rating, n_raters
FROM ranked CROSS JOIN target t
WHERE r_desc > total - %(top_n)s
"""

# Reader-library fetch for the pandas engine: everything the target work's
# readers ever rated (rating ROWS, not pre-deduplicated — same starting point
# the notebook engine and CORR_SQL use). The app pulls this small slice and
# computes the correlation in pandas (recommend_pandas).
LIB_SQL = f"""
WITH target AS (
  SELECT title_norm, author_norm
  FROM {CATALOG}.default.gold_work_stats
  WHERE title_norm = %(t_title)s AND author_norm = %(t_author)s
),
readers AS (
  SELECT DISTINCT d.user_id
  FROM {CATALOG}.default.gold_book_ratings d
  CROSS JOIN target t
  WHERE d.title_norm = t.title_norm AND d.author_norm = t.author_norm
)
SELECT d.user_id, d.title_norm, d.book_rating
FROM {CATALOG}.default.gold_book_ratings d
JOIN readers r ON d.user_id = r.user_id
"""

# Bulk fetches for the warm-cache endgame: the app loads these ONCE into
# memory (~400K rows total); every /recommend is then served from RAM with
# no warehouse round-trip.
BULK_WORKS_SQL = f"""
SELECT book_title, book_author, year, title_norm, author_norm, raters, avg_rating, image_url
FROM {CATALOG}.default.gold_work_stats
"""

BULK_RATINGS_SQL = f"""
SELECT user_id, title_norm, author_norm, book_rating
FROM {CATALOG}.default.gold_book_ratings
"""

# Metadata-only change detector: DESCRIBE DETAIL returns one small row about
# the table; any write (e.g. the ETL's CREATE OR REPLACE) changes fields like
# last_modified, so comparing the serialized row detects changes without
# scanning data.
FRESHNESS_SQL = f"DESCRIBE DETAIL {CATALOG}.default.gold_book_ratings"


def render(sql, **params):
    """Test-only helper: inline parameters as SQL literals so the SQL can be
    run through Spark (which does not do pyformat binding). The app itself
    NEVER uses this — it binds via the connector.

    Escaping uses Spark's backslash convention because Spark SQL does NOT
    treat '' as an escaped quote — adjacent string literals are silently
    concatenated, so 'it''s' becomes 'its' and the row simply fails to match.
    Escape backslashes and single quotes with a backslash instead.
    """
    out = sql
    for key, value in params.items():
        if isinstance(value, (int, float)):
            literal = str(value)
        else:
            escaped = str(value).replace("\\", "\\\\").replace("'", "\\'")
            literal = "'" + escaped + "'"
        out = out.replace("%(" + key + ")s", literal)
    return out


def freshness_stamp(query):
    """Cheap metadata-only change detector for the warm cache: serializes the
    single DESCRIBE DETAIL metadata row. Any write to the table changes fields
    like last_modified, so a difference means 'reload'. Engine-agnostic —
    works through the SQL connector and through Spark. Returns None when the
    statement returns nothing (treated as 'unchanged' by the caller)."""
    rows = query(FRESHNESS_SQL, {})
    if not rows:
        return None
    return repr(sorted(rows[0].items(), key=str))


def _as_rows(df, direction):
    return [
        {
            "direction": direction,
            "rank": i + 1,
            "book": r["book"],
            "corr": float(r["corr"]),
            "avg_rating": r["avg_rating"],
            "n_raters": int(r["n_raters"]),
        }
        for i, (_, r) in enumerate(df.iterrows())
    ]


def _score(lib, t, top_n, min_raters, deduped=False):
    """Shared correlation math — same steps as the notebook engine.
    Raises ValueError when the target is below the min_raters threshold,
    and when no OTHER book reaches it (nothing to correlate).

    deduped=False: lib = the target readers' RAW rating rows (user_id,
    title_norm, book_rating); duplicate (user, title) rows are collapsed
    here by the mean.

    deduped=True: lib is ALREADY globally deduped by WarmCache — one row
    per (user, work) with columns user_id, title_norm, r (the precomputed
    (user, title) mean), n_rows (raw multiplicity). The (user, title) mean
    is filter-independent, so pre-applying it is exact; rating-ROW counts
    and raw-row averages are reconstructed exactly from the multiplicities:
    counts = sum(n_rows) per title, avgs = sum(r*n_rows)/sum(n_rows).
    Both paths produce identical results (verified by test_local.py)."""
    tname = t["title_norm"]
    if lib.empty:
        raise ValueError(f"work {t['book_title']!r} has no reader rows")

    if deduped:
        # comparable: >= min_raters rating ROWS = sum of raw multiplicities
        counts = lib.groupby("title_norm")["n_rows"].sum()
        comparable = counts[counts >= min_raters]
        if tname not in comparable.index:
            raise ValueError(
                f"Target work has only {int(counts.get(tname, 0))} rating rows "
                f"(< min_raters={min_raters}) — lower min_raters"
            )
        if len(comparable.index) < 2:  # only the target — nothing to correlate
            raise ValueError(
                f"No other book reaches {min_raters} rating rows among readers "
                f"of {t['book_title']!r} ({int(counts.get(tname, 0))} target "
                f"rating rows) — lower min_raters (e.g. ?min_raters=2)"
            )
        raw = lib[lib["title_norm"].isin(comparable.index)]
        # already deduped — pivot directly on the precomputed means
        piv = raw.pivot(index="user_id", columns="title_norm", values="r")
        tcol = piv[tname]
        # raw-row average per title = multiplicity-weighted mean
        wsum = (raw["r"] * raw["n_rows"]).groupby(raw["title_norm"]).sum()
        avgs = wsum[comparable.index] / counts[comparable.index]
    else:
        # comparable: >= min_raters rating ROWS among the target's readers
        counts = lib.groupby("title_norm").size()
        comparable = counts[counts >= min_raters]
        if tname not in comparable.index:
            raise ValueError(
                f"Target work has only {int(counts.get(tname, 0))} rating rows "
                f"(< min_raters={min_raters}) — lower min_raters"
            )
        if len(comparable.index) < 2:  # only the target — nothing to correlate
            raise ValueError(
                f"No other book reaches {min_raters} rating rows among readers "
                f"of {t['book_title']!r} ({int(counts.get(tname, 0))} target "
                f"rating rows) — lower min_raters (e.g. ?min_raters=2)"
            )
        raw = lib[lib["title_norm"].isin(comparable.index)]
        # mean over duplicate (user, title) pairs — load-bearing, multi-edition
        # and case-merged variants collapse here
        nodup = raw.groupby(["user_id", "title_norm"], as_index=False)["book_rating"].mean()
        piv = nodup.pivot(index="user_id", columns="title_norm", values="book_rating")
        tcol = piv[tname]
        avgs = raw.groupby("title_norm")["book_rating"].mean()

    records = [
        {
            "book": col,
            "corr": tcol.corr(piv[col]),
            "avg_rating": float(avgs[col]),
            "n_raters": int(comparable[col]),
        }
        for col in piv.columns
        if col != tname
    ]
    out = pd.DataFrame(records).dropna(subset=["corr"])
    ordered = out.sort_values("corr", ascending=False).reset_index(drop=True)
    return t, _as_rows(ordered.head(top_n), "top"), _as_rows(ordered.tail(top_n), "worst")


def recommend_pandas(query, title, author, top_n=10, min_raters=8):
    """Per-request engine (used by /recommend?fresh=true): fetch the target
    work's readers' rating rows (LIB_SQL) via the `query` callable, then
    compute in pandas. `query` is a callable(sql, params) -> list[dict]."""
    target = query(TARGET_SQL, {"title": title, "author": author})
    if not target:
        raise LookupError(f"No work matches title~{title!r} author~{author!r}")
    t = target[0]
    rows = query(LIB_SQL, {"t_title": t["title_norm"], "t_author": t["author_norm"]})
    lib = pd.DataFrame(rows, columns=["user_id", "title_norm", "book_rating"])
    return _score(lib, t, top_n, min_raters)


def resolve_target(works, title, author):
    """Top-1 work matching the search — same rule as TARGET_SQL:
    contains(book_title, title) AND contains(author_norm, author), ranked by
    exact (lowercased) title equality first, then exact author equality, then
    raters DESC, book_title ASC
    (the works frame is pre-sorted that way). Uses the pre-lowercased
    _title_lower/_author_lower columns when present (WarmCache builds them)
    to avoid lowercasing 248K strings per request.
    Returns a plain-typed dict or None."""
    title_l = title.lower()
    tl = works["_title_lower"] if "_title_lower" in works.columns else works["book_title"].str.lower()
    mask = tl.str.contains(title_l, regex=False, na=False)
    if author:
        al = works["_author_lower"] if "_author_lower" in works.columns else works["author_norm"].str.lower()
        mask &= al.str.contains(author.lower(), regex=False, na=False)
    sel = works[mask]
    # two-tier match (same rule as TARGET_SQL's ORDER BY): exact lowercased
    # TITLE equality outranks substring hits (so "dune" never resolves to
    # "dune messiah" just because the latter has more raters), then exact
    # AUTHOR equality applies the same idea to the author filter. Each tier
    # only narrows when it actually matches something — otherwise the
    # contains fallback, ranked by raters, decides
    if not sel.empty:
        exact = (tl.loc[sel.index] == title_l)
        if exact.any():
            sel = sel[exact]
    if author and not sel.empty:
        exact_author = (al.loc[sel.index] == author.lower())
        if exact_author.any():
            sel = sel[exact_author]
    if sel.empty:
        return None
    row = sel.iloc[0].to_dict()
    row["raters"] = int(row["raters"])
    if row.get("year") is not None and not pd.isna(row["year"]):
        row["year"] = int(row["year"])
    if row.get("avg_rating") is not None and not pd.isna(row["avg_rating"]):
        row["avg_rating"] = float(row["avg_rating"])
    return row


def list_candidates(works, title, author, limit=5, exclude=None):
    """Top-N works matching the search — the same contains-match (and the
    same raters DESC, book_title ASC ranking, since `works` is pre-sorted)
    as resolve_target / CANDIDATES_SQL, but returns several rows instead
    of one. Used to enrich API responses: alternative works on errors and
    "more popular edition" notes on success.

    exclude: an already-chosen (title_norm, author_norm) pair to drop from
    the list (e.g. the target itself). Returns plain dicts with
    title/author/raters/image_url."""
    title_l = title.lower()
    tl = works["_title_lower"] if "_title_lower" in works.columns else works["book_title"].str.lower()
    mask = tl.str.contains(title_l, regex=False, na=False)
    if author:
        al = works["_author_lower"] if "_author_lower" in works.columns else works["author_norm"].str.lower()
        mask &= al.str.contains(author.lower(), regex=False, na=False)
    sel = works[mask]
    if exclude is not None:
        sel = sel[~((sel["title_norm"] == exclude[0]) & (sel["author_norm"] == exclude[1]))]
    out = []
    for _, r in sel.head(limit).iterrows():
        img = r.get("image_url")
        out.append({
            "title": r["book_title"],
            "author": r["book_author"],
            "raters": int(r["raters"]),
            "image_url": None if pd.isna(img) else img,
        })
    return out


class WarmCache:
    """In-memory snapshot of the gold tables — the app's warm cache. Loaded
    once at startup and hot-swapped (double-buffered) when the gold tables
    change; every /recommend is answered from RAM with no warehouse query.

    Indexes built at load (all pure functions of the tables, so a reload
    rebuilds them wholesale — no incremental maintenance on updates):
      * ratings: GLOBALLY deduped table — one row per (user, title_norm)
        with the precomputed mean rating `r` and the raw multiplicity
        `n_rows`, so rating-ROW counts and raw-row averages are
        reconstructed exactly (weighted); the per-request dedup groupby
        disappears. Keyed by title ALONE (not title+author) to match the
        correlation universe: same-title works by different authors share a
        pivot column in the original engines
      * ratings sorted by user_id + `user_ids` numpy array: inverted user
        index — a reader's rows are gathered via binary search instead of
        scanning the whole table
      * work_index on the RAW rows: (title_norm, author_norm) -> row
        positions (with `raw_user_ids`) to find a target work's raters
        without any scan
      * works carries pre-lowercased search columns for the target search
      * title_images: title_norm -> cover image URL of the most-rated work
        with that title (works pre-sorted raters DESC, so first wins), so
        result rows can carry image links
    """

    def __init__(self, works, ratings, user_ids=None, work_index=None,
                 raw_user_ids=None, raw_rows=0, stamp=None, loaded_at=None,
                 title_images=None):
        self.works = works
        self.ratings = ratings
        self.user_ids = user_ids
        self.work_index = work_index
        self.raw_user_ids = raw_user_ids
        self.raw_rows = raw_rows
        self.stamp = stamp
        self.loaded_at = loaded_at
        self.title_images = title_images or {}

    @classmethod
    def load(cls, query, stamp=None):
        if stamp is None:
            stamp = freshness_stamp(query)
        works = pd.DataFrame(query(BULK_WORKS_SQL, {}))
        ratings = pd.DataFrame(query(BULK_RATINGS_SQL, {}))

        # inverted work index on the RAW rows (target lookup is work-specific:
        # title_norm + author_norm)
        raw_sorted = ratings.sort_values("user_id", kind="stable").reset_index(drop=True)
        raw_user_ids = raw_sorted["user_id"].to_numpy()
        work_index = raw_sorted.groupby(["title_norm", "author_norm"]).indices

        # global dedup keyed by title ALONE, matching the correlation
        # universe (the pivot column is title_norm): (user, title) ->
        # precomputed mean rating `r` + raw multiplicity `n_rows`. The
        # (user, title) mean is a pure function of the table, independent of
        # any per-request filtering.
        ratings = raw_sorted.groupby(
            ["user_id", "title_norm"], as_index=False
        ).agg(r=("book_rating", "mean"), n_rows=("book_rating", "size"))
        # inverted user index: rows sorted by user_id -> binary-search ranges
        ratings = ratings.sort_values("user_id", kind="stable").reset_index(drop=True)
        user_ids = ratings["user_id"].to_numpy()

        # pre-lowercased search columns (resolve_target uses them when present)
        works = works.sort_values(
            ["raters", "book_title"], ascending=[False, True]
        ).reset_index(drop=True)
        works["_title_lower"] = works["book_title"].str.lower()
        works["_author_lower"] = works["author_norm"].str.lower()
        # cover image per title_norm — the most-rated work with that title
        # (works is pre-sorted raters DESC, so keep="first" is that pick)
        title_images = (
            works.drop_duplicates(subset=["title_norm"], keep="first")
            .set_index("title_norm")["image_url"].to_dict()
            if "image_url" in works.columns else {}
        )
        return cls(works, ratings, user_ids, work_index, raw_user_ids,
                   raw_rows=int(ratings["n_rows"].sum()), stamp=stamp,
                   loaded_at=time.time(), title_images=title_images)


def recommend_cached(cache, title, author, top_n=10, min_raters=8):
    """Warm-cache engine (indexed): resolve the target, gather its readers'
    rating entries via the inverted indexes — a dict lookup for the target's
    raters, binary searches for their row ranges, no full-table scan and no
    per-request dedup — then run the shared math on the deduped rows."""
    t = resolve_target(cache.works, title, author)
    if t is None:
        raise LookupError(f"No work matches title~{title!r} author~{author!r}")
    tname, aname = t["title_norm"], t["author_norm"]

    target_pos = cache.work_index.get((tname, aname))
    if target_pos is None or len(target_pos) == 0:
        raise ValueError(f"work {t['book_title']!r} has no reader rows")
    # raters of the TARGET WORK (title+author, from the raw table index).
    # unique() is load-bearing: the raw table can hold the same user twice
    # for the target work (duplicate rating rows), which would gather their
    # library twice and duplicate pivot rows.
    reader_ids = np.unique(cache.raw_user_ids[target_pos])

    # gather every reader's whole library: binary-search their row ranges
    # in the user-sorted deduped table and flatten to one positions array
    starts = np.searchsorted(cache.user_ids, reader_ids, side="left")
    ends = np.searchsorted(cache.user_ids, reader_ids, side="right")
    lengths = ends - starts
    total = int(lengths.sum())
    seg_starts = np.concatenate(([0], np.cumsum(lengths)[:-1]))
    lib_pos = (np.repeat(starts, lengths)
               + np.arange(total)
               - np.repeat(seg_starts, lengths))
    lib = cache.ratings.iloc[lib_pos]
    return _score(lib, t, top_n, min_raters, deduped=True)
