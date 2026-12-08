"""book-rec-api — book name in, top Pearson-correlated books out.

Warm-cache endgame: at startup the app bulk-loads the gold tables
(gold_work_stats + gold_book_ratings, ~400K rows) into memory; every
/recommend request is answered entirely from RAM (pandas pivot + .corr(),
identical to the gold_recommender notebook engine) — no warehouse query per
request. A background thread polls table metadata (DESCRIBE DETAIL) every
POLL_INTERVAL_SECONDS (default 60) and hot-swaps the cache when the gold
tables change, so a pipeline rerun becomes visible within about a minute.
Pass ?fresh=true to /recommend to compute per-request from the warehouse
instead (same math, slower).

Deployed as a Databricks App (always on, ambient OAuth auth via the app's
service principal — needs SELECT on the gold tables); the same code also
runs locally for development:

    pip install -r requirements.txt
    export DATABRICKS_HOST=https://<your-workspace-url>   # or use a CLI profile
    export DATABRICKS_TOKEN=<PAT>                          # or `databricks auth login`
    export SQL_WAREHOUSE_HTTP_PATH=/sql/1.0/warehouses/<warehouse-id>
    uvicorn app:app --reload

Then try:

    curl "http://localhost:8000/recommend?title=fellowship+of+the+ring&author=tolkien"
"""
import os
import threading
import time

from fastapi import FastAPI, HTTPException, Query

from databricks import sql as databricks_sql
from databricks.sdk.core import Config

from recommender import (
    CANDIDATES_SQL,
    WarmCache,
    freshness_stamp,
    list_candidates,
    recommend_cached,
    recommend_pandas,
    resolve_target,
)

app = FastAPI(
    title="book-rec-api",
    version="0.1.0",
    description="Book name in -> top/worst Pearson-correlated books out. "
                "Correlation computed in-app (pandas on Databricks), math "
                "identical to the gold_recommender notebook engine; reads only gold tables.",
)

WAREHOUSE_HTTP_PATH = os.environ.get("SQL_WAREHOUSE_HTTP_PATH", "")


def get_connection():
    """Connection to a SQL warehouse using ambient Databricks auth
    (DATABRICKS_HOST/DATABRICKS_TOKEN or a CLI profile locally; the app's
    OAuth service principal once deployed as a Databricks App)."""
    if not WAREHOUSE_HTTP_PATH:
        raise HTTPException(
            status_code=503,
            detail="SQL_WAREHOUSE_HTTP_PATH is not configured — set it to your "
                   "warehouse HTTP path (e.g. /sql/1.0/warehouses/<id>).",
        )
    cfg = Config()
    host = (cfg.host or "").replace("https://", "").replace("http://", "")
    return databricks_sql.connect(
        server_hostname=host,
        http_path=WAREHOUSE_HTTP_PATH,
        credentials_provider=lambda: cfg.authenticate,
    )


def query(sql, params):
    """Execute SQL with bound parameters (pyformat) and return list[dict]."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, parameters=params)
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]


def _sparse_detail(c, title, author, err):
    """Structured 422 body for a sparse-universe ValueError: the message
    plus the other works the search matched (chosen target excluded), so
    the caller can offer alternatives like 'maybe you wanted ...'."""
    detail = {"message": str(err)}
    try:
        t = resolve_target(c.works, title, author)
        exclude = (t["title_norm"], t["author_norm"]) if t else None
        alts = list_candidates(c.works, title, author, limit=5, exclude=exclude)
        if alts:
            detail["alternatives"] = alts
            detail["try"] = alts[0]["title"]
    except Exception:
        pass  # enrichment is best-effort — never mask the original error
    return detail


# ---------------------------------------------------------------------------
# Warm cache: loaded at startup, polled for freshness, hot-swapped on change.
# ---------------------------------------------------------------------------
POLL_INTERVAL_SECONDS = float(os.environ.get("POLL_INTERVAL_SECONDS", "60"))

_cache_lock = threading.Lock()
_cache = None  # current WarmCache snapshot (immutable once swapped in)
_cache_state = {"error": None, "last_check": None}


def current_cache():
    with _cache_lock:
        return _cache


def _swap_cache(new_cache):
    global _cache
    with _cache_lock:
        _cache = new_cache


def _cache_loop():
    """Initial load, then poll table metadata every POLL_INTERVAL_SECONDS.
    Double-buffered: a reload builds a new snapshot and swaps it in, so
    requests keep being served from the old one while it runs."""
    last_error = None
    while True:
        try:
            stamp = freshness_stamp(query)
            cur = current_cache()
            if cur is None or cur.stamp != stamp:
                new_cache = WarmCache.load(query, stamp=stamp)
                _swap_cache(new_cache)
                reason = "table changed — reloaded" if cur is not None else "initial load"
                print(f"[cache] {reason}: {len(new_cache.works):,} works, "
                      f"{len(new_cache.ratings):,} rating pairs "
                      f"({new_cache.raw_rows:,} raw rows)", flush=True)
            _cache_state["error"] = None
            _cache_state["last_check"] = time.time()
            last_error = None
        except Exception as e:  # keep serving the old snapshot on any error
            _cache_state["error"] = f"{type(e).__name__}: {e}"
            if _cache_state["error"] != last_error:  # log each new error once
                print(f"[cache] error: {_cache_state['error']}", flush=True)
                last_error = _cache_state["error"]
        time.sleep(POLL_INTERVAL_SECONDS)


threading.Thread(target=_cache_loop, daemon=True, name="cache-refresh").start()


@app.get("/health")
def health():
    c = current_cache()
    return {
        "status": "ok",
        "warehouse_configured": bool(WAREHOUSE_HTTP_PATH),
        "cache": {
            "loaded": c is not None,
            "works": len(c.works) if c is not None else 0,
            "rating_pairs": len(c.ratings) if c is not None else 0,
            "raw_rating_rows": c.raw_rows if c is not None else 0,
            "loaded_at": c.loaded_at if c is not None else None,
            "last_freshness_check": _cache_state["last_check"],
            "error": _cache_state["error"],
            "poll_interval_s": POLL_INTERVAL_SECONDS,
        },
    }


@app.get("/works")
def works(
    title: str = Query("", description="Title contains, case-insensitive"),
    author: str = Query("", description="Author contains (optional — empty = no filter)"),
    limit: int = Query(10, ge=1, le=100),
):
    """Search works — same ranking (distinct raters DESC) as the dashboard's
    target lookup; use it to disambiguate before calling /recommend."""
    rows = query(CANDIDATES_SQL, {"title": title, "author": author, "limit": limit})
    return {"count": len(rows), "works": rows}


@app.get("/recommend")
def recommend(
    title: str = Query(..., min_length=1, description="Title contains, case-insensitive"),
    author: str = Query("", description="Author contains (optional — narrows/clarifies the target)"),
    top_n: int = Query(10, ge=1, le=50),
    min_raters: int = Query(8, ge=1, le=1000, description="Comparable threshold (original_code default: 8)"),
    direction: str = Query("both", pattern="^(top|worst|both)$"),
    fresh: bool = Query(
        False,
        description="Bypass the warm cache and compute per-request from the "
                    "warehouse (same math, slower)",
    ),
):
    """Top and/or worst correlated books for the best-matching work.

    Served from the in-memory warm cache (bulk-loaded gold tables, refreshed
    automatically when they change). With ?fresh=true, computes straight
    from the warehouse instead — same math, per request.
    """
    if fresh:
        try:
            t, top, worst = recommend_pandas(
                query, title, author, top_n=top_n, min_raters=min_raters
            )
        except KeyError as e:
            # KeyError subclasses LookupError — without this it would leak
            # as a fake 404 "not found" (engine bug must surface as 500)
            raise HTTPException(status_code=500, detail=f"internal error: {e}")
        except LookupError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except ValueError as e:
            # enrich with alternatives from the warm cache when loaded
            c = current_cache()
            raise HTTPException(
                status_code=422,
                detail=_sparse_detail(c, title, author, e) if c is not None else str(e),
            )
    else:
        c = current_cache()
        if c is None:
            raise HTTPException(
                status_code=503,
                detail="warm cache still loading — retry shortly",
            )
        try:
            t, top, worst = recommend_cached(
                c, title, author, top_n=top_n, min_raters=min_raters
            )
        except KeyError as e:
            # KeyError subclasses LookupError — without this it would leak
            # as a fake 404 "not found" (engine bug must surface as 500)
            raise HTTPException(status_code=500, detail=f"internal error: {e}")
        except LookupError as e:
            raise HTTPException(status_code=404, detail=str(e))
        except ValueError as e:
            raise HTTPException(status_code=422, detail=_sparse_detail(c, title, author, e))

    results = top + worst
    if direction != "both":
        results = [r for r in results if r["direction"] == direction]

    # attach cover images from the warm cache's title -> image index
    # (available on the ?fresh=true path too, once the cache is loaded)
    c = current_cache()
    alts = []
    if c is not None:
        for r in results:
            r["image_url"] = c.title_images.get(r["book"])
        # "other possible matches": other works matching the same search
        # (chosen target excluded), returned on EVERY successful response —
        # including when the target clears min_raters — so same-title
        # variants (e.g. author spelling variants of the same book) stay
        # visible for the caller to pick instead. Informational only — the
        # two-tier resolution (exact title first) never changes because of it
        try:
            alts = list_candidates(
                c.works, title, author, limit=5,
                exclude=(t["title_norm"], t["author_norm"]),
            )
        except Exception:
            alts = []

    response = {
        "target": {
            "title": t["book_title"],
            "author": t["book_author"],
            "year": t["year"],
            "raters": t["raters"],
            "avg_rating": t["avg_rating"],
            "image_url": t.get("image_url"),
        },
        "results": results,
    }
    if alts:
        response["alternatives"] = alts
    return response


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
