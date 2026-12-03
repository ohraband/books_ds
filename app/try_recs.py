#! Try the warm-cache endgame: rewrite the two lines below, then run this
# file (e.g. via the Genie Code run-asset flow on any Databricks compute).

TITLE = "fahrenheit 451"   # <-- rewrite me (contains, case-insensitive)
AUTHOR = ""             # <-- optional: narrows/clarifies the target

TOP_N = 10
MIN_RATERS = 8

# ---------------------------------------------------------------------------

import os
import sys
import time

HERE = (
    os.path.dirname(os.path.abspath(__file__))
    if "__file__" in globals()
    else "/Workspace/Users/andy789@centrum.sk/book-rec-api"
)
sys.path.insert(0, HERE)

import recommender  # noqa: E402


def spark_query(sql, params):
    """Connector-shaped query fn backed by Spark."""
    return spark.sql(recommender.render(sql, **params)).toPandas().to_dict("records")


def main():
    t0 = time.time()
    cache = recommender.WarmCache.load(spark_query)
    print(f"warm cache loaded in {time.time() - t0:.1f}s: "
          f"{len(cache.works):,} works, {len(cache.ratings):,} rating rows\n")

    # nice display titles for the normalized names the engine returns
    disp = cache.works.set_index(["title_norm", "author_norm"])["book_title"].to_dict()

    try:
        t0 = time.perf_counter()
        t, top, worst = recommender.recommend_cached(
            cache, TITLE, AUTHOR, top_n=TOP_N, min_raters=MIN_RATERS
        )
        took_ms = (time.perf_counter() - t0) * 1000
    except LookupError:
        print(f"no work matches TITLE={TITLE!r} AUTHOR={AUTHOR!r} — rewrite the "
              "TITLE/AUTHOR lines at the top of this file and rerun")
        return
    except ValueError as e:
        print(f"cannot score this work: {e}\n(rewrite TITLE/AUTHOR or lower "
              "MIN_RATERS at the top of this file and rerun)")
        return

    print(f"TARGET: {t['book_title']} — {t['book_author']} "
          f"({t['raters']} raters, avg {t['avg_rating']})")
    print(f"computed from RAM in {took_ms:.0f} ms — no warehouse query\n")

    print(f"TOP {len(top)} positively correlated:")
    for r in top:
        title = disp.get((r["book"], t["author_norm"]), r["book"])
        print(f"  {r['rank']:>2}. {title:<60s} corr={r['corr']:.3f} "
              f"avg={r['avg_rating']:.2f} n_raters={r['n_raters']}")

    print(f"\nWORST {len(worst)} negatively correlated:")
    for r in worst:
        title = disp.get((r["book"], t["author_norm"]), r["book"])
        print(f"  {r['rank']:>2}. {title:<60s} corr={r['corr']:.3f} "
              f"avg={r['avg_rating']:.2f} n_raters={r['n_raters']}")


main()
