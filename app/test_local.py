"""Local test — no HTTP, no Databricks App, no auth: exercises the exact SQL
that app.py sends (from recommender.py) through Spark on Databricks compute,
and checks parity against the dashboard's silver_dataset-based variant.

Run this file on any Databricks compute (e.g. via Genie Code's run-asset flow
or from a notebook with %run). SparkSession is already available.
"""
import os
import sys

HERE = (
    os.path.dirname(os.path.abspath(__file__))
    if "__file__" in globals()
    else "/Workspace/Users/andy789@centrum.sk/book-rec-api"
)
sys.path.insert(0, HERE)

import recommender  # noqa: E402

TESTS = [
    ("the lovely bones", "sebold"),
    ("fellowship of the ring", "tolkien"),
    # apostrophe in the resolved title_norm — guards the render() escaping
    # (Spark SQL concatenates adjacent literals; '' is NOT an escaped quote)
    ("hitchhiker", "adams"),
]

SILVER_CORR_SQL = recommender.CORR_SQL.replace(
    "gold_book_ratings", "silver_dataset"
)

failures = 0


def report(name, ok):
    global failures
    status = "PASS" if ok else "FAIL"
    if not ok:
        failures += 1
    print(f"[{status}] {name}")


# --- Section 1: SQL engine on gold_book_ratings vs silver_dataset -------------
for title, author in TESTS:
    target = spark.sql(
        recommender.render(recommender.TARGET_SQL, title=title, author=author)
    ).collect()
    assert target, f"no target found for {title!r}/{author!r}"
    t = target[0]
    corr_params = {
        "t_title": t["title_norm"],
        "t_author": t["author_norm"],
        "min_raters": 8,
        "top_n": 10,
    }
    gold = spark.sql(recommender.render(recommender.CORR_SQL, **corr_params)).toPandas()
    silver = spark.sql(recommender.render(SILVER_CORR_SQL, **corr_params)).toPandas()

    gold = gold.sort_values(["direction", "rank"]).reset_index(drop=True)
    silver = silver.sort_values(["direction", "rank"]).reset_index(drop=True)

    ok_books = list(gold["book"]) == list(silver["book"])
    ok_corr = len(gold) == len(silver) and (
        (gold["corr"].astype(float) - silver["corr"].astype(float)).abs().max() < 1e-12
    )
    report(f"SQL engine gold vs silver — {t['book_title']!r}: "
           f"books={ok_books}, corr={ok_corr}", ok_books and ok_corr)
    for _, r in gold[gold["direction"] == "top"].head(3).iterrows():
        print(f"    top: {r['book']} (corr={r['corr']:.3f}, n_raters={r['n_raters']})")


# --- Section 2: pandas engine (what /recommend runs) vs the SQL engine ---------
def spark_query(sql, params):
    """Connector-shaped query fn backed by Spark for local tests."""
    return spark.sql(recommender.render(sql, **params)).toPandas().to_dict("records")


for title, author in TESTS:
    t_pd, top_pd, worst_pd = recommender.recommend_pandas(
        spark_query, title, author, top_n=10, min_raters=8
    )
    sql_rows = spark.sql(recommender.render(
        recommender.CORR_SQL,
        t_title=t_pd["title_norm"], t_author=t_pd["author_norm"],
        min_raters=8, top_n=10,
    )).toPandas()
    sql_top = sql_rows[sql_rows["direction"] == "top"]
    sql_worst = sql_rows[sql_rows["direction"] == "worst"]

    ok_top = [r["book"] for r in top_pd] == list(sql_top["book"])
    ok_worst = [r["book"] for r in worst_pd] == list(sql_worst["book"])
    diffs = []
    if len(top_pd) == len(sql_top) and ok_top:
        for r_pd, (_, r_sql) in zip(top_pd, sql_top.iterrows()):
            diffs.append(abs(r_pd["corr"] - float(r_sql["corr"])))
    ok_corr = bool(diffs) and max(diffs) < 1e-12
    report(f"pandas engine vs SQL engine — {t_pd['book_title']!r}: "
           f"top={ok_top}, worst={ok_worst}, corr={ok_corr}",
           ok_top and ok_worst and ok_corr)


# --- Section 3: warm cache (in-memory, what /recommend serves) vs SQL engine --
cache = recommender.WarmCache.load(spark_query)
print(f"\nwarm cache loaded: {len(cache.works):,} works, "
      f"{len(cache.ratings):,} rating pairs "
      f"({cache.raw_rows:,} raw rows, "
      f"{cache.raw_rows - len(cache.ratings):,} collapsed duplicates)")
# invariant: multiplicities sum back to the raw table's row count
raw_count = spark.table("data_books_ds.default.gold_book_ratings").count()
report(f"dedup invariant (n_rows sum == raw rows: {cache.raw_rows:,} == {raw_count:,})",
       cache.raw_rows == raw_count)
report("freshness stamp (DESCRIBE DETAIL) parses", cache.stamp is not None)

for title, author in TESTS:
    t_c, top_c, worst_c = recommender.recommend_cached(
        cache, title, author, top_n=10, min_raters=8
    )
    sql_rows = spark.sql(recommender.render(
        recommender.CORR_SQL,
        t_title=t_c["title_norm"], t_author=t_c["author_norm"],
        min_raters=8, top_n=10,
    )).toPandas()
    sql_top = sql_rows[sql_rows["direction"] == "top"]
    sql_worst = sql_rows[sql_rows["direction"] == "worst"]

    ok_top = [r["book"] for r in top_c] == list(sql_top["book"])
    ok_worst = [r["book"] for r in worst_c] == list(sql_worst["book"])
    diffs = [abs(r["corr"] - float(s)) for r, s in zip(top_c, sql_top["corr"])] \
        if ok_top and len(top_c) == len(sql_top) else []
    ok_corr = bool(diffs) and max(diffs) < 1e-12
    report(f"warm cache vs SQL engine — {t_c['book_title']!r}: "
           f"top={ok_top}, worst={ok_worst}, corr={ok_corr}",
           ok_top and ok_worst and ok_corr)

print(f"\n{'ALL TESTS PASSED' if failures == 0 else f'{failures} TEST(S) FAILED'}")
assert failures == 0
