# Databricks notebook source

import pandas as pd
import numpy as np

# Configuration
TARGET_BOOK = (
    "the fellowship of the ring "
    "(the lord of the rings, part 1)"
)
MIN_RATINGS = 8
MIN_COMMON_USERS = 30
TOP_N = 10

# 1. Load data
ratings = pd.read_csv(
    "Downloads/BX-Book-Ratings.csv",
    encoding="cp1251",
    sep=";"
)

books = pd.read_csv(
    "Downloads/BX-Books.csv",
    encoding="cp1251",
    sep=";",
    on_bad_lines="warn"
)

# 2. Clean ratings
ratings = ratings[
    ratings["Book-Rating"].between(1, 10)
].copy()

# 3. Clean book metadata
for col in ["Book-Title", "Book-Author"]:
    books[col] = (
        books[col]
        .fillna("")
        .str.strip()
        .str.lower()
    )

# 4. Check ISBN uniqueness
books = books.drop_duplicates(subset="ISBN")

# 5. Merge
dataset = ratings.merge(
    books,
    on="ISBN",
    how="inner",
    validate="many_to_one"
)

# 6. Identify Tolkien readers
tolkien_mask = (
    dataset["Book-Title"].eq(TARGET_BOOK)
    & dataset["Book-Author"].str.contains(
        "tolkien",
        na=False
    )
)

tolkien_readers = dataset.loc[
    tolkien_mask, "User-ID"
].unique()

print("Number of Tolkien readers:", len(tolkien_readers))

# 7. Filter their ratings
reader_data = dataset[
    dataset["User-ID"].isin(tolkien_readers)
].copy()

# 8. Count ratings per book
book_counts = (
    reader_data.groupby("Book-Title")["User-ID"]
    .nunique()
)

eligible_books = book_counts[
    book_counts >= MIN_RATINGS
].index

reader_data = reader_data[
    reader_data["Book-Title"].isin(eligible_books)
]

# 9. Aggregate duplicate user-book ratings
ratings_matrix = (
    reader_data
    .groupby(["User-ID", "Book-Title"])["Book-Rating"]
    .mean()
    .unstack()
)

# 10. Check target book exists
if TARGET_BOOK not in ratings_matrix.columns:
    raise ValueError("Target book not found in ratings matrix")

target_ratings = ratings_matrix[TARGET_BOOK]

# 11. Calculate Pearson correlations
correlations = ratings_matrix.corrwith(
    target_ratings,
    axis=0
)

# 12. Calculate number of common raters
common_users = (
    ratings_matrix.notna()
    .mul(target_ratings.notna(), axis=0)
    .sum()
)

# 13. Calculate average book ratings
average_ratings = ratings_matrix.mean()

# 14. Create recommendation dataframe
recommendations = pd.DataFrame({
    "correlation": correlations,
    "common_users": common_users,
    "average_rating": average_ratings
})

# 15. Remove target book and invalid correlations
recommendations = recommendations.drop(
    index=TARGET_BOOK
)

recommendations = recommendations.dropna(
    subset=["correlation"]
)

# 16. Apply minimum common-user threshold
recommendations = recommendations[
    recommendations["common_users"] >= MIN_COMMON_USERS
]

# 17. Sort recommendations
recommendations = recommendations.sort_values(
    "correlation",
    ascending=False
)

# 18. Display results
print("\nTop recommendations:")
print(recommendations.head(TOP_N))

print("\nLowest correlations:")
print(recommendations.tail(TOP_N))


# COMMAND ----------


# Dataset diagnostics

print("Ratings shape:", ratings.shape)
print("Books shape:", books.shape)

# Rating distribution
print("\nRating distribution:")
print(ratings["Book-Rating"].value_counts().sort_index())

# Duplicate ISBNs in book metadata
print(
    "\nDuplicate ISBNs:",
    books["ISBN"].duplicated().sum()
)

# Missing values
print("\nMissing book metadata:")
print(books.isna().sum())

# Number of unique users and books
print("\nUnique users:", ratings["User-ID"].nunique())
print("Unique ISBNs:", ratings["ISBN"].nunique())

# Number of explicit and implicit interactions
print("\nExplicit ratings:", (ratings["Book-Rating"] > 0).sum())
print("Implicit interactions:", (ratings["Book-Rating"] == 0).sum())

# User activity
user_activity = ratings.groupby("User-ID")["ISBN"].nunique()

print("\nUser activity:")
print(user_activity.describe())

# Book popularity
book_popularity = ratings.groupby("ISBN")["User-ID"].nunique()

print("\nBook popularity:")
print(book_popularity.describe())
