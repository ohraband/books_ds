# import time
# from datetime import datetime, timezone

# from airflow.sdk import dag, task


# @dag(
#     dag_id="example_dag",
#     start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
#     schedule="@daily",
#     catchup=False,
# )
# def example_dag():
#     @task
#     def hello_world():
#         time.sleep(5)
#         print("Hello world, from Airflow!")


#     hello_world()


# example_dag()



from airflow.sdk import Asset, asset

import logging
import os
import zipfile



books_asset = Asset("s3://book-recommendation/raw/Books.csv")
ratings_asset = Asset("s3://book-recommendation/raw/Ratings.csv")


@asset.multi(
    schedule="@daily",
    outlets=[books_asset, ratings_asset],
)
def produce_book_data_assets():
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from kaggle.api.kaggle_api_extended import KaggleApi
    pass