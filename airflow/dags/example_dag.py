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



import logging
import os
import zipfile

from airflow.sdk import Asset, asset
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from kaggle.api.kaggle_api_extended import KaggleApi


books_asset = Asset("s3://book-recommendation/raw/Books.csv")
ratings_asset = Asset("s3://book-recommendation/raw/Ratings.csv")


@asset.multi(
    schedule="@daily",
    outlets=[books_asset, ratings_asset]
)
def produce_book_data_assets():

    # Define dataset and download location
    dataset = "arashnic/book-recommendation-dataset"
    download_path = "/tmp/book-recommendation"
    extract_path = os.path.join(download_path, "extracted")

    os.makedirs(download_path, exist_ok=True)
    os.makedirs(extract_path, exist_ok=True)

    # Authenticate with Kaggle
    api = KaggleApi()
    api.authenticate()

    # Download dataset from Kaggle
    logging.info(f"Downloading Kaggle dataset: {dataset}")

    api.dataset_download_files(
        dataset,
        path=download_path,
        unzip=False
    )

    # Locate downloaded ZIP file
    zip_path = os.path.join(
        download_path,
        "book-recommendation-dataset.zip"
    )

    # Extract only Books.csv and Ratings.csv
    logging.info(f"Extracting required files from {zip_path}")

    required_files = ["Books.csv", "Ratings.csv"]

    with zipfile.ZipFile(zip_path, "r") as archive:
        available_files = archive.namelist()

        for filename in required_files:
            if filename not in available_files:
                raise FileNotFoundError(
                    f"{filename} not found in Kaggle dataset"
                )

            archive.extract(filename, extract_path)

    # Connect to S3
    s3_hook = S3Hook(aws_conn_id="aws_conn")

    # Upload Books.csv
    books_file = os.path.join(extract_path, "Books.csv")

    logging.info("Uploading Books.csv to S3")

    s3_hook.load_file(
        filename=books_file,
        key="raw/Books.csv",
        bucket_name="book-recommendation",
        replace=True
    )

    # Upload Ratings.csv
    ratings_file = os.path.join(extract_path, "Ratings.csv")

    logging.info("Uploading Ratings.csv to S3")

    s3_hook.load_file(
        filename=ratings_file,
        key="raw/Ratings.csv",
        bucket_name="book-recommendation",
        replace=True
    )

    logging.info("Successfully uploaded Books.csv and Ratings.csv")
