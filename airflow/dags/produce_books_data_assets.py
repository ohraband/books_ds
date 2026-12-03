import logging
import os
import zipfile

from airflow.sdk import Asset, asset
from airflow.hooks.base import BaseHook


books_asset = Asset("s3://books-files-807935247753-eu-north-1-an/raw/Books.csv")
ratings_asset = Asset("s3://books-files-807935247753-eu-north-1-an/raw/Ratings.csv")


@asset.multi(
    schedule="@daily",
    outlets=[books_asset, ratings_asset],
)
def produce_book_data_assets():

    from kaggle.api.kaggle_api_extended import KaggleApi
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook


    from airflow.hooks.base import BaseHook

    connections = BaseHook.get_connections("kaggle_conn")
    print(f"Found {len(connections)} Kaggle connections")
    # Retrieve Kaggle credentials from Airflow Connection
    kaggle_conn = BaseHook.get_connection("kaggle_conn")

    if not kaggle_conn.login or not kaggle_conn.password:
        raise ValueError(
            "Kaggle connection must contain a username and API key"
        )

    # Configure Kaggle authentication
    os.environ["KAGGLE_USERNAME"] = kaggle_conn.login
    os.environ["KAGGLE_KEY"] = kaggle_conn.password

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
    logging.info("Downloading Kaggle dataset: %s", dataset)

    api.dataset_download_files(
        dataset,
        path=download_path,
        unzip=False,
    )

    # Locate downloaded ZIP file
    zip_path = os.path.join(
        download_path,
        "book-recommendation-dataset.zip",
    )

    if not os.path.isfile(zip_path):
        raise FileNotFoundError(
            f"Kaggle download did not produce expected file: {zip_path}"
        )

    # Extract only Books.csv and Ratings.csv
    logging.info("Extracting required files from %s", zip_path)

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
        replace=True,
    )

    # Upload Ratings.csv
    ratings_file = os.path.join(extract_path, "Ratings.csv")

    logging.info("Uploading Ratings.csv to S3")

    s3_hook.load_file(
        filename=ratings_file,
        key="raw/Ratings.csv",
        bucket_name="book-recommendation",
        replace=True,
    )

    logging.info("Successfully uploaded Books.csv and Ratings.csv")
