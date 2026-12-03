import logging
import os
import zipfile

from airflow.sdk import Asset, asset


# S3 configuration
BUCKET_NAME = "books-files-807935247753-eu-north-1-an"

# Airflow assets
books_asset = Asset(
    f"s3://{BUCKET_NAME}/raw/Books.csv"
)

ratings_asset = Asset(
    f"s3://{BUCKET_NAME}/raw/Ratings.csv"
)


@asset.multi(
    schedule="@daily",
    outlets=[books_asset, ratings_asset],
)
def produce_book_data_assets():

    # Imports inside the task to avoid DAG parsing side effects
    from airflow.sdk.bases.hook import BaseHook
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from kaggle.api.kaggle_api_extended import KaggleApi

    # --------------------------------------------------
    # 1. Retrieve Kaggle credentials from Airflow
    # --------------------------------------------------

    logging.info("Retrieving Kaggle credentials")

    kaggle_conn = BaseHook.get_connection("kaggle_conn")

    if not kaggle_conn.login or not kaggle_conn.password:
        raise ValueError(
            "Kaggle connection must contain a username and API key"
        )

    # Configure Kaggle authentication
    os.environ["KAGGLE_USERNAME"] = kaggle_conn.login
    os.environ["KAGGLE_KEY"] = kaggle_conn.password

    # --------------------------------------------------
    # 2. Authenticate with Kaggle
    # --------------------------------------------------

    api = KaggleApi()
    api.authenticate()

    logging.info("Successfully authenticated with Kaggle")

    # --------------------------------------------------
    # 3. Download dataset
    # --------------------------------------------------

    dataset = "arashnic/book-recommendation-dataset"

    download_path = "/tmp/book-recommendation"
    extract_path = os.path.join(download_path, "extracted")

    os.makedirs(download_path, exist_ok=True)
    os.makedirs(extract_path, exist_ok=True)

    logging.info("Downloading Kaggle dataset: %s", dataset)

    api.dataset_download_files(
        dataset,
        path=download_path,
        unzip=False,
    )

    zip_path = os.path.join(
        download_path,
        "book-recommendation-dataset.zip",
    )

    if not os.path.isfile(zip_path):
        raise FileNotFoundError(
            f"Kaggle download did not produce expected file: {zip_path}"
        )

    # --------------------------------------------------
    # 4. Extract required CSV files
    # --------------------------------------------------

    required_files = ["Books.csv", "Ratings.csv"]

    logging.info("Extracting required files from %s", zip_path)

    with zipfile.ZipFile(zip_path, "r") as archive:

        available_files = archive.namelist()

        for filename in required_files:

            if filename not in available_files:
                raise FileNotFoundError(
                    f"{filename} not found in Kaggle dataset"
                )

            archive.extract(filename, extract_path)

    logging.info("Successfully extracted CSV files")

    # --------------------------------------------------
    # 5. Connect to AWS S3
    # --------------------------------------------------

    s3_hook = S3Hook(aws_conn_id="aws_conn")

    # --------------------------------------------------
    # 6. Upload Books.csv
    # --------------------------------------------------

    books_file = os.path.join(extract_path, "Books.csv")

    logging.info("Uploading Books.csv to S3")

    s3_hook.load_file(
        filename=books_file,
        key="raw/Books.csv",
        bucket_name=BUCKET_NAME,
        replace=True,
    )

    # --------------------------------------------------
    # 7. Upload Ratings.csv
    # --------------------------------------------------

    ratings_file = os.path.join(extract_path, "Ratings.csv")

    logging.info("Uploading Ratings.csv to S3")

    s3_hook.load_file(
        filename=ratings_file,
        key="raw/Ratings.csv",
        bucket_name=BUCKET_NAME,
        replace=True,
    )

    logging.info(
        "Successfully uploaded Books.csv and Ratings.csv to s3://%s/raw/",
        BUCKET_NAME,
    )
