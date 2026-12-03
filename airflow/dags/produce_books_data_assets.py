import logging
import os
import zipfile

from airflow.sdk import Asset, asset


BUCKET_NAME = "books-files-807935247753-eu-north-1-an"

books_asset = Asset(f"s3://{BUCKET_NAME}/raw/Books.csv")
ratings_asset = Asset(f"s3://{BUCKET_NAME}/raw/Ratings.csv")


@asset.multi(
    schedule="@daily",
    outlets=[books_asset, ratings_asset],
)
def produce_book_data_assets():

    import airflow
    from airflow.sdk.bases.hook import BaseHook
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from airflow.exceptions import AirflowNotFoundException
    from kaggle.api.kaggle_api_extended import KaggleApi

    print("\n" + "=" * 60)
    print("STARTING BOOK DATA ASSET PIPELINE")
    print("=" * 60)

    # --------------------------------------------------
    # 1. Airflow environment diagnostics
    # --------------------------------------------------

    print("\n[DEBUG 1] AIRFLOW ENVIRONMENT")

    print(f"Airflow version: {airflow.__version__}")
    print(f"Python executable: {os.sys.executable}")
    print(f"AIRFLOW_HOME: {os.environ.get('AIRFLOW_HOME')}")
    print(f"AIRFLOW_CONFIG: {os.environ.get('AIRFLOW_CONFIG')}")

    # --------------------------------------------------
    # 2. Check Kaggle connection
    # --------------------------------------------------

    print("\n[DEBUG 2] CHECKING KAGGLE CONNECTION")

    try:
        kaggle_conn = BaseHook.get_connection("kaggle_conn")

        print("SUCCESS: kaggle_conn was found")
        print(f"Connection ID: {kaggle_conn.conn_id}")
        print(f"Connection type: {kaggle_conn.conn_type}")
        print(f"Username exists: {bool(kaggle_conn.login)}")
        print(f"Password exists: {bool(kaggle_conn.password)}")

    except AirflowNotFoundException as exc:

        print("ERROR: kaggle_conn was NOT found")
        print(f"Exception: {exc}")

        raise

    except Exception as exc:

        print("UNEXPECTED CONNECTION ERROR")
        print(f"Exception type: {type(exc).__name__}")
        print(f"Exception: {exc}")

        raise

    if not kaggle_conn.login or not kaggle_conn.password:
        raise ValueError(
            "Kaggle connection exists but username or API key is missing"
        )

    # --------------------------------------------------
    # 3. Configure Kaggle authentication
    # --------------------------------------------------

    print("\n[DEBUG 3] CONFIGURING KAGGLE")

    os.environ["KAGGLE_USERNAME"] = kaggle_conn.login
    os.environ["KAGGLE_KEY"] = kaggle_conn.password

    print("KAGGLE_USERNAME configured:", bool(os.environ.get("KAGGLE_USERNAME")))
    print("KAGGLE_KEY configured:", bool(os.environ.get("KAGGLE_KEY")))

    # --------------------------------------------------
    # 4. Authenticate with Kaggle
    # --------------------------------------------------

    print("\n[DEBUG 4] KAGGLE AUTHENTICATION")

    api = KaggleApi()
    api.authenticate()

    print("SUCCESS: Kaggle authentication completed")

    # --------------------------------------------------
    # 5. Download dataset
    # --------------------------------------------------

    print("\n[DEBUG 5] DOWNLOADING DATASET")

    dataset = "arashnic/book-recommendation-dataset"

    download_path = "/tmp/book-recommendation"
    extract_path = os.path.join(download_path, "extracted")

    os.makedirs(download_path, exist_ok=True)
    os.makedirs(extract_path, exist_ok=True)

    print(f"Dataset: {dataset}")
    print(f"Download path: {download_path}")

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
            f"Expected ZIP file not found: {zip_path}"
        )

    print(f"Downloaded ZIP: {zip_path}")

    # --------------------------------------------------
    # 6. Extract CSV files
    # --------------------------------------------------

    print("\n[DEBUG 6] EXTRACTING CSV FILES")

    required_files = ["Books.csv", "Ratings.csv"]

    with zipfile.ZipFile(zip_path, "r") as archive:

        available_files = archive.namelist()

        print("Files in dataset:", available_files)

        for filename in required_files:

            if filename not in available_files:
                raise FileNotFoundError(
                    f"{filename} not found in Kaggle dataset"
                )

            archive.extract(filename, extract_path)

            print(f"Extracted: {filename}")

    # --------------------------------------------------
    # 7. Check AWS connection
    # --------------------------------------------------

    print("\n[DEBUG 7] CHECKING AWS CONNECTION")

    s3_hook = S3Hook(aws_conn_id="aws_conn")

    print("SUCCESS: S3Hook initialized")

    # --------------------------------------------------
    # 8. Upload Books.csv
    # --------------------------------------------------

    print("\n[DEBUG 8] UPLOADING BOOKS.CSV")

    books_file = os.path.join(extract_path, "Books.csv")

    print(f"Source: {books_file}")
    print(f"Destination bucket: {BUCKET_NAME}")

    s3_hook.load_file(
        filename=books_file,
        key="raw/Books.csv",
        bucket_name=BUCKET_NAME,
        replace=True,
    )

    print("SUCCESS: Books.csv uploaded")

    # --------------------------------------------------
    # 9. Upload Ratings.csv
    # --------------------------------------------------

    print("\n[DEBUG 9] UPLOADING RATINGS.CSV")

    ratings_file = os.path.join(extract_path, "Ratings.csv")

    print(f"Source: {ratings_file}")
    print(f"Destination bucket: {BUCKET_NAME}")

    s3_hook.load_file(
        filename=ratings_file,
        key="raw/Ratings.csv",
        bucket_name=BUCKET_NAME,
        replace=True,
    )

    print("SUCCESS: Ratings.csv uploaded")

    print("\n" + "=" * 60)
    print("PIPELINE COMPLETED SUCCESSFULLY")
    print("=" * 60)