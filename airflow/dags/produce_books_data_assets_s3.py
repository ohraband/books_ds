import logging
import os
import zipfile

from airflow.sdk import Asset, asset


# ============================================================
# CONFIGURATION
# ============================================================

BUCKET_NAME = "books-files-807935247753-eu-north-1-an"

DATASET = "arashnic/book-recommendation-dataset"

DOWNLOAD_PATH = "/tmp/book-recommendation"
EXTRACT_PATH = os.path.join(DOWNLOAD_PATH, "extracted")

BOOKS_KEY = "raw/Books.csv"
RATINGS_KEY = "raw/Ratings.csv"


# ============================================================
# AIRFLOW ASSETS
# ============================================================

books_asset = Asset(f"s3://{BUCKET_NAME}/{BOOKS_KEY}")
ratings_asset = Asset(f"s3://{BUCKET_NAME}/{RATINGS_KEY}")


# ============================================================
# DAG
# ============================================================

@asset.multi(
    schedule="@daily",
    outlets=[books_asset, ratings_asset],
)
def produce_book_data_assets_s3():

    import airflow

    from airflow.sdk.bases.hook import BaseHook
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from airflow.exceptions import AirflowNotFoundException

    # --------------------------------------------------------
    # 0. START
    # --------------------------------------------------------

    print("\n" + "=" * 70, flush=True)
    print("BOOK RECOMMENDATION PIPELINE STARTED", flush=True)
    print("=" * 70, flush=True)

    logging.info("Pipeline started")
    logging.info("Airflow version: %s", airflow.__version__)

    print(f"Python executable: {os.sys.executable}", flush=True)
    print(f"Airflow home: {os.environ.get('AIRFLOW_HOME')}", flush=True)
    print(f"Airflow config: {os.environ.get('AIRFLOW_CONFIG')}", flush=True)

    # --------------------------------------------------------
    # 1. KAGGLE CONNECTION
    # --------------------------------------------------------

    print("\n[1/8] CHECKING KAGGLE CONNECTION", flush=True)

    try:
        kaggle_conn = BaseHook.get_connection("kaggle_conn")

        print("SUCCESS: kaggle_conn FOUND", flush=True)
        print(f"Connection ID: {kaggle_conn.conn_id}", flush=True)
        print(f"Connection type: {kaggle_conn.conn_type}", flush=True)
        print(f"Username present: {bool(kaggle_conn.login)}", flush=True)
        print(f"Password present: {bool(kaggle_conn.password)}", flush=True)

    except AirflowNotFoundException as exc:

        print("ERROR: kaggle_conn NOT FOUND", flush=True)
        print(f"Exception: {exc}", flush=True)

        print(
            "Check whether the task and Airflow UI use the same metadata database.",
            flush=True,
        )

        raise

    except Exception as exc:

        print("UNEXPECTED ERROR RETRIEVING KAGGLE CONNECTION", flush=True)
        print(f"Error type: {type(exc).__name__}", flush=True)
        print(f"Error: {exc}", flush=True)

        raise

    if not kaggle_conn.login or not kaggle_conn.password:
        raise ValueError(
            "Kaggle connection exists but username or API key is missing"
        )

    # --------------------------------------------------------
    # 2. KAGGLE AUTHENTICATION
    # --------------------------------------------------------

    print("\n[2/8] CONFIGURING KAGGLE AUTHENTICATION", flush=True)

    os.environ["KAGGLE_USERNAME"] = kaggle_conn.login
    os.environ["KAGGLE_KEY"] = kaggle_conn.password

    print("KAGGLE_USERNAME configured", flush=True)
    print("KAGGLE_KEY configured (value hidden)", flush=True)

    print("Importing Kaggle API...", flush=True)

    from kaggle.api.kaggle_api_extended import KaggleApi

    print("Creating Kaggle API client...", flush=True)

    api = KaggleApi()

    print("Authenticating with Kaggle...", flush=True)

    api.authenticate()

    print("SUCCESS: Kaggle authentication completed", flush=True)

    # --------------------------------------------------------
    # 3. PREPARE DOWNLOAD DIRECTORIES
    # --------------------------------------------------------

    print("\n[3/8] PREPARING DOWNLOAD DIRECTORIES", flush=True)

    print(f"Download path: {DOWNLOAD_PATH}", flush=True)
    print(f"Extraction path: {EXTRACT_PATH}", flush=True)

    os.makedirs(DOWNLOAD_PATH, exist_ok=True)
    os.makedirs(EXTRACT_PATH, exist_ok=True)

    print("Directories created or already exist", flush=True)

    # --------------------------------------------------------
    # 4. DOWNLOAD DATASET
    # --------------------------------------------------------

    print("\n[4/8] DOWNLOADING KAGGLE DATASET", flush=True)

    print(f"Dataset: {DATASET}", flush=True)

    zip_path = os.path.join(
        DOWNLOAD_PATH,
        "book-recommendation-dataset.zip",
    )

    if os.path.exists(zip_path):
        print("Removing previous ZIP file", flush=True)
        os.remove(zip_path)

    api.dataset_download_files(
        DATASET,
        path=DOWNLOAD_PATH,
        unzip=False,
    )

    print("Kaggle download command completed", flush=True)

    if not os.path.isfile(zip_path):
        raise FileNotFoundError(
            f"Expected ZIP file not found: {zip_path}"
        )

    print(f"ZIP file found: {zip_path}", flush=True)
    print(f"ZIP size: {os.path.getsize(zip_path)} bytes", flush=True)

    # --------------------------------------------------------
    # 5. EXTRACT CSV FILES
    # --------------------------------------------------------

    print("\n[5/8] EXTRACTING CSV FILES", flush=True)

    required_files = [
        "Books.csv",
        "Ratings.csv",
    ]

    with zipfile.ZipFile(zip_path, "r") as archive:

        available_files = archive.namelist()

        print("Files inside dataset:", flush=True)

        for filename in available_files:
            print(f" - {filename}", flush=True)

        for filename in required_files:

            if filename not in available_files:
                raise FileNotFoundError(
                    f"{filename} not found in Kaggle dataset"
                )

            print(f"Extracting {filename}...", flush=True)

            archive.extract(filename, EXTRACT_PATH)

            extracted_file = os.path.join(EXTRACT_PATH, filename)

            print(
                f"Extracted {filename}: "
                f"{os.path.getsize(extracted_file)} bytes",
                flush=True,
            )

    print("SUCCESS: Required CSV files extracted", flush=True)

    # --------------------------------------------------------
    # 6. CONNECT TO AWS S3
    # --------------------------------------------------------

    print("\n[6/8] CONNECTING TO AWS S3", flush=True)

    print("AWS connection ID: aws_conn", flush=True)
    print(f"S3 bucket: {BUCKET_NAME}", flush=True)

    s3_hook = S3Hook(aws_conn_id="aws_conn")

    print("SUCCESS: S3Hook initialized", flush=True)

    # --------------------------------------------------------
    # 7. UPLOAD BOOKS.CSV
    # --------------------------------------------------------

    print("\n[7/8] UPLOADING Books.csv", flush=True)

    books_file = os.path.join(EXTRACT_PATH, "Books.csv")

    if not os.path.isfile(books_file):
        raise FileNotFoundError(books_file)

    print(f"Local file: {books_file}", flush=True)
    print(f"S3 destination: s3://{BUCKET_NAME}/{BOOKS_KEY}", flush=True)

    s3_hook.load_file(
        filename=books_file,
        key=BOOKS_KEY,
        bucket_name=BUCKET_NAME,
        replace=True,
    )

    print("SUCCESS: Books.csv uploaded", flush=True)

    # --------------------------------------------------------
    # 8. UPLOAD RATINGS.CSV
    # --------------------------------------------------------

    print("\n[8/8] UPLOADING Ratings.csv", flush=True)

    ratings_file = os.path.join(EXTRACT_PATH, "Ratings.csv")

    if not os.path.isfile(ratings_file):
        raise FileNotFoundError(ratings_file)

    print(f"Local file: {ratings_file}", flush=True)
    print(f"S3 destination: s3://{BUCKET_NAME}/{RATINGS_KEY}", flush=True)

    s3_hook.load_file(
        filename=ratings_file,
        key=RATINGS_KEY,
        bucket_name=BUCKET_NAME,
        replace=True,
    )

    print("SUCCESS: Ratings.csv uploaded", flush=True)

    # --------------------------------------------------------
    # FINISH
    # --------------------------------------------------------

    print("\n" + "=" * 70, flush=True)
    print("PIPELINE COMPLETED SUCCESSFULLY", flush=True)
    print("=" * 70, flush=True)

    logging.info("Books.csv and Ratings.csv uploaded successfully")