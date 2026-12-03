import os
import zipfile
import shutil
from urllib.parse import quote

from airflow.sdk import Asset, Metadata, asset


# ============================================================
# CONFIGURATION
# ============================================================

DATASET = "arashnic/book-recommendation-dataset"

DOWNLOAD_PATH = "/tmp/book-recommendation"
EXTRACT_PATH = os.path.join(DOWNLOAD_PATH, "extracted")

# Databricks Workspace Host (bez https:// a bez lomky na konci)
DATABRICKS_HOST = "dbc-829dfba8-d128.cloud.databricks.com"

# Unity Catalog Volume
VOLUME_PATH = "/Volumes/data_books_ds/default/books_volume"

FILES_TO_UPLOAD = [
    "Books.csv",
    "Ratings.csv",
]


# ============================================================
# AIRFLOW ASSETS
# ============================================================

# Povinný formát pre Databricks provider:
# databricks://<host>/<catalog>/<schema>/<table> (všetko malými písmenami)
# Ak chcete trackovať priamo súbory vo Volume, použite:
# f"databricks://{DATABRICKS_HOST}/Volumes/data_books_ds/default/books_volume/Books.csv"

books_asset = Asset(
    f"databricks://{DATABRICKS_HOST}/data_books_ds/default/books"
)

ratings_asset = Asset(
    f"databricks://{DATABRICKS_HOST}/data_books_ds/default/ratings"
)


# ============================================================
# DAG
# ============================================================

@asset.multi(
    schedule="@daily",
    outlets=[books_asset, ratings_asset],
)
def produce_book_data_assets_databricks():

    import requests

    from airflow.sdk.bases.hook import BaseHook
    from kaggle.api.kaggle_api_extended import KaggleApi

    print("\n" + "=" * 70, flush=True)
    print("BOOK RECOMMENDATION PIPELINE STARTED", flush=True)
    print("=" * 70, flush=True)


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
    # 1. RETRIEVE KAGGLE CONNECTION
    # --------------------------------------------------------

    print("\n[1/7] RETRIEVING KAGGLE CONNECTION", flush=True)

    kaggle_conn = BaseHook.get_connection("kaggle_conn")

    if not kaggle_conn.login or not kaggle_conn.password:
        raise ValueError("Kaggle username or API key is missing")

    print("SUCCESS: Kaggle connection found", flush=True)

    # --------------------------------------------------------
    # 2. RETRIEVE DATABRICKS CONNECTION
    # --------------------------------------------------------

    print("\n[2/7] RETRIEVING DATABRICKS CONNECTION", flush=True)

    databricks_conn = BaseHook.get_connection("databricks_conn")

    databricks_host = (databricks_conn.host or "").strip().rstrip("/")
    databricks_token = databricks_conn.password

    if not databricks_host:
        raise ValueError("Databricks connection host is missing")

    if not databricks_token:
        raise ValueError("Databricks access token is missing")

    if not databricks_host.startswith("https://"):
        databricks_host = "https://" + databricks_host

    print("SUCCESS: Databricks connection found", flush=True)
    print(f"Workspace host: {databricks_host}", flush=True)

    # --------------------------------------------------------
    # 3. AUTHENTICATE WITH KAGGLE
    # --------------------------------------------------------

    print("\n[3/7] AUTHENTICATING WITH KAGGLE", flush=True)

    os.environ["KAGGLE_USERNAME"] = kaggle_conn.login
    os.environ["KAGGLE_KEY"] = kaggle_conn.password

    api = KaggleApi()
    api.authenticate()

    print("SUCCESS: Kaggle authentication completed", flush=True)

    # --------------------------------------------------------
    # 4. DOWNLOAD DATASET
    # --------------------------------------------------------

    print("\n[4/7] DOWNLOADING KAGGLE DATASET", flush=True)

    os.makedirs(DOWNLOAD_PATH, exist_ok=True)
    os.makedirs(EXTRACT_PATH, exist_ok=True)

    zip_path = os.path.join(
        DOWNLOAD_PATH,
        "book-recommendation-dataset.zip",
    )

    if os.path.exists(zip_path):
        os.remove(zip_path)

    for filename in FILES_TO_UPLOAD:
        old_file = os.path.join(EXTRACT_PATH, filename)
        if os.path.exists(old_file):
            os.remove(old_file)

    print(f"Dataset: {DATASET}", flush=True)

    api.dataset_download_files(
        DATASET,
        path=DOWNLOAD_PATH,
        unzip=False,
    )

    if not os.path.isfile(zip_path):
        raise FileNotFoundError(f"Dataset ZIP not found: {zip_path}")

    print(
        f"Download completed: {os.path.getsize(zip_path)} bytes",
        flush=True,
    )

    # --------------------------------------------------------
    # 5. EXTRACT REQUIRED CSV FILES
    # --------------------------------------------------------

    print("\n[5/7] EXTRACTING CSV FILES", flush=True)

    with zipfile.ZipFile(zip_path, "r") as archive:
        available_files = archive.namelist()

        for filename in FILES_TO_UPLOAD:
            matches = [
                name for name in available_files
                if name.split("/")[-1] == filename
                and not name.endswith("/")
            ]

            if not matches:
                raise FileNotFoundError(
                    f"{filename} not found in Kaggle dataset"
                )

            if len(matches) > 1:
                raise ValueError(
                    f"Multiple files named {filename} found in dataset"
                )

            source = matches[0]
            destination = os.path.join(EXTRACT_PATH, filename)

            print(f"Extracting: {source}", flush=True)

            with archive.open(source) as src, open(destination, "wb") as dst:
                shutil.copyfileobj(src, dst)

            print(
                f"Extracted {filename}: {os.path.getsize(destination)} bytes",
                flush=True,
            )

    # --------------------------------------------------------
    # 6. UPLOAD FILES TO DATABRICKS VOLUME
    # --------------------------------------------------------

    print("\n[6/7] UPLOADING FILES TO DATABRICKS", flush=True)
    print(f"Volume destination: {VOLUME_PATH}", flush=True)

    headers = {
        "Authorization": f"Bearer {databricks_token}",
        "Content-Type": "application/octet-stream",
    }

    uploaded_sizes = {}

    for filename in FILES_TO_UPLOAD:
        local_path = os.path.join(EXTRACT_PATH, filename)
        remote_path = f"{VOLUME_PATH.rstrip('/')}/{filename}"

        if not os.path.isfile(local_path):
            raise FileNotFoundError(local_path)

        file_size = os.path.getsize(local_path)
        uploaded_sizes[filename] = file_size

        print("\n" + "-" * 50, flush=True)
        print(f"Uploading: {filename}", flush=True)
        print(f"File size: {file_size} bytes", flush=True)
        print(f"Destination: {remote_path}", flush=True)

        encoded_path = quote(remote_path, safe="/")
        upload_url = f"{databricks_host}/api/2.0/fs/files{encoded_path}"

        with open(local_path, "rb") as file:
            response = requests.put(
                upload_url,
                headers=headers,
                params={"overwrite": "true"},
                data=file,
                timeout=(30, 600),
            )

        if response.status_code != 204:
            print(f"UPLOAD FAILED: HTTP {response.status_code}", flush=True)
            print(f"Response: {response.text[:2000]}", flush=True)
            response.raise_for_status()

        print(f"SUCCESS: {filename} uploaded", flush=True)

    # --------------------------------------------------------
    # 7. FINISH & EMIT ASSET EVENTS
    # --------------------------------------------------------

    print("\n[7/7] VERIFYING UPLOADS", flush=True)

    for filename in FILES_TO_UPLOAD:
        remote_path = f"{VOLUME_PATH.rstrip('/')}/{filename}"
        print(f"Uploaded: {remote_path}", flush=True)

    print("\n" + "=" * 70, flush=True)
    print("PIPELINE COMPLETED SUCCESSFULLY", flush=True)
    print("=" * 70, flush=True)

    # Emitovanie udalostí pre oba assety v @asset.multi
    yield Metadata(
        books_asset,
        {"volume_path": f"{VOLUME_PATH}/Books.csv", "bytes": uploaded_sizes["Books.csv"]},
    )
    yield Metadata(
        ratings_asset,
        {"volume_path": f"{VOLUME_PATH}/Ratings.csv", "bytes": uploaded_sizes["Ratings.csv"]},
    )
