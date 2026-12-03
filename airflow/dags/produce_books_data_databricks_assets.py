
# import logging
# import os
# import zipfile
# import shutil
# from urllib.parse import quote

# from airflow.sdk import Asset, asset


# # ============================================================
# # CONFIGURATION
# # ============================================================

# DATASET = "arashnic/book-recommendation-dataset"

# DOWNLOAD_PATH = "/tmp/book-recommendation"
# EXTRACT_PATH = os.path.join(DOWNLOAD_PATH, "extracted")

# # CHANGE THIS TO YOUR UNITY CATALOG VOLUME
# VOLUME_PATH = "/Volumes/data_books_ds/default/books_volume"

# FILES_TO_UPLOAD = [
#     "Books.csv",
#     "Ratings.csv",
# ]


# # ============================================================
# # AIRFLOW ASSETS
# # ============================================================

# books_asset = Asset(
#     "databricks://book-recommendation/Books.csv"
# )

# ratings_asset = Asset(
#     "databricks://book-recommendation/Ratings.csv"
# )


# # ============================================================
# # DAG
# # ============================================================

# @asset.multi(
#     schedule="@daily",
#     outlets=[books_asset, ratings_asset],
# )
# def produce_book_data_assets():

#     import requests

#     from airflow.sdk.bases.hook import BaseHook
#     from airflow.exceptions import AirflowNotFoundException

#     print("\n" + "=" * 70, flush=True)
#     print("BOOK RECOMMENDATION PIPELINE STARTED", flush=True)
#     print("=" * 70, flush=True)

#     # --------------------------------------------------------
#     # 1. RETRIEVE KAGGLE CONNECTION
#     # --------------------------------------------------------

#     print("\n[1/7] RETRIEVING KAGGLE CONNECTION", flush=True)

#     try:
#         kaggle_conn = BaseHook.get_connection("kaggle_conn")

#         if not kaggle_conn.login or not kaggle_conn.password:
#             raise ValueError("Kaggle username or API key is missing")

#         print("SUCCESS: Kaggle connection found", flush=True)

#     except Exception as exc:
#         print(f"KAGGLE CONNECTION ERROR: {exc}", flush=True)
#         raise

#     # --------------------------------------------------------
#     # 2. RETRIEVE DATABRICKS CONNECTION
#     # --------------------------------------------------------

#     print("\n[2/7] RETRIEVING DATABRICKS CONNECTION", flush=True)

#     try:
#         databricks_conn = BaseHook.get_connection("databricks_conn")

#         databricks_host = (databricks_conn.host or "").strip().rstrip("/")
#         databricks_token = databricks_conn.password

#         if not databricks_host:
#             raise ValueError("Databricks connection host is missing")

#         if not databricks_token:
#             raise ValueError("Databricks access token is missing")

#         if not databricks_host.startswith("https://"):
#             databricks_host = "https://" + databricks_host

#         print("SUCCESS: Databricks connection found", flush=True)
#         print(f"Workspace host: {databricks_host}", flush=True)
#         print("Access token: configured (hidden)", flush=True)

#     except Exception as exc:
#         print(f"DATABRICKS CONNECTION ERROR: {exc}", flush=True)
#         raise

#     # --------------------------------------------------------
#     # 3. AUTHENTICATE WITH KAGGLE
#     # --------------------------------------------------------

#     print("\n[3/7] AUTHENTICATING WITH KAGGLE", flush=True)

#     os.environ["KAGGLE_USERNAME"] = kaggle_conn.login
#     os.environ["KAGGLE_KEY"] = kaggle_conn.password

#     from kaggle.api.kaggle_api_extended import KaggleApi

#     api = KaggleApi()
#     api.authenticate()

#     print("SUCCESS: Kaggle authentication completed", flush=True)

#     # --------------------------------------------------------
#     # 4. DOWNLOAD DATASET
#     # --------------------------------------------------------

#     print("\n[4/7] DOWNLOADING KAGGLE DATASET", flush=True)

#     os.makedirs(DOWNLOAD_PATH, exist_ok=True)
#     os.makedirs(EXTRACT_PATH, exist_ok=True)

#     zip_path = os.path.join(
#         DOWNLOAD_PATH,
#         "book-recommendation-dataset.zip",
#     )

#     if os.path.exists(zip_path):
#         os.remove(zip_path)

#     print(f"Dataset: {DATASET}", flush=True)

#     api.dataset_download_files(
#         DATASET,
#         path=DOWNLOAD_PATH,
#         unzip=False,
#     )

#     if not os.path.isfile(zip_path):
#         raise FileNotFoundError(
#             f"Dataset ZIP not found: {zip_path}"
#         )

#     print(
#         f"Download completed: {os.path.getsize(zip_path)} bytes",
#         flush=True,
#     )

#     # --------------------------------------------------------
#     # 5. EXTRACT REQUIRED CSV FILES
#     # --------------------------------------------------------

#     print("\n[5/7] EXTRACTING CSV FILES", flush=True)

#     with zipfile.ZipFile(zip_path, "r") as archive:

#         available_files = archive.namelist()

#         for filename in FILES_TO_UPLOAD:

#             # Support files stored inside subdirectories in the ZIP
#             matches = [
#                 name for name in available_files
#                 if name.split("/")[-1] == filename
#             ]

#             if not matches:
#                 raise FileNotFoundError(
#                     f"{filename} not found in Kaggle dataset"
#                 )

#             if len(matches) > 1:
#                 raise ValueError(
#                     f"Multiple files named {filename} found in dataset"
#                 )

#             source = matches[0]
#             destination = os.path.join(EXTRACT_PATH, filename)

#             print(f"Extracting: {source}", flush=True)

#             with archive.open(source) as src:
#                 with open(destination, "wb") as dst:
#                     shutil.copyfileobj(src, dst)

#             print(
#                 f"Extracted {filename}: "
#                 f"{os.path.getsize(destination)} bytes",
#                 flush=True,
#             )

#     # --------------------------------------------------------
#     # 6. UPLOAD FILES TO DATABRICKS VOLUME
#     # --------------------------------------------------------

#     print("\n[6/7] UPLOADING FILES TO DATABRICKS", flush=True)

#     print(f"Volume destination: {VOLUME_PATH}", flush=True)

#     headers = {
#         "Authorization": f"Bearer {databricks_token}",
#         "Content-Type": "application/octet-stream",
#     }

#     for filename in FILES_TO_UPLOAD:

#         local_path = os.path.join(EXTRACT_PATH, filename)
#         remote_path = f"{VOLUME_PATH.rstrip('/')}/{filename}"

#         if not os.path.isfile(local_path):
#             raise FileNotFoundError(local_path)

#         file_size = os.path.getsize(local_path)

#         print("\n" + "-" * 50, flush=True)
#         print(f"Uploading: {filename}", flush=True)
#         print(f"File size: {file_size} bytes", flush=True)
#         print(f"Destination: {remote_path}", flush=True)

#         # Files API 2.0 upload endpoint
#         encoded_path = quote(remote_path, safe="/")

#         upload_url = (
#             f"{databricks_host}/api/2.0/fs/files{encoded_path}"
#         )

#         with open(local_path, "rb") as file:

#             response = requests.put(
#                 upload_url,
#                 headers=headers,
#                 params={"overwrite": "true"},
#                 data=file,
#                 timeout=(30, 600),
#             )

#         if response.status_code != 204:
#             print(
#                 f"UPLOAD FAILED: HTTP {response.status_code}",
#                 flush=True,
#             )
#             print(f"Response: {response.text[:2000]}", flush=True)

#             response.raise_for_status()

#             raise RuntimeError(
#                 f"Unexpected upload status: {response.status_code}"
#             )

#         print(f"SUCCESS: {filename} uploaded", flush=True)

#     # --------------------------------------------------------
#     # 7. FINISH
#     # --------------------------------------------------------

#     print("\n[7/7] VERIFYING UPLOADS", flush=True)

#     for filename in FILES_TO_UPLOAD:

#         remote_path = f"{VOLUME_PATH.rstrip('/')}/{filename}"

#         print(f"Uploaded: {remote_path}", flush=True)

#     print("\n" + "=" * 70, flush=True)
#     print("PIPELINE COMPLETED SUCCESSFULLY", flush=True)
#     print("=" * 70, flush=True)


import time
from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="example_dag",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
)
def example_dag2():
    @task
    def hello_world():
        time.sleep(5)
        print("Hello world, from Airflow!")


    hello_world()


example_dag2()




