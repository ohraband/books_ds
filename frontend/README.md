# Book Match

FastAPI web frontend and authenticated proxy for the separate Pearson-correlation recommender API.

## Run locally

1. Create a virtual environment and install dependencies:
   `python -m venv .venv`
   `source .venv/bin/activate` (Windows: `.venv\\Scripts\\activate`)
   `pip install -r requirements.txt`
2. Copy `.env.example` to `.env` and set `LOCAL_API_URL` to the URL of the recommender service.
3. Start this web app: `uvicorn app:app --reload --port 8000`
4. Open `http://127.0.0.1:8000`.

The recommender service must expose `/health`, `/recommend`, and `/works` with the response contract described in the project brief. This repository is the UI/proxy layer; it does not contain the Databricks gold-table query or Pearson-correlation engine.
