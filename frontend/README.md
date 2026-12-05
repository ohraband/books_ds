# Book Match — local web UI for your Databricks recommender

docker compose up --build

A small responsive website with a FastAPI backend proxy. The browser calls only this local backend; Databricks OAuth credentials are never sent to frontend JavaScript.

## 1. Configure Databricks

1. Deploy your existing `book-rec-api` as a Databricks App (or point `LOCAL_API_URL` at a running local instance for development).
2. Create/use a service principal for this web UI and create an OAuth secret for it.
3. Grant that service principal permission to run the Databricks App (`CAN_RUN`). The app creator's default access does not automatically grant access to this service principal.
4. Set the App URL, workspace host, OAuth client ID and OAuth client secret in `.env` (copy `.env.example`).

The backend obtains an OAuth M2M access token from `<DATABRICKS_HOST>/oidc/v1/token`, caches it until shortly before expiry, and sends it as a Bearer token to the Databricks App.

## 2. Run locally

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\\Scripts\\activate
pip install -r requirements.txt
cp .env.example .env
# Edit .env with your values
set -a && source .env && set +a  # Windows PowerShell: use $env:NAME='value'
uvicorn app:app --reload --port 8000
```

Open http://127.0.0.1:8000.

### Local API-only testing

If your existing FastAPI recommender is running locally on port 8001, set:

```env
LOCAL_API_URL=http://127.0.0.1:8001
```

Then start this UI on port 8000. `LOCAL_API_URL` takes precedence over Databricks App settings.

## 3. API response shape

The UI expects `/recommend` to return a JSON object with a target/work object and result arrays. It recognizes common keys (`target`/`work`, `top`/`top_books`/`recommendations`, and `worst`/`worst_books`/`least_correlated`). If your existing API uses different JSON property names, adjust the small key lists in `static/app.js`.

## Security notes

- Never put a PAT, OAuth secret, or access token in `static/` or browser JavaScript.
- Keep `.env` out of source control; it is ignored by `.gitignore`.
- Restrict access to the Databricks App through app permissions. `CAN_RUN` is required for callers that invoke it.
- This is a local development scaffold, not a public internet gateway. Add user authentication and abuse controls before exposing it publicly.
