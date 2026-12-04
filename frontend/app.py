
import os
import time
from typing import Any

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

# Load environment variables from .env
load_dotenv()

app = FastAPI(title="Book Recommendation Web")

app.mount(
    "/static",
    StaticFiles(directory="static"),
    name="static"
)

# Configuration
DATABRICKS_APP_URL = os.getenv(
    "DATABRICKS_APP_URL", ""
).rstrip("/")

DATABRICKS_HOST = os.getenv(
    "DATABRICKS_HOST", ""
).rstrip("/")

DATABRICKS_CLIENT_ID = os.getenv(
    "DATABRICKS_CLIENT_ID", ""
)

DATABRICKS_CLIENT_SECRET = os.getenv(
    "DATABRICKS_CLIENT_SECRET", ""
)

LOCAL_API_URL = os.getenv(
    "LOCAL_API_URL", ""
).rstrip("/")

# OAuth cache
_token = None
_token_expires_at = 0


@app.get("/")
async def home():
    return FileResponse("static/index.html")


@app.get("/api/debug-config")
async def debug_config():
    """Show which environment variables are loaded."""
    return {
        "DATABRICKS_HOST_set": bool(DATABRICKS_HOST),
        "DATABRICKS_HOST_value": DATABRICKS_HOST or "NOT SET",
        "DATABRICKS_APP_URL_set": bool(DATABRICKS_APP_URL),
        "DATABRICKS_CLIENT_ID_set": bool(DATABRICKS_CLIENT_ID),
        "DATABRICKS_CLIENT_SECRET_set": bool(
            DATABRICKS_CLIENT_SECRET
        ),
        "LOCAL_API_URL": LOCAL_API_URL or "NOT SET",
    }


@app.get("/api/health")
async def health():
    return {
        "ok": True,
        "configured": bool(
            LOCAL_API_URL or (
                DATABRICKS_APP_URL
                and DATABRICKS_HOST
                and DATABRICKS_CLIENT_ID
                and DATABRICKS_CLIENT_SECRET
            )
        )
    }


async def get_access_token() -> str:
    """Retrieve and cache Databricks OAuth M2M token."""

    global _token, _token_expires_at

    if _token and time.time() < _token_expires_at - 60:
        return _token

    if not all([
        DATABRICKS_HOST,
        DATABRICKS_CLIENT_ID,
        DATABRICKS_CLIENT_SECRET
    ]):
        raise HTTPException(
            status_code=500,
            detail="Databricks OAuth configuration is incomplete."
        )

    token_url = f"{DATABRICKS_HOST}/oidc/v1/token"

    async with httpx.AsyncClient(timeout=20) as client:
        response = await client.post(
            token_url,
            data={
                "grant_type": "client_credentials",
                "client_id": DATABRICKS_CLIENT_ID,
                "client_secret": DATABRICKS_CLIENT_SECRET,
                "scope": "all-apis",
            },
            headers={
                "Content-Type": "application/x-www-form-urlencoded"
            }
        )

    if response.is_error:
        print("OAUTH STATUS:", response.status_code)
        print("OAUTH RESPONSE:", response.text[:2000])

        raise HTTPException(
            status_code=502,
            detail={
                "stage": "oauth",
                "status": response.status_code,
                "response": response.text[:2000]
            }
        )

    try:
        data = response.json()
        _token = data["access_token"]
        _token_expires_at = (
            time.time() + int(data.get("expires_in", 3600))
        )
        return _token

    except Exception as e:
        raise HTTPException(
            status_code=502,
            detail=f"Could not parse OAuth response: {str(e)}"
        )


async def call_recommender(
    path: str,
    params: dict[str, Any]
):
    """Call local recommender or deployed Databricks App."""

    if LOCAL_API_URL:
        base_url = LOCAL_API_URL
        headers = {}

    else:
        if not DATABRICKS_APP_URL:
            raise HTTPException(
                status_code=500,
                detail="DATABRICKS_APP_URL is not configured."
            )

        base_url = DATABRICKS_APP_URL

        token = await get_access_token()

        headers = {
            "Authorization": f"Bearer {token}"
        }

    request_url = f"{base_url}{path}"

    print("REQUESTING:", request_url)
    print("PARAMETERS:", params)

    try:
        async with httpx.AsyncClient(timeout=90) as client:
            response = await client.get(
                request_url,
                params=params,
                headers=headers
            )

    except httpx.RequestError as e:
        print("CONNECTION ERROR:", str(e))

        raise HTTPException(
            status_code=502,
            detail=f"Could not connect to recommender: {str(e)}"
        )

    print("DATABRICKS STATUS:", response.status_code)
    print("DATABRICKS RESPONSE:", response.text[:3000])

    if response.is_error:
        raise HTTPException(
            status_code=response.status_code,
            detail={
                "stage": "recommender",
                "databricks_status": response.status_code,
                "databricks_response": response.text[:3000]
            }
        )

    try:
        return response.json()

    except Exception:
        raise HTTPException(
            status_code=502,
            detail={
                "stage": "response_parsing",
                "message": "Recommender returned non-JSON response.",
                "status": response.status_code,
                "response": response.text[:1500]
            }
        )


@app.get("/api/recommend")
async def recommend(
    title: str = Query(..., min_length=1),
    author: str | None = None,
    top_n: int = 10,
    min_raters: int = 8,
    direction: str = "both"
):
    return await call_recommender(
        "/recommend",
        {
            "title": title,
            "author": author,
            "top_n": top_n,
            "min_raters": min_raters,
            "direction": direction
        }
    )


@app.get("/api/works")
async def works(
    title: str = "",
    author: str | None = None,
    limit: int = 10
):
    return await call_recommender(
        "/works",
        {
            "title": title,
            "author": author,
            "limit": limit
        }
    )
