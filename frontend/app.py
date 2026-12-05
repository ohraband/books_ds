import os
import time
from pathlib import Path
from typing import Any

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
load_dotenv(BASE_DIR / ".env")

app = FastAPI(title="Book Match", version="1.0.0")
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

DATABRICKS_APP_URL = os.getenv("DATABRICKS_APP_URL", "").rstrip("/")
DATABRICKS_HOST = os.getenv("DATABRICKS_HOST", "").rstrip("/")
DATABRICKS_CLIENT_ID = os.getenv("DATABRICKS_CLIENT_ID", "")
DATABRICKS_CLIENT_SECRET = os.getenv("DATABRICKS_CLIENT_SECRET", "")
LOCAL_API_URL = os.getenv("LOCAL_API_URL", "").rstrip("/")

_token: str | None = None
_token_expires_at = 0.0


@app.get("/", include_in_schema=False)
async def home():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/debug-config")
async def debug_config():
    return {
        "DATABRICKS_HOST_set": bool(DATABRICKS_HOST),
        "DATABRICKS_APP_URL_set": bool(DATABRICKS_APP_URL),
        "DATABRICKS_CLIENT_ID_set": bool(DATABRICKS_CLIENT_ID),
        "DATABRICKS_CLIENT_SECRET_set": bool(DATABRICKS_CLIENT_SECRET),
        "LOCAL_API_URL_set": bool(LOCAL_API_URL),
        "mode": "local" if LOCAL_API_URL else "databricks",
    }


async def get_access_token() -> str:
    global _token, _token_expires_at
    if _token and time.time() < _token_expires_at - 60:
        return _token

    if not all((DATABRICKS_HOST, DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET)):
        raise HTTPException(
            status_code=500,
            detail="Databricks OAuth configuration is incomplete. Check your .env file.",
        )

    try:
        async with httpx.AsyncClient(timeout=20) as client:
            response = await client.post(
                f"{DATABRICKS_HOST}/oidc/v1/token",
                data={
                    "grant_type": "client_credentials",
                    "client_id": DATABRICKS_CLIENT_ID,
                    "client_secret": DATABRICKS_CLIENT_SECRET,
                    "scope": "all-apis",
                },
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )
            response.raise_for_status()
            data = response.json()
            _token = data["access_token"]
            _token_expires_at = time.time() + int(data.get("expires_in", 3600))
            return _token
    except httpx.HTTPStatusError as exc:
        _token = None
        _token_expires_at = 0.0
        raise HTTPException(
            status_code=502,
            detail={"stage": "oauth", "status": exc.response.status_code,
                    "response": exc.response.text[:1000]},
        ) from exc
    except (httpx.RequestError, ValueError, KeyError, TypeError) as exc:
        _token = None
        _token_expires_at = 0.0
        raise HTTPException(status_code=502, detail=f"Databricks OAuth failed: {exc}") from exc


async def upstream() -> tuple[str, dict[str, str]]:
    if LOCAL_API_URL:
        return LOCAL_API_URL, {}
    if not DATABRICKS_APP_URL:
        raise HTTPException(status_code=500, detail="DATABRICKS_APP_URL is not configured.")
    token = await get_access_token()
    return DATABRICKS_APP_URL, {"Authorization": f"Bearer {token}"}


async def call_recommender(path: str, params: dict[str, Any] | None = None):
    base_url, headers = await upstream()
    try:
        async with httpx.AsyncClient(timeout=90) as client:
            response = await client.get(
                f"{base_url}{path}", params=params or {}, headers=headers
            )
    except httpx.TimeoutException as exc:
        raise HTTPException(status_code=504, detail="The recommender request timed out.") from exc
    except httpx.RequestError as exc:
        raise HTTPException(status_code=502, detail=f"Could not connect to recommender: {exc}") from exc

    try:
        payload = response.json()
    except ValueError:
        payload = {"message": "Recommender returned a non-JSON response.",
                   "response": response.text[:1000]}

    if response.is_error:
        detail = payload.get("detail", payload) if isinstance(payload, dict) else payload
        raise HTTPException(status_code=response.status_code, detail=detail)
    return payload


@app.get("/api/health")
async def health():
    configured = bool(LOCAL_API_URL or (DATABRICKS_APP_URL and DATABRICKS_HOST
                     and DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET))
    if not configured:
        return {"ok": False, "configured": False, "recommender": None}
    try:
        result = await call_recommender("/health")
        return {"ok": True, "configured": True, "recommender": result}
    except HTTPException as exc:
        return {"ok": False, "configured": True,
                "recommender": {"status": exc.status_code, "detail": exc.detail}}


@app.get("/api/recommend")
async def recommend(
    title: str = Query(..., min_length=1),
    author: str | None = None,
    top_n: int = Query(10, ge=0, le=100),
    min_raters: int = Query(8, ge=0),
    direction: str = Query("both", pattern="^(both|top|worst)$"),
    fresh: bool = False,
):
    params: dict[str, Any] = {
        "title": title, "top_n": top_n, "min_raters": min_raters,
        "direction": direction, "fresh": str(fresh).lower(),
    }
    if author:
        params["author"] = author
    return await call_recommender("/recommend", params)


@app.get("/api/works")
async def works(
    title: str = "",
    author: str | None = None,
    limit: int = Query(10, ge=1, le=100),
):
    params: dict[str, Any] = {"title": title, "limit": limit}
    if author:
        params["author"] = author
    return await call_recommender("/works", params)
