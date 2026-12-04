# Docker setup

This is a Docker add-on for the existing FastAPI book recommendation project.
Copy these files into the same project folder as `app.py`, `requirements.txt`,
and the `static/` directory.

## 1. Check the project layout

The project root should look similar to this:

```text
your-project/
├── app.py
├── requirements.txt
├── Dockerfile
├── docker-compose.yml
├── .dockerignore
├── .env
└── static/
    ├── index.html
    ├── style.css
    └── app.js
```

The Dockerfile expects the FastAPI application object to be named `app` in
`app.py` (`app = FastAPI(...)`).

## 2. Make sure dependencies are listed

Your `requirements.txt` should include the packages your app uses. At minimum,
for the described FastAPI proxy, that commonly includes:

```text
fastapi
httpx
python-dotenv
```

Keep any other dependencies already required by your project. Uvicorn is
installed by the Dockerfile.

## 3. Configure environment variables

Create `.env` in the project root and copy in the same Databricks settings
that already work when running locally. Use the exact variable names expected
by your `app.py`.

Do not commit `.env` to source control or copy it into the Docker image.
The example file is only a template; it does not contain real credentials.

## 4. Build and start

Run these commands from the project root:

```bash
docker compose up --build
```

Then open:

http://localhost:8000

To run it in the background:

```bash
docker compose up --build -d
```

To view logs:

```bash
docker compose logs -f
```

To stop it:

```bash
docker compose down
```

## Notes

- The container listens on port 8000 and maps it to port 8000 on your computer.
- Databricks credentials are supplied at runtime through `.env`.
- The browser calls the local FastAPI server; the Databricks OAuth secret stays
  on the server side.
- If your app uses a different FastAPI module/object name, update the final
  `CMD` line in the Dockerfile accordingly.
