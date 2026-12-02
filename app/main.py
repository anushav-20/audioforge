import secrets
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text

from . import models  # noqa: F401
from .collector import HTTP_LATENCY, HTTP_REQUESTS, registry
from .config import get_settings
from .db import create_all, get_engine
from .routers import batches, datasets, items, stats


@asynccontextmanager
async def lifespan(app: FastAPI):
    if get_settings().env != "production":
        create_all()  # production: run `python -m app.migrate` once
    yield
    get_engine().dispose()


def create_app() -> FastAPI:
    app = FastAPI(title="AudioForge API", version="1.0.0", lifespan=lifespan,
                  description="Collect, validate, process and version large audio datasets.")

    @app.middleware("http")
    async def observe(request: Request, call_next):
        started = time.perf_counter()
        response = await call_next(request)
        route = getattr(request.scope.get("route"), "path", "unmatched")
        HTTP_REQUESTS.labels(request.method, route, str(response.status_code)).inc()
        HTTP_LATENCY.labels(route).observe(time.perf_counter() - started)
        response.headers["X-Content-Type-Options"] = "nosniff"
        return response

    @app.exception_handler(HTTPException)
    async def http_error(_: Request, exc: HTTPException):
        detail = exc.detail if isinstance(exc.detail, dict) else {"code": "error", "message": str(exc.detail)}
        return JSONResponse({"error": detail}, status_code=exc.status_code)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_: Request, exc: RequestValidationError):
        fields = [{"field": ".".join(str(p) for p in e["loc"][1:]), "message": e["msg"]} for e in exc.errors()]
        return JSONResponse({"error": {"code": "validation_error", "message": "Invalid request", "fields": fields}}, status_code=422)

    @app.get("/health")
    def health():
        from .db import session_scope

        with session_scope() as db:
            db.execute(text("SELECT 1"))
        return {"status": "ok"}

    @app.get("/metrics", include_in_schema=False)
    def metrics(request: Request):
        token = get_settings().metrics_token
        if token and not secrets.compare_digest(request.headers.get("authorization", ""), f"Bearer {token}"):
            return Response(status_code=401)
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    for r in (batches.router, items.router, datasets.router, stats.router):
        app.include_router(r)
    return app


app = create_app()
