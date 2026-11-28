"""HTTP application assembly, safe error responses and health endpoints."""
import asyncio
import json

import asyncpg
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from iot_lab import catalog_routes, db, history_routes, schema, session_routes
from iot_lab.http_support import ApiError

app = FastAPI(title="IoT QA lab", version="5", docs_url=None, redoc_url=None, openapi_url=None)
READY_ERRORS = (*db.TRANSIENT_DB, asyncpg.UndefinedTableError, RuntimeError)


@app.middleware("http")
async def safe_errors(request, call_next):
    try:
        return await call_next(request)
    except Exception as exc:
        # Do not let driver exceptions print SQL parameters, credentials or request bodies.
        print(json.dumps({"code": "api_application_error", "error_type": type(exc).__name__}),
              flush=True)
        return JSONResponse(status_code=500, content={"error": {"code": "internal_error"}})


@app.exception_handler(ApiError)
async def api_error(_request, exc):
    return JSONResponse(status_code=exc.status, content={"error": {"code": exc.code}},
                        headers={"WWW-Authenticate": "Bearer"} if exc.status == 401 else {})


@app.exception_handler(RequestValidationError)
async def validation_error(_request, exc):
    # Never echo login passwords, tokens or arbitrary body inputs in validation diagnostics.
    if all(error["loc"][0] == "path" for error in exc.errors()):
        return JSONResponse(status_code=422, content={"detail": [
            {"loc": list(error["loc"]), "type": error["type"], "msg": "Invalid UUID"}
            for error in exc.errors()
        ]})
    return JSONResponse(status_code=422, content={"error": {"code": "validation_error"}})


async def unavailable(_request=None, _exc=None):
    return JSONResponse(status_code=503, content={"error": {"code": "database_unavailable"}})


for error_type in db.TRANSIENT_DB:
    app.add_exception_handler(error_type, unavailable)


@app.get("/healthz")
async def health():
    return {"status": "ok"}


@app.get("/readyz")
async def ready():
    conn = None
    try:
        async with asyncio.timeout(3):
            conn = await db.connect()
            await schema.schema_ready(conn)
        return {"status": "ready"}
    except READY_ERRORS:
        return await unavailable()
    finally:
        if conn is not None:
            await db.close(conn)


app.include_router(session_routes.router)
app.include_router(catalog_routes.router)
app.include_router(history_routes.router)
