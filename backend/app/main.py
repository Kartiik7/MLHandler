from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.exceptions import RequestValidationError

from app.core.logger import get_logger
from app.core.config import ALLOWED_ORIGINS, REDIS_URL
from app.core.config import REDIS_HEALTH_TIMEOUT_SECONDS
from app.celery_app import celery_app
from app.api.routes import router

logger = get_logger("app.main")

app = FastAPI(title="MLHandler API")

app.add_middleware(
	CORSMiddleware,
	allow_origins=ALLOWED_ORIGINS,
	allow_credentials=True,
	allow_methods=["*"],
	allow_headers=["*"],
)
app.include_router(router)


@app.on_event("startup")
async def _on_startup() -> None:
	logger.info("MLHandler application starting up")


@app.on_event("shutdown")
async def _on_shutdown() -> None:
	logger.info("MLHandler application shutting down")


@app.exception_handler(Exception)
async def _global_exception_handler(request: Request, exc: Exception):
	logger.exception(
		"Unhandled request exception",
		extra={"task_id": request.path_params.get("task_id"), "method": request.method, "path": request.url.path},
	)
	return JSONResponse({"error": "Internal server error", "detail": "Internal server error"}, status_code=500)


@app.exception_handler(HTTPException)
async def _http_exception_handler(request: Request, exc: HTTPException):
	message = str(exc.detail)
	return JSONResponse(
		{"error": message, "detail": exc.detail},
		status_code=exc.status_code,
		headers=exc.headers,
	)


@app.exception_handler(RequestValidationError)
async def _request_validation_exception_handler(request: Request, exc: RequestValidationError):
	message = "Request validation failed"
	return JSONResponse(
		{"error": message, "detail": exc.errors()},
		status_code=422,
	)


@app.get("/health", tags=["health"])
async def health() -> dict:
	"""Readiness check for Redis and at least one responsive Celery worker."""
	import redis

	redis_ok = False
	workers: dict[str, Any] = {}
	try:
		client = redis.Redis.from_url(REDIS_URL, socket_timeout=REDIS_HEALTH_TIMEOUT_SECONDS)
		redis_ok = bool(client.ping()) if client is not None else False
	except (redis.RedisError, OSError):
		redis_ok = False
	try:
		workers = celery_app.control.inspect(timeout=REDIS_HEALTH_TIMEOUT_SECONDS).ping() or {}
	except (redis.RedisError, OSError, TimeoutError):
		workers = {}
	healthy = redis_ok and bool(workers)
	return {
		"status": "ok" if healthy else "degraded",
		"redis": "ok" if redis_ok else "unavailable",
		"workers": sorted(workers),
	}
