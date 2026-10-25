"""Celery application instance for MLHandler.

Broker and result backend both use a local Redis instance.
The task module is registered via `include` so auto-discovery is not needed.
"""
import ssl
from celery import Celery
from app.core.config import (
    CLEANUP_INTERVAL_SECONDS,
    CELERY_RESULT_EXPIRES_SECONDS,
    REDIS_URL,
    REDIS_SSL_CERT_REQS,
    TASK_SOFT_TIME_LIMIT_SECONDS,
    TASK_TIME_LIMIT_SECONDS,
)

celery_app = Celery(
    "mlhandler",
    broker=REDIS_URL,
    backend=REDIS_URL,
    include=["app.tasks"],
)

celery_app.conf.update(
    task_track_started=True,
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    result_expires=CELERY_RESULT_EXPIRES_SECONDS,
    broker_connection_retry_on_startup=True,
    task_time_limit=TASK_TIME_LIMIT_SECONDS,
    task_soft_time_limit=TASK_SOFT_TIME_LIMIT_SECONDS,
    beat_schedule={
        "cleanup-old-downloads": {
            "task": "app.tasks.cleanup_downloads_task",
            "schedule": CLEANUP_INTERVAL_SECONDS,
        },
    },
)

# Only configure SSL if the connection scheme is 'rediss://' (Redis over SSL/TLS)
if REDIS_URL.startswith("rediss://"):
    cert_requirements = {
        "required": ssl.CERT_REQUIRED,
        "optional": ssl.CERT_OPTIONAL,
        "none": ssl.CERT_NONE,
    }[REDIS_SSL_CERT_REQS]
    celery_app.conf.update(
        broker_use_ssl={"ssl_cert_reqs": cert_requirements},
        redis_backend_use_ssl={"ssl_cert_reqs": cert_requirements},
    )
