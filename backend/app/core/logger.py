"""Application logger configuration for MLHandler.

Provides a configured logger that writes INFO and ERROR level logs to
`logs/app.log` and prints to console. Use `get_logger()` to retrieve
the configured logger in other modules.
"""
from __future__ import annotations

import logging
import logging.handlers
import json
from datetime import datetime, timezone
from pathlib import Path
from app.core.config import LOG_BACKUP_COUNT, LOG_MAX_BYTES, LOGS_DIR


LOG_DIR = Path(LOGS_DIR)
LOG_FILE = LOG_DIR / "app.log"


class StructuredFormatter(logging.Formatter):
	"""Emit one JSON object per log event for reliable task/request filtering."""

	def format(self, record: logging.LogRecord) -> str:
		payload = {
			"timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
			"level": record.levelname,
			"logger": record.name,
			"message": record.getMessage(),
		}
		for field in ("task_id", "request_id", "method", "path", "event"):
			value = getattr(record, field, None)
			if value is not None:
				payload[field] = value
		if record.exc_info:
			payload["exception"] = self.formatException(record.exc_info)
		return json.dumps(payload, ensure_ascii=False, default=str)


def _ensure_log_dir() -> None:
	try:
		LOG_DIR.mkdir(parents=True, exist_ok=True)
	except OSError:
		return


def _configure_logger(name: str = "mlhandler") -> logging.Logger:
	_ensure_log_dir()

	logger = logging.getLogger(name)
	if logger.handlers:
		# already configured
		return logger

	logger.setLevel(logging.INFO)

	# File handler with rotation
	try:
		fh: logging.Handler = logging.handlers.RotatingFileHandler(
			str(LOG_FILE),
			maxBytes=LOG_MAX_BYTES,
			backupCount=LOG_BACKUP_COUNT,
			encoding="utf-8",
		)
		fh.setLevel(logging.INFO)
	except OSError:
		fh = logging.StreamHandler()
		fh.setLevel(logging.INFO)

	# Console handler for errors and above
	ch = logging.StreamHandler()
	ch.setLevel(logging.ERROR)

	fmt = StructuredFormatter()
	fh.setFormatter(fmt)
	ch.setFormatter(fmt)

	logger.addHandler(fh)
	logger.addHandler(ch)

	# Avoid duplicate logs if root logger is configured elsewhere
	logger.propagate = False
	return logger


_logger = _configure_logger()


def get_logger(name: str | None = None) -> logging.Logger:
	"""Return a configured logger. If `name` is provided, return a child logger."""
	if name:
		return _logger.getChild(name)
	return _logger


__all__ = ["get_logger"]
