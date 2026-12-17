"""Simple constants configuration for MLHandler MVP.

This module contains constants and lightweight helpers used by the
application for upload handling, CSV processing defaults, and
cleaning-rule configuration.
"""

from typing import Optional, Dict, Any
import os
import json
from dotenv import load_dotenv
from pydantic import BaseModel, ConfigDict, Field, ValidationError, validator

BACKEND_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(__file__)))
load_dotenv(os.path.join(BACKEND_ROOT, ".env"))

# Runtime settings
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
REDIS_SSL_CERT_REQS = os.getenv("REDIS_SSL_CERT_REQS", "required").lower()
if REDIS_SSL_CERT_REQS not in {"required", "optional", "none"}:
	raise ValueError("REDIS_SSL_CERT_REQS must be required, optional, or none")
MAX_UPLOAD_SIZE_MB = int(os.getenv("MAX_UPLOAD_SIZE_MB", "50"))
MAX_UPLOAD_SIZE = MAX_UPLOAD_SIZE_MB * 1024 * 1024
UPLOAD_CHUNK_SIZE_BYTES = int(os.getenv("UPLOAD_CHUNK_SIZE_BYTES", str(1024 * 1024)))
LARGE_FILE_THRESHOLD_BYTES = int(
	os.getenv("LARGE_FILE_THRESHOLD_BYTES", str(500 * 1024 * 1024))
)
CSV_READ_CHUNKSIZE = int(os.getenv("CSV_READ_CHUNKSIZE", "100000"))
REDIS_HEALTH_TIMEOUT_SECONDS = float(os.getenv("REDIS_HEALTH_TIMEOUT_SECONDS", "1.0"))
DOWNLOADS_DIR = os.getenv("DOWNLOADS_DIR", "downloads")
TEMP_DIR = os.getenv("TEMP_DIR", "app/temp/uploads")
STORAGE_BACKEND = os.getenv("STORAGE_BACKEND", "local").lower()
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "")
S3_BUCKET = os.getenv("S3_BUCKET", "mlhandler")
S3_REGION = os.getenv("S3_REGION", "us-east-1")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
WORKERS = int(os.getenv("WORKERS", "1"))
ALLOWED_ORIGINS = [
	origin.strip()
	for origin in os.getenv("ALLOWED_ORIGINS", "http://localhost:3000").split(",")
	if origin.strip()
]
API_KEY = os.getenv("API_KEY", "")
REQUIRE_API_KEY = os.getenv("REQUIRE_API_KEY", "false").lower() in {"1", "true", "yes"}
RATE_LIMIT_REQUESTS = int(os.getenv("RATE_LIMIT_REQUESTS", "10"))
RATE_LIMIT_WINDOW_SECONDS = int(os.getenv("RATE_LIMIT_WINDOW_SECONDS", "60"))
DOWNLOADS_TTL_SECONDS = int(os.getenv("DOWNLOADS_TTL_SECONDS", str(7 * 24 * 60 * 60)))
CLEANUP_INTERVAL_SECONDS = int(os.getenv("CLEANUP_INTERVAL_SECONDS", "3600"))
CELERY_RESULT_EXPIRES_SECONDS = int(os.getenv("CELERY_RESULT_EXPIRES_SECONDS", "3600"))
TASK_MAX_RETRIES = int(os.getenv("TASK_MAX_RETRIES", "3"))
TASK_TIME_LIMIT_SECONDS = int(os.getenv("TASK_TIME_LIMIT_SECONDS", str(30 * 60)))
TASK_SOFT_TIME_LIMIT_SECONDS = int(
	os.getenv("TASK_SOFT_TIME_LIMIT_SECONDS", str(TASK_TIME_LIMIT_SECONDS - 60))
)
LOGS_DIR = os.getenv("LOGS_DIR", "logs")
LOG_MAX_BYTES = int(os.getenv("LOG_MAX_BYTES", str(10 * 1024 * 1024)))
LOG_BACKUP_COUNT = int(os.getenv("LOG_BACKUP_COUNT", "5"))

# Resolve relative paths from BACKEND_ROOT
if not os.path.isabs(DOWNLOADS_DIR):
	DOWNLOADS_DIR = os.path.join(BACKEND_ROOT, DOWNLOADS_DIR)
if not os.path.isabs(TEMP_DIR):
	TEMP_DIR = os.path.join(BACKEND_ROOT, TEMP_DIR)
if not os.path.isabs(LOGS_DIR):
	LOGS_DIR = os.path.join(BACKEND_ROOT, LOGS_DIR)

# Ensure directories exist at startup
os.makedirs(DOWNLOADS_DIR, exist_ok=True)
os.makedirs(TEMP_DIR, exist_ok=True)

# Maximum allowed upload file size in megabytes
MAX_FILE_SIZE: int = MAX_UPLOAD_SIZE_MB

# Allowed file extensions (lowercase, without dots)
ALLOWED_EXTENSIONS = ("csv",)

# Path where uploaded files may be temporarily stored (project-relative)
TEMP_UPLOAD_DIR: str = TEMP_DIR

# Default encodings to try when reading CSVs
DEFAULT_ENCODING = ["utf-8", "latin-1"]


# Default cleaning rules used by `clean_dataframe` and the pipeline.
# Call `get_cleaning_rules()` to obtain the effective rules; callers may
# pass an `overrides` dict to change behavior at runtime.
DEFAULT_CLEANING_RULES: Dict[str, Any] = {
	"fill_missing_numeric": "median",
	"fill_missing_categorical": "mode",
	"drop_duplicates": True,
	"trim_strings": True,
	"drop_empty_columns": True,
	"convert_types": True,
	"imputation": {},
	"outlier_handling": "none",
	"outlier_threshold": 1.5,
	"scaling": "none",
}


class PipelineConfig(BaseModel):
	"""Validated user-facing transformation options."""
	model_config = ConfigDict(extra="forbid", populate_by_name=True)
	fill_missing_numeric: str = "median"
	fill_missing_categorical: str = "mode"
	drop_duplicates: bool = True
	trim_strings: bool = True
	drop_empty_columns: bool = True
	convert_types: bool = True
	imputation: Dict[str, Any] = Field(default_factory=dict)
	outlier_handling: str = "none"
	outlier_threshold: float = 1.5
	scaling: str = "none"
	encoding: Any = "none"
	schema_config: Optional[Dict[str, Any]] = Field(default=None, alias="schema")
	missing_strategy: Optional[str] = None
	remove_outliers: bool = False
	outlier_method: str = "iqr"
	fix_types: Optional[bool] = None
	empty_col_threshold: Optional[float] = None

	@validator("imputation")
	def validate_imputation(cls, value):
		if not isinstance(value, dict):
			raise ValueError("must be an object mapping column names to strategies")
		for column, strategy in value.items():
			name = strategy.get("strategy") if isinstance(strategy, dict) else strategy
			if not isinstance(name, str) or name.lower() not in {"mean", "median", "mode", "constant", "drop"}:
				raise ValueError(f"column '{column}': strategy must be mean, median, mode, constant, or drop")
			if name.lower() == "constant" and (not isinstance(strategy, dict) or "value" not in strategy):
				raise ValueError(f"column '{column}': constant strategy requires {{'strategy': 'constant', 'value': ...}}")
		return value

	@validator("outlier_handling")
	def validate_outlier_handling(cls, value):
		value = value.lower() if isinstance(value, str) else value
		if value not in {"none", "flag", "clip", "remove"}:
			raise ValueError("must be one of none, flag, clip, remove")
		return value

	@validator("scaling")
	def validate_scaling(cls, value):
		value = value.lower() if isinstance(value, str) else value
		if value not in {"none", "min-max", "standard"}:
			raise ValueError("must be one of none, min-max, standard")
		return value

	@validator("encoding")
	def validate_encoding(cls, value):
		allowed = {"none", "one-hot", "ordinal", "frequency"}
		if isinstance(value, str):
			if value.lower() not in allowed:
				raise ValueError("must be none, one-hot, ordinal, frequency, or a column-to-strategy object")
			return value.lower()
		if not isinstance(value, dict):
			raise ValueError("must be a strategy string or an object mapping columns to strategies")
		for column, spec in value.items():
			strategy = spec.get("strategy") if isinstance(spec, dict) else spec
			if not isinstance(strategy, str) or strategy.lower() not in allowed - {"none"}:
				raise ValueError(f"column '{column}': strategy must be one-hot, ordinal, or frequency")
		return value

	@validator("outlier_threshold")
	def validate_threshold(cls, value):
		if value <= 0:
			raise ValueError("must be greater than zero")
		return value


def get_validated_config(user_config: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
	"""Merge `user_config` with defaults and validate allowed values.

	Raises ValueError on invalid values.
	"""
	cfg = dict(DEFAULT_CLEANING_RULES)
	if user_config:
		if not isinstance(user_config, dict):
			raise ValueError("user_config must be a dict")
		cfg.update(user_config)

	try:
		model = PipelineConfig(**cfg)
		cfg = model.dict(by_alias=True)
	except ValidationError as exc:
		errors = "; ".join(f"{'.'.join(str(p) for p in item['loc'])}: {item['msg']}" for item in exc.errors())
		raise ValueError(f"Invalid config: {errors}") from exc

	# Validate legacy fill strategies
	num_allowed = {"median", "mean", "mode", "fixed"}
	cat_allowed = {"mode", "unknown", "none", "fixed"}

	fnum = str(cfg.get("fill_missing_numeric", "")).lower()
	if fnum not in num_allowed:
		raise ValueError(f"Invalid fill_missing_numeric: {fnum}. Allowed: {sorted(num_allowed)}")

	fcat = str(cfg.get("fill_missing_categorical", "")).lower()
	if fcat not in cat_allowed:
		raise ValueError(f"Invalid fill_missing_categorical: {fcat}. Allowed: {sorted(cat_allowed)}")

	# Boolean flags
	for bkey in ("drop_duplicates", "trim_strings", "drop_empty_columns", "convert_types"):
		val = cfg.get(bkey)
		if not isinstance(val, bool):
			# Allow truthy/falsey but enforce bool type for clarity
			if val in (0, 1):
				cfg[bkey] = bool(val)
			else:
				raise ValueError(f"Invalid value for {bkey}: {val}; expected boolean")

	return cfg


def get_cleaning_rules(overrides: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
	"""Return the effective cleaning rules.

	Merges defaults with environment JSON and `overrides`, then validates.

	Precedence (highest → lowest): `overrides` arg, `CLEANING_RULES_JSON`, defaults.
	"""
	rules = dict(DEFAULT_CLEANING_RULES)

	# Env var override (JSON string)
	env_val = os.getenv("CLEANING_RULES_JSON")
	if env_val:
		try:
			env_rules = json.loads(env_val)
			if isinstance(env_rules, dict):
				rules.update(env_rules)
		except Exception:
			# Ignore malformed JSON and keep defaults; callers may validate
			pass

	# Programmatic overrides
	if overrides:
		# Allow callers to pass either a dict or validated config
		if isinstance(overrides, dict):
			rules.update(overrides)
		else:
			# if someone passes a module or other type, skip
			pass

	# Validate and return
	return get_validated_config(rules)


# Schema configuration
# Schemas are stored in backend/schemas directory (not in app/)
SCHEMAS_DIR = os.getenv(
	"SCHEMAS_DIR",
	os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), "schemas"),
)
if not os.path.isabs(SCHEMAS_DIR):
	SCHEMAS_DIR = os.path.join(BACKEND_ROOT, SCHEMAS_DIR)
DEFAULT_SCHEMA_NAME = "default_schema.json"


def load_schema(schema_name: Optional[str] = None) -> Dict[str, Any]:
	"""Load a schema definition from the schemas directory.
	
	Args:
		schema_name: Name of the schema file (e.g., "default_schema.json").
		           If None, loads the default schema.
	
	Returns:
		Dictionary containing the schema definition
		
	Raises:
		FileNotFoundError: If schema file doesn't exist
		ValueError: If schema file is invalid JSON
	"""
	if schema_name is None:
		schema_name = DEFAULT_SCHEMA_NAME
	
	schema_path = os.path.join(SCHEMAS_DIR, schema_name)
	
	if not os.path.exists(schema_path):
		raise FileNotFoundError(f"Schema file not found: {schema_path}")
	
	try:
		with open(schema_path, 'r', encoding='utf-8') as f:
			schema_data = json.load(f)
		return schema_data
	except json.JSONDecodeError as e:
		raise ValueError(f"Invalid JSON in schema file {schema_name}: {e}")


def get_default_schema() -> Dict[str, Any]:
	"""Get the default schema configuration.
	
	Returns:
		Dictionary containing the default schema, or empty dict if not found
	"""
	try:
		return load_schema(DEFAULT_SCHEMA_NAME)
	except (FileNotFoundError, ValueError):
		# Return empty schema if default not found
		return {"schema": {"fields": {}}}


def list_available_schemas() -> list:
	"""List all available schema files in the schemas directory.
	
	Returns:
		List of schema filenames
	"""
	if not os.path.exists(SCHEMAS_DIR):
		return []
	
	return [f for f in os.listdir(SCHEMAS_DIR) if f.endswith('.json')]
