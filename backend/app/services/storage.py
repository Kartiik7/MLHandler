"""Pluggable object storage for uploads and generated artifacts."""
from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Iterable
import os
import tempfile
import time
import uuid

from app.core.config import (
    DOWNLOADS_DIR,
    S3_ACCESS_KEY,
    S3_BUCKET,
    S3_ENDPOINT_URL,
    S3_SECRET_KEY,
    S3_REGION,
    STORAGE_BACKEND,
    TEMP_DIR,
)


class Storage(ABC):
    @abstractmethod
    def put_bytes(self, key: str, content: bytes) -> str:
        raise NotImplementedError

    @abstractmethod
    def get_bytes(self, key: str) -> bytes:
        raise NotImplementedError

    @abstractmethod
    def exists(self, key: str) -> bool:
        raise NotImplementedError

    @abstractmethod
    def list_keys(self, prefix: str = "") -> Iterable[str]:
        raise NotImplementedError

    @abstractmethod
    def delete(self, key: str) -> None:
        raise NotImplementedError

    @abstractmethod
    def delete_older_than(self, ttl_seconds: int, prefix: str = "") -> int:
        raise NotImplementedError

    def download_to_path(self, key: str, path: str) -> str:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(self.get_bytes(key))
        return str(target)


class LocalStorage(Storage):
    def __init__(self, root: str) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        path = (self.root / key).resolve()
        if self.root.resolve() not in path.parents:
            raise ValueError("Storage key escapes storage root")
        return path

    def put_bytes(self, key: str, content: bytes) -> str:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        return key

    def get_bytes(self, key: str) -> bytes:
        return self._path(key).read_bytes()

    def exists(self, key: str) -> bool:
        return self._path(key).is_file()

    def list_keys(self, prefix: str = "") -> Iterable[str]:
        if not self.root.exists():
            return []
        return [
            str(path.relative_to(self.root)).replace(os.sep, "/")
            for path in self.root.rglob("*")
            if path.is_file() and str(path.relative_to(self.root)).replace(os.sep, "/").startswith(prefix)
        ]

    def modified_time(self, key: str) -> float:
        return self._path(key).stat().st_mtime

    def delete(self, key: str) -> None:
        self._path(key).unlink(missing_ok=True)

    def delete_older_than(self, ttl_seconds: int, prefix: str = "") -> int:
        cutoff = time.time() - ttl_seconds
        deleted = 0
        for key in self.list_keys(prefix):
            if self._path(key).stat().st_mtime < cutoff:
                self.delete(key)
                deleted += 1
        return deleted


class S3Storage(Storage):
    def __init__(self) -> None:
        import boto3
        from botocore.exceptions import ClientError

        self._client_error = ClientError
        self.client = boto3.client(
            "s3",
            endpoint_url=S3_ENDPOINT_URL or None,
            aws_access_key_id=S3_ACCESS_KEY or None,
            aws_secret_access_key=S3_SECRET_KEY or None,
            region_name=S3_REGION,
        )
        self.bucket = S3_BUCKET
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except self._client_error:
            self.client.create_bucket(Bucket=self.bucket)

    def put_bytes(self, key: str, content: bytes) -> str:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=content)
        return key

    def get_bytes(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def exists(self, key: str) -> bool:
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
            return True
        except self._client_error:
            return False

    def list_keys(self, prefix: str = "") -> Iterable[str]:
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for item in page.get("Contents", []):
                yield item["Key"]

    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=key)

    def delete_older_than(self, ttl_seconds: int, prefix: str = "") -> int:
        cutoff = time.time() - ttl_seconds
        deleted = 0
        for key in self.list_keys(prefix):
            metadata = self.client.head_object(Bucket=self.bucket, Key=key)
            if metadata["LastModified"].timestamp() < cutoff:
                self.delete(key)
                deleted += 1
        return deleted


def get_storage() -> Storage:
    if STORAGE_BACKEND == "s3":
        return S3Storage()
    return LocalStorage(DOWNLOADS_DIR)


storage = get_storage()


def save_upload(content: bytes, key: str) -> str:
    return storage.put_bytes(key, content)


def temporary_path(suffix: str = "") -> str:
    fd, path = tempfile.mkstemp(prefix="mlhandler-", suffix=suffix, dir=TEMP_DIR)
    os.close(fd)
    return path


def materialize(key: str, suffix: str = "") -> str:
    """Return a readable local path for an object, downloading S3 objects as needed."""
    if isinstance(storage, LocalStorage):
        return str(storage._path(key))
    if not storage.exists(key):
        return os.path.join(TEMP_DIR, f".missing-{uuid.uuid4().hex}{suffix}")
    return storage.download_to_path(key, temporary_path(suffix))
