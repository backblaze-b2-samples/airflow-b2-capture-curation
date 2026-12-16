"""The storage operations the curation needs, over boto3 (CLI) or Airflow's S3Hook (DAG)."""
from __future__ import annotations

import functools
from pathlib import Path

from botocore.exceptions import BotoCoreError, ClientError

from .config import SETUP_DOC

# The largest object one PutObject (and one CopyObject) may write. Staging uploads stay below it
# as a single PUT, so their ETag is the MD5 of the content and publish can check copies by it.
SINGLE_PUT_LIMIT = 5 * 1024 ** 3


class StorageError(Exception):
    """B2 refused or failed an operation. The message names the key, never a secret."""


class AccessDenied(StorageError):
    pass


def _denied(key: str) -> AccessDenied:
    return AccessDenied(
        "B2 refused access (AccessDenied) under %s: the application key must allow this prefix; "
        "see %s" % (key, SETUP_DOC))


def guarded(fn):
    """Turn S3 errors into short, secret-safe StorageError messages naming the key."""
    @functools.wraps(fn)
    def wrapper(self, key, *a, **kw):
        try:
            return fn(self, key, *a, **kw)
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            if code in ("AccessDenied", "403", "Forbidden"):
                raise _denied(key) from None
            if code in ("InvalidAccessKeyId", "SignatureDoesNotMatch"):
                raise StorageError("B2 rejected the application key (%s); see %s" % (code, SETUP_DOC)) from None
            if code in ("NoSuchBucket",):
                raise StorageError("bucket not found: check B2_BUCKET_NAME and B2_REGION; see %s" % SETUP_DOC) from None
            raise StorageError("%s failed for %s: %s" % (fn.__name__, key, code or "error")) from None
        except BotoCoreError as e:
            raise StorageError("%s failed for %s: %s" % (fn.__name__, key, type(e).__name__)) from None
    return wrapper


class Store:
    """S3-compatible operations on one bucket through a boto3 client."""

    def __init__(self, client, bucket: str):
        self.client, self.bucket = client, bucket

    @guarded
    def list(self, prefix: str) -> list[dict]:
        """Objects under prefix: dicts with Key, Size, ETag and LastModified (ListObjectsV2)."""
        out = []
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            out += page.get("Contents", [])
        return out

    @guarded
    def list_dirs(self, prefix: str) -> list[str]:
        out = []
        for page in self.client.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=prefix, Delimiter="/"):
            out += [p["Prefix"] for p in page.get("CommonPrefixes", [])]
        return out

    @guarded
    def head(self, key: str) -> dict | None:
        try:
            return self.client.head_object(Bucket=self.bucket, Key=key)
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return None
            raise

    def exists(self, key: str) -> bool:
        return self.head(key) is not None

    @guarded
    def get_bytes(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    @guarded
    def download(self, key: str, path: Path) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        body = self.client.get_object(Bucket=self.bucket, Key=key)["Body"]
        with open(path, "wb") as f:
            for chunk in iter(lambda: body.read(1 << 20), b""):
                f.write(chunk)
        return path

    @guarded
    def upload(self, key: str, path: Path, content_type: str = "application/octet-stream") -> None:
        with open(path, "rb") as f:
            self.client.put_object(Bucket=self.bucket, Key=key, Body=f, ContentType=content_type)

    @guarded
    def put_bytes(self, key: str, data: bytes, content_type: str = "application/json") -> None:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data, ContentType=content_type)

    @guarded
    def copy(self, dest: str, src: str) -> None:
        self.client.copy_object(Bucket=self.bucket, Key=dest, CopySource={"Bucket": self.bucket, "Key": src})

    @guarded
    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=key)


class HookStore(Store):
    """The same operations through Airflow's S3Hook, which the DAG uses.

    The hook builds its client from the Airflow connection, so the endpoint and the user agent
    come from the connection extras (`endpoint_url`, `config_kwargs`).
    """

    def __init__(self, hook, bucket: str):
        super().__init__(hook.get_conn(), bucket)
        self.hook = hook

    @guarded
    def list(self, prefix: str) -> list[dict]:
        return list(self.hook.iter_file_metadata(prefix=prefix, bucket_name=self.bucket))

    @guarded
    def list_dirs(self, prefix: str) -> list[str]:
        return [prefix + p if not p.startswith(prefix) else p
                for p in self.hook.list_prefixes(bucket_name=self.bucket, prefix=prefix, delimiter="/")]

    @guarded
    def upload(self, key: str, path: Path, content_type: str = "application/octet-stream") -> None:
        # One PutObject through the hook's client (same endpoint and user agent), not
        # S3Hook.load_file: that switches to a multipart upload above 8 MB, and a multipart ETag
        # is not the MD5 that publish checks each release copy against.
        if Path(path).stat().st_size > SINGLE_PUT_LIMIT:
            raise StorageError("%s is over 5 GB, the limit of a single upload and of the copy into a "
                               "release; lower video_width, video_fps or sample_hz" % key)
        with open(path, "rb") as f:
            self.client.put_object(Bucket=self.bucket, Key=key, Body=f, ContentType=content_type)

    @guarded
    def put_bytes(self, key: str, data: bytes, content_type: str = "application/json") -> None:
        self.hook.load_bytes(data, key=key, bucket_name=self.bucket, replace=True)

    @guarded
    def copy(self, dest: str, src: str) -> None:
        self.hook.copy_object(source_bucket_key=src, dest_bucket_key=dest, source_bucket_name=self.bucket,
                              dest_bucket_name=self.bucket)
