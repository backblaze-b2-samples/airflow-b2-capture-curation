import hashlib
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
# Importing Airflow creates AIRFLOW_HOME; keep it inside the repo's gitignored .local/.
os.environ.setdefault("AIRFLOW_HOME", str(ROOT / ".local" / "test-airflow-home"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

from capture_curation.store import Store  # noqa: E402


# boto3's TransferConfig default: upload_file (and Airflow's S3Hook.load_file, which calls it)
# switches to a multipart upload above it, in parts of the same size.
MULTIPART_THRESHOLD = 8 * 1024 * 1024


def multipart_etag(data: bytes, part_size: int) -> str:
    """The ETag S3 gives a multipart upload: MD5 of the parts' MD5 digests, then -<parts>."""
    parts = [data[i:i + part_size] for i in range(0, len(data), part_size)]
    return "%s-%d" % (hashlib.md5(b"".join(hashlib.md5(p).digest() for p in parts)).hexdigest(), len(parts))


class FakeStore(Store):
    """In-memory bucket with the Store interface; records every write in order.

    ETags follow S3: `upload` behaves like a multipart uploader (boto3 upload_file, or the tool a
    robot uploads its captures with), so an object over `multipart_threshold` gets a multipart
    ETag ("<hex>-<parts>"); `put_bytes` and `copy` (a single-request CopyObject) give the plain
    MD5 of the content. `on_copy(dest, data)` may return altered bytes to simulate a bad copy.
    """

    def __init__(self, multipart_threshold: int = MULTIPART_THRESHOLD):
        self.objects: dict[str, dict] = {}
        self.ops: list[tuple[str, str]] = []
        self.bucket = "test-bucket"
        self.multipart_threshold = multipart_threshold
        self.on_copy = None

    def _put(self, key, data, when=None, multipart=False):
        etag = multipart_etag(data, self.multipart_threshold) if multipart else hashlib.md5(data).hexdigest()
        self.objects[key] = {"data": data, "etag": etag, "modified": when or datetime.now(timezone.utc)}

    def list(self, prefix):
        return [{"Key": k, "Size": len(o["data"]), "ETag": '"%s"' % o["etag"], "LastModified": o["modified"]}
                for k, o in sorted(self.objects.items()) if k.startswith(prefix)]

    def list_dirs(self, prefix):
        dirs = set()
        for k in self.objects:
            if k.startswith(prefix) and "/" in k[len(prefix):]:
                dirs.add(prefix + k[len(prefix):].split("/", 1)[0] + "/")
        return sorted(dirs)

    def head(self, key):
        o = self.objects.get(key)
        return None if o is None else {"ContentLength": len(o["data"]), "ETag": '"%s"' % o["etag"]}

    def get_bytes(self, key):
        return self.objects[key]["data"]

    def download(self, key, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(self.objects[key]["data"])
        return path

    def upload(self, key, path, content_type="application/octet-stream"):
        self.ops.append(("put", key))
        data = Path(path).read_bytes()
        self._put(key, data, multipart=len(data) > self.multipart_threshold)

    def put_bytes(self, key, data, content_type="application/json"):
        self.ops.append(("put", key))
        self._put(key, data)

    def copy(self, dest, src):
        self.ops.append(("copy", dest))
        data = self.objects[src]["data"]
        self._put(dest, self.on_copy(dest, data) if self.on_copy else data)

    def delete(self, key):
        self.ops.append(("delete", key))
        self.objects.pop(key, None)


def write_big_mcap(path: Path, seconds: int = 12, frame_bytes: int = 100_000, seed: int = 3) -> None:
    """An MCAP with /imu (100 Hz) and /camera/frame (10 Hz, incompressible payloads), none of the default topics.

    About 12 MB, so the raw log and a curated log.mcap that keeps /camera/frame are both over
    the 8 MB multipart threshold. Without the default topics, a default run leaves it out.
    """
    import json
    import random

    from mcap.writer import CompressionType, Writer

    rng = random.Random(seed)
    start = 1_700_000_000_000_000_000
    with open(path, "wb") as f:
        w = Writer(f, compression=CompressionType.ZSTD)
        w.start(profile="", library="airflow-b2-capture-curation large-file test")
        imu = w.register_channel("/imu", "json", 0)
        cam = w.register_channel("/camera/frame", "application/octet-stream", 0)
        for i in range(seconds * 100):
            t = start + i * 10_000_000
            w.add_message(imu, log_time=t, publish_time=t, data=json.dumps({"az": 9.81, "i": i}).encode(),
                          sequence=i)
            if i % 10 == 0:
                w.add_message(cam, log_time=t, publish_time=t, data=rng.randbytes(frame_bytes), sequence=i // 10)
        w.finish()


@pytest.fixture
def store():
    return FakeStore()


def has_b2_credentials() -> bool:
    from capture_curation import config

    config.load_env(ROOT)
    return all(os.environ.get(k) for k in config.REQUIRED)
