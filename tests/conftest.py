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


class FakeStore(Store):
    """In-memory bucket with the Store interface; records every write in order."""

    def __init__(self):
        self.objects: dict[str, dict] = {}
        self.ops: list[tuple[str, str]] = []
        self.bucket = "test-bucket"

    def _put(self, key, data, when=None):
        self.objects[key] = {"data": data, "etag": hashlib.md5(data).hexdigest(),
                             "modified": when or datetime.now(timezone.utc)}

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
        self._put(key, Path(path).read_bytes())

    def put_bytes(self, key, data, content_type="application/json"):
        self.ops.append(("put", key))
        self._put(key, data)

    def copy(self, dest, src):
        self.ops.append(("copy", dest))
        self._put(dest, self.objects[src]["data"])

    def delete(self, key):
        self.ops.append(("delete", key))
        self.objects.pop(key, None)


@pytest.fixture
def store():
    return FakeStore()


def has_b2_credentials() -> bool:
    from capture_curation import config

    config.load_env(ROOT)
    return all(os.environ.get(k) for k in config.REQUIRED)
