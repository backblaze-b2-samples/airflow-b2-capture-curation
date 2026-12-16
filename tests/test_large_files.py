"""Files over the multipart threshold: copies are still checked for integrity, not only size.

S3 (and B2) give a multipart upload the ETag "<md5 of part md5s>-<parts>", while a
single-request CopyObject gives the plain MD5 of the content, so comparing a copy's ETag with
its multipart source's ETag fails even when the bytes match. The FakeStore in conftest.py
emulates both; a small threshold keeps the synthetic captures multipart without large data.
"""
import hashlib
import json
from pathlib import Path

import pytest

from capture_curation import captures, curation, store as store_mod
from capture_curation.store import HookStore, StorageError
from capture_curation.transform import Options

from conftest import FakeStore, multipart_etag

P = "root/test/"
DS = "robot-captures"
TOOLS = {"ffmpeg": "test"}
SMALL = 4096


@pytest.fixture(scope="module")
def batch(tmp_path_factory):
    out = tmp_path_factory.mktemp("batch")
    captures.generate(out, episodes=2, corrupt=1, incomplete=1, seconds=3, date="2026-01-15")
    return out


def load(store, src):
    for p in sorted(src.rglob("*")):
        if p.is_file():
            store.upload(P + "raw/" + "/".join(p.relative_to(src).parts), p)


def cycle(store, run_id, **kw):
    opts = Options()
    found = curation.discover(store, P, DS, log=lambda m: None)
    checked = curation.validate(store, P, found, opts, run_id, log=lambda m: None)
    results = [curation.transform(store, P, ep, opts, run_id, log=lambda m: None) for ep in checked["valid"]]
    return curation.publish(store, P, DS, results, checked, opts, run_id, TOOLS, log=lambda m: None, **kw), results


def flip_last_byte(prefix):
    def alter(dest, data):
        return data[:-1] + bytes([data[-1] ^ 0xFF]) if dest.startswith(prefix) else data
    return alter


def test_fake_store_gives_multipart_etags_like_s3():
    s = FakeStore(multipart_threshold=SMALL)
    data = bytes(range(256)) * 40  # 10240 B: 3 parts of up to 4096 B
    s._put("a", data, multipart=True)
    assert s.objects["a"]["etag"] == multipart_etag(data, SMALL) and s.objects["a"]["etag"].endswith("-3")
    s.copy("b", "a")
    assert s.objects["b"]["etag"] == hashlib.md5(data).hexdigest()


def test_publish_succeeds_when_staged_files_are_multipart(batch):
    store = FakeStore(multipart_threshold=SMALL)
    load(store, batch)
    out, results = cycle(store, "run-big", keep_staging=True)
    staged = [P + f["staging"] for r in results for f in r["files"]]
    assert any("-" in store.objects[k]["etag"] for k in staged), "the test must exercise a multipart staging ETag"
    assert out["published"] and out["version"] == 1
    m = json.loads(store.get_bytes(P + "datasets/%s/v1/manifest.json" % DS))
    for e in m["episodes"]:
        for f in e["files"]:
            data = store.get_bytes(P + f["key"])
            assert len(data) == f["size"] and hashlib.sha256(data).hexdigest() == f["sha256"]


def test_transform_records_the_md5_of_each_curated_file(batch):
    store = FakeStore(multipart_threshold=SMALL)
    load(store, batch)
    _, results = cycle(store, "run-md5", keep_staging=True)
    for r in results:
        for f in r["files"]:
            assert f["md5"] == hashlib.md5(store.get_bytes(P + f["staging"])).hexdigest()


@pytest.mark.parametrize("threshold", [SMALL, 8 * 1024 * 1024])
def test_publish_rejects_a_same_size_bad_copy_and_writes_no_manifest(batch, threshold):
    store = FakeStore(multipart_threshold=threshold)
    load(store, batch)
    store.on_copy = flip_last_byte(P + "datasets/")
    with pytest.raises(RuntimeError, match="copy check failed"):
        cycle(store, "run-bad-copy")
    assert not store.exists(P + "datasets/%s/v1/manifest.json" % DS)
    assert curation.latest_manifest(store, P, DS) is None


def test_quarantine_of_multipart_raw_files_is_byte_identical(batch):
    store = FakeStore(multipart_threshold=SMALL)
    load(store, batch)
    assert any("-" in o["etag"] for k, o in store.objects.items() if "/ep-0003." in k)
    cycle(store, "run-q")
    qdir = P + "raw/quarantine/site-a/2026-01-15/ep-0003/"
    for ext in (".mcap", ".mp4"):
        assert store.get_bytes(qdir + "ep-0003" + ext) == store.get_bytes(P + "raw/site-a/2026-01-15/ep-0003" + ext)
    assert store.exists(qdir + "quarantine.json")


@pytest.mark.parametrize("threshold", [SMALL, 8 * 1024 * 1024])
def test_quarantine_rejects_a_bad_copy_and_writes_no_record(batch, threshold):
    store = FakeStore(multipart_threshold=threshold)
    load(store, batch)
    raw_before = {k: o["data"] for k, o in store.objects.items()}
    store.on_copy = flip_last_byte(P + "raw/quarantine/site-a/2026-01-15/ep-0003/")
    with pytest.raises(RuntimeError, match="copy check failed"):
        cycle(store, "run-bad-q")
    assert not store.exists(P + "raw/quarantine/site-a/2026-01-15/ep-0003/quarantine.json")
    assert {k: store.objects[k]["data"] for k in raw_before} == raw_before


def test_quarantine_rejects_a_truncated_copy_of_an_unread_capture(tmp_path):
    # A capture missing its pair is quarantined without being downloaded: size still catches a short copy.
    store = FakeStore(multipart_threshold=SMALL)
    data = bytes(range(256)) * 64
    p = tmp_path / "ep-0009.mcap"
    p.write_bytes(data)
    store.upload(P + "raw/site-a/2026-01-15/ep-0009.mcap", p)
    store.on_copy = lambda dest, d: d[:-1]
    ep = curation.discover(store, P, DS, pair_timeout_minutes=0, log=lambda m: None)["missing_pair"][0]
    with pytest.raises(RuntimeError, match="copy check failed"):
        curation.quarantine(store, P, ep, "incomplete", ep["reason"], "run-t")
    assert not store.exists(P + "raw/quarantine/site-a/2026-01-15/ep-0009/quarantine.json")


class _Client:
    def __init__(self):
        self.puts = []

    def put_object(self, **kw):
        body = kw["Body"]
        self.puts.append(dict(kw, Body=body.read() if hasattr(body, "read") else body))
        return {"ETag": '"%s"' % hashlib.md5(self.puts[-1]["Body"]).hexdigest()}


class _Hook:
    def __init__(self):
        self.client = _Client()

    def get_conn(self):
        return self.client

    def load_file(self, **kw):
        raise AssertionError("load_file uploads multipart above 8 MB; staging needs a single PUT")


def test_hookstore_upload_is_one_put_through_the_hooks_client(tmp_path):
    hook = _Hook()
    p = tmp_path / "log.mcap"
    p.write_bytes(b"x" * 1000)
    HookStore(hook, "bucket").upload("root/staging/r/log.mcap", p, "application/octet-stream")
    assert len(hook.client.puts) == 1
    put = hook.client.puts[0]
    assert put["Key"] == "root/staging/r/log.mcap" and put["Bucket"] == "bucket"
    assert put["Body"] == b"x" * 1000 and put["ContentType"] == "application/octet-stream"


def test_upload_refuses_a_file_over_the_single_put_limit(tmp_path, monkeypatch):
    monkeypatch.setattr(store_mod, "SINGLE_PUT_LIMIT", 100)
    hook = _Hook()
    p = tmp_path / "big.mp4"
    p.write_bytes(b"x" * 101)
    with pytest.raises(StorageError, match="5 GB"):
        HookStore(hook, "bucket").upload("root/staging/r/big.mp4", p)
    assert hook.client.puts == []
