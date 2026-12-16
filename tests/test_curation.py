"""discover -> validate -> transform -> publish on an in-memory store (no credentials)."""
import hashlib
import json
from datetime import datetime, timedelta, timezone

import pytest

from capture_curation import captures, curation
from capture_curation.transform import Options

P = "root/test/"
DS = "robot-captures"
TOOLS = {"ffmpeg": "test"}


@pytest.fixture(scope="module")
def batch(tmp_path_factory):
    out = tmp_path_factory.mktemp("batch")
    captures.generate(out, episodes=2, corrupt=1, incomplete=1, seconds=3, date="2026-01-15")
    captures.generate(out, episodes=1, corrupt=0, incomplete=0, seconds=3, date="2026-01-16", start=10)
    return out


def load(store, src, dates=None):
    for p in sorted(src.rglob("*")):
        if p.is_file() and (dates is None or p.parent.name in dates):
            store.upload(P + "raw/" + "/".join(p.relative_to(src).parts), p)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def cycle(store, run_id, **kw):
    opts = Options()
    found = curation.discover(store, P, DS, log=lambda m: None)
    checked = curation.validate(store, P, found, opts, run_id, log=lambda m: None)
    results = [curation.transform(store, P, ep, opts, run_id, log=lambda m: None) for ep in checked["valid"]]
    return curation.publish(store, P, DS, results, checked, opts, run_id, TOOLS, log=lambda m: None, **kw)


def manifest(store, n):
    return json.loads(store.get_bytes("%sdatasets/%s/v%d/manifest.json" % (P, DS, n)))


def test_parse_raw_keys():
    assert curation.parse_raw("raw/site-a/2026-01-15/ep-1.mcap") == ("site-a", "2026-01-15", "ep-1", ".mcap")
    for bad in ("raw/quarantine/a/2026-01-15/x.mcap", "raw/site/2026-1-5/x.mp4", "raw/a/2026-01-15/x.txt",
                "raw/a/b/2026-01-15/x.mp4", "raw/../2026-01-15/x.mp4"):
        assert curation.parse_raw(bad) is None


def test_full_cycle_quarantines_publishes_and_keeps_raw(store, batch):
    load(store, batch, {"2026-01-15"})
    raw_before = {k: sha(o["data"]) for k, o in store.objects.items()}
    out = cycle(store, "scheduled__2026-01-15T10:00:00+00:00")
    assert out["published"] and out["version"] == 1 and out["new_episodes"] == 2 and out["quarantined"] == 2
    # Raw captures: same keys, same bytes.
    assert {k: sha(store.objects[k]["data"]) for k in raw_before} == raw_before
    # Quarantine copies match the originals byte for byte, with a record written after them.
    for ep, status in (("ep-0003", "corrupt"), ("ep-0004", "incomplete")):
        qdir = P + "raw/quarantine/site-a/2026-01-15/%s/" % ep
        rec = json.loads(store.get_bytes(qdir + "quarantine.json"))
        assert rec["status"] == status
        for ext in (".mcap", ".mp4"):
            assert store.get_bytes(qdir + ep + ext) == store.get_bytes(P + "raw/site-a/2026-01-15/" + ep + ext)
        writes = [k for _, k in store.ops if k.startswith(qdir)]
        assert writes[-1] == qdir + "quarantine.json"
    m = manifest(store, 1)
    assert m["version"] == 1 and m["parent"] is None and m["counts"]["episodes"] == 2
    for e in m["episodes"]:
        for f in e["files"]:
            data = store.get_bytes(P + f["key"])
            assert len(data) == f["size"] and sha(data) == f["sha256"]
            assert f["key"].startswith("datasets/%s/v1/episodes/" % DS)
    # Staging of the run is removed after the release.
    assert not [k for k in store.objects if k.startswith(P + "staging/")]


def test_manifest_is_the_last_release_write(store, batch):
    load(store, batch, {"2026-01-15"})
    cycle(store, "manual__1")
    release = [i for i, (op, k) in enumerate(store.ops) if k.startswith(P + "datasets/")]
    assert store.ops[release[-1]] == ("put", P + "datasets/%s/v1/manifest.json" % DS)


def test_second_cycle_releases_next_version_then_nothing(store, batch):
    load(store, batch, {"2026-01-15"})
    cycle(store, "run-1")
    load(store, batch, {"2026-01-16"})
    out = cycle(store, "run-2")
    assert out["version"] == 2 and out["new_episodes"] == 1 and out["episodes"] == 3
    m2 = manifest(store, 2)
    assert m2["parent"] == 1
    assert {e["release"] for e in m2["episodes"]} == {"v1", "v2"}
    again = cycle(store, "run-3")
    assert again == {"published": False, "version": 2, "quarantined": 0}
    assert not store.exists(P + "datasets/%s/v3/manifest.json" % DS)


def test_interrupted_publish_leaves_no_release(store, batch):
    load(store, batch, {"2026-01-15"})

    def stop(done):
        if done == 2:
            raise curation.Interrupted()

    with pytest.raises(curation.Interrupted):
        cycle(store, "run-killed", _after_copy=stop)
    assert any(k.startswith(P + "datasets/%s/v1/episodes/" % DS) for k in store.objects)
    assert not store.exists(P + "datasets/%s/v1/manifest.json" % DS)
    assert curation.latest_manifest(store, P, DS) is None
    out = cycle(store, "run-after")
    assert out["version"] == 2 and out["new_episodes"] == 2
    assert manifest(store, 2)["parent"] is None


def test_retried_publish_does_not_release_twice(store, batch):
    load(store, batch, {"2026-01-15"})
    opts = Options()
    found = curation.discover(store, P, DS, log=lambda m: None)
    checked = curation.validate(store, P, found, opts, "run-r", log=lambda m: None)
    results = [curation.transform(store, P, ep, opts, "run-r", log=lambda m: None) for ep in checked["valid"]]
    first = curation.publish(store, P, DS, results, checked, opts, "run-r", TOOLS, keep_staging=True,
                             log=lambda m: None)
    retry = curation.publish(store, P, DS, results, checked, opts, "run-r", TOOLS, keep_staging=True,
                             log=lambda m: None)
    assert first["version"] == 1 and retry["published"] is False and retry["version"] == 1
    assert curation.versions(store, P, DS) == [1]


def test_missing_pair_waits_then_quarantines(store, batch):
    src = batch / "site-a" / "2026-01-16" / "ep-0011.mcap"
    store.upload(P + "raw/site-a/2026-01-16/ep-0011.mcap", src)
    found = curation.discover(store, P, DS, pair_timeout_minutes=60, log=lambda m: None)
    assert found["waiting"] == ["site-a/2026-01-16/ep-0011"] and not found["missing_pair"]
    later = datetime.now(timezone.utc) + timedelta(hours=2)
    found = curation.discover(store, P, DS, pair_timeout_minutes=60, now=later, log=lambda m: None)
    assert found["missing_pair"][0]["reason"] == "missing .mp4 file"
    checked = curation.validate(store, P, found, Options(), "run-x", log=lambda m: None)
    assert checked["quarantined"][0]["status"] == "incomplete"
    assert store.exists(P + "raw/quarantine/site-a/2026-01-16/ep-0011/ep-0011.mcap")
    assert store.exists(P + "raw/site-a/2026-01-16/ep-0011.mcap")


def test_unrecognized_keys_are_ignored(store):
    store.put_bytes(P + "raw/notes.txt", b"x")
    assert curation.discover(store, P, DS, log=lambda m: None)["ignored"] == 1


def test_run_slug_and_dataset_names():
    assert curation.run_slug("scheduled__2026-01-15T10:00:00+00:00") == "scheduled__2026-01-15T10-00-00-00-00"
    with pytest.raises(ValueError):
        curation.check_dataset("Bad Name")
