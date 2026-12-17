"""The DAG end to end in Airflow standalone against a real B2 bucket.

Skipped without B2 credentials. Writes only under its own prefix (TEST_PREFIX, or a fresh
airflow-b2-capture-curation/test-<UTC timestamp>/) and deletes exactly what it wrote, unless
KEEP_TEST_OBJECTS=1. Takes a few minutes: Airflow starts once and runs the DAG three times.
"""
import hashlib
import json
import os
from datetime import datetime, timezone

import pytest

from conftest import has_b2_credentials

pytestmark = [pytest.mark.b2, pytest.mark.skipif(not has_b2_credentials(), reason="B2 credentials not set")]

DS = "robot-captures"


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def note(msg):
    print("[e2e] " + msg, flush=True)


def test_dag_end_to_end(tmp_path):
    from capture_curation import captures, cli, config, curation, runner
    from capture_curation.store import Store
    from capture_curation.transform import Options

    s = config.settings()
    prefix = config.normalize_prefix(os.environ.get("TEST_PREFIX") or
                                     "%s/test-%s/" % (config.DEFAULT_PREFIX_ROOT,
                                                      datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")))
    store = Store(config.s3_client(s), s.bucket)
    note("prefix %s" % prefix)

    # Batch 1: three good captures, one corrupt and one incomplete.
    b1 = tmp_path / "b1"
    captures.generate(b1, episodes=3, corrupt=1, incomplete=1, seconds=3, date="2026-02-01")
    keys = cli.upload(s, b1, prefix)
    local = {k: (b1 / k[len("raw/"):]).read_bytes() for k in keys}
    for k, data in local.items():  # read back: same bytes
        assert store.get_bytes(prefix + k) == data
    raw_sha = {k: sha(d) for k, d in local.items()}

    af = runner.Airflow(s, prefix, schedule="none")
    try:
        af.start()
        run1 = af.wait(run_id=af.trigger())
        note("run 1 %s: %s" % (run1["run_id"], run1["state"]))

        m1 = curation.latest_manifest(store, prefix, DS)
        assert m1["version"] == 1 and m1["counts"]["episodes"] == 3
        assert {q["id"].rsplit("/", 1)[1]: q["status"] for q in m1["quarantined"]} == \
            {"ep-0004": "corrupt", "ep-0005": "incomplete"}
        v = curation.verify_release(store, prefix, m1)
        assert v["checked"] == 6 and not v["mismatched"]
        for ep in ("ep-0004", "ep-0005"):
            qdir = "%sraw/quarantine/site-a/2026-02-01/%s/" % (prefix, ep)
            rec = json.loads(store.get_bytes(qdir + "quarantine.json"))
            assert rec["run_id"] == run1["run_id"]
            for ext in (".mcap", ".mp4"):
                assert sha(store.get_bytes(qdir + ep + ext)) == raw_sha["raw/site-a/2026-02-01/%s%s" % (ep, ext)]
        # The manifest is the newest object of the release.
        rel = store.list("%sdatasets/%s/v1/" % (prefix, DS))
        manifest_time = next(o["LastModified"] for o in rel if o["Key"].endswith("/v1/manifest.json"))
        assert len(rel) == 7 and all(o["LastModified"] <= manifest_time for o in rel)
        # Task logs are in B2 and readable.
        logs = [o["Key"] for o in store.list(prefix + "airflow/logs/") if "run_id=%s/" % run1["run_id"] in o["Key"]]
        assert {k.split("task_id=")[1].split("/")[0] for k in logs} == {"discover", "validate", "transform", "publish"}
        text = store.get_bytes(next(k for k in logs if "task_id=discover/" in k)).decode()
        assert "discover: 5 new capture(s) ready" in text
        note("v1: 3 episodes, 2 quarantined, %d log objects" % len(logs))

        # An interrupted publish (worker killed after the first copy) leaves no release.
        b2 = tmp_path / "b2"
        captures.generate(b2, episodes=2, corrupt=0, incomplete=0, seconds=3, date="2026-02-02", start=10)
        keys2 = cli.upload(s, b2, prefix)
        raw_sha.update({k: sha((b2 / k[len("raw/"):]).read_bytes()) for k in keys2})
        opts = Options()
        found = curation.discover(store, prefix, DS, log=note)
        checked = curation.validate(store, prefix, found, opts, "manual__interrupted", log=note)
        staged = [curation.transform(store, prefix, ep, opts, "manual__interrupted", log=note)
                  for ep in checked["valid"]]

        def kill(done):
            raise curation.Interrupted("stopped after copy %d" % done)

        with pytest.raises(curation.Interrupted):
            curation.publish(store, prefix, DS, staged, checked, opts, "manual__interrupted", {}, log=note,
                             _after_copy=kill)
        assert store.list("%sdatasets/%s/v2/" % (prefix, DS))
        assert not store.exists("%sdatasets/%s/v2/manifest.json" % (prefix, DS))
        assert curation.latest_manifest(store, prefix, DS)["version"] == 1
        note("interrupted publish: v2/ has a file and no manifest; latest release is still v1")

        run2 = af.wait(run_id=af.trigger())
        m3 = curation.latest_manifest(store, prefix, DS)
        assert m3["version"] == 3 and m3["parent"] == 1
        assert m3["counts"] == dict(m3["counts"], episodes=5, new_episodes=2)
        assert not curation.verify_release(store, prefix, m3)["mismatched"]
        note("run 2 %s: v3 with 5 episodes (2 new)" % run2["run_id"])

        run3 = af.wait(run_id=af.trigger())
        assert curation.latest_manifest(store, prefix, DS)["version"] == 3
        assert 4 not in curation.versions(store, prefix, DS)
        note("run 3 %s: nothing new, no v4" % run3["run_id"])
    finally:
        af.stop()

    # Raw captures are unchanged after every run.
    for k, h in raw_sha.items():
        assert sha(store.get_bytes(prefix + k)) == h
    note("raw captures unchanged: %d objects" % len(raw_sha))

    if os.environ.get("KEEP_TEST_OBJECTS") != "1":
        assert cli.main(["cleanup", "--prefix", prefix]) == 0
        assert not store.list(prefix)


def test_large_files_end_to_end(tmp_path):
    """Files over 8 MB: multipart raw uploads, their quarantine, a 12 MB curated log, run conf.

    Writes under TEST_PREFIX_LARGE, or a fresh airflow-b2-capture-curation/test-large-<UTC>/.
    """
    import random

    from capture_curation import captures, cli, config, curation, ledger, runner
    from capture_curation.store import Store
    from conftest import write_big_mcap

    s = config.settings()
    prefix = config.normalize_prefix(os.environ.get("TEST_PREFIX_LARGE") or
                                     "%s/test-large-%s/" % (config.DEFAULT_PREFIX_ROOT,
                                                            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")))
    client = config.s3_client(s)
    store = Store(client, s.bucket)
    note("large-file prefix %s" % prefix)

    d = tmp_path / "site-big" / "2026-03-01"
    d.mkdir(parents=True)
    write_big_mcap(d / "big-0001.mcap")
    captures.write_mp4(d / "big-0001.mp4", 3, 1)
    (d / "big-0002.mcap").write_bytes(random.Random(5).randbytes(9 * 1024 * 1024))  # not an MCAP: corrupt
    captures.write_mp4(d / "big-0002.mp4", 3, 2)
    raw_sha = {}
    for p in sorted(d.iterdir()):
        rel = "raw/site-big/2026-03-01/" + p.name
        # boto3's managed upload, as robot tooling often uses: multipart above 8 MB.
        client.upload_file(str(p), s.bucket, prefix + rel)
        ledger.add(prefix, [rel])
        raw_sha[rel] = sha(p.read_bytes())
    raw = {o["Key"][len(prefix):]: o for o in store.list(prefix + "raw/")}
    note("raw: %s" % ", ".join("%s %d B%s" % (k.rsplit("/", 1)[1], o["Size"], " multipart" if "-" in o["ETag"] else "")
                               for k, o in sorted(raw.items())))
    assert "-" in raw["raw/site-big/2026-03-01/big-0001.mcap"]["ETag"]
    assert "-" in raw["raw/site-big/2026-03-01/big-0002.mcap"]["ETag"]

    af = runner.Airflow(s, prefix, schedule="none")
    try:
        af.start()
        # big-0001 has none of the default topics, so a default run would leave it out: it is released only if the
        # conf reaches the DAG.
        run = af.wait(run_id=af.trigger({"topics": ["/imu", "/camera/frame"]}))
        note("run %s: %s" % (run["run_id"], run["state"]))
    finally:
        af.stop()

    m = curation.latest_manifest(store, prefix, DS)
    assert m["version"] == 1 and m["options"]["topics"] == ["/imu", "/camera/frame"]
    assert [e["id"] for e in m["episodes"]] == ["site-big/2026-03-01/big-0001"]
    files = {f["key"].rsplit("/", 1)[1]: f for f in m["episodes"][0]["files"]}
    note("curated: %s" % ", ".join("%s %d B" % (k, f["size"]) for k, f in sorted(files.items())))
    assert files["log.mcap"]["size"] > 8 * 1024 * 1024
    assert not curation.verify_release(store, prefix, m)["mismatched"]
    assert [q["status"] for q in m["quarantined"]] == ["corrupt"]
    qdir = prefix + "raw/quarantine/site-big/2026-03-01/big-0002/"
    for ext in (".mcap", ".mp4"):
        assert sha(store.get_bytes(qdir + "big-0002" + ext)) == raw_sha["raw/site-big/2026-03-01/big-0002" + ext]
    for k, h in raw_sha.items():
        assert sha(store.get_bytes(prefix + k)) == h

    if os.environ.get("KEEP_TEST_OBJECTS") != "1":
        assert cli.main(["cleanup", "--prefix", prefix]) == 0
        assert not store.list(prefix)
