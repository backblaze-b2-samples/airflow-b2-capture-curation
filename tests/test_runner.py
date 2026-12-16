"""Airflow standalone launch: PATH for its components, fast failures, demo cleanup hint."""
import os
import shutil
import sys

import pytest

from capture_curation import cli, config, runner
from capture_curation.store import StorageError

FAKE = {"B2_APPLICATION_KEY_ID": "fake-key-id", "B2_APPLICATION_KEY": "fake-secret-value",
        "B2_BUCKET_NAME": "example-bucket", "B2_REGION": "xx-test-001"}


def test_airflow_env_puts_this_interpreters_bin_first(tmp_path, monkeypatch):
    # As after `uv tool install`: the tool's bin folder is not on the caller's PATH.
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    env = config.airflow_env(config.settings(FAKE), "p/", tmp_path)
    assert env["PATH"].split(os.pathsep)[0] == os.path.dirname(sys.executable)
    assert "/usr/bin" in env["PATH"].split(os.pathsep)
    # `airflow standalone` runs its components as `airflow ...` from this PATH.
    assert shutil.which("airflow", path=env["PATH"])


def test_start_fails_at_once_without_airflow_on_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    af = runner.Airflow(config.settings(FAKE), "p/", port=18080, say=lambda m: None)
    af.env["PATH"] = str(tmp_path)
    with pytest.raises(runner.AirflowError, match="not on PATH"):
        af.start()
    assert af.proc is None


def test_standalone_error_reads_only_its_own_exception_lines(tmp_path):
    log = tmp_path / "standalone.log"
    log.write_text("scheduler  | ValueError: from a component log, ignored\n"
                   "standalone | Starting Airflow Standalone\n")
    assert runner.standalone_error(log) == ""
    with open(log, "a") as f:
        f.write("Traceback (most recent call last):\n"
                "FileNotFoundError: [Errno 2] No such file or directory: 'airflow'\n")
    assert runner.standalone_error(log).startswith("FileNotFoundError: [Errno 2]")
    assert runner.standalone_error(log, start=log.stat().st_size) == ""


def test_failed_demo_prints_its_cleanup_command(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    for k, v in FAKE.items():
        monkeypatch.setenv(k, v)

    def refuse(*a, **kw):
        raise StorageError("B2 refused access (AccessDenied) under base/x")

    monkeypatch.setattr(cli, "upload", refuse)
    monkeypatch.setattr(cli, "cmd_generate", lambda a: 0)
    assert cli.main(["demo", "--prefix", "base/"]) == 3
    err = capsys.readouterr().err
    assert "b2-capture-curation cleanup --prefix base/demo-" in err
