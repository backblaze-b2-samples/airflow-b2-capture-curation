"""`logs` shows why a task failed; `run` points at it and passes DAG params with --conf/--topics."""
import json
import subprocess

import pytest

from capture_curation import cli, config, runner

FAKE = {"B2_APPLICATION_KEY_ID": "fake-key-id", "B2_APPLICATION_KEY": "fake-secret-value",
        "B2_BUCKET_NAME": "example-bucket", "B2_REGION": "xx-test-001"}

SITE = "/home/me/.local/share/uv/tools/airflow-b2-capture-curation/lib/python3.12/site-packages/"
# One line of an Airflow 3 task log (JSON lines in B2), as written for a failed publish.
FAILED = json.dumps({
    "timestamp": "2026-12-16T22:04:32.281761Z", "level": "error", "event": "Task failed with exception",
    "logger": "task", "dag_id": "capture_curation",
    "error_detail": [{
        "exc_type": "RuntimeError",
        "exc_value": "copy check failed for datasets/robot-captures/v1/episodes/site-tii/2026-12-16/"
                     "flight-09p-lemniscate/log.mcap: size or ETag differs from staging",
        "exc_notes": [], "syntax_error": None, "is_cause": False,
        "frames": [
            {"filename": SITE + "airflow/sdk/execution_time/task_runner.py", "lineno": 1680,
             "name": "_run_task_and_map_outcome", "line": "result = _execute_task(context=context, ti=ti, log=log)"},
            {"filename": SITE + "capture_curation/dags/capture_curation.py", "lineno": 114, "name": "publish",
             "line": "return curation.publish(store, prefix, p[\"dataset\"], list(results or []), checked,"},
            {"filename": SITE + "capture_curation/curation.py", "lineno": 270, "name": "publish",
             "line": "raise RuntimeError(\"copy check failed ...\")"},
        ],
        "is_group": False, "exceptions": []}]})


def test_log_line_shows_the_exception_and_its_last_frame():
    out = cli._log_line(FAILED)
    assert "Task failed with exception" in out
    assert "RuntimeError: copy check failed for datasets/robot-captures/v1/" in out
    assert "curation.py:270 in publish" in out
    # Only the file name of the frame, never the local install path (home folder, user name).
    assert SITE not in out and "/home/me" not in out


def test_log_line_keeps_info_lines_short():
    line = json.dumps({"timestamp": "2026-12-16T22:04:00.000000Z", "level": "info",
                       "event": "discover: 1 new capture(s) ready", "logger": "capture_curation"})
    assert cli._log_line(line) == "22:04:00 info    discover: 1 new capture(s) ready"


def test_log_line_hides_signed_url_query_strings():
    line = json.loads(FAILED)
    line["error_detail"][0]["exc_value"] = ("GET https://s3.xx-test-001.backblazeb2.com/b/k?X-Amz-Credential=abc"
                                            "&X-Amz-Signature=deadbeef failed")
    out = cli._log_line(json.dumps(line))
    assert "deadbeef" not in out and "X-Amz-Credential" not in out and "backblazeb2.com/b/k" in out


def _airflow(tmp_path, monkeypatch, states):
    monkeypatch.chdir(tmp_path)
    af = runner.Airflow(config.settings(FAKE), "team/root/", port=18080, say=lambda m: None)
    af.runs = lambda: [{"run_id": "manual__1", "state": "failed"}]

    def cli_(*args, **kw):
        assert args[:2] == ("tasks", "states-for-dag-run")
        return subprocess.CompletedProcess(args, 0, json.dumps(states), "")
    af.cli = cli_
    return af


def test_failed_run_names_the_failed_task_and_the_logs_command(tmp_path, monkeypatch):
    af = _airflow(tmp_path, monkeypatch, [
        {"dag_id": "capture_curation", "task_id": "discover", "state": "success"},
        {"dag_id": "capture_curation", "task_id": "publish", "state": "failed"}])
    with pytest.raises(runner.AirflowError) as e:
        af.wait(run_id="manual__1")
    msg = str(e.value)
    assert "failed in task publish" in msg
    assert "b2-capture-curation logs --prefix team/root/ --task publish" in msg


def test_failed_run_without_task_states_still_points_at_logs(tmp_path, monkeypatch):
    af = _airflow(tmp_path, monkeypatch, [])
    with pytest.raises(runner.AirflowError) as e:
        af.wait(run_id="manual__1")
    assert "b2-capture-curation logs --prefix team/root/ --task <task>" in str(e.value)
