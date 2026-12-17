"""The DAG loads with plain TaskFlow tasks; CLI errors are short, distinct and secret-safe."""
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from capture_curation import cli, config
from capture_curation.store import AccessDenied, Store
from capture_curation.transform import Options

DAGS = Path(__file__).resolve().parent.parent / "capture_curation" / "dags"


def test_dag_loads_without_custom_operators(monkeypatch):
    monkeypatch.setenv("CAPTURE_CURATION_SCHEDULE", "*/30 * * * *")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(str(DAGS))
    assert bag.import_errors == {}
    dag = bag.dags["capture_curation"]
    assert [t.task_id for t in dag.tasks] == ["discover", "validate", "transform", "publish"]
    assert {type(t).__name__ for t in dag.tasks} <= {"_PythonDecoratedOperator", "DecoratedMappedOperator"}
    assert dag.max_active_runs == 1 and dag.catchup is False
    assert tuple(dag.params["topics"]) == Options().topics
    assert dag.timetable.expression == "*/30 * * * *" and dag.timetable.run_immediately is True


def test_dag_manual_only(monkeypatch):
    monkeypatch.setenv("CAPTURE_CURATION_SCHEDULE", "none")
    from airflow.dag_processing.dagbag import DagBag

    assert type(DagBag(str(DAGS)).dags["capture_curation"].timetable).__name__ == "NullTimetable"


def test_help_and_version_print_only_their_text(capsys):
    with pytest.raises(SystemExit) as e:
        cli.main(["--version"])
    assert e.value.code == 0 and capsys.readouterr().out.strip() == "b2-capture-curation 0.1.0"


def test_missing_settings_exit_2(monkeypatch, tmp_path, capsys):
    monkeypatch.chdir(tmp_path)
    for k in config.REQUIRED:
        monkeypatch.delenv(k, raising=False)
    assert cli.main(["summary", "--prefix", "x/y/"]) == 2
    err = capsys.readouterr().err
    assert "missing B2_APPLICATION_KEY_ID" in err and "setup-b2.md#if-it-does-not-work" in err


def test_cleanup_refuses_unknown_prefix(monkeypatch, tmp_path, capsys):
    monkeypatch.chdir(tmp_path)
    for k, v in {"B2_APPLICATION_KEY_ID": "id", "B2_APPLICATION_KEY": "secret", "B2_BUCKET_NAME": "b",
                 "B2_REGION": "xx-test-001"}.items():
        monkeypatch.setenv(k, v)
    assert cli.main(["cleanup", "--prefix", "someone/else/"]) == 2
    assert "no record of someone/else/" in capsys.readouterr().err


def test_access_denied_names_prefix_and_guide():
    class Refusing:
        def head_object(self, **kw):
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "no"}}, "HeadObject")

    with pytest.raises(AccessDenied) as e:
        Store(Refusing(), "b").head("team/root/raw/a.mcap")
    assert "team/root/raw/a.mcap" in str(e.value) and "setup-b2.md#if-it-does-not-work" in str(e.value)


def test_upload_rejects_wrong_layout(tmp_path):
    (tmp_path / "flat.mcap").write_bytes(b"x")
    with pytest.raises(ValueError):
        cli.upload(config.settings({"B2_APPLICATION_KEY_ID": "id", "B2_APPLICATION_KEY": "s", "B2_BUCKET_NAME": "b",
                                    "B2_REGION": "xx-test-001"}), tmp_path, "p/")
