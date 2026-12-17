"""Endpoint, settings and the user agent on every storage client (no network, fake keys)."""
import json
from urllib.parse import urlparse

import pytest

from capture_curation import config

FAKE = {"B2_APPLICATION_KEY_ID": "fake-key-id", "B2_APPLICATION_KEY": "fake-secret-value",
        "B2_BUCKET_NAME": "example-bucket", "B2_REGION": "xx-test-001"}
B2_HOST = "s3.xx-test-001.backblazeb2.com"


class Sent(Exception):
    pass


def _user_agent_of(client) -> str:
    """The User-Agent header of a real request, captured before it leaves the machine."""
    seen = {}

    def grab(request, **_):
        seen["ua"] = request.headers.get("User-Agent")
        seen["url"] = request.url
        raise Sent()

    client.meta.events.register("before-send", grab)
    with pytest.raises(Sent):
        client.head_object(Bucket="example-bucket", Key="probe")
    ua = seen["ua"]
    return (ua.decode() if isinstance(ua, bytes) else ua), seen["url"]


def test_endpoint_comes_from_region():
    s = config.settings(FAKE)
    assert s.endpoint_url == "https://s3.xx-test-001.backblazeb2.com"
    with pytest.raises(config.ConfigError):
        config.endpoint_for("not a region")


def test_missing_settings_are_named_without_values():
    env = dict(FAKE, B2_APPLICATION_KEY="")
    with pytest.raises(config.ConfigError) as e:
        config.settings(env)
    assert "B2_APPLICATION_KEY" in str(e.value) and "setup-b2.md" in str(e.value)
    assert "fake-key-id" not in str(e.value)
    assert "fake-secret-value" not in repr(config.settings(FAKE))


def test_prefix_is_normalized_and_checked():
    assert config.normalize_prefix("/a/b") == "a/b/"
    assert config.demo_prefix().startswith(config.DEFAULT_PREFIX_ROOT + "/demo-")
    assert config.demo_prefix("team/root").startswith("team/root/demo-")
    for bad in ("", "a/../b/", "a//b/", "a b/"):
        with pytest.raises(config.ConfigError):
            config.normalize_prefix(bad)


def test_cli_client_sends_user_agent():
    ua, url = _user_agent_of(config.s3_client(config.settings(FAKE)))
    assert config.USER_AGENT_EXTRA in ua
    assert urlparse(url).scheme == "https" and urlparse(url).hostname == B2_HOST


@pytest.fixture
def airflow_conn(monkeypatch, tmp_path):
    s = config.settings(FAKE)
    for k, v in config.airflow_env(s, "demo/run-1/", tmp_path).items():
        monkeypatch.setenv(k, v)
    return s


def test_connection_extras_carry_endpoint_and_user_agent(airflow_conn, tmp_path):
    env = config.airflow_env(airflow_conn, "demo/run-1/", tmp_path)
    conn = json.loads(env["AIRFLOW_CONN_B2_DEFAULT"])
    assert conn["extra"]["endpoint_url"] == "https://s3.xx-test-001.backblazeb2.com"
    assert conn["extra"]["config_kwargs"]["user_agent_extra"] == config.USER_AGENT_EXTRA
    assert env["AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER"] == "s3://example-bucket/demo/run-1/airflow/logs"
    assert env["AIRFLOW__LOGGING__REMOTE_LOG_CONN_ID"] == config.CONN_ID


def test_s3hook_client_sends_user_agent(airflow_conn):
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    ua, url = _user_agent_of(S3Hook(aws_conn_id=config.CONN_ID).get_conn())
    assert config.USER_AGENT_EXTRA in ua
    assert urlparse(url).hostname == B2_HOST


def test_remote_logging_client_sends_user_agent(airflow_conn):
    from airflow.providers.amazon.aws.log.s3_task_handler import S3RemoteLogIO

    io = S3RemoteLogIO.from_config()
    assert io.remote_base == "s3://example-bucket/demo/run-1/airflow/logs"
    ua, url = _user_agent_of(io.hook.get_conn())
    assert config.USER_AGENT_EXTRA in ua
    assert urlparse(url).hostname == B2_HOST
